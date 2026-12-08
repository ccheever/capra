import {
  GraphQLBoolean,
  GraphQLID,
  GraphQLInt,
  GraphQLList,
  GraphQLNonNull,
  GraphQLObjectType,
  GraphQLSchema,
  GraphQLString,
} from "graphql";
import type { CapraHostCapabilities } from "./capra_adapters.ts";
import { ProjectEntity, UpdateEntity, type CapraViewerContext } from "./entities.ts";

export interface GraphqlContext {
  viewerContext: CapraViewerContext;
  host: CapraHostCapabilities;
  baseUrl: string;
}

const RolloutResultType = new GraphQLObjectType({
  name: "RolloutResult",
  fields: {
    decision: { type: new GraphQLNonNull(GraphQLString) },
    bucket: { type: new GraphQLNonNull(GraphQLInt) },
  },
});

const ViewerType = new GraphQLObjectType<CapraViewerContext, GraphqlContext>({
  name: "Viewer",
  fields: {
    id: {
      type: GraphQLID,
      resolve: (vc) => (vc.isUser() ? vc.userId : null),
    },
    isAuthenticated: {
      type: new GraphQLNonNull(GraphQLBoolean),
      resolve: (vc) => vc.isUser(),
    },
  },
});

const UpdateType = new GraphQLObjectType<UpdateEntity, GraphqlContext>({
  name: "Update",
  fields: () => ({
    id: {
      type: new GraphQLNonNull(GraphQLID),
      resolve: (u) => u.getID(),
    },
    projectId: {
      type: new GraphQLNonNull(GraphQLID),
      resolve: (u) => u.getField("projectId"),
    },
    channel: {
      type: new GraphQLNonNull(GraphQLString),
      resolve: (u) => u.getField("channel"),
    },
    runtimeVersion: {
      type: new GraphQLNonNull(GraphQLString),
      resolve: (u) => u.getField("runtimeVersion"),
    },
    rolloutPct: {
      type: new GraphQLNonNull(GraphQLInt),
      resolve: (u) => u.getField("rolloutPct"),
    },
    message: {
      type: new GraphQLNonNull(GraphQLString),
      resolve: (u) => u.getField("message"),
    },
    manifestUrl: {
      type: new GraphQLNonNull(GraphQLString),
      resolve: async (u, _args, ctx) => {
        const project = await ProjectEntity.loader(ctx.viewerContext).loadByIDAsync(
          u.getField("projectId"),
        );
        return new URL(
          `/v1/manifests/${project.getField("slug")}/${u.getID()}?channel=${encodeURIComponent(u.getField("channel"))}`,
          ctx.baseUrl,
        ).toString();
      },
    },
    rolloutDecision: {
      type: new GraphQLNonNull(RolloutResultType),
      args: {
        deviceId: { type: new GraphQLNonNull(GraphQLString) },
        runtimeVersion: { type: new GraphQLNonNull(GraphQLString) },
      },
      resolve: (u, args: { deviceId: string; runtimeVersion: string }, ctx) =>
        ctx.host.evaluateRollout(
          args.deviceId,
          args.runtimeVersion,
          u.getField("runtimeVersion"),
          u.getField("rolloutPct"),
        ),
    },
  }),
});

const ProjectType = new GraphQLObjectType<ProjectEntity, GraphqlContext>({
  name: "Project",
  fields: () => ({
    id: {
      type: new GraphQLNonNull(GraphQLID),
      resolve: (p) => p.getID(),
    },
    slug: {
      type: new GraphQLNonNull(GraphQLString),
      resolve: (p) => p.getField("slug"),
    },
    ownerId: {
      type: new GraphQLNonNull(GraphQLID),
      resolve: (p) => p.getField("ownerId"),
    },
    name: {
      type: new GraphQLNonNull(GraphQLString),
      resolve: (p) => p.getField("name"),
    },
    plan: {
      type: new GraphQLNonNull(GraphQLString),
      resolve: (p) => p.getField("plan"),
    },
    isPublic: {
      type: new GraphQLNonNull(GraphQLBoolean),
      resolve: (p) => p.getField("isPublic"),
    },
    updates: {
      type: new GraphQLNonNull(new GraphQLList(new GraphQLNonNull(UpdateType))),
      resolve: async (p, _args, ctx) => {
        return await UpdateEntity.loader(ctx.viewerContext).loadManyByFieldEqualingAsync(
          "projectId",
          p.getID(),
        );
      },
    },
  }),
});

const QueryType = new GraphQLObjectType<unknown, GraphqlContext>({
  name: "Query",
  fields: {
    viewer: {
      type: new GraphQLNonNull(ViewerType),
      resolve: (_root, _args, ctx) => ctx.viewerContext,
    },
    project: {
      type: ProjectType,
      args: {
        id: { type: GraphQLID },
        slug: { type: GraphQLString },
      },
      resolve: async (_root, args: { id?: string; slug?: string }, ctx) => {
        const loader = ProjectEntity.loader(ctx.viewerContext);
        if (args.id) {
          return await loader.loadByIDNullableAsync(args.id);
        }
        if (args.slug) {
          return await loader.loadByFieldEqualingAsync("slug", args.slug);
        }
        return null;
      },
    },
    projectsBySlugs: {
      type: new GraphQLNonNull(new GraphQLList(ProjectType)),
      args: {
        slugs: {
          type: new GraphQLNonNull(new GraphQLList(new GraphQLNonNull(GraphQLString))),
        },
      },
      resolve: async (_root, args: { slugs: string[] }, ctx) => {
        const loader = ProjectEntity.loader(ctx.viewerContext);
        return await Promise.all(
          args.slugs.map((slug) => loader.loadByFieldEqualingAsync("slug", slug)),
        );
      },
    },
  },
});

const MutationType = new GraphQLObjectType<unknown, GraphqlContext>({
  name: "Mutation",
  fields: {
    createProject: {
      type: new GraphQLNonNull(ProjectType),
      args: {
        slug: { type: new GraphQLNonNull(GraphQLString) },
        name: { type: new GraphQLNonNull(GraphQLString) },
        plan: { type: new GraphQLNonNull(GraphQLString) },
        isPublic: { type: new GraphQLNonNull(GraphQLBoolean) },
      },
      resolve: async (
        _root,
        args: { slug: string; name: string; plan: string; isPublic: boolean },
        ctx,
      ) => {
        if (!ctx.viewerContext.isUser()) {
          throw new Error("Authentication required to create a project");
        }
        return await ProjectEntity.creator(ctx.viewerContext)
          .setField("slug", args.slug)
          .setField("ownerId", ctx.viewerContext.userId)
          .setField("name", args.name)
          .setField("plan", args.plan)
          .setField("isPublic", args.isPublic)
          .createAsync();
      },
    },
    createUpdate: {
      type: new GraphQLNonNull(UpdateType),
      args: {
        projectId: { type: new GraphQLNonNull(GraphQLID) },
        channel: { type: new GraphQLNonNull(GraphQLString) },
        runtimeVersion: { type: new GraphQLNonNull(GraphQLString) },
        rolloutPct: { type: new GraphQLNonNull(GraphQLInt) },
        message: { type: new GraphQLNonNull(GraphQLString) },
      },
      resolve: async (
        _root,
        args: {
          projectId: string;
          channel: string;
          runtimeVersion: string;
          rolloutPct: number;
          message: string;
        },
        ctx,
      ) => {
        return await UpdateEntity.creator(ctx.viewerContext)
          .setField("projectId", args.projectId)
          .setField("channel", args.channel)
          .setField("runtimeVersion", args.runtimeVersion)
          .setField("rolloutPct", args.rolloutPct)
          .setField("message", args.message)
          .createAsync();
      },
    },
  },
});

/**
 * Constructed ONCE when capturing Capra's locked-down `RealmTemplate`, then reused across
 * every request with zero schema-construction overhead.
 */
export const capraSchema = new GraphQLSchema({
  query: QueryType,
  mutation: MutationType,
});
