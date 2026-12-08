// Entry module bundled with `handlers/bundle.mjs` and compiled ahead-of-time to `.ibc`
// for Capra's pooled `ibex-vm` workers.
//
// Exports:
//   - `handleProjectSummary`: REST endpoint over async SQLite + `.ibx.ts` rollout kernel
//   - `handleGraphql`: Full `graphql-js` + `@expo/entity` (privacy + DataLoader) endpoint

import { graphql } from "graphql";
import {
  createCompanionProvider,
  type CapraHostCapabilities,
  type RolloutEvaluation,
} from "./capra_adapters.ts";
import { AnonymousViewerContext, UserViewerContext } from "./entities.ts";
import { capraSchema } from "./graphql_schema.ts";

export interface ProjectSummaryRequest {
  slug: string;
  deviceId: string;
  runtimeVersion: string;
  baseUrl: string;
}

export interface ProjectRecord {
  id: string;
  slug: string;
  name: string;
  plan: string;
}

export interface UpdateRecord {
  id: string;
  channel: string;
  runtimeVersion: string;
  rolloutPct: number;
  message: string;
}

export interface SummaryCapabilities {
  dbGetProject(slug: string): Promise<ProjectRecord | null>;
  dbListUpdates(slug: string): Promise<UpdateRecord[]>;
  evaluateRollout(
    deviceId: string,
    runtimeVersion: string,
    targetRuntime: string,
    rolloutPct: number,
  ): RolloutEvaluation;
}

export interface EvaluatedUpdate {
  id: string;
  channel: string;
  runtimeVersion: string;
  rolloutPct: number;
  decision: string;
  bucket: number;
  manifestUrl: string;
  message: string;
}

export interface ProjectSummaryResponse {
  found: boolean;
  slug: string;
  project: ProjectRecord | null;
  eligibleUpdateId: string | null;
  updates: EvaluatedUpdate[];
}

export async function handleProjectSummary(
  req: ProjectSummaryRequest,
  ctx: SummaryCapabilities,
): Promise<ProjectSummaryResponse> {
  const [project, updates] = await Promise.all([
    ctx.dbGetProject(req.slug),
    ctx.dbListUpdates(req.slug),
  ]);

  if (project === null) {
    return {
      found: false,
      slug: req.slug,
      project: null,
      eligibleUpdateId: null,
      updates: [],
    };
  }

  const evaluated: EvaluatedUpdate[] = [];
  let eligibleUpdateId: string | null = null;

  for (let i = 0; i < updates.length; i++) {
    const u = updates[i];
    const evalRes = ctx.evaluateRollout(
      req.deviceId,
      req.runtimeVersion,
      u.runtimeVersion,
      u.rolloutPct,
    );
    const manifestUrl = new URL(
      `/v1/manifests/${project.slug}/${u.id}?channel=${encodeURIComponent(u.channel)}`,
      req.baseUrl,
    ).toString();

    if (eligibleUpdateId === null && evalRes.decision === "serve") {
      eligibleUpdateId = u.id;
    }

    evaluated.push({
      id: u.id,
      channel: u.channel,
      runtimeVersion: u.runtimeVersion,
      rolloutPct: u.rolloutPct,
      decision: evalRes.decision,
      bucket: evalRes.bucket,
      manifestUrl,
      message: u.message,
    });
  }

  return {
    found: true,
    slug: project.slug,
    project,
    eligibleUpdateId,
    updates: evaluated,
  };
}

export interface GraphqlRequestPayload {
  query: string;
  operationName?: string | null;
  variables?: Record<string, unknown> | null;
  viewerUserId?: string | null;
  baseUrl: string;
}

export interface GraphqlResponsePayload {
  data: unknown;
  errors?: { message: string; path?: readonly (string | number)[] }[];
}

export async function handleGraphql(
  req: GraphqlRequestPayload,
  host: CapraHostCapabilities,
): Promise<GraphqlResponsePayload> {
  const companionProvider = createCompanionProvider(host);
  const viewerContext = req.viewerUserId
    ? new UserViewerContext(companionProvider, req.viewerUserId)
    : new AnonymousViewerContext(companionProvider);

  const result = await graphql({
    schema: capraSchema,
    source: req.query,
    variableValues: req.variables ?? undefined,
    operationName: req.operationName ?? undefined,
    contextValue: {
      viewerContext,
      host,
      baseUrl: req.baseUrl,
    },
  });

  const out: GraphqlResponsePayload = {
    data: result.data ?? null,
  };
  if (result.errors && result.errors.length > 0) {
    out.errors = result.errors.map((e) => ({
      message: e.message,
      ...(e.path ? { path: e.path } : {}),
    }));
  }
  return out;
}
