// Entry module bundled with `handlers/bundle.mjs` and compiled ahead-of-time to `.ibc`
// for Capra's warm multiplexed `ibex-vm` workers.
//
// Exports:
//   - `dispatchProjectSummary`: REST endpoint over async SQLite + `.ibx.ts` rollout kernel
//   - `dispatchGraphqlRaw`: Full `graphql-js` + `@expo/entity` endpoint with bounded
//     parsed-document caching (FIFO eviction, zero map mutation on hot hits) and
//     zero-`serde_json` JSON.parse/JSON.stringify passthrough

import { execute, parse, validate, type DocumentNode, type GraphQLError } from "graphql";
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

export interface WorkerHostCapabilities extends CapraHostCapabilities {
  dbGetProject(slug: string): Promise<ProjectRecord | null>;
  dbListUpdates(slug: string): Promise<UpdateRecord[]>;
  settle(reqId: number, ok: boolean, payload: unknown): void;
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
  ctx: WorkerHostCapabilities,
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
    const evalRes: RolloutEvaluation = ctx.evaluateRollout(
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

export function dispatchProjectSummary(
  reqId: number,
  req: ProjectSummaryRequest,
  host: WorkerHostCapabilities,
): void {
  handleProjectSummary(req, host).then(
    (res) => host.settle(reqId, true, res),
    (err) => host.settle(reqId, false, err instanceof Error ? err.message : String(err)),
  );
}

interface CachedParsedQuery {
  document?: DocumentNode;
  errors?: readonly GraphQLError[];
}

const MAX_PARSED_DOCS = 256;
const parsedDocCache = new Map<string, CachedParsedQuery>();

function getOrParseAndValidate(query: string): CachedParsedQuery {
  const hit = parsedDocCache.get(query);
  if (hit !== undefined) {
    return hit;
  }

  let entry: CachedParsedQuery;
  try {
    const document = parse(query);
    const validationErrors = validate(capraSchema, document);
    entry =
      validationErrors.length > 0
        ? { errors: validationErrors }
        : { document };
  } catch (err) {
    entry = { errors: [err as GraphQLError] };
  }

  if (parsedDocCache.size >= MAX_PARSED_DOCS) {
    const oldest = parsedDocCache.keys().next().value;
    if (oldest !== undefined) {
      parsedDocCache.delete(oldest);
    }
  }
  parsedDocCache.set(query, entry);
  return entry;
}

function formatErrors(
  errors: readonly GraphQLError[],
): { message: string; path?: readonly (string | number)[] }[] {
  return errors.map((e) => ({
    message: e.message,
    ...(e.path ? { path: e.path } : {}),
  }));
}

async function handleGraphqlRaw(
  rawBody: string,
  viewerUserId: string | null,
  baseUrl: string,
  host: WorkerHostCapabilities,
): Promise<string> {
  const parsedBody = JSON.parse(rawBody) as {
    query?: string;
    operationName?: string | null;
    variables?: Record<string, unknown> | null;
  };
  if (!parsedBody || typeof parsedBody.query !== "string") {
    return JSON.stringify({
      data: null,
      errors: [{ message: "Request body must contain a string `query` field" }],
    });
  }

  const cached = getOrParseAndValidate(parsedBody.query);
  if (cached.errors && cached.errors.length > 0) {
    return JSON.stringify({
      data: null,
      errors: formatErrors(cached.errors),
    });
  }

  const companionProvider = createCompanionProvider(host);
  const viewerContext = viewerUserId
    ? new UserViewerContext(companionProvider, viewerUserId)
    : new AnonymousViewerContext(companionProvider);

  const result = await execute({
    schema: capraSchema,
    document: cached.document!,
    variableValues: parsedBody.variables ?? undefined,
    operationName: parsedBody.operationName ?? undefined,
    contextValue: {
      viewerContext,
      host,
      baseUrl,
    },
  });

  if (result.errors && result.errors.length > 0) {
    return JSON.stringify({
      data: result.data ?? null,
      errors: formatErrors(result.errors),
    });
  }
  return JSON.stringify({ data: result.data ?? null });
}

export function dispatchGraphqlRaw(
  reqId: number,
  rawBody: string,
  viewerUserId: string | null,
  baseUrl: string,
  host: WorkerHostCapabilities,
): void {
  handleGraphqlRaw(rawBody, viewerUserId, baseUrl, host).then(
    (jsonStr) => host.settle(reqId, true, jsonStr),
    (err) => host.settle(reqId, false, err instanceof Error ? err.message : String(err)),
  );
}
