// Apples-to-apples Bun 1.4 benchmark server running the exact same bundled
// `graphql-js@16.15.0` + `@expo/entity@0.72.0` handler (`handlers/api.ts`) +
// `bun:sqlite` + rollout FNV-1a logic as Capra.

import { Database } from "bun:sqlite";
import { dispatchGraphqlRaw } from "./api_bundle.mjs";
import {
  SCHEMA_AND_SEED_SQL,
  SEED_PROJECTS,
  SEED_UPDATES,
  createHostBridge,
  evaluateRolloutJson,
  parseListenAddr,
} from "./common.mjs";

const addr = parseListenAddr(process.env.CAPRA_ADDR || "127.0.0.1:3001");
const delayMs = Number(process.env.CAPRA_DB_DELAY_MS || "0") || 0;
const cacheEnabled = process.env.CAPRA_DISABLE_CACHE !== "1";

const db = new Database(":memory:");
db.exec(SCHEMA_AND_SEED_SQL);

const insertProject = db.prepare(
  "INSERT INTO projects (id, slug, owner_id, name, plan, is_public) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
);
for (const row of SEED_PROJECTS) {
  insertProject.run(...row);
}

const insertUpdate = db.prepare(
  "INSERT INTO updates (id, project_id, channel, runtime_version, rollout_pct, message) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
);
for (const row of SEED_UPDATES) {
  insertUpdate.run(...row);
}

const stmtCache = new Map<string, ReturnType<Database["query"]>>();
function getStmt(sql: string) {
  let stmt = stmtCache.get(sql);
  if (!stmt) {
    stmt = db.query(sql);
    stmtCache.set(sql, stmt);
  }
  return stmt;
}

const { runGraphql } = createHostBridge({
  queryAll: (sql: string, params: unknown[]) => getStmt(sql).all(...(params as any[])),
  execRun: (sql: string, params: unknown[]) => {
    const info = getStmt(sql).run(...(params as any[]));
    return info.changes ?? 1;
  },
  delayMs,
  cacheEnabled,
});

const JSON_HEADERS = { "content-type": "application/json" };

const server = Bun.serve({
  hostname: addr.hostname,
  port: addr.port,
  async fetch(req) {
    const url = new URL(req.url);
    if (req.method === "GET" && url.pathname === "/healthz") {
      return new Response('{"ok":true,"engine":"bun"}', { headers: JSON_HEADERS });
    }
    if (req.method === "POST" && url.pathname === "/v1/rollout/evaluate") {
      try {
        const body = await req.json();
        return new Response(evaluateRolloutJson(body), { headers: JSON_HEADERS });
      } catch (err) {
        return new Response(JSON.stringify({ error: String(err) }), {
          status: 400,
          headers: JSON_HEADERS,
        });
      }
    }
    if (req.method === "POST" && url.pathname === "/graphql") {
      const rawBody = await req.text();
      const rawViewer = req.headers.get("x-capra-user-id");
      const viewerUserId = rawViewer && rawViewer.trim() !== "" ? rawViewer.trim() : null;
      const jsonOut = await runGraphql(
        dispatchGraphqlRaw,
        rawBody,
        viewerUserId,
        "https://u.expo.dev",
      );
      return new Response(jsonOut as string, { headers: JSON_HEADERS });
    }
    return new Response("Not Found", { status: 404 });
  },
});

console.log(`bun-bench listening on http://${server.hostname}:${server.port}`);
