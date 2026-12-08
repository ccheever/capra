// Apples-to-apples Node 24 benchmark server running the exact same bundled
// `graphql-js@16.15.0` + `@expo/entity@0.72.0` handler (`handlers/api.ts`) +
// built-in `node:sqlite` (`DatabaseSync`) + rollout FNV-1a logic as Capra.

import http from "node:http";
import { DatabaseSync } from "node:sqlite";
import { dispatchGraphqlRaw } from "./api_bundle.mjs";
import {
  SCHEMA_AND_SEED_SQL,
  SEED_PROJECTS,
  SEED_UPDATES,
  createHostBridge,
  evaluateRolloutJson,
  parseListenAddr,
} from "./common.mjs";

const addr = parseListenAddr(process.env.CAPRA_ADDR || "127.0.0.1:3002");
const delayMs = Number(process.env.CAPRA_DB_DELAY_MS || "0") || 0;
const cacheEnabled = process.env.CAPRA_DISABLE_CACHE !== "1";

const db = new DatabaseSync(":memory:");
db.exec(SCHEMA_AND_SEED_SQL);

const insertProject = db.prepare(
  "INSERT INTO projects (id, slug, owner_id, name, plan, is_public) VALUES (?, ?, ?, ?, ?, ?)",
);
for (const row of SEED_PROJECTS) {
  insertProject.run(...row);
}

const insertUpdate = db.prepare(
  "INSERT INTO updates (id, project_id, channel, runtime_version, rollout_pct, message) VALUES (?, ?, ?, ?, ?, ?)",
);
for (const row of SEED_UPDATES) {
  insertUpdate.run(...row);
}

const stmtCache = new Map();
function getStmt(sql) {
  let stmt = stmtCache.get(sql);
  if (!stmt) {
    stmt = db.prepare(sql);
    stmtCache.set(sql, stmt);
  }
  return stmt;
}

const { runGraphql } = createHostBridge({
  queryAll: (sql, params) => getStmt(sql).all(...params),
  execRun: (sql, params) => {
    const info = getStmt(sql).run(...params);
    return Number(info.changes ?? 1);
  },
  delayMs,
  cacheEnabled,
});

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    req.on("error", reject);
  });
}

const server = http.createServer(async (req, res) => {
  try {
    const path = (req.url || "/").split("?")[0];
    if (req.method === "GET" && path === "/healthz") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end('{"ok":true,"engine":"node"}');
      return;
    }
    if (req.method === "POST" && path === "/v1/rollout/evaluate") {
      const raw = await readBody(req);
      const body = JSON.parse(raw);
      const out = evaluateRolloutJson(body);
      res.writeHead(200, { "content-type": "application/json" });
      res.end(out);
      return;
    }
    if (req.method === "POST" && path === "/graphql") {
      const rawBody = await readBody(req);
      const rawViewer = req.headers["x-capra-user-id"];
      const viewerStr = Array.isArray(rawViewer) ? rawViewer[0] : rawViewer;
      const viewerUserId = viewerStr && viewerStr.trim() !== "" ? viewerStr.trim() : null;
      const jsonOut = await runGraphql(
        dispatchGraphqlRaw,
        rawBody,
        viewerUserId,
        "https://u.expo.dev",
      );
      res.writeHead(200, { "content-type": "application/json" });
      res.end(jsonOut);
      return;
    }
    res.writeHead(404);
    res.end("Not Found");
  } catch (err) {
    res.writeHead(500, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: String(err) }));
  }
});

server.listen(addr.port, addr.hostname, () => {
  console.log(`node-bench listening on http://${addr.hostname}:${addr.port}`);
});
