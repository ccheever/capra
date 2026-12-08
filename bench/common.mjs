// Shared benchmark helpers for Bun and Node servers so both run the exact same
// SQLite schema, seed rows, rollout FNV-1a calculation, entity cache, and GraphQL
// `@expo/entity` + `graphql-js` bundle as Capra.

const textEncoder = new TextEncoder();

export const ALICE_USER_ID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
export const BOB_USER_ID = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";

export const EXPO_GO_PROJECT_ID = "11111111-1111-4111-8111-111111111111";
export const EXACT3_SHOP_PROJECT_ID = "22222222-2222-4222-8222-222222222222";
export const SECRET_PROJECT_ID = "33333333-3333-4333-8333-333333333333";

const ALLOWED_COLS = {
  projects: ["id", "slug", "owner_id", "name", "plan", "is_public"],
  updates: ["id", "project_id", "channel", "runtime_version", "rollout_pct", "message"],
};

export const SCHEMA_AND_SEED_SQL = `
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS projects (
  id TEXT PRIMARY KEY NOT NULL,
  slug TEXT NOT NULL UNIQUE,
  owner_id TEXT NOT NULL,
  name TEXT NOT NULL,
  plan TEXT NOT NULL,
  is_public INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS updates (
  id TEXT PRIMARY KEY NOT NULL,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  channel TEXT NOT NULL,
  runtime_version TEXT NOT NULL,
  rollout_pct INTEGER NOT NULL,
  message TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_updates_project_id ON updates(project_id);
`;

export const SEED_PROJECTS = [
  [EXPO_GO_PROJECT_ID, "expo-go", ALICE_USER_ID, "Expo Go", "enterprise", 1],
  [EXACT3_SHOP_PROJECT_ID, "exact3-shop", ALICE_USER_ID, "Exact3 Shop", "pro", 1],
  [SECRET_PROJECT_ID, "secret-internal", BOB_USER_ID, "Secret Internal", "enterprise", 0],
];

export const SEED_UPDATES = [
  ["44444444-4444-4444-8444-444444444441", EXPO_GO_PROJECT_ID, "production", "54.0.0", 25, "SDK 54 canary rollout"],
  ["44444444-4444-4444-8444-444444444442", EXPO_GO_PROJECT_ID, "production", "53.0.0", 50, "50% staged rollout for SDK 53"],
  ["44444444-4444-4444-8444-444444444443", EXPO_GO_PROJECT_ID, "production", "53.0.0", 100, "100% stable SDK 53 release"],
  ["55555555-5555-4555-8555-555555555551", EXACT3_SHOP_PROJECT_ID, "production", "1.2.0", 100, "Initial Exact3 Shop launch"],
  ["66666666-6666-4666-8666-666666666661", SECRET_PROJECT_ID, "internal", "55.0.0", 100, "Confidential internal build"],
];

/** Bit-exact match for `kernels/rollout.ibx.ts` (`ibx_str_hash32` FNV-1a 32-bit over UTF-8). */
export function rolloutBucket(deviceId) {
  const bytes = textEncoder.encode(deviceId);
  let h = 2166136261 >>> 0;
  for (let i = 0; i < bytes.length; i++) {
    h ^= bytes[i];
    h = Math.imul(h, 16777619) >>> 0;
  }
  return (h % 100) | 0;
}

export function evaluateRollout(deviceId, runtimeVersion, targetRuntime, rolloutPct) {
  const pct = rolloutPct | 0;
  if (pct < 0 || pct > 100) {
    throw new Error(`rolloutPct must be in 0..=100, got ${pct}`);
  }
  const bucket = rolloutBucket(deviceId);
  let decision;
  if (runtimeVersion !== targetRuntime) {
    decision = "incompatible";
  } else if (pct <= 0) {
    decision = "holdback";
  } else if (pct >= 100 || bucket < pct) {
    decision = "serve";
  } else {
    decision = "holdback";
  }
  return { decision, bucket, rolloutPct: pct };
}

export function evaluateRolloutJson(body) {
  const res = evaluateRollout(
    body.deviceId,
    body.runtimeVersion,
    body.targetRuntime,
    body.rolloutPct,
  );
  return `{"decision":"${res.decision}","bucket":${res.bucket},"rolloutPct":${res.rolloutPct}}`;
}

function validateColumn(table, col) {
  const allowed = ALLOWED_COLS[table];
  if (!allowed || !allowed.includes(col)) {
    throw new Error(`disallowed column ${col} on table ${table}`);
  }
  return col;
}

function toSqlParam(v) {
  if (v === null || v === undefined) return null;
  if (typeof v === "boolean") return v ? 1 : 0;
  return v;
}

function sleepMs(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Create a `CapraHostCapabilities`-compatible host adapter backed by a synchronous SQLite
 * driver (`prepareAndAll`, `prepareAndRun`) + in-memory entity cache + optional async DB delay.
 */
export function createHostBridge({ queryAll, execRun, delayMs = 0, cacheEnabled = true }) {
  const cache = new Map();
  const inFlight = new Map();
  let nextReqId = 1;

  const host = {
    async sqlFetchManyWhere(table, columns, tuples) {
      if (!tuples || tuples.length === 0) return [];
      if (delayMs > 0) await sleepMs(delayMs);

      const allCols = ALLOWED_COLS[table];
      if (!allCols) throw new Error(`disallowed table ${table}`);
      const validCols = columns.map((c) => validateColumn(table, c));
      const selectList = allCols.join(", ");
      const params = [];
      let whereClause;
      if (validCols.length === 1) {
        const ph = [];
        for (let i = 0; i < tuples.length; i++) {
          params.push(toSqlParam(tuples[i][0]));
          ph.push("?");
        }
        whereClause = `${validCols[0]} IN (${ph.join(", ")})`;
      } else {
        const clauses = [];
        for (let i = 0; i < tuples.length; i++) {
          const parts = [];
          for (let j = 0; j < validCols.length; j++) {
            params.push(toSqlParam(tuples[i][j]));
            parts.push(`${validCols[j]} = ?`);
          }
          clauses.push(`(${parts.join(" AND ")})`);
        }
        whereClause = clauses.join(" OR ");
      }
      const sql = `SELECT ${selectList} FROM ${table} WHERE ${whereClause} ORDER BY rowid ASC`;
      return queryAll(sql, params);
    },

    async sqlInsert(table, row) {
      const cols = Object.keys(row).map((k) => validateColumn(table, k));
      const params = cols.map((k) => toSqlParam(row[k]));
      const ph = cols.map(() => "?").join(", ");
      const sql = `INSERT INTO ${table} (${cols.join(", ")}) VALUES (${ph})`;
      execRun(sql, params);
      return [row];
    },

    async sqlUpdate(table, idCol, idVal, patch) {
      const validId = validateColumn(table, idCol);
      const keys = Object.keys(patch).map((k) => validateColumn(table, k));
      const params = keys.map((k) => toSqlParam(patch[k]));
      params.push(toSqlParam(idVal));
      const sets = keys.map((k) => `${k} = ?`).join(", ");
      const sql = `UPDATE ${table} SET ${sets} WHERE ${validId} = ?`;
      return execRun(sql, params);
    },

    async sqlDelete(table, idCol, idVal) {
      const validId = validateColumn(table, idCol);
      const sql = `DELETE FROM ${table} WHERE ${validId} = ?`;
      return execRun(sql, [toSqlParam(idVal)]);
    },

    cacheLoadMany(keys) {
      if (!cacheEnabled) {
        return keys.map(() => ({ status: "miss" }));
      }
      const out = new Array(keys.length);
      for (let i = 0; i < keys.length; i++) {
        const k = keys[i];
        if (!cache.has(k)) {
          out[i] = { status: "miss" };
        } else {
          const v = cache.get(k);
          out[i] = v === null ? { status: "negative" } : { status: "hit", item: v };
        }
      }
      return out;
    },

    cacheSetMany(entries) {
      if (!cacheEnabled) return;
      for (let i = 0; i < entries.length; i++) {
        cache.set(entries[i][0], entries[i][1]);
      }
    },

    cacheInvalidateMany(keys) {
      if (!cacheEnabled) return;
      for (let i = 0; i < keys.length; i++) {
        cache.delete(keys[i]);
      }
    },

    evaluateRollout(deviceId, runtimeVersion, targetRuntime, rolloutPct) {
      const r = evaluateRollout(deviceId, runtimeVersion, targetRuntime, rolloutPct);
      return { decision: r.decision, bucket: r.bucket };
    },

    settle(reqId, ok, payload) {
      const p = inFlight.get(reqId);
      if (!p) return;
      inFlight.delete(reqId);
      if (ok) p.resolve(payload);
      else p.reject(new Error(String(payload)));
    },
  };

  function runGraphql(dispatchGraphqlRaw, rawBody, viewerUserId, baseUrl) {
    const reqId = nextReqId++;
    return new Promise((resolve, reject) => {
      inFlight.set(reqId, { resolve, reject });
      dispatchGraphqlRaw(reqId, rawBody, viewerUserId, baseUrl, host);
    });
  }

  return { host, runGraphql };
}

export function parseListenAddr(envAddr = "127.0.0.1:3001") {
  const idx = envAddr.lastIndexOf(":");
  if (idx === -1) return { hostname: "127.0.0.1", port: Number(envAddr) || 3001 };
  return {
    hostname: envAddr.slice(0, idx) || "127.0.0.1",
    port: Number(envAddr.slice(idx + 1)) || 3001,
  };
}
