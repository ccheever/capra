#!/usr/bin/env node
// Reproducible apples-to-apples benchmark harness for Capra vs Bun 1.4 vs Node 24 vs Pure Rust.
//
// Measures:
//   - Binary / runtime size (MiB)
//   - Cold start to first valid 200 OK GraphQL response (median of 5 spawns, ms)
//   - Peak RSS under load (MiB)
//   - Throughput (RPS) and tail latency (p50 / p99 ms) across 4 identical workloads:
//       1. POST /v1/rollout/evaluate (64 conc, 3s) — pure compute / `.ibx.ts` C11 tier
//       2. POST /graphql warm entity cache (32 conc, 3s) — graphql-js + @expo/entity hot path
//       3. POST /graphql cold entity cache (32 conc, 3s) — batched SQLite on every request
//       4. POST /graphql 10 ms async DB delay + cold cache (64 conc, 4s) — async multiplexing

import { spawn, spawnSync } from "node:child_process";
import { mkdirSync, statSync, writeFileSync } from "node:fs";
import net from "node:net";
import { resolve } from "node:path";

const ROOT = resolve(import.meta.dirname, "..");
const CAPRA_INTERP = resolve(ROOT, "target/bench-bins/capra-interp");
const CAPRA_AOT = resolve(ROOT, "target/bench-bins/capra-aot");
const RUST_PURE = resolve(ROOT, "bench/rust-pure/target/release/capra-rust-pure-bench");
const LOADGEN = resolve(ROOT, "bench/rust-pure/target/release/loadgen");
const BUN_BIN = process.env.BUN_BIN || spawnSync("which", ["bun"], { encoding: "utf8" }).stdout.trim();
const NODE_BIN = process.execPath;

const ROLLOUT_BODY = JSON.stringify({
  deviceId: "device-bench-42",
  runtimeVersion: "53.0.0",
  targetRuntime: "53.0.0",
  rolloutPct: 50,
});

const GRAPHQL_QUERY = `query BenchProjects($slugs: [String!]!, $deviceId: String!, $rv: String!) {
  viewer { id isAuthenticated }
  projectsBySlugs(slugs: $slugs) {
    id
    slug
    name
    plan
    isPublic
    updates {
      id
      channel
      runtimeVersion
      rolloutPct
      manifestUrl
      rolloutDecision(deviceId: $deviceId, runtimeVersion: $rv) {
        decision
        bucket
      }
    }
  }
}`;

const GRAPHQL_BODY = JSON.stringify({
  query: GRAPHQL_QUERY,
  variables: {
    slugs: ["expo-go", "exact3-shop"],
    deviceId: "device-bench-42",
    rv: "53.0.0",
  },
});

const SERVERS = [
  {
    id: "capra-interp-1w",
    label: "Capra (interp, 1w)",
    cmd: CAPRA_INTERP,
    args: [],
    env: { CAPRA_WORKERS: "1" },
    sizePath: CAPRA_INTERP,
    sizeNote: "single binary",
  },
  {
    id: "capra-aot-1w",
    label: "Capra (AOT, 1w)",
    cmd: CAPRA_AOT,
    args: [],
    env: { CAPRA_WORKERS: "1" },
    sizePath: CAPRA_AOT,
    sizeNote: "single binary",
  },
  {
    id: "capra-interp-8w",
    label: "Capra (interp, 8w)",
    cmd: CAPRA_INTERP,
    args: [],
    env: { CAPRA_WORKERS: "8" },
    sizePath: CAPRA_INTERP,
    sizeNote: "single binary",
  },
  {
    id: "capra-aot-8w",
    label: "Capra (AOT, 8w)",
    cmd: CAPRA_AOT,
    args: [],
    env: { CAPRA_WORKERS: "8" },
    sizePath: CAPRA_AOT,
    sizeNote: "single binary",
  },
  {
    id: "bun",
    label: "Bun 1.4 (1 proc)",
    cmd: BUN_BIN,
    args: [resolve(ROOT, "bench/server-bun.ts")],
    env: {},
    sizePath: BUN_BIN,
    sizeNote: "runtime bin",
  },
  {
    id: "node",
    label: "Node 24 (1 proc)",
    cmd: NODE_BIN,
    args: [resolve(ROOT, "bench/server-node.mjs")],
    env: {},
    sizePath: NODE_BIN,
    sizeNote: "runtime bin",
  },
  {
    id: "rust-pure",
    label: "Pure Rust (axum+agql)",
    cmd: RUST_PURE,
    args: [],
    env: {},
    sizePath: RUST_PURE,
    sizeNote: "single binary",
  },
];

function findFreePort() {
  return new Promise((resolvePort, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      srv.close(() => resolvePort(port));
    });
  });
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function readRssKib(pid) {
  const res = spawnSync("ps", ["-o", "rss=", "-p", String(pid)], { encoding: "utf8" });
  const n = parseInt((res.stdout || "").trim(), 10);
  return Number.isFinite(n) ? n : 0;
}

async function stopProc(child) {
  if (!child || child.exitCode !== null) return;
  try {
    child.kill("SIGTERM");
  } catch {}
  const deadline = Date.now() + 2000;
  while (child.exitCode === null && Date.now() < deadline) {
    await sleep(25);
  }
  if (child.exitCode === null) {
    try {
      child.kill("SIGKILL");
    } catch {}
  }
}

async function waitForReadyAndParity(port, proc) {
  const urlBase = `http://127.0.0.1:${port}`;
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    if (proc.exitCode !== null) {
      throw new Error(`server exited early with code ${proc.exitCode}`);
    }
    try {
      const r = await fetch(`${urlBase}/graphql`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: GRAPHQL_BODY,
      });
      if (r.status === 200) {
        return await r.json();
      }
    } catch {}
    await sleep(3);
  }
  throw new Error("timed out waiting for server");
}

async function measureColdStart(srv, runs = 5) {
  const samples = [];
  for (let i = 0; i < runs; i++) {
    const port = await findFreePort();
    const t0 = performance.now();
    const child = spawn(srv.cmd, srv.args, {
      env: { ...process.env, ...srv.env, CAPRA_ADDR: `127.0.0.1:${port}` },
      stdio: ["ignore", "pipe", "pipe"],
    });
    try {
      const json = await waitForReadyAndParity(port, child);
      const dt = performance.now() - t0;
      if (!json?.data?.projectsBySlugs || json.data.projectsBySlugs.length !== 2) {
        throw new Error(`unexpected cold-start payload from ${srv.id}: ${JSON.stringify(json)}`);
      }
      samples.push(dt);
    } finally {
      await stopProc(child);
    }
  }
  samples.sort((a, b) => a - b);
  return samples[Math.floor(samples.length / 2)];
}

async function runLoadScenario(srv, scenario) {
  const port = await findFreePort();
  const child = spawn(srv.cmd, srv.args, {
    env: {
      ...process.env,
      ...srv.env,
      ...(scenario.env || {}),
      CAPRA_ADDR: `127.0.0.1:${port}`,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stderr = "";
  child.stderr.on("data", (d) => {
    stderr += d.toString();
  });

  try {
    const gqlJson = await waitForReadyAndParity(port, child);
    const rolloutResp = await fetch(`http://127.0.0.1:${port}/v1/rollout/evaluate`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: ROLLOUT_BODY,
    });
    const rolloutJson = await rolloutResp.json();

    let peakRssKib = readRssKib(child.pid);
    const rssTimer = setInterval(() => {
      const rss = readRssKib(child.pid);
      if (rss > peakRssKib) peakRssKib = rss;
    }, 100);

    const loadArgs = [
      "--addr",
      `127.0.0.1:${port}`,
      "--path",
      scenario.path,
      "--body",
      scenario.body,
      "--concurrency",
      String(scenario.concurrency),
      "--warmup-ms",
      String(scenario.warmupMs),
      "--duration-ms",
      String(scenario.durationMs),
    ];

    const lg = spawn(LOADGEN, loadArgs, { stdio: ["ignore", "pipe", "pipe"] });
    let lgOut = "";
    let lgErr = "";
    lg.stdout.on("data", (d) => (lgOut += d.toString()));
    lg.stderr.on("data", (d) => (lgErr += d.toString()));
    const code = await new Promise((res) => lg.on("close", res));
    clearInterval(rssTimer);
    const endRss = readRssKib(child.pid);
    if (endRss > peakRssKib) peakRssKib = endRss;

    if (code !== 0) {
      throw new Error(`loadgen failed (${code}) for ${srv.id}/${scenario.id}: ${lgErr}\nserver stderr: ${stderr}`);
    }
    const stats = JSON.parse(lgOut.trim());
    return {
      stats,
      peakRssMib: peakRssKib / 1024,
      gqlJson,
      rolloutJson,
    };
  } finally {
    await stopProc(child);
  }
}

const SCENARIOS = [
  {
    id: "rollout",
    label: "POST /v1/rollout/evaluate (c=64)",
    path: "/v1/rollout/evaluate",
    body: ROLLOUT_BODY,
    concurrency: 64,
    warmupMs: 600,
    durationMs: 3000,
    env: {},
  },
  {
    id: "gql_warm",
    label: "POST /graphql warm cache (c=32)",
    path: "/graphql",
    body: GRAPHQL_BODY,
    concurrency: 32,
    warmupMs: 800,
    durationMs: 3000,
    env: {},
  },
  {
    id: "gql_cold",
    label: "POST /graphql cold SQLite (c=32)",
    path: "/graphql",
    body: GRAPHQL_BODY,
    concurrency: 32,
    warmupMs: 800,
    durationMs: 3000,
    env: { CAPRA_DISABLE_CACHE: "1" },
  },
  {
    id: "gql_delay10",
    label: "POST /graphql 10ms DB delay (c=64)",
    path: "/graphql",
    body: GRAPHQL_BODY,
    concurrency: 64,
    warmupMs: 800,
    durationMs: 4000,
    env: { CAPRA_DISABLE_CACHE: "1", CAPRA_DB_DELAY_MS: "10" },
  },
];

function canonical(obj) {
  return JSON.stringify(obj, Object.keys(obj || {}).sort());
}

function deepCanonical(v) {
  if (Array.isArray(v)) return v.map(deepCanonical);
  if (v && typeof v === "object") {
    const out = {};
    for (const k of Object.keys(v).sort()) {
      out[k] = deepCanonical(v[k]);
    }
    return out;
  }
  return v;
}

async function main() {
  const only = process.env.BENCH_ONLY
    ? new Set(process.env.BENCH_ONLY.split(",").map((s) => s.trim()))
    : null;
  const targets = only ? SERVERS.filter((s) => only.has(s.id)) : SERVERS;

  const results = [];
  let baselineGql = null;
  let baselineRollout = null;

  for (const srv of targets) {
    const sizeMib = statSync(srv.sizePath).size / (1024 * 1024);
    process.stderr.write(`\n=== ${srv.label} (${sizeMib.toFixed(1)} MiB ${srv.sizeNote}) ===\n`);

    const coldStartMs = await measureColdStart(srv, 5);
    process.stderr.write(`  cold start (median of 5): ${coldStartMs.toFixed(1)} ms\n`);

    const entry = {
      id: srv.id,
      label: srv.label,
      sizeMib,
      sizeNote: srv.sizeNote,
      coldStartMs,
      peakRssMib: 0,
      scenarios: {},
    };

    for (const sc of SCENARIOS) {
      const r = await runLoadScenario(srv, sc);
      if (r.peakRssMib > entry.peakRssMib) entry.peakRssMib = r.peakRssMib;

      const normGql = JSON.stringify(deepCanonical(r.gqlJson));
      const normRollout = JSON.stringify(deepCanonical(r.rolloutJson));
      if (baselineGql === null) {
        baselineGql = normGql;
        baselineRollout = normRollout;
      } else {
        if (normGql !== baselineGql) {
          throw new Error(`GraphQL parity mismatch for ${srv.id}!\nExpected: ${baselineGql}\nGot:      ${normGql}`);
        }
        if (normRollout !== baselineRollout) {
          throw new Error(`Rollout parity mismatch for ${srv.id}!\nExpected: ${baselineRollout}\nGot:      ${normRollout}`);
        }
      }

      entry.scenarios[sc.id] = { ...r.stats, peakRssMib: r.peakRssMib };
      process.stderr.write(
        `  ${sc.id.padEnd(12)} ${Math.round(r.stats.rps).toLocaleString().padStart(8)} RPS | p50 ${(r.stats.p50_us / 1000).toFixed(2).padStart(6)} ms | p99 ${(r.stats.p99_us / 1000).toFixed(2).padStart(6)} ms | errs ${r.stats.errors} | RSS ${r.peakRssMib.toFixed(1)} MiB\n`,
      );
    }

    results.push(entry);
  }

  mkdirSync(resolve(ROOT, "bench/tmp"), { recursive: true });
  writeFileSync(resolve(ROOT, "bench/tmp/results.json"), JSON.stringify(results, null, 2));

  console.log("\n## Footprint & Startup\n");
  console.log("| Server | Size (MiB) | Cold Start (ms) | Peak RSS (MiB) |");
  console.log("|---|---:|---:|---:|");
  for (const r of results) {
    console.log(
      `| ${r.label} | ${r.sizeMib.toFixed(1)} (${r.sizeNote}) | ${r.coldStartMs.toFixed(1)} | ${r.peakRssMib.toFixed(1)} |`,
    );
  }

  for (const sc of SCENARIOS) {
    console.log(`\n## ${sc.label}\n`);
    console.log("| Server | RPS | p50 (ms) | p99 (ms) | Errors | Peak RSS (MiB) |");
    console.log("|---|---:|---:|---:|---:|---:|");
    for (const r of results) {
      const s = r.scenarios[sc.id];
      console.log(
        `| ${r.label} | ${Math.round(s.rps).toLocaleString()} | ${(s.p50_us / 1000).toFixed(2)} | ${(s.p99_us / 1000).toFixed(2)} | ${s.errors} | ${s.peakRssMib.toFixed(1)} |`,
      );
    }
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
