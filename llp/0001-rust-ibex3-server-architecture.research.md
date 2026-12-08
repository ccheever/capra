# LLP 0001: Structuring the Rust and `expo/ibex3` Server Relationship

**Type:** Research
**Status:** Draft
**Systems:** Core, Runtime, Kernels, VmPool
**Author:** Charlie Cheever
**Date:** 2026-12-07
**Related:** LLP 0000

## 1. Research Question

When building a backend API and GraphQL webserver with Rust, [`expo/ibex3`](https://github.com/expo/ibex3), and Ibex TS (`*.ibx.ts`), **how should runtime ownership and application logic be structured?**

Specifically:
1. Should **Rust be the main server binary embedding `ibex3`**, or should **`ibex3` / `.ibx.ts` be the main server calling into Rust**?
2. Given what `ibex-vm`, `ibex-aot`, `ibex-standalone`, and `crates/ibex-ts` v0.11 actually implement on `expo/ibex3` `main` (`3f1b406`), what belongs in Rust, what belongs in `.ibx.ts`, and what belongs in regular `.ts` on `ibex-vm`?

## 2. Target Workload & Constraints

This investigation is anchored to a concrete target workload rather than a generic web benchmark `[confirmed: Charlie Cheever, 2026-12-07]`:

- **Scale & traffic profile:** Replacing an Expo-scale GraphQL server, REST API server, and general backend serving a few million users and customers at moderate QPS (hundreds to low thousands of requests/sec, overwhelmingly **I/O-bound** on Postgres, Redis, S3/GCS, and downstream HTTP APIs rather than CPU-bound numeric compute).
- **Authoring & team profile:** First-party trusted backend code written and evolved rapidly by both product engineers and autonomous coding agents, sharing domain models and TypeScript conventions with Exact3 / Expo clients.
- **Hard constraints from `expo/ibex3` (`3f1b406`):**
  - `ibex-vm` is a single-threaded (`!Send`), turn-based, stop-the-world moving-GC ES2024 VM with **no JIT**, **no built-in event loop**, **no HTTP/TLS stack**, and **no ambient `std::fs`** `[observed: ibex3/rules/NOT-DOING.md, ibex3/llp/0006.002]`.
  - `ibex-standalone` (`ibex3/llp/0019`) targets single-file trusted CLIs only; its unanimous 5-seat panel explicitly **cut** Tier 2 server networking (`node:http`, `https`, `net`, `tls`, `dns`, `AsyncLocalStorage`) from the roadmap `[observed: ibex3/llp/0019 §4]`.
  - `crates/ibex-ts` v0.11 (`*.ibx.ts`, `ibex3/llp/0020`–`0020.009`) is a **zero-GC, zero-heap-allocation, zero-`async`/`await`, zero-I/O** statically verified synchronous C11 kernel subset with direct safe Rust FFI (`--emit-rs`), `ibex-seam` leaf registration (`--emit-seam-rs`), and bit-exact plain JS / `.ibc` output `[observed: ibex3/crates/ibex-ts/src/lib.rs, ibex3/llp/0020.009 §1]`.

## 3. Architectures Evaluated

| Option | Runtime Host (`main()`) | App / Resolver Layer | Verdict |
|---|---|---|---|
| **A. `ibex3` as main server calling Rust** | `ibex-cli` / `ibex-standalone` + custom FFI plugin loader | JS/TS owning HTTP + calling Rust drivers | **Rejected** — fights every `ibex3` non-goal |
| **B. `.ibx.ts` as main server language** | Compiled `.ibx.ts` native binary | Entire backend written in `.ibx.ts` | **Rejected** — impossible without breaking `.ibx.ts` invariants |
| **C. Pure Rust + `.ibx.ts` kernels only** | Rust (`tokio` + `axum`) | Rust resolvers calling `.ibx.ts` via `--emit-rs` | **Viable fallback** — simplest runtime, loses TS resolver velocity |
| **D. Rust kernel + `.ibx.ts` C11 kernels + `ibex-vm` async `.ts` pool** | Rust (`tokio` + `axum`) | `.ibx.ts` for pure/hot/shared kernels; `ibex-vm` `.ts` for async routes/resolvers | **Selected** — best fit for Expo-scale backend + TS velocity |

### Why Option A (`ibex3` as main) was rejected

Putting `ibex3` on the outside would require building a Node/Bun-class server runtime inside `ibex3` (multithreaded event loop, HTTP/1.1+2+3, TLS, connection pool bindings, dynamic native plugin ABI). That directly contradicts `ibex3/rules/NOT-DOING.md` and `ibex3/llp/0019`, still puts Rust underneath doing all the OS work, and exposes the server to `ibex3`'s weakest workload (long-running dynamic JS server loops with no JIT).

### Why Option B (`.ibx.ts` as main) was rejected

`crates/ibex-ts` v0.11 achieves near-Rust `-O3` throughput and small trusted computing base *precisely because* it permanently excludes heap allocation, GC, `async`/`await`, `Promise`, dynamic objects/maps/strings, exceptions, and I/O (`ibex3/llp/0020.009 §1`). An async GraphQL/REST server doing concurrent Postgres/Redis/HTTP fan-out cannot be written purely in `.ibx.ts` without destroying the exact invariants that make `.ibx.ts` fast and verifiable.

### Why Option D beat Option C (for now), while keeping Option C clean

Option C (Rust + `.ibx.ts` only, no `ibex-vm`) is operationally the simplest and incurs zero GC or VM-bridge complexity. However, for a backend replacing an Expo-scale GraphQL/API server where product engineers and agents routinely write async resolvers and endpoint orchestration in TypeScript, Option D preserves TS authoring ergonomics, `.ibc` hot-reload potential, capability-scoped per-request contexts, and deterministic replay — while keeping `src/vm_pool.rs` cleanly isolated so any hot route can drop straight to Option C (Rust + `.ibx.ts`, like `POST /v1/rollout/evaluate`) at any time.

## 4. Findings

### Finding 1: Runtime ownership and authoring ergonomics are orthogonal

Asking whether "Rust should be the main server" or "`ibex3` should be the main thing" conflates two distinct axes:

1. **Process & I/O ownership (who owns `main()`, sockets, TLS, connection pools, and threads):** Must be **Rust** (`tokio` + `axum`/`hyper`).
2. **Product authoring surface (where day-to-day API and domain logic is written):** Can still be **TypeScript-first** (`.ibx.ts` for verified kernels, `.ts` on `ibex-vm` for async handlers), analogous to Cloudflare `workerd` (C++ server binary driving JS/TS `fetch` handlers).

Separating these axes resolves the tension cleanly: Rust handles concurrency, backpressure, drivers, and reliability; TypeScript handles fast-iterating product logic and client-shared rules.

### Finding 2: The 65×–91× `.ibx.ts` vs. `.ibc` gap defines a crisp placement rule

Measured evidence on Apple Silicon (`raster.ibx.ts`, 5-mode pixel→CellFrame rasterizer, Mac Studio arm64, 160×50 HD sextants, 10/10 bit-exact) establishes the real performance envelope across `ibex3`'s execution modes `[observed: benchmark report on raster.ibx.ts, 2026-12-07]`:

| Engine / Mode | 160×50 HD Sextants | Relative to Rust `-O3` | Relative to `.ibc` |
|---|---:|---:|---:|
| Hand-written Rust `-O3` | `196.5 µs` | `1.00×` | `74.3×` faster |
| **`.ibx.ts` → C11 (`clang -O3`)** | **`226.2 µs`** | **`1.15×`** | **`64.6×` faster** |
| Bun (JSC JIT) | `489.8 µs` | `2.49×` | `29.8×` faster |
| Node (V8 JIT) | `504.5 µs` | `2.57×` | `28.9×` faster |
| `ibex3` VM (`.ibc` bytecode) | `14,600 µs` | `74.3×` | `1.0×` |

Across all 5 modes and both tested resolutions, `.ibx.ts` → C11 ran **1.13×–1.55× of hand-written Rust `-O3`**, **2.2×–11.6× faster than Bun and Node JITs**, and **61.8×–91.5× faster than `ibex3` `.ibc` bytecode**, with 100% bit-exact output across C11, Rust, Bun, Node, and `.ibc`.

**Placement rule derived from this finding:**
- **Put in `.ibx.ts` (Tier 2):** Pure, deterministic, buffer- or `TypedSlab`-shaped transforms, policy/authz/rollout evaluators, billing/quota calculators, GraphQL complexity/validation passes, and stateless response formatters (`writeBytes`/`writeI32Dec`/`writeF64Dec`). Call them directly from Rust via `--emit-rs` (zero VM, zero GC) and/or expose them to `ibex-vm` via `CapTable` or `--emit-seam-rs`, while shipping the identical `.mjs`/`.ibc` to clients.
- **Put in `ibex-vm` `.ts` (Tier 3):** Async orchestration, `Promise.all` resolver fan-out, dynamic JSON shaping, and Web-standard `fetch` integrations where latency is dominated by database/network I/O rather than inner-loop arithmetic.

### Finding 3: `ibex-vm`'s shipped primitives match host-driven embedding directly

Every primitive required for a safe, fast server worker pool already exists on `expo/ibex3` `3f1b406` and worked cleanly in capra's prototype `[observed: src/vm_pool.rs, tests/integration.rs]`:

- **`RealmTemplate` (`Send + Sync`) + `Vm` (`!Send`) on pinned worker threads:** Build one locked-down template (`ibex_web_core::install` → `lockdown_intrinsics` → `run_module(api.ibc)` → `capture_realm_template_with_root(exports)`) once at startup; reset worker shells in-place in **`12 µs` warm** (`65 µs` cold first reset) with zero `mmap` churn `[observed: release HTTP smoke test]`.
- **`HostPromise` + `perform_promise_then` + `drain_microtasks_stepped_with_fuel`:** Real concurrent `Promise.all` fan-out in `handlers/api.ts` spawning parallel Tokio tasks (`dbGetProject`, `dbListUpdates`) and settling back onto the VM thread with batched completion draining and deadline enforcement.
- **Per-request OCap containment (`CapTable`):** Capabilities are minted onto an explicit `ctx` object (zero ambient globals) and unconditionally revoked via `vm.revoke_cap(slot)` on request exit, paired with hard `max_heap_bytes`, fuel budgets (`12` fuel units for `handleProjectSummary`), and wall-clock deadlines.
- **GC safety verified:** All `5/5` integration tests (including a 48-request concurrent burst across 4 worker threads) pass under `IBEX_GC_STRESS=1` (`0.07s`) `[observed: IBEX_GC_STRESS=1 cargo test]`.

### Finding 4: Build-time compiler separation keeps the single server binary tiny

Pinning `ibex-ts` and `ibex-compile` (Oxc) strictly in `[build-dependencies]` and linking only `ibex-vm`, `ibex-value`, `ibex-seam`, and `ibex-web-core` in `[dependencies]` produces a **`3.7 MiB`** stripped release server binary (`target/release/capra`, macOS arm64, fat LTO) containing Axum, Hyper, Tokio, `serde_json`, the full ES2024 VM, Web Core, the certified C11 rollout kernel, and the compiled `.ibc` handler `[observed: cargo build --release]`.

### Finding 5: Warm multiplexed `VmPool` removes the slow-I/O concurrency ceiling

Capra's initial prototype leased one `Vm` per in-flight HTTP request and ran `reset_from_template` (`273 µs`) on every GraphQL request — which capped slow-I/O concurrency to `worker_count` and re-parsed every GraphQL query from scratch.

Evolving `src/vm_pool.rs` and `handlers/api.ts` to **warm multiplexed `Vm` workers** eliminated all four structural bottlenecks `[observed: src/vm_pool.rs, handlers/api.ts, tests/integration.rs]`:

1. **Unified `WorkerMsg::{NewJob, HostDone}` event loop per worker:** Each OS worker thread multiplexes dozens of concurrent slow-I/O requests simultaneously (verified by `graphql_multiplexes_slow_io_on_single_vm_worker`: 16 concurrent 25 ms I/O GraphQL requests on 1 worker complete in `< 250 ms` vs. `≥ 400 ms` serialized).
2. **Zero-reset warm path + sub-ms fault recovery:** `RealmTemplate` (`270 KiB`) initializes each worker once (`0 µs` hot-path reset) and is retained for instant fault/OOM recovery. Static worker `host` capabilities keep `CapTable` O(1) while every request creates a fresh `ViewerContext` and per-request `EntityCompanionProvider` / `DataLoader`s.
3. **Bounded parsed+validated GraphQL document cache** (`MAX_PARSED_DOCS = 256`, FIFO eviction, zero `Map` mutation on hot hits) and **zero-`serde_json` raw JSON passthrough** directly into `ibex3`'s SIMD Rust-native `JSON.parse`/`JSON.stringify`.
4. **Proactive `BoundCallback` compaction in `expo/ibex3` (`2eec846c`):** Sustained benchmarking uncovered a real `ibex-vm` GC bug where short-lived `Promise` resolvers accumulated in `bound_callbacks` between major GCs (causing O(N²) minor-GC scans and false OOMs). Fixing proactive callback compaction + post-major-GC `aux_bytes` release in `expo/ibex3` dropped 8-worker RSS `6.7×` (`1,075 MiB → 159.8 MiB`) and eliminated all errors across every benchmark workload.

### Finding 6: The `node:*` ecosystem gap is structural and shapes the host API boundary

`ibex3` intentionally does not implement `node:http`, `node:net`, `node:tls`, `node:fs`, or N-API addons (`ibex3/rules/NOT-DOING.md`). Standard Node backend packages (`pg`, `ioredis`, `prisma`, `apollo-server`, `aws-sdk`, `bullmq`) will not run inside `ibex-vm`.

Rather than fighting this with a partial Node shim, capra treats it as an architectural advantage:
- **Rust owns stateful infrastructure clients** (Postgres `sqlx`, Redis, S3/GCS, queues, OTel, JWT/auth, GraphQL parser/executor/DataLoader) and exposes narrow, typed, capability-gated host APIs on `ctx`.
- **TypeScript code uses Web standards** (`URL`, `Request`/`Response`, `Headers`, `TextEncoder`/`TextDecoder`, `ReadableStream`, `SubtleCrypto`, host-mediated `fetch`) via `ibex-web-core` (`ibex3/llp/0010`), which modern fetch-based SDKs and pure-TS libraries already target.

### Finding 7: Measured apples-to-apples server benchmarks (Capra vs. Bun, Node, and Pure Rust)

All seven server configurations were benchmarked head-to-head via `bench/run.mjs` (Apple M5 10-core macOS arm64, Bun `1.4.2`, Node `v24.21.0`, Rust `1.99.1`, native Tokio HTTP/1.1 keep-alive `loadgen`) serving the identical SQLite schema, seed data, `POST /v1/rollout/evaluate`, and `POST /graphql` (`projectsBySlugs` + nested `updates` + `manifestUrl` + `rolloutDecision` + privacy checks + `DataLoader` batching), with verified bit-exact JSON parity and **0 errors** across all 28 cells `[observed: bench/run.mjs, bench/tmp/results.json, 2026-12-07]`:

| Server | Size (MiB) | Cold Start | Rollout RPS (`c=64`) | GQL Warm RPS (`c=32`) | GQL Cold RPS (`c=32`) | GQL 10ms DB RPS (`c=64`) | Peak RSS (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Capra (interp, 1w)** | **6.1** (bin) | **39.8 ms** | **185,854** (`0.67 ms p99`) | 1,711 (`20.5 ms p99`) | 1,481 (`34.0 ms p99`) | 1,131 (`72.3 ms p99`) | **56.0** |
| **Capra (AOT, 1w)** | 12.0 (bin) | 40.0 ms | 184,112 (`0.69 ms p99`) | 1,429 (`28.0 ms p99`) | 1,307 (`32.8 ms p99`) | 1,041 (`88.0 ms p99`) | 58.4 |
| **Capra (interp, 8w)** | **6.1** (bin) | **34.6 ms** | **184,901** (`0.68 ms p99`) | **7,763** (`11.9 ms p99`) | **6,301** (`16.5 ms p99`) | **1,790** (`44.2 ms p99`) | **159.8** (`98.0` on 10ms) |
| **Capra (AOT, 8w)** | 12.0 (bin) | 39.7 ms | 184,507 (`0.68 ms p99`) | 6,467 (`20.0 ms p99`) | 5,640 (`14.6 ms p99`) | 1,762 (`55.7 ms p99`) | 149.1 |
| **Bun 1.4 (1 proc)** | 59.0 (rt) | 52.1 ms | 169,294 (`0.97 ms p99`) | 14,383 (`4.45 ms p99`) | 11,893 (`5.33 ms p99`) | 1,917 (`42.1 ms p99`) | 106.4 |
| **Node 24 (1 proc)** | 116.5 (rt) | 88.3 ms | 114,970 (`1.10 ms p99`) | 10,661 (`7.13 ms p99`) | 9,491 (`8.19 ms p99`) | 1,847 (`39.5 ms p99`) | 248.2 |
| **Pure Rust (`async-graphql`)** | 3.9 (bin) | 12.7 ms | 185,175 (`0.66 ms p99`) | 58,871 (`1.27 ms p99`) | 21,707 (`3.83 ms p99`) | 1,270* (`150 ms p99`) | 16.0 |

*\*Note: On `10 ms` DB delay with entity cache disabled, `bench/rust-pure` performed 4 sequential DataLoader batch stages (separate `SlugLoader` vs `ProjectIdLoader` without shared cold-cache priming) vs `@expo/entity`'s 3 batched round-trips.*

**Key empirical takeaways:**
1. **Tier 2 `.ibx.ts` C11 matches Pure Rust:** `185,854 RPS` (`0.33 ms p50`, `0.67 ms p99`, `19.5 MiB RSS`) — identical to Pure Rust (`185,175 RPS`), ahead of Bun (`169k`), and `1.62×` faster than Node 24 (`115k`).
2. **On realistic I/O-bound GraphQL (`10 ms` DB delay), Capra (`8w`) matches Node & Bun:** `1,790 RPS` (`93%` of Bun's `1,917`, `97%` of Node's `1,847`) with **`98 MiB` RSS** (vs `248 MiB` Node), **`34.6 ms` cold start** (vs `88.3 ms` Node), and a **`6.1 MiB` single binary**.
3. **On CPU-bound zero-I/O GraphQL, the JIT & native gaps are clear:** Per single JS thread, V8 (`10.7k`) and JSC (`14.4k`) run `6.2×–8.4×` faster than interpreted `ibex-vm` (`1.7k`), and Pure Rust `async-graphql` reaches `58.9k RPS` (`0.51 ms p50`, `16 MiB RSS`). Built-in multi-core scaling (`8w`) brings Capra to `7,763 RPS` (`73%` of Node) with zero external process manager.
4. **Default `.ibc` beats selective `ibex-aot` (`--features aot`) on polymorphic `graphql-js` + `@expo/entity`:** Compiling 424 shallow async/OO functions doubled binary size (`6.1 → 12.0 MiB`) and lowered GraphQL throughput by `10–17%` due to L1 I-cache pressure across slow-path transitions. Keep `ibex-aot` off by default for OO GraphQL handlers and reserve native C11 codegen for `.ibx.ts` kernels and tight numeric/parser loops.

## 5. Confidence & Reversibility

| Conclusion | Confidence | What Would Change It |
|---|---|---|
| Rust owns `main()`, sockets, TLS, DB/Redis pools, and async reactor | **High (95%)** | Would only reverse if `expo/ibex3` abandoned its embeddable-VM scope and built a full JIT + multithreaded server runtime. |
| `.ibx.ts` stays a pure/synchronous C11 kernel tier (unless stackless `poll()` async + request arena is later added) | **High (90%)** | Structural invariant of `crates/ibex-ts` v0.11 (`ibex3/llp/0020.009`); stackless C11 `Future`s would expand Tier 2 to first-party async routes without altering Tier 3 for npm libraries. |
| Build-time compiler separation (`0 B` Oxc in prod) | **High (95%)** | Only dev-mode hot-reload needs a separate opt-in watcher binary/feature; prod stays compiler-free. |
| Warm multiplexed `VmPool` (`.ibc`, default) for I/O-bound `graphql-js` + `@expo/entity` | **High (90%)** | Verified within 3–7% of Bun/Node on 10 ms DB-bound GraphQL with 0 errors and 98 MiB RSS; only CPU-bound warm GraphQL (>10k RPS/node) would motivate moving GraphQL execution to Rust `async-graphql`. |
| Default `.ibc` over `--features aot` for OO GraphQL frameworks | **High (90%)** | Measured 10–17% faster and half the binary size (`6.1` vs `12.0 MiB`); would reverse only if `ibex-aot` adds async-function & inline-cache lowering for polymorphic JS classes. |

## 6. Recommended Next RFCs

When ready to move beyond the initial vertical slice, the highest-leverage next specs (each requiring an implementer and date per `rules/RULES.md`) are:

1. **Multiplexed vs. per-request `VmPool` scaling & load test** (measuring throughput, p99 latency, and RSS under realistic 25 ms async DB fan-out at 500–2,000 concurrent requests).
2. **GraphQL server & DataLoader boundary** (Rust query parsing, validation, and batched DataLoader scheduling paired with `.ibx.ts` complexity/authz kernels and `ibex-vm` async resolvers).
3. **Postgres (`sqlx`) → `IBSL v1` `TypedSlab` zero-JSON seam** (feeding SQL result sets directly into `.ibx.ts` / `ibex-vm` without JSON marshaling).
4. **Dev-mode `.ibc` hot-reload & deterministic `DeliveryJournal` replay** (sub-second TS edit loop without Rust rebuilds, plus bit-exact offline replay of recorded production requests).
