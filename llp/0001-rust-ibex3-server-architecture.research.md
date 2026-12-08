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

### Finding 5: Concurrency under slow I/O is the primary `VmPool` scaling constraint

In the current prototype (`src/vm_pool.rs`), each worker thread leases its `Vm` for the full wall-clock duration of one HTTP request (including `done_rx.recv_timeout(...)` while waiting for Tokio DB/network tasks).

- **Why this works well initially:** Cleanest possible per-request isolation (`12 µs` `RealmTemplate` reset, zero cross-request heap sharing), trivial reasoning, and zero risk of one request starving another's heap cap.
- **Where it hits a ceiling:** If `worker_count = 4` and Postgres queries average `30 ms`, throughput caps around `~133 req/s` per instance unless `worker_count` scales with concurrent slow-I/O requests (at ~3–4 MiB RSS per parked `Vm`, 64–128 workers ≈ 250–500 MiB — viable for moderate traffic, wasteful at thousands of concurrent slow connections).
- **Clear upgrade path:** Move `src/vm_pool.rs` to **multiplexed async isolates** (1–2 `Vm`s per CPU core, each driving many concurrent in-flight request `Promise`s through one Tokio-bridged event loop while sharing a locked-down app realm) — OR split *short isolated turns* (pooled `RealmTemplate` workers) from *long-I/O multiplexed isolates*. Neither `kernels/*.ibx.ts` nor `handlers/*.ts` signatures need to change when `VmPool` evolves.

### Finding 6: The `node:*` ecosystem gap is structural and shapes the host API boundary

`ibex3` intentionally does not implement `node:http`, `node:net`, `node:tls`, `node:fs`, or N-API addons (`ibex3/rules/NOT-DOING.md`). Standard Node backend packages (`pg`, `ioredis`, `prisma`, `apollo-server`, `aws-sdk`, `bullmq`) will not run inside `ibex-vm`.

Rather than fighting this with a partial Node shim, capra treats it as an architectural advantage:
- **Rust owns stateful infrastructure clients** (Postgres `sqlx`, Redis, S3/GCS, queues, OTel, JWT/auth, GraphQL parser/executor/DataLoader) and exposes narrow, typed, capability-gated host APIs on `ctx`.
- **TypeScript code uses Web standards** (`URL`, `Request`/`Response`, `Headers`, `TextEncoder`/`TextDecoder`, `ReadableStream`, `SubtleCrypto`, host-mediated `fetch`) via `ibex-web-core` (`ibex3/llp/0010`), which modern fetch-based SDKs and pure-TS libraries already target.

## 5. Confidence & Reversibility

| Conclusion | Confidence | What Would Change It |
|---|---|---|
| Rust owns `main()`, sockets, TLS, DB/Redis pools, and async reactor | **High (95%)** | Would only reverse if `expo/ibex3` abandoned its embeddable-VM scope and built a full JIT + multithreaded server runtime. |
| `.ibx.ts` stays a pure/synchronous C11 kernel tier (never the async server) | **High (95%)** | Structural invariant of `crates/ibex-ts` (`ibex3/llp/0020.009`). |
| Build-time compiler separation (`0 B` Oxc in prod) | **High (95%)** | Only dev-mode hot-reload needs a separate opt-in watcher binary/feature; prod stays compiler-free. |
| Embedding `ibex-vm` for async `.ts` handlers vs. pure Rust + `.ibx.ts` (Option D vs. C) | **Medium-High (80%)** | If an Expo backend team prefers writing resolvers directly in Rust and only wants `.ibx.ts` for client-shared verified kernels, Option C drops `src/vm_pool.rs` cleanly with zero impact on Tiers 1–2. |
| Per-request `Vm` lease vs. multiplexed isolates in `VmPool` | **Medium (70%)** | Benchmark under realistic 20–50 ms simulated Postgres/Redis latency at target QPS before locking the production pool model. |

## 6. Recommended Next RFCs

When ready to move beyond the initial vertical slice, the highest-leverage next specs (each requiring an implementer and date per `rules/RULES.md`) are:

1. **Multiplexed vs. per-request `VmPool` scaling & load test** (measuring throughput, p99 latency, and RSS under realistic 25 ms async DB fan-out at 500–2,000 concurrent requests).
2. **GraphQL server & DataLoader boundary** (Rust query parsing, validation, and batched DataLoader scheduling paired with `.ibx.ts` complexity/authz kernels and `ibex-vm` async resolvers).
3. **Postgres (`sqlx`) → `IBSL v1` `TypedSlab` zero-JSON seam** (feeding SQL result sets directly into `.ibx.ts` / `ibex-vm` without JSON marshaling).
4. **Dev-mode `.ibc` hot-reload & deterministic `DeliveryJournal` replay** (sub-second TS edit loop without Rust rebuilds, plus bit-exact offline replay of recorded production requests).
