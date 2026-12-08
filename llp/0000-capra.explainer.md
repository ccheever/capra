# LLP 0000: capra

**Type:** Explainer
**Status:** Draft
**Systems:** Core
**Role:** Root
**Author:** Charlie Cheever
**Date:** 2026-12-07
**Related:** LLP 0001

## Summary

**capra** (named for *Capra*, the genus of the ibex) is a single-binary Rust (`axum` + `tokio`) backend API and GraphQL server architecture built on [`expo/ibex3`](https://github.com/expo/ibex3). It is designed for Expo-scale backends — serving millions of users and customers at moderate QPS on heavily I/O-bound product APIs with first-party code — where single-binary operational simplicity, predictable latency, strong boundary safety, and fast TypeScript product iteration all matter at once `[confirmed: Charlie Cheever, 2026-12-07]`.

Rather than forcing one execution model across the whole server, capra deliberately splits responsibilities across **three tiers** inside one Rust binary `[observed: Cargo.toml, build.rs, src/lib.rs]`:

```text
HTTP / GraphQL / REST
  │
  ▼
Tier 1 — Rust Server Kernel (Tokio + Axum: src/main.rs, src/lib.rs, src/store.rs)
  │  Owns sockets, TLS, HTTP/2, routing, auth, connection pools (Postgres/Redis/S3),
  │  GraphQL parsing/DataLoader batching, observability, and VM worker lifecycle.
  │
  ├──► Tier 2 — Certified .ibx.ts Native C11 Kernels (kernels/*.ibx.ts -> src/kernels.rs)
  │    Pure, zero-GC, zero-alloc synchronous kernels compiled via `ibex-ts` to strict
  │    ISO C11 (`-O3 -ffp-contract=off`), called directly from Rust via zero-`unsafe`
  │    generated FFI (`emit_rs`) — and bit-identically reusable on clients (`--target js`).
  │
  └──► Tier 3 — Tokio-Bridged ibex-vm Async TypeScript Pool (handlers/*.ts -> src/vm_pool.rs)
       Everyday `async`/`await` business logic, `graphql-js`, and `@expo/entity` compiled
       ahead of time to `.ibc`. Warm OS worker threads initialize from a locked-down
       `RealmTemplate` (retained for sub-millisecond fault/OOM recovery), multiplex many
       concurrent slow-I/O requests per worker over a unified `WorkerMsg` channel via
       `HostPromise` + Tokio tasks, invoke Tier 2 `.ibx.ts` kernels and `ibex-web-core`
       Web APIs, and mint O(1) capability-scoped worker `host` bindings (zero ambient globals).
```

## Why capra Exists

Backend teams running Expo-scale APIs usually pick between two awkward extremes:

- **Node / Bun / TypeScript everywhere:** Fast product iteration and broad TypeScript familiarity, but large runtimes (~88–117 MiB binaries, multi-hundred-MiB to multi-GiB pod RSS), V8/JSC GC tail-latency spikes, ambient process authority (any library can touch env/fs/network), and no built-in deterministic replay or per-request memory/CPU containment.
- **Pure Rust everywhere:** Tiny binaries, rock-solid concurrency, and predictable p99 latency, but slower edit-compile-link cycles for everyday product logic, harder sharing of validation/policy code with TypeScript web/mobile clients, and higher friction for product engineers and coding agents iterating rapidly on resolvers and endpoints.

**capra's bet** is that `expo/ibex3` (specifically `ibex-vm` + `ibex-seam` + `ibex-web-core` + `crates/ibex-ts` v0.11) lets one server keep the best halves of both worlds:

- **Rust owns the hard server infrastructure** (async I/O, connection pools, TLS, HTTP/2, GraphQL transport/batching, observability).
- **`.ibx.ts` owns pure, hot, safety-critical domain logic** (rollout/manifest matching, authz/RBAC math, billing/quotas, query-cost validation, `IBSL v1` slab transforms, stateless buffer serialization) — running at near-Rust `-O3` speed with compile-time Tier-1 proofs (`no-alloc`, `bounds-eliminated`, `no-trap`, nominal `Brand<Ranged<...>>`) and 100% bit-exact client/server parity.
- **Regular `.ts` on `ibex-vm` owns everyday async orchestration** (multi-step resolvers, `Promise.all` data fetching, response shaping, Web-standard `fetch` integrations) with microsecond `RealmTemplate` isolation, hard heap/fuel/deadline limits, explicit `CapTable` scoping, and a clear path to instant `.ibc` dev hot-reload and deterministic production request replay.

The architectural rationale and evaluated alternatives are recorded in [LLP 0001](./0001-rust-ibex3-server-architecture.research.md).

## Goals (Priority Order)

When tradeoffs collide, capra prioritizes:

1. **Predictable, low-overhead request handling.** Keep runtime overhead (excluding external DB/network I/O) under `≤ 1 ms p99` for `ibex-vm` routes and `< 100 µs p99` for direct `.ibx.ts` C11 routes (`rules/RULES.md`).
2. **Operational simplicity (single tiny binary).** Ship one self-contained native binary with zero Node/V8 runtime installation and **0 bytes** of Oxc / `ibex-compile` / `ibex-ts` linked in production.
3. **Clear, enforceable boundaries.** Capability-scoped per-request host powers (`CapTable`, zero ambient globals), bounded memory/fuel/deadlines per request, and compile-time certification on every `.ibx.ts` kernel.
4. **Fast edit-to-verified loop.** Keep incremental Rust/TS rebuilds, unit/integration tests, `IBEX_GC_STRESS=1`, `clippy`, `caps`, and `ref-check` comfortably inside `rules/RULES.md`'s 60-second blocking gate.
5. **Stack unity with Exact3 & Expo clients.** Share Web-standard primitives (`ibex-web-core`), zero-copy `IBSL v1` `TypedSlab` / `SharedBytes` (`ibex-seam`), and bit-exact `.ibx.ts` kernels between server and client.

## Architectural Invariants

1. **Build-time compilers never enter runtime binaries.** `ibex-ts`, `ibex-compile`, and opt-in `ibex-aot` live exclusively in `[build-dependencies]` (or future dev-only crates), pinned to the exact same `expo/ibex3` git revision as runtime `[dependencies]` (`ibex-vm`, `ibex-value`, `ibex-seam`, `ibex-web-core`) `[observed: Cargo.toml]`.
2. **Zero ambient authority inside `ibex-vm`.** Realms lock down intrinsics (`vm.lockdown_intrinsics()`) before capturing the process-wide `RealmTemplate`; host powers (`sqlFetchManyWhere`, `cacheLoadMany`, `evaluateRollout`, etc.) are minted explicitly onto a worker `host` capability object (zero ambient globals, only `setImmediate` bound via prelude capability for `DataLoader`), while every GraphQL request gets a fresh `ViewerContext` and per-request `EntityCompanionProvider` / `DataLoader`s `[observed: src/vm_pool.rs, handlers/api.ts]`.
3. **Strict `.ibx.ts` certification and C11 ↔ `.ibc` parity.** Every `.ibx.ts` kernel must pass `ibex_ts::check_and_certify_path(..., true)` at build time, compile cleanly under `-std=c11 -pedantic-errors -O3 -ffp-contract=off -fno-fast-math`, and pass bit-exact differential parity against `.ibc` execution `[observed: build.rs, tests/integration.rs]`.
4. **Moving-GC rooting discipline.** Rust host code never holds raw `ibex_value::Value` or `HeapPtr32` across allocating VM calls; multi-step VM interactions execute inside `vm.root_scope()` and are verified under `IBEX_GC_STRESS=1` `[observed: src/vm_pool.rs]`.
5. **No `node:*` compatibility layer.** Core drivers live in Rust behind typed capabilities; external APIs use Web standards (`ibex-web-core`), per [rules/NOT-DOING.md](../rules/NOT-DOING.md).

## Current Implementation & Baseline (2026-12-07)

The vertical slice in `src/`, `kernels/`, `handlers/`, and `tests/integration.rs` proves all three tiers end-to-end against a real SQLite database (`rusqlite` bundled), real `graphql-js`, and real `@expo/entity` `[observed: Cargo.toml, src/db.rs, src/vm_pool.rs, handlers/graphql_schema.ts, tests/integration.rs]`:

- **Routes (`src/lib.rs`):**
  - `GET /healthz` — pure Rust Axum fast path.
  - `POST /v1/rollout/evaluate` — direct Rust → `kernels/rollout.ibx.ts` C11 kernel (`RolloutPct = Brand<Ranged<0, 100>>`, `as const` `Decision`, `strHash32`/`strEq`/`umod`, stateless `writeBytes`/`writeI32Dec` JSON buffer write; zero JS VM, zero `serde_json` output).
  - `GET /v1/projects/{slug}/summary` — Tokio → warm multiplexed `VmPool` (`src/vm_pool.rs`) → `handlers/api.ts` (`.ibc`) over SQLite + `.ibx.ts` rollout kernel + `ibex-web-core` `URL`.
  - `POST /graphql` — full `graphql-js` (`16.15.0`) + `@expo/entity` (`0.72.0`) running on warm multiplexed `ibex-vm` workers (`0 µs` reset on the hot path, `RealmTemplate` retained for sub-ms fault recovery, bounded parsed+validated document cache, zero-`serde_json` raw JSON passthrough to `ibex3`'s SIMD Rust-native `JSON.parse`/`JSON.stringify`, `DataLoader` turn-boundary batching via `setImmediate` prelude capability, parameterized `prepare_cached` SQLite `IN (...)`, shared Rust read-through cache, cross-entity `EntityPrivacyPolicy`, `ibex-web-core` `crypto.randomUUID()` & `URL`, and `.ibx.ts` `rolloutDecision`).
- **Measured numbers (Apple M5 10-core macOS arm64, `cargo build --release`, `bench/run.mjs`):**
  - Stripped single-binary size (`target/release/capra`, incl. bundled SQLite 3): **`6.1 MiB`** (vs `59.0 MiB` Bun 1.4, `116.5 MiB` Node 24); cold start to first GraphQL `200 OK`: **`34.6–39.8 ms`** (vs `52.1 ms` Bun, `88.3 ms` Node).
  - Pre-warmed `RealmTemplate` size (holding `graphql-js` + `@expo/entity` + `capraSchema` + `ibex-web-core`): **`270 KiB`**.
  - `POST /v1/rollout/evaluate` (Tier 2 `.ibx.ts` C11, `c=64`): **`185,854 RPS`**, `0.33 ms p50`, `0.67 ms p99`, `19.5 MiB RSS` — matching Pure Rust (`185,175 RPS`) and `1.62×` faster than Node 24 (`114,970 RPS`).
  - `POST /graphql` realistic async DB (`10 ms` simulated Postgres latency, cold cache, `c=64`): **`1,790 RPS`** (`35.5 ms p50`, `44.2 ms p99`, `98.0 MiB RSS`, 0 errors) on 8 workers — **93% of Bun 1.4 (`1,917 RPS`) and 97% of Node 24 (`1,847 RPS`, `248.2 MiB RSS`)**.
  - `POST /graphql` CPU-bound (`0 ms` local SQLite, `c=32`, 0 errors): **`7,763 RPS`** warm / **`6,301 RPS`** cold on 8 workers (`159.8 MiB RSS`) vs `14,383 / 11,893` Bun, `10,661 / 9,491` Node, and `58,871 / 21,707` Pure Rust (`async-graphql`). Full matrix in [LLP 0001](./0001-rust-ibex3-server-architecture.research.md#finding-7-measured-apples-to-apples-server-benchmarks-capra-vs-bun-node-and-pure-rust).
  - Verification: **`11/11`** integration tests passing under default, `--features aot`, and `IBEX_GC_STRESS=1` (including 16-concurrent slow-I/O multiplexing on 1 worker, bit-exact C11 ↔ `.ibc` parity, `@expo/entity` privacy, DataLoader batching, and SQLite mutations), plus `clippy -D warnings`, `caps.mjs`, `issue.mjs check`, and `./ref-check`.

## Open Questions (Next Planning Forks)

1. **GraphQL execution boundary (hybrid Rust executor vs. `graphql-js` in `ibex-vm`):** Benchmarks show warm multiplexed `ibex-vm` already reaches 93–97% of Bun/Node on I/O-bound GraphQL (`10 ms` DB latency), while Pure Rust (`async-graphql`) leads `7.6×` on CPU-bound warm queries (`58.9k` vs `7.8k RPS`). Decide whether high-QPS CPU-bound GraphQL routes warrant a hybrid Rust executor (`async-graphql` calling `.ts` resolvers) or staying 100% `graphql-js` + `@expo/entity`.
2. **Zero-JSON database seam:** Projecting Postgres (`sqlx`) / SQLite row batches straight into `IBSL v1` `TypedSlab`s for zero-copy scanning in `.ibx.ts` and pre-shaped reads in `ibex-vm`.
3. **Dev-mode `.ibc` hot-reload:** Watching `handlers/*.ts` in dev to recompile `.ibc` and swap `RealmTemplate` live in milliseconds without recompiling Rust, while keeping production binaries free of `ibex-compile`.
4. **Deterministic production replay:** Recording host capability completions into a bounded delivery journal so production API failures can be replayed offline deterministically in milliseconds.
5. **Stackless `async/await` + request arena in `.ibx.ts` (`.tight.ts`):** Whether compiling pure first-party async handlers to zero-GC C11 `poll()` state machines (`impl Future` via `--emit-rs`) is worth exploring for high-QPS non-npm routes.
