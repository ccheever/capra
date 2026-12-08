# LLP 0000: capra

**Type:** Explainer
**Status:** Draft
**Systems:** Core
**Role:** Root
**Author:** Charlie Cheever
**Date:** 2026-12-07

## Summary

**capra** is a Rust (`axum` + `tokio`) backend API and GraphQL server architecture built on [`expo/ibex3`](https://github.com/expo/ibex3), designed to serve Expo-scale backends (millions of users, moderate QPS, heavily I/O-bound product APIs) as a single compact native binary `[confirmed: Charlie Cheever, 2026-12-07]`.

Rather than forcing one execution model across every layer, capra splits the server into three explicit tiers `[observed: Cargo.toml, build.rs, src/lib.rs]`:

1. **Rust server kernel (`src/main.rs`, `src/lib.rs`, `src/store.rs`):** Owns `main()`, Tokio concurrency, HTTP/TLS sockets, connection pools, routing, rate limiting, and graceful shutdown `[observed: src/lib.rs, src/main.rs]`.
2. **Certified `.ibx.ts` native C11 kernels (`kernels/*.ibx.ts` → `src/kernels.rs`):** Pure, zero-GC, zero-allocation compute, policy, and stateless JSON buffer formatting kernels compiled ahead-of-time via `ibex-ts` into strict ISO C11 (`-std=c11 -pedantic-errors -O3 -ffp-contract=off -fno-fast-math`) and called directly from Rust via generated zero-`unsafe` FFI wrappers (`emit_rs`) `[observed: build.rs, kernels/rollout.ibx.ts, src/kernels.rs]`. The same source emits bit-exact `.ibc` / `.mjs` for clients and parity tests `[observed: tests/integration.rs]`.
3. **Tokio-bridged `ibex-vm` async TypeScript worker pool (`handlers/*.ts` → `src/vm_pool.rs`):** Everyday `async`/`await` business logic and request orchestration compiled ahead-of-time to `.ibc`. Dedicated OS worker threads reset in-place from a locked-down `RealmTemplate`, execute `Promise.all` fan-out over `HostPromise`-backed Tokio tasks, invoke certified `.ibx.ts` kernels and `ibex-web-core` Web APIs, enforce hard heap/fuel/deadline bounds, and revoke all per-request `CapTable` handles on return `[observed: src/vm_pool.rs, handlers/api.ts]`.

## Architectural Invariants

- **Rust owns the runtime; compilers never ship in the server binary.** `ibex-ts` and `ibex-compile` (Oxc) live strictly in `[build-dependencies]` pinned to the exact same `expo/ibex3` commit as runtime `[dependencies]` (`ibex-vm`, `ibex-value`, `ibex-seam`, `ibex-web-core`) `[observed: Cargo.toml]`.
- **Zero ambient authority inside `ibex-vm`.** Handlers receive host powers exclusively through per-request `CapTable` handles passed on `ctx`, revoked unconditionally when each request completes `[observed: src/vm_pool.rs]`.
- **Certified `.ibx.ts` parity.** Every `.ibx.ts` kernel must pass strict `ibex-ts` certification (`no-alloc`, `bounds-eliminated`, `no-trap`) at build time and preserve bit-exact output parity between C11 and `.ibc` `[observed: build.rs, tests/integration.rs]`.
- **GC rooting discipline.** Host code touching `ibex-vm` never holds raw `Value` or `HeapPtr32` across allocating calls; multi-step host interactions run inside `vm.root_scope()` and are verified under `IBEX_GC_STRESS=1` `[observed: src/vm_pool.rs]`.

## Current Baseline (2026-12-07)

- **Stripped release binary (`target/release/capra`):** `3.7 MiB` on macOS arm64 `[observed: cargo build --release]`.
- **Warm `RealmTemplate` in-place reset:** `12 µs` (cold first reset `65 µs`) `[observed: x-capra-vm-reset-us on release binary]`.
- **Verification:** `5/5` integration and bit-exact C11 ↔ `.ibc` parity tests passing under both default and `IBEX_GC_STRESS=1` runs, `cargo clippy --all-targets -- -D warnings` clean `[observed: tests/integration.rs]`.
