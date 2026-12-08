# capra

A Rust (`axum` + `tokio`) backend API server architecture built on [`expo/ibex3`](https://github.com/expo/ibex3) that combines all three tiers in one single-binary server:

1. **Rust server kernel (`tokio` + `axum`):** owns sockets, HTTP/2, connection pools, routing, concurrency, and graceful shutdown.
2. **Certified `.ibx.ts` native C11 kernels (`kernels/*.ibx.ts` → `ibex-ts` → `cc::Build`):** zero-GC, zero-VM, formally verified (`no-alloc`, `bounds-eliminated`, `no-trap`) compute, policy, and stateless JSON formatting kernels called directly from Rust via safe generated FFI (`--emit-rs`) at near-Rust `-O3` speed — while emitting 100% bit-exact `.mjs`/`.ibc` for clients and parity tests.
3. **Tokio-bridged `ibex-vm` async TypeScript worker pool (`handlers/*.ts` → `.ibc`):** everyday `async`/`await` business logic and orchestration (`Promise.all` fan-out over `HostPromise`-backed Rust async capabilities, `ibex-web-core` Web APIs, ~25 µs zero-`mmap` `RealmTemplate` resets, hard `max_heap_bytes` + fuel + wall-clock deadlines, and per-request `CapTable` revocation).

Runtime `[dependencies]` link **0 bytes** of Oxc, `ibex-compile`, or `ibex-ts`; both compilers live strictly in `[build-dependencies]` pinned to the exact same `expo/ibex3` revision.

---

## Architecture

```text
HTTP / JSON
  │
  ▼
Rust Server Kernel (src/lib.rs, src/main.rs — Tokio + Axum)
  ├── GET  /healthz                       Pure Rust fast path
  │
  ├── POST /v1/rollout/evaluate           Direct Rust → kernels/rollout.ibx.ts (C11)
  │                                       Zero JS VM, zero GC, stateless JSON buffer write
  │
  └── GET  /v1/projects/{slug}/summary    Tokio → VmPool (src/vm_pool.rs) → handlers/api.ts (.ibc)
                                          • ~25 µs locked-down RealmTemplate reset per request
                                          • Promise.all fan-out via HostPromise → Tokio async Store
                                          • Calls certified rollout.ibx.ts C11 kernel via CapTable
                                          • Uses ibex-web-core URL, revokes all caps on return
```

## Quickstart

Prerequisites: Rust `1.99.1+` (edition 2024, pinned in `rust-toolchain.toml`) and Clang.

```bash
# Run all tests (including C11 <-> .ibc bit-exact parity and concurrent VM pool burst tests)
cargo test

# Start the server on http://127.0.0.1:3000 (override with CAPRA_ADDR)
cargo run --release
```

### Example requests

```bash
# 1. Health check (pure Rust)
curl -s http://127.0.0.1:3000/healthz

# 2. Direct certified .ibx.ts C11 kernel (zero JS VM, zero serde_json output)
curl -s -i -X POST http://127.0.0.1:3000/v1/rollout/evaluate \
  -H 'content-type: application/json' \
  -d '{"deviceId":"device-42","runtimeVersion":"53.0.0","targetRuntime":"53.0.0","rolloutPct":50}'

# 3. Tokio-bridged ibex-vm async TypeScript handler + .ibx.ts kernel + ibex-web-core URL
curl -s -i 'http://127.0.0.1:3000/v1/projects/expo-go/summary?deviceId=device-42&runtimeVersion=53.0.0'
```

## Local `ibex3` co-development

`Cargo.toml` pins a specific `expo/ibex3` commit so `capra` builds standalone anywhere. To iterate against a local `../ibex3` checkout, add a temporary `.cargo/config.toml` or `[patch."https://github.com/expo/ibex3.git"]` pointing at `../ibex3/crates/*`.
