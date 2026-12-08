# capra

A single-binary Rust (`axum` + `tokio` + `rusqlite`) backend API and GraphQL server built on [`expo/ibex3`](https://github.com/expo/ibex3) that combines all three tiers:

1. **Rust server kernel (`tokio` + `axum` + `rusqlite`):** owns sockets, HTTP/2, SQLite persistence + shared read-through entity cache, routing, concurrency, and graceful shutdown.
2. **Certified `.ibx.ts` native C11 kernels (`kernels/*.ibx.ts` → `ibex-ts` → `cc::Build`):** zero-GC, zero-VM, formally verified (`no-alloc`, `bounds-eliminated`, `no-trap`) compute, policy, and stateless JSON formatting kernels called directly from Rust via safe generated FFI (`--emit-rs`) at near-Rust `-O3` speed — while emitting 100% bit-exact `.mjs`/`.ibc` for clients and parity tests.
3. **Tokio-bridged `ibex-vm` async TypeScript worker pool (`handlers/*.ts` → `.ibc`):** runs real **`graphql-js`** and Expo's **`@expo/entity`** privacy-first data model (`ViewerContext`, cross-entity `EntityPrivacyPolicy`, `DataLoader` turn-boundary batching via `setImmediate` prelude capability, read-through caching, and SQLite mutations with `ibex-web-core` `crypto.randomUUID()` and `URL`).

Runtime `[dependencies]` link **0 bytes** of Oxc, `ibex-compile`, or `ibex-ts`; both compilers live strictly in `[build-dependencies]` pinned to the exact same `expo/ibex3` revision.

---

## Architecture

```text
HTTP / GraphQL / REST
  │
  ▼
Rust Server Kernel (src/lib.rs, src/main.rs, src/db.rs — Tokio + Axum + SQLite)
  ├── GET  /healthz                       Pure Rust fast path
  │
  ├── POST /v1/rollout/evaluate           Direct Rust → kernels/rollout.ibx.ts (C11)
  │                                       Zero JS VM, zero GC, stateless JSON buffer write
  │
  ├── GET  /v1/projects/{slug}/summary    Tokio → VmPool → handlers/api.ts (.ibc) + SQLite
  │
  └── POST /graphql                       Tokio → warm multiplexed VmPool → graphql-js + @expo/entity (.ibc)
                                          • 270 KiB RealmTemplate (0 µs hot-path reset; sub-ms fault recovery)
                                          • Multiplexes dozens of concurrent slow-I/O requests per worker
                                          • Bounded parsed/validated document cache + SIMD JSON passthrough
                                          • Turn-boundary setImmediate for DataLoader batching
                                          • CapraSqliteDatabaseAdapter → prepare_cached SQLite IN(...)
                                          • CapraCacheAdapter → shared Rust read-through cache
                                          • Calls certified rollout.ibx.ts C11 kernel via CapTable
                                          • Cross-entity EntityPrivacyPolicy + crypto.randomUUID()
```

## Quickstart

Prerequisites: Rust `1.99.1+` (edition 2024, pinned in `rust-toolchain.toml`), Clang, and Bun (`bun install` in `handlers/`).

```bash
# Install handler JS dependencies (@expo/entity + graphql)
(cd handlers && bun install)

# Run all 11 integration, GraphQL, @expo/entity privacy/DataLoader, multiplexing, and parity tests
cargo test
IBEX_GC_STRESS=1 cargo test

# Start the server on http://127.0.0.1:3000 (set CAPRA_DB_PATH=capra.sqlite to persist)
CAPRA_DB_PATH=capra.sqlite cargo run --release

# Run the apples-to-apples benchmark suite (Capra vs Bun 1.4 vs Node 24 vs Pure Rust)
node bench/run.mjs
```

## Benchmarks (Apple M5 10-core, `bench/run.mjs`, 0 errors, bit-exact parity)

| Server | Size (MiB) | Cold Start | Rollout (`c=64`) | GQL Warm (`c=32`) | GQL Cold (`c=32`) | GQL 10ms DB (`c=64`) | Peak RSS |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Capra (interp, 8w)** | **6.1** (bin) | **34.6 ms** | **184,901 RPS** | 7,763 RPS | 6,301 RPS | **1,790 RPS** | **159.8 MiB** (`98` on 10ms) |
| **Capra (interp, 1w)** | **6.1** (bin) | 39.8 ms | **185,854 RPS** | 1,711 RPS | 1,481 RPS | 1,131 RPS | **56.0 MiB** |
| **Capra (AOT, 8w)** | 12.0 (bin) | 39.7 ms | 184,507 RPS | 6,467 RPS | 5,640 RPS | 1,762 RPS | 149.1 MiB |
| **Bun 1.4 (1 proc)** | 59.0 (rt) | 52.1 ms | 169,294 RPS | 14,383 RPS | 11,893 RPS | 1,917 RPS | 106.4 MiB |
| **Node 24 (1 proc)** | 116.5 (rt) | 88.3 ms | 114,970 RPS | 10,661 RPS | 9,491 RPS | 1,847 RPS | 248.2 MiB |
| **Pure Rust (`async-graphql`)** | 3.9 (bin) | 12.7 ms | 185,175 RPS | 58,871 RPS | 21,707 RPS | 1,270 RPS | 16.0 MiB |

See [LLP 0001](./llp/0001-rust-ibex3-server-architecture.research.md#finding-7-measured-apples-to-apples-server-benchmarks-capra-vs-bun-node-and-pure-rust) for full methodology, tail latencies, and architectural analysis.

### Example requests

```bash
# 1. Direct certified .ibx.ts C11 kernel (zero JS VM, zero serde_json output)
curl -s -i -X POST http://127.0.0.1:3000/v1/rollout/evaluate \
  -H 'content-type: application/json' \
  -d '{"deviceId":"device-42","runtimeVersion":"53.0.0","targetRuntime":"53.0.0","rolloutPct":50}'

# 2. GraphQL + @expo/entity (DataLoader batched across projects & updates + .ibx.ts rolloutDecision)
curl -s -i -X POST http://127.0.0.1:3000/graphql \
  -H 'content-type: application/json' \
  -d '{"query":"{ projectsBySlugs(slugs: [\"expo-go\", \"exact3-shop\"]) { slug name updates { channel rolloutPct rolloutDecision(deviceId: \"device-42\", runtimeVersion: \"53.0.0\") { decision bucket } } } }"}'

# 3. @expo/entity privacy policy: anonymous denied on private project; owner Bob allowed
curl -s -X POST http://127.0.0.1:3000/graphql \
  -H 'content-type: application/json' \
  -H 'x-capra-user-id: bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb' \
  -d '{"query":"{ project(slug: \"secret-internal\") { name updates { message } } }"}'

# 4. Authenticated mutation persisting to SQLite (Alice creates a project)
curl -s -X POST http://127.0.0.1:3000/graphql \
  -H 'content-type: application/json' \
  -H 'x-capra-user-id: aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa' \
  -d '{"query":"mutation { createProject(slug: \"my-app\", name: \"My App\", plan: \"pro\", isPublic: true) { id slug ownerId } }"}'
```

## Five blocking checks (`cdcstack` + LLP)

See [rules/RULES.md](./rules/RULES.md) and [AGENTS.md](./AGENTS.md):
`cargo check --all-targets` · `cargo test` · `cargo clippy --all-targets -- -D warnings` · `node scripts/caps.mjs` · `./ref-check` (plus `node scripts/issue.mjs check`).
