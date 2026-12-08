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
  └── POST /graphql                       Tokio → VmPool → graphql-js + @expo/entity (.ibc)
                                          • Pre-warmed 269 KiB RealmTemplate (~273 µs reset)
                                          • Turn-boundary setImmediate for DataLoader batching
                                          • CapraSqliteDatabaseAdapter → parameterized SQLite IN(...)
                                          • CapraCacheAdapter → shared Rust read-through cache
                                          • Calls certified rollout.ibx.ts C11 kernel via CapTable
                                          • Cross-entity EntityPrivacyPolicy + crypto.randomUUID()
```

## Quickstart

Prerequisites: Rust `1.99.1+` (edition 2024, pinned in `rust-toolchain.toml`), Clang, and Bun (`bun install` in `handlers/`).

```bash
# Install handler JS dependencies (@expo/entity + graphql)
(cd handlers && bun install)

# Run all 10 integration, GraphQL, @expo/entity privacy/DataLoader, and parity tests
cargo test
IBEX_GC_STRESS=1 cargo test

# Start the server on http://127.0.0.1:3000 (set CAPRA_DB_PATH=capra.sqlite to persist)
CAPRA_DB_PATH=capra.sqlite cargo run --release
```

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
