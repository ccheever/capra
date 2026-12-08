# What capra Does Not Do

This is the most valuable file in the repository. It should stay longer than the doing-list.

## The bar that makes this list derivable

capra serves Expo-scale GraphQL and REST APIs from a single Rust binary embedding certified
`.ibx.ts` C11 kernels and Tokio-bridged `ibex-vm` async TypeScript handlers at **≤ 1 ms p99
runtime overhead** (excluding external I/O). Everything not required by that does not exist.

## Not building

- **A Node or Bun runtime replacement.** No `node:http`, `node:fs`, `node:net`, `node:tls`,
  `AsyncLocalStorage`, or N-API native addon compatibility. Core infrastructure drivers
  (Postgres, Redis, S3/GCS, TLS, queues, GraphQL execution) live in Rust and are exposed
  to TypeScript as typed, capability-gated host APIs; external HTTP clients use Web
  standards (`ibex-web-core`).
- **Runtime compilation or `eval` in the production server binary.** `ibex-ts`,
  `ibex-compile`, and Oxc stay strictly in build-time or dev tooling and link **0 bytes**
  into release server binaries.
- **Async I/O, GC, or dynamic objects inside `.ibx.ts`.** `.ibx.ts` stays a pure, zero-GC,
  statically verified synchronous kernel subset. Everyday `async`/`await` orchestration
  belongs in Rust or regular `.ts` on `ibex-vm`.
- **Untrusted multi-tenant code sandboxing without an outer OS boundary.** capra targets
  first-party backend code first; running hostile third-party code requires an outer
  OS/process sandbox in addition to `ibex-vm` capabilities, fuel, and heap caps.
- **A bespoke HTTP/TLS stack, database driver, or ORM from scratch.** Reuse proven Rust
  crates (`tokio`, `axum`, `hyper`, `sqlx`) instead of reimplementing server plumbing.
- **Ambient globals inside `ibex-vm` handlers.** Every host capability is minted explicitly
  per request via `CapTable` and revoked on return.

## Process not doing

- **No speculative specs.** A spec needs an implementer and a date, or it is not written.
- **No blocking check slower than 60 seconds** or that cannot be run locally.
- **No per-PR metadata, review-round bureaucracy, registries, or extra blocking checks
  beyond five.**
- **No `git stash`** across worktrees — use a temporary commit.

## Deliberately worse

- **No backwards compatibility before 1.0.** Internal ABIs, route shapes, and pinned
  `expo/ibex3` revisions break freely as measurements guide the design.
- **Generated files are built, never committed.** Generated C11, Rust FFI wrappers, and `.ibc`
  bytecode live in `OUT_DIR`.
- **Sparse prose.** Tests, bit-exact parity checks, benchmarks, and code are the authority.

## Moving something off this list

Write one line naming what it unblocks, and take something off the doing-list in the same
PR. If nothing can come off, the answer is no.
