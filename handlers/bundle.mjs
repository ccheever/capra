#!/usr/bin/env bun
// Build-time bundler invoked by `build.rs` to bundle `handlers/api.ts` (plus `@expo/entity`
// and `graphql-js`) into a single pure-ES2024 module in `OUT_DIR` before `ibex-compile`
// compiles it to `.ibc`.
//
// Two minimal shims replace the only Node built-in imports in `@expo/entity`:
//   - `node:crypto` (`randomUUID`) -> `globalThis.crypto.randomUUID()` from `ibex-web-core`
//   - `assert` -> lightweight Error-throwing assert

import { dirname, basename } from "node:path";

const [entry, outFile] = process.argv.slice(2);
if (!entry || !outFile) {
  console.error("usage: bun handlers/bundle.mjs <entry.ts> <out.mjs>");
  process.exit(2);
}

const result = await Bun.build({
  entrypoints: [entry],
  outdir: dirname(outFile),
  naming: basename(outFile),
  target: "browser",
  format: "esm",
  define: {
    "process.env.NODE_ENV": '"production"',
  },
  plugins: [
    {
      name: "capra-ibex-shims",
      setup(build) {
        build.onResolve({ filter: /^node:crypto$/ }, () => ({
          path: "node:crypto",
          namespace: "capra-shim",
        }));
        build.onResolve({ filter: /^(node:)?assert$/ }, () => ({
          path: "assert",
          namespace: "capra-shim",
        }));
        build.onLoad({ filter: /^node:crypto$/, namespace: "capra-shim" }, () => ({
          contents:
            "export function randomUUID() { return globalThis.crypto.randomUUID(); }\n",
          loader: "js",
        }));
        build.onLoad({ filter: /^assert$/, namespace: "capra-shim" }, () => ({
          contents:
            'export default function assert(cond, msg) { if (!cond) throw new Error(msg || "Assertion failed"); }\n',
          loader: "js",
        }));
      },
    },
  ],
});

if (!result.success) {
  for (const log of result.logs) {
    console.error(log);
  }
  process.exit(1);
}
