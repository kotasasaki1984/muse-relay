#!/usr/bin/env node
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import * as esbuild from "esbuild";

const outRoot = resolve("dist-aws");
const entries = [
  { name: "api", entry: "src/aws/api-handler.ts", outfile: resolve(outRoot, "api/index.mjs") },
  { name: "delivery", entry: "src/aws/delivery-handler.ts", outfile: resolve(outRoot, "delivery/index.mjs") },
  { name: "cleanup", entry: "src/aws/cleanup-handler.ts", outfile: resolve(outRoot, "cleanup/index.mjs") },
  { name: "migrate", entry: "src/aws/migrate-dsql.ts", outfile: resolve(outRoot, "migrate-dsql.mjs") },
];

const artifacts = {};
for (const e of entries) {
  mkdirSync(resolve(e.outfile, ".."), { recursive: true });
  await esbuild.build({
    entryPoints: [e.entry],
    outfile: e.outfile,
    bundle: true,
    platform: "node",
    target: "node22",
    format: "esm",
    sourcemap: false,
    banner: {
      js: 'import { createRequire } from "node:module"; const require = createRequire(import.meta.url);',
    },
  });
  const bytes = readFileSync(e.outfile);
  const sha256 = createHash("sha256").update(bytes).digest("hex");
  artifacts[e.name] = { file: e.outfile, bytes: bytes.byteLength, sha256 };
}

const combinedHash = createHash("sha256")
  .update(
    Object.keys(artifacts)
      .sort()
      .map((k) => `${k}:${artifacts[k].sha256}`)
      .join("\n"),
  )
  .digest("hex");

const manifest = { combined_sha256: combinedHash, artifacts };
writeFileSync(resolve(outRoot, "manifest.json"), JSON.stringify(manifest, null, 2) + "\n");
console.log(`Built AWS Lambda bundles -> dist-aws/manifest.json (combined_sha256=${combinedHash})`);
