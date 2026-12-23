// Bundles every Lambda handler the way SST does (single-file ESM for Node 24), into dist/lambda.
// Used to catch bundling problems before a deploy: npm run bundle
import { build } from "esbuild";
import plugins from "../esbuild-plugins.mjs";

export const HANDLERS = ["api", "fanout", "delivery", "retry-scheduler", "outbox-sweeper"];


const result = await build({
  entryPoints: Object.fromEntries(HANDLERS.map((h) => [h, `src/functions/${h}/handler.ts`])),
  outdir: "dist/lambda",
  outExtension: { ".js": ".mjs" },
  bundle: true,
  platform: "node",
  format: "esm",
  target: "node24",
  sourcemap: true,
  metafile: true,
  logLevel: "warning",
  plugins,
  // CommonJS dependencies (e.g. pg) call require(); ESM bundles need it defined.
  banner: { js: "import { createRequire as __cr } from 'node:module'; const require = __cr(import.meta.url);" },
});

for (const [file, out] of Object.entries(result.metafile.outputs)) {
  if (file.endsWith(".mjs")) console.log(`${file.padEnd(36)} ${(out.bytes / 1024).toFixed(0).padStart(5)} KB`);
}
