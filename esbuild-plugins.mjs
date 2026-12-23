// esbuild plugins used for every Lambda bundle: by SST (nodejs.plugins in sst.config.ts) and by
// scripts/bundle.mjs, so local bundle checks match what gets deployed.
import { fileURLToPath } from "node:url";

/**
 * The Kafka client's compression helper (@platformatic/wasm-utils) reads native.wasm from disk next
 * to its own file, which breaks once bundled into one file. Its "/bundled" variant embeds the wasm.
 * It must stay inside the bundle (not installed separately): two copies of its dependency
 * @platformatic/dynamic-buffer break the Kafka client.
 */
const wasmUtilsBundled = {
  name: "wasm-utils-bundled",
  setup(build) {
    const target = fileURLToPath(new URL("./node_modules/@platformatic/wasm-utils/dist/bundled.js", import.meta.url));
    build.onResolve({ filter: /^@platformatic\/wasm-utils$/ }, () => ({ path: target }));
  },
};

export default [wasmUtilsBundled];
