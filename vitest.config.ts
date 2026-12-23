import { defineConfig } from "vitest/config";

try {
  process.loadEnvFile(".env");
} catch {
  // no .env: integration tests are skipped
}

export default defineConfig({
  test: {
    include: ["test/**/*.test.ts"],
    fileParallelism: false,
  },
});
