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
    // Tests publish to "test."-prefixed topics, so a local worker running at the same time
    // (which reads the unprefixed topics) never consumes their messages.
    env: { KAFKA_TOPIC_PREFIX: "test." },
  },
});
