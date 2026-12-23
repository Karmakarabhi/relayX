import { createApp } from "../src/core/apps.ts";
import { closePool } from "../src/core/db.ts";

// Usage: npm run seed -- "Demo Payments App"
const name = process.argv[2] ?? "Demo App";

createApp(name)
  .then(({ app, apiKey }) => {
    console.log(`Created app "${app.name}" (${app.id})`);
    console.log(`API key (shown once, store it now): ${apiKey}`);
  })
  .catch((err) => {
    console.error(err);
    process.exitCode = 1;
  })
  .finally(closePool);
