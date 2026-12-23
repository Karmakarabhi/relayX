import { serve } from "@hono/node-server";
import { api } from "../functions/api/app.ts";

// Runs the same Hono app as the Lambda handler, on a plain Node HTTP server.
const port = Number(process.env.PORT ?? 3000);

serve({ fetch: api.fetch, port }, (info) => {
  console.log(`RelayX API listening on http://localhost:${info.port}`);
});
