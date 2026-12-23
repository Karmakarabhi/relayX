import { handle } from "@hono/aws-lambda";
import { api } from "./app.js";

// AWS Lambda entry point (API Gateway). Wired up with SST in Week 4.
export const handler = handle(api);
