import { Hono, type Context } from "hono";
import { bodyLimit } from "hono/body-limit";
import type { ContentfulStatusCode } from "hono/utils/http-status";
import { z } from "zod";
import { authenticate, type AppRecord } from "../../core/apps.ts";
import * as deliveries from "../../core/deliveries.ts";
import * as endpoints from "../../core/endpoints.ts";
import { ApiError } from "../../core/errors.ts";
import * as events from "../../core/events.ts";
import {
  createEndpointBody,
  idempotencyKey,
  listDeliveriesQuery,
  publishEventBody,
  updateEndpointBody,
} from "../../core/schemas.ts";

type Env = { Variables: { app: AppRecord } };

const MAX_BODY_BYTES = 256 * 1024;
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

async function parseBody<S extends z.ZodTypeAny>(c: Context, schema: S): Promise<z.infer<S>> {
  let json: unknown;
  try {
    json = await c.req.json();
  } catch {
    throw new ApiError(400, "invalid_json", "Request body must be valid JSON");
  }
  const result = schema.safeParse(json);
  if (!result.success) {
    throw new ApiError(400, "validation_error", "Invalid request body", z.flattenError(result.error));
  }
  return result.data;
}

function idParam(c: Context): string {
  const id = c.req.param("id");
  if (!id || !UUID_RE.test(id)) throw new ApiError(404, "not_found", "Not found");
  return id;
}

export const api = new Hono<Env>();

api.onError((err, c) => {
  if (err instanceof ApiError) {
    return c.json(
      { error: { code: err.code, message: err.message, details: err.details } },
      err.status as ContentfulStatusCode,
    );
  }
  console.error(JSON.stringify({ level: "error", msg: "unhandled", error: String(err), stack: err.stack }));
  return c.json({ error: { code: "internal_error", message: "Internal server error" } }, 500);
});

api.notFound((c) => c.json({ error: { code: "not_found", message: "Route not found" } }, 404));

api.get("/health", (c) => c.json({ ok: true }));

const v1 = new Hono<Env>();

v1.use("*", async (c, next) => {
  c.set("app", await authenticate(c.req.header("authorization")));
  await next();
});

v1.use(
  "*",
  bodyLimit({
    maxSize: MAX_BODY_BYTES,
    onError: () => {
      throw new ApiError(413, "payload_too_large", `Body exceeds ${MAX_BODY_BYTES} bytes`);
    },
  }),
);

// ---- Endpoints ----

v1.post("/endpoints", async (c) => {
  const body = await parseBody(c, createEndpointBody);
  const { endpoint, secret } = await endpoints.createEndpoint(c.var.app.id, body);
  // The secret is returned only here and on rotation.
  return c.json({ ...endpoint, secret }, 201);
});

v1.get("/endpoints", async (c) => c.json({ data: await endpoints.listEndpoints(c.var.app.id) }));

v1.get("/endpoints/:id", async (c) => c.json(await endpoints.getEndpoint(c.var.app.id, idParam(c))));

v1.patch("/endpoints/:id", async (c) => {
  const body = await parseBody(c, updateEndpointBody);
  return c.json(await endpoints.updateEndpoint(c.var.app.id, idParam(c), body));
});

v1.delete("/endpoints/:id", async (c) => {
  await endpoints.deleteEndpoint(c.var.app.id, idParam(c));
  return c.body(null, 204);
});

v1.post("/endpoints/:id/rotate-secret", async (c) => {
  const secret = await endpoints.rotateSecret(c.var.app.id, idParam(c));
  return c.json({ secret });
});

// ---- Events ----

v1.post("/events", async (c) => {
  const key = idempotencyKey.safeParse(c.req.header("idempotency-key"));
  if (!key.success) {
    throw new ApiError(400, "idempotency_key_required", "Idempotency-Key header is required (1-255 chars)");
  }
  const body = await parseBody(c, publishEventBody);
  const { event, created } = await events.publishEvent(c.var.app.id, body, key.data);
  c.header("Idempotent-Replayed", String(!created));
  return c.json(event, 202);
});

v1.get("/events/:id", async (c) => c.json(await events.getEvent(c.var.app.id, idParam(c))));

v1.get("/events/:id/deliveries", async (c) =>
  c.json({ data: await events.listDeliveriesForEvent(c.var.app.id, idParam(c)) }),
);

// ---- Deliveries (status, DLQ, replay) ----

v1.get("/deliveries", async (c) => {
  const query = listDeliveriesQuery.safeParse(c.req.query());
  if (!query.success) {
    throw new ApiError(400, "validation_error", "Invalid query parameters", z.flattenError(query.error));
  }
  return c.json({ data: await deliveries.listDeliveries(c.var.app.id, query.data) });
});

v1.get("/deliveries/:id", async (c) => c.json(await deliveries.getDelivery(c.var.app.id, idParam(c))));

v1.post("/deliveries/:id/replay", async (c) =>
  c.json(await deliveries.replayDelivery(c.var.app.id, idParam(c)), 202),
);

v1.post("/endpoints/:id/replay-dead", async (c) =>
  c.json({ replayed: await deliveries.replayDeadForEndpoint(c.var.app.id, idParam(c)) }, 202),
);

api.route("/v1", v1);
