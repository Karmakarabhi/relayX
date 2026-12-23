import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createApp } from "../src/core/apps.ts";
import { closePool, getPool } from "../src/core/db.ts";
import { closeProducer } from "../src/core/kafka.ts";
import { api } from "../src/functions/api/app.ts";

// Integration tests: need Postgres running (npm run db:up && npm run migrate).
const hasDb = Boolean(process.env.DATABASE_URL);

describe.skipIf(!hasDb)("RelayX API (integration)", () => {
  let apiKey: string;
  let appId: string;

  const call = (path: string, init: RequestInit & { json?: unknown } = {}) => {
    const headers = new Headers(init.headers);
    headers.set("authorization", `Bearer ${apiKey}`);
    if (init.json !== undefined) headers.set("content-type", "application/json");
    return api.request(path, {
      ...init,
      headers,
      body: init.json !== undefined ? JSON.stringify(init.json) : init.body,
    });
  };

  beforeAll(async () => {
    const created = await createApp(`test-${randomUUID()}`);
    apiKey = created.apiKey;
    appId = created.app.id;
  });

  afterAll(async () => {
    await getPool().query(`DELETE FROM apps WHERE id = $1`, [appId]);
    await closePool();
    await closeProducer();
  });

  it("rejects requests without a valid API key", async () => {
    expect((await api.request("/v1/endpoints")).status).toBe(401);
    const res = await api.request("/v1/endpoints", { headers: { authorization: "Bearer nope" } });
    expect(res.status).toBe(401);
  });

  it("creates, reads, updates, rotates and deletes an endpoint", async () => {
    const create = await call("/v1/endpoints", {
      method: "POST",
      json: { url: "https://example.com/hook", event_types: ["payment.succeeded", "payment.succeeded"] },
    });
    expect(create.status).toBe(201);
    const ep = (await create.json()) as { id: string; secret: string; event_types: string[] };
    expect(ep.secret).toMatch(/^whsec_/);
    expect(ep.event_types).toEqual(["payment.succeeded"]);

    const get = await call(`/v1/endpoints/${ep.id}`);
    expect(get.status).toBe(200);
    expect(await get.json()).not.toHaveProperty("secret");

    const patch = await call(`/v1/endpoints/${ep.id}`, { method: "PATCH", json: { status: "disabled" } });
    expect(((await patch.json()) as { status: string }).status).toBe("disabled");

    const rotate = await call(`/v1/endpoints/${ep.id}/rotate-secret`, { method: "POST" });
    const { secret } = (await rotate.json()) as { secret: string };
    expect(secret).not.toBe(ep.secret);

    expect((await call(`/v1/endpoints/${ep.id}`, { method: "DELETE" })).status).toBe(204);
    expect((await call(`/v1/endpoints/${ep.id}`)).status).toBe(404);
  });

  it("validates endpoint input", async () => {
    const res = await call("/v1/endpoints", {
      method: "POST",
      json: { url: "ftp://bad", event_types: ["Not A Type"] },
    });
    expect(res.status).toBe(400);
  });

  it("requires an Idempotency-Key to publish", async () => {
    const res = await call("/v1/events", { method: "POST", json: { type: "payment.succeeded", payload: {} } });
    expect(res.status).toBe(400);
  });

  it("publishes once per Idempotency-Key and writes an outbox row", async () => {
    const key = randomUUID();
    const body = { type: "payment.succeeded", payload: { order_id: "ORD1", amount: 5000 } };

    const first = await call("/v1/events", { method: "POST", headers: { "idempotency-key": key }, json: body });
    expect(first.status).toBe(202);
    expect(first.headers.get("idempotent-replayed")).toBe("false");
    const event = (await first.json()) as { id: string };

    const replays = await Promise.all(
      Array.from({ length: 20 }, () =>
        call("/v1/events", {
          method: "POST",
          headers: { "idempotency-key": key },
          json: { type: "payment.succeeded", payload: { amount: 5000, order_id: "ORD1" } },
        }),
      ),
    );
    for (const r of replays) {
      expect(r.status).toBe(202);
      expect(((await r.json()) as { id: string }).id).toBe(event.id);
    }

    const { rows } = await getPool().query(
      `SELECT count(*)::int AS n FROM events e JOIN outbox o ON o.event_id = e.id
       WHERE e.app_id = $1 AND e.idempotency_key = $2`,
      [appId, key],
    );
    expect(rows[0].n).toBe(1);
  });

  it("rejects reuse of an Idempotency-Key with a different body", async () => {
    const key = randomUUID();
    await call("/v1/events", {
      method: "POST",
      headers: { "idempotency-key": key },
      json: { type: "payment.succeeded", payload: { amount: 1 } },
    });
    const res = await call("/v1/events", {
      method: "POST",
      headers: { "idempotency-key": key },
      json: { type: "payment.succeeded", payload: { amount: 2 } },
    });
    expect(res.status).toBe(422);
  });

  it("does not leak events across apps", async () => {
    const other = await createApp(`other-${randomUUID()}`);
    try {
      const res = await call("/v1/events", {
        method: "POST",
        headers: { "idempotency-key": randomUUID() },
        json: { type: "order.created", payload: {} },
      });
      const { id } = (await res.json()) as { id: string };
      const peek = await api.request(`/v1/events/${id}`, {
        headers: { authorization: `Bearer ${other.apiKey}` },
      });
      expect(peek.status).toBe(404);
    } finally {
      await getPool().query(`DELETE FROM apps WHERE id = $1`, [other.app.id]);
    }
  });
});
