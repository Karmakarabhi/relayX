import { randomUUID } from "node:crypto";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createApp } from "../src/core/apps.ts";
import { FAILURE_THRESHOLD } from "../src/core/circuit.ts";
import { closePool, getPool } from "../src/core/db.ts";
import { deliver } from "../src/core/delivery.ts";
import { createEndpoint } from "../src/core/endpoints.ts";
import { fanOutEvent } from "../src/core/fanout.ts";
import { closeProducer, TOPICS, type Publisher, type Topic } from "../src/core/kafka.ts";
import { requeueDue } from "../src/core/scheduler.ts";
import { api } from "../src/functions/api/app.ts";

// Week 3: retries, scheduler, circuit breaker, DLQ and replay, against Postgres and a real HTTP receiver.
const hasDb = Boolean(process.env.DATABASE_URL);

describe.skipIf(!hasDb)("retries, circuit breaker, DLQ, replay (integration)", () => {
  let appId: string;
  let apiKey: string;
  let server: Server;
  let baseUrl: string;
  let respondWith = 200;
  let delayMs = 0;
  let hits = 0;

  const sent: { topic: Topic; key: string; value: any }[] = [];
  const memory: Publisher = async (topic, messages) => {
    for (const m of messages) sent.push({ topic, ...m });
  };
  const db = () => getPool();

  /** A new endpoint plus one fanned-out delivery to it. */
  async function setup(event_types: string[] = ["*"]) {
    const { endpoint } = await createEndpoint(appId, { url: `${baseUrl}/hook`, event_types });
    const deliveryIds: string[] = [];
    const addDelivery = async () => {
      const { rows } = await db().query<{ id: string }>(
        `INSERT INTO events (app_id, type, payload, idempotency_key, request_hash)
         VALUES ($1, 'payment.succeeded', '{}', $2, 'test') RETURNING id`,
        [appId, randomUUID()],
      );
      await fanOutEvent(rows[0]!.id, memory);
      const d = await db().query<{ id: string }>(
        `SELECT id FROM deliveries WHERE event_id = $1 AND endpoint_id = $2`,
        [rows[0]!.id, endpoint.id],
      );
      deliveryIds.push(d.rows[0]!.id);
      return d.rows[0]!.id;
    };
    const first = await addDelivery();
    return { endpointId: endpoint.id, deliveryId: first, addDelivery };
  }
  const row = async (id: string) => (await db().query(`SELECT * FROM deliveries WHERE id = $1`, [id])).rows[0];
  const health = async (endpointId: string) =>
    (await db().query(`SELECT * FROM endpoint_health WHERE endpoint_id = $1`, [endpointId])).rows[0];
  const makeDue = (id: string) => db().query(`UPDATE deliveries SET next_attempt_at = now() WHERE id = $1`, [id]);
  const call = (path: string, init: RequestInit = {}) =>
    api.request(path, { ...init, headers: { authorization: `Bearer ${apiKey}`, ...init.headers } });

  beforeAll(async () => {
    process.env.ALLOW_HTTP_ENDPOINTS = "true";
    process.env.ALLOW_PRIVATE_ENDPOINTS = "true";
    const created = await createApp(`retries-${randomUUID()}`);
    appId = created.app.id;
    apiKey = created.apiKey;
    server = createServer(async (req, res) => {
      for await (const _ of req);
      hits++;
      if (delayMs) await new Promise((r) => setTimeout(r, delayMs));
      res.writeHead(respondWith).end();
    });
    await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
    baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  afterAll(async () => {
    server.close();
    await db().query(`DELETE FROM apps WHERE id = $1`, [appId]);
    await closePool();
    await closeProducer();
  });

  beforeEach(() => {
    sent.length = 0;
    respondWith = 200;
    delayMs = 0;
    hits = 0;
  });

  it("does not retry before next_attempt_at, even if a duplicate message arrives early", async () => {
    const { deliveryId } = await setup();
    respondWith = 500;
    expect(await deliver(deliveryId, memory)).toBe("failed");
    expect(await deliver(deliveryId, memory)).toBe("skipped"); // duplicate Kafka message, backoff not over
    expect(hits).toBe(1);

    await makeDue(deliveryId);
    respondWith = 200;
    expect(await deliver(deliveryId, memory)).toBe("success");
    expect((await row(deliveryId)).attempt_count).toBe(2);
  });

  it("scheduler re-queues due retries and lost pending deliveries, once per guard window", async () => {
    const due = await setup();
    const notDue = await setup();
    const lost = await setup();
    respondWith = 500;
    await deliver(due.deliveryId, memory);
    await deliver(notDue.deliveryId, memory);
    await makeDue(due.deliveryId);
    await db().query(`UPDATE deliveries SET updated_at = now() - interval '2 minutes' WHERE id = $1`, [lost.deliveryId]);

    sent.length = 0;
    await requeueDue({}, memory);
    const queued = sent.filter((m) => m.topic === TOPICS.deliveries).map((m) => m.value.delivery_id);
    expect(queued).toContain(due.deliveryId);
    expect(queued).toContain(lost.deliveryId);
    expect(queued).not.toContain(notDue.deliveryId);

    sent.length = 0;
    await requeueDue({}, memory); // still due, but just re-queued: not sent again
    const again = sent.map((m) => m.value.delivery_id);
    expect(again).not.toContain(due.deliveryId);
    expect(again).not.toContain(lost.deliveryId);
  });

  it("marks a delivery dead after the last attempt and publishes it to the DLQ", async () => {
    const { deliveryId, endpointId } = await setup();
    await db().query(
      `UPDATE deliveries SET status = 'failed', attempt_count = 7, next_attempt_at = now() WHERE id = $1`,
      [deliveryId],
    );
    respondWith = 503;
    expect(await deliver(deliveryId, memory)).toBe("dead");
    expect(await row(deliveryId)).toMatchObject({ status: "dead", attempt_count: 8, next_attempt_at: null });
    expect(sent).toContainEqual({
      topic: TOPICS.deliveriesDlq,
      key: endpointId,
      value: { delivery_id: deliveryId, event_id: expect.any(String), endpoint_id: endpointId, attempts: 8, last_error: "HTTP 503" },
    });
  });

  it("opens the circuit after repeated failures and defers deliveries without calling the endpoint", async () => {
    const { endpointId, addDelivery } = await setup();
    respondWith = 500;
    for (let i = 0; i < FAILURE_THRESHOLD; i++) {
      expect(await deliver(await addDelivery(), memory)).toBe("failed");
    }
    expect(await health(endpointId)).toMatchObject({ circuit: "open", consecutive_failures: FAILURE_THRESHOLD });

    const blocked = await addDelivery();
    const callsBefore = hits;
    expect(await deliver(blocked, memory)).toBe("deferred");
    expect(hits).toBe(callsBefore);
    const r = await row(blocked);
    expect(r).toMatchObject({ status: "failed", attempt_count: 0, last_error: "circuit open: endpoint is failing" });
    expect(r.next_attempt_at.getTime()).toBeGreaterThan(Date.now() + 4 * 60_000); // after the 5 min cooldown
  });

  it("after the cooldown, sends exactly one probe; success closes the circuit", async () => {
    const { endpointId, addDelivery } = await setup();
    await db().query(
      `INSERT INTO endpoint_health (endpoint_id, consecutive_failures, circuit, opened_at)
       VALUES ($1, 5, 'open', now() - interval '6 minutes')`,
      [endpointId],
    );
    const a = await addDelivery();
    const b = await addDelivery();
    delayMs = 200;
    const outcomes = await Promise.all([deliver(a, memory), deliver(b, memory)]);
    expect(outcomes.sort()).toEqual(["deferred", "success"]);
    expect(hits).toBe(1);
    expect(await health(endpointId)).toMatchObject({ circuit: "closed", consecutive_failures: 0 });

    // The delivery deferred during the probe is due right away, not after the probe window.
    const deferred = (await row(a)).status === "success" ? b : a;
    expect((await row(deferred)).next_attempt_at.getTime()).toBeLessThanOrEqual(Date.now() + 1_000);
    expect(await deliver(deferred, memory)).toBe("success");
  });

  it("a failed probe re-opens the circuit", async () => {
    const { endpointId, deliveryId } = await setup();
    await db().query(
      `INSERT INTO endpoint_health (endpoint_id, consecutive_failures, circuit, opened_at)
       VALUES ($1, 5, 'open', now() - interval '6 minutes')`,
      [endpointId],
    );
    respondWith = 500;
    expect(await deliver(deliveryId, memory)).toBe("failed");
    const h = await health(endpointId);
    expect(h.circuit).toBe("open");
    expect(Date.now() - h.opened_at.getTime()).toBeLessThan(5_000);
  });

  it("a disabled endpoint's deliveries go dead instead of being sent", async () => {
    const { endpointId, deliveryId } = await setup();
    await db().query(`UPDATE endpoints SET status = 'disabled' WHERE id = $1`, [endpointId]);
    expect(await deliver(deliveryId, memory)).toBe("dead");
    expect(hits).toBe(0);
    expect(await row(deliveryId)).toMatchObject({ status: "dead", last_error: "endpoint disabled" });
    expect(sent.some((m) => m.topic === TOPICS.deliveriesDlq && m.value.delivery_id === deliveryId)).toBe(true);
  });

  it("lists dead deliveries and replays one through the API", async () => {
    const { deliveryId } = await setup();
    await db().query(`UPDATE deliveries SET status = 'dead', attempt_count = 8 WHERE id = $1`, [deliveryId]);

    const list = await call("/v1/deliveries?status=dead&limit=100");
    expect(list.status).toBe(200);
    expect(((await list.json()) as { data: { id: string }[] }).data.map((d) => d.id)).toContain(deliveryId);

    const replay = await call(`/v1/deliveries/${deliveryId}/replay`, { method: "POST" });
    expect(replay.status).toBe(202);
    expect(await replay.json()).toMatchObject({ id: deliveryId, status: "pending", attempt_count: 0 });

    expect(await deliver(deliveryId, memory)).toBe("success");
    const detail = (await (await call(`/v1/deliveries/${deliveryId}`)).json()) as { status: string; attempts: unknown[] };
    expect(detail.status).toBe("success");

    const again = await call(`/v1/deliveries/${deliveryId}/replay`, { method: "POST" });
    expect(again.status).toBe(409); // only dead or failed can be replayed
  });

  it("replays all dead deliveries of an endpoint, and refuses while it's disabled", async () => {
    const { endpointId, addDelivery } = await setup();
    const ids = [await addDelivery(), await addDelivery()];
    await db().query(`UPDATE deliveries SET status = 'dead' WHERE endpoint_id = $1`, [endpointId]);

    await db().query(`UPDATE endpoints SET status = 'disabled' WHERE id = $1`, [endpointId]);
    expect((await call(`/v1/endpoints/${endpointId}/replay-dead`, { method: "POST" })).status).toBe(409);

    const enable = await call(`/v1/endpoints/${endpointId}`, {
      method: "PATCH",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ status: "active" }),
    });
    expect(enable.status).toBe(200);

    const res = await call(`/v1/endpoints/${endpointId}/replay-dead`, { method: "POST" });
    expect(res.status).toBe(202);
    expect(await res.json()).toEqual({ replayed: 3 });
    for (const id of ids) expect((await row(id)).status).toBe("pending");
  });

  it("re-enabling an endpoint resets its circuit", async () => {
    const { endpointId } = await setup();
    await db().query(
      `INSERT INTO endpoint_health (endpoint_id, consecutive_failures, circuit, opened_at) VALUES ($1, 9, 'open', now())`,
      [endpointId],
    );
    await call(`/v1/endpoints/${endpointId}`, {
      method: "PATCH",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ status: "active" }),
    });
    expect(await health(endpointId)).toBeUndefined();
  });

  it("rejects bad list queries", async () => {
    expect((await call("/v1/deliveries?status=nope")).status).toBe(400);
    expect((await call("/v1/deliveries?limit=1000")).status).toBe(400);
  });
});
