import { randomUUID } from "node:crypto";
import { createServer, type IncomingHttpHeaders, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createApp } from "../src/core/apps.ts";
import { closePool, getPool } from "../src/core/db.ts";
import { deliver } from "../src/core/delivery.ts";
import { createEndpoint } from "../src/core/endpoints.ts";
import { fanOutEvent } from "../src/core/fanout.ts";
import { TOPICS, type Publisher, type Topic } from "../src/core/kafka.ts";
import { sweepOutbox } from "../src/core/outbox.ts";
import { verify } from "../src/core/signing.ts";

// Fan-out → delivery against a real HTTP receiver and Postgres.
// Kafka is replaced by an in-memory publisher here; the live Kafka path is covered by the README walkthrough.
const hasDb = Boolean(process.env.DATABASE_URL);

describe.skipIf(!hasDb)("delivery pipeline (integration)", () => {
  let appId: string;
  let server: Server;
  let baseUrl: string;
  let respondWith = 200;
  let delayMs = 0;
  const received: { headers: IncomingHttpHeaders; body: string }[] = [];

  const sent: { topic: Topic; key: string; value: any }[] = [];
  const memoryPublisher: Publisher = async (topic, messages) => {
    for (const m of messages) sent.push({ topic, ...m });
  };

  async function insertEvent(type: string, payload: object) {
    const { rows } = await getPool().query<{ id: string }>(
      `INSERT INTO events (app_id, type, payload, idempotency_key, request_hash)
       VALUES ($1, $2, $3, $4, 'test') RETURNING id`,
      [appId, type, payload, randomUUID()],
    );
    await getPool().query(`INSERT INTO outbox (event_id) VALUES ($1)`, [rows[0]!.id]);
    return rows[0]!.id;
  }

  beforeAll(async () => {
    process.env.ALLOW_HTTP_ENDPOINTS = "true";
    process.env.ALLOW_PRIVATE_ENDPOINTS = "true";
    appId = (await createApp(`pipeline-${randomUUID()}`)).app.id;
    server = createServer(async (req, res) => {
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(c as Buffer);
      received.push({ headers: req.headers, body: Buffer.concat(chunks).toString() });
      if (delayMs) await new Promise((r) => setTimeout(r, delayMs));
      res.writeHead(respondWith).end();
    });
    await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
    baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  afterAll(async () => {
    server.close();
    await getPool().query(`DELETE FROM apps WHERE id = $1`, [appId]);
    await closePool();
  });

  beforeEach(() => {
    received.length = 0;
    sent.length = 0;
    respondWith = 200;
    delayMs = 0;
  });

  it("fans out only to matching, active, already-existing endpoints, and is idempotent", async () => {
    const pay = await createEndpoint(appId, { url: `${baseUrl}/pay`, event_types: ["payment.succeeded"] });
    const all = await createEndpoint(appId, { url: `${baseUrl}/all`, event_types: ["*"] });
    await createEndpoint(appId, { url: `${baseUrl}/orders`, event_types: ["order.created"] });
    const off = await createEndpoint(appId, { url: `${baseUrl}/off`, event_types: ["*"] });
    await getPool().query(`UPDATE endpoints SET status = 'disabled' WHERE id = $1`, [off.endpoint.id]);

    const eventId = await insertEvent("payment.succeeded", { amount: 5000 });
    await createEndpoint(appId, { url: `${baseUrl}/late`, event_types: ["*"] }); // created after the event

    expect(await fanOutEvent(eventId, memoryPublisher)).toBe(2);
    expect(await fanOutEvent(eventId, memoryPublisher)).toBe(2); // redelivered message: no new rows

    const { rows } = await getPool().query(`SELECT endpoint_id FROM deliveries WHERE event_id = $1`, [eventId]);
    expect(rows.map((r) => r.endpoint_id).sort()).toEqual([pay.endpoint.id, all.endpoint.id].sort());
    expect(sent.every((m) => m.topic === TOPICS.deliveries)).toBe(true);
    expect(new Set(sent.map((m) => m.key))).toEqual(new Set([pay.endpoint.id, all.endpoint.id]));

    await getPool().query(`DELETE FROM endpoints WHERE app_id = $1`, [appId]);
  });

  it("delivers a signed webhook and records the attempt", async () => {
    const { endpoint, secret } = await createEndpoint(appId, { url: `${baseUrl}/hook`, event_types: ["*"] });
    const eventId = await insertEvent("payment.succeeded", { order_id: "ORD1", amount: 5000 });
    await fanOutEvent(eventId, memoryPublisher);
    const deliveryId = sent[0]!.value.delivery_id as string;

    expect(await deliver(deliveryId)).toBe("success");

    expect(received).toHaveLength(1);
    const { headers, body } = received[0]!;
    expect(JSON.parse(body)).toMatchObject({ id: eventId, type: "payment.succeeded", data: { order_id: "ORD1" } });
    expect(headers["webhook-id"]).toBe(deliveryId);
    expect(
      verify(
        secret,
        {
          id: headers["webhook-id"] as string,
          timestamp: headers["webhook-timestamp"] as string,
          signature: headers["webhook-signature"] as string,
        },
        body,
      ),
    ).toBe(true);

    const d = await getPool().query(`SELECT * FROM deliveries WHERE id = $1`, [deliveryId]);
    expect(d.rows[0]).toMatchObject({ status: "success", attempt_count: 1, last_status_code: 200, locked_until: null });
    const a = await getPool().query(`SELECT * FROM delivery_attempts WHERE delivery_id = $1`, [deliveryId]);
    expect(a.rows).toHaveLength(1);

    // A redelivered Kafka message for a finished delivery does nothing.
    expect(await deliver(deliveryId)).toBe("skipped");
    expect(received).toHaveLength(1);

    await getPool().query(`DELETE FROM endpoints WHERE id = $1`, [endpoint.id]);
  });

  it("sends only once when the same delivery reaches several workers at the same time", async () => {
    const { endpoint } = await createEndpoint(appId, { url: `${baseUrl}/hook`, event_types: ["*"] });
    const eventId = await insertEvent("payment.succeeded", {});
    await fanOutEvent(eventId, memoryPublisher);
    delayMs = 200;

    const outcomes = await Promise.all(Array.from({ length: 5 }, () => deliver(sent[0]!.value.delivery_id)));
    expect(outcomes.filter((o) => o === "success")).toHaveLength(1);
    expect(outcomes.filter((o) => o === "skipped")).toHaveLength(4);
    expect(received).toHaveLength(1);

    await getPool().query(`DELETE FROM endpoints WHERE id = $1`, [endpoint.id]);
  });

  it("marks a failed attempt for retry with backoff", async () => {
    const { endpoint } = await createEndpoint(appId, { url: `${baseUrl}/hook`, event_types: ["*"] });
    const eventId = await insertEvent("payment.succeeded", {});
    await fanOutEvent(eventId, memoryPublisher);
    const deliveryId = sent[0]!.value.delivery_id as string;
    respondWith = 503;

    expect(await deliver(deliveryId)).toBe("failed");
    const { rows } = await getPool().query(
      `SELECT status, attempt_count, last_status_code, last_error,
              extract(epoch FROM next_attempt_at - now()) AS wait_s
       FROM deliveries WHERE id = $1`,
      [deliveryId],
    );
    expect(rows[0]).toMatchObject({ status: "failed", attempt_count: 1, last_status_code: 503, last_error: "HTTP 503" });
    expect(Number(rows[0].wait_s)).toBeGreaterThan(20); // 30 s ±20%
    expect(Number(rows[0].wait_s)).toBeLessThan(37);

    await getPool().query(`DELETE FROM endpoints WHERE id = $1`, [endpoint.id]);
  });

  it("treats an unreachable endpoint as a failed attempt, not a crash", async () => {
    const { endpoint } = await createEndpoint(appId, { url: "http://127.0.0.1:1/nothing", event_types: ["*"] });
    const eventId = await insertEvent("payment.succeeded", {});
    await fanOutEvent(eventId, memoryPublisher);

    expect(await deliver(sent[0]!.value.delivery_id)).toBe("failed");
    const { rows } = await getPool().query(`SELECT last_error FROM deliveries WHERE event_id = $1`, [eventId]);
    expect(rows[0].last_error).toMatch(/^request failed/);

    await getPool().query(`DELETE FROM endpoints WHERE id = $1`, [endpoint.id]);
  });

  it("outbox sweeper republishes events whose publish never happened", async () => {
    const eventId = await insertEvent("payment.succeeded", {});
    await getPool().query(`UPDATE outbox SET created_at = now() - interval '1 minute' WHERE event_id = $1`, [eventId]);

    // Other test files may leave unpublished rows too, so check this event specifically.
    await sweepOutbox({ olderThanMs: 30_000 }, memoryPublisher);
    expect(sent.some((m) => m.topic === TOPICS.events && m.value.event_id === eventId)).toBe(true);
    const { rows } = await getPool().query(`SELECT published_at FROM outbox WHERE event_id = $1`, [eventId]);
    expect(rows[0].published_at).not.toBeNull();
  });
});
