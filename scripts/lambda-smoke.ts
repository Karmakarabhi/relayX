/**
 * Runs the *bundled* Lambda handlers (dist/lambda, from `npm run bundle`) with the event shapes AWS
 * sends them (API Gateway HTTP API v2, Lambda Kafka trigger, EventBridge Scheduler), against local
 * Postgres and Kafka. Catches bundling and wiring mistakes before a real deploy.
 *
 *   npm run bundle && npm run smoke:lambda
 */
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { pathToFileURL } from "node:url";
import { verify } from "../src/core/signing.ts";

process.env.KAFKA_TOPIC_PREFIX = "smoke."; // stay off the topics a local worker reads
process.env.ALLOW_HTTP_ENDPOINTS = "true";
process.env.ALLOW_PRIVATE_ENDPOINTS = "true";

const { createApp } = await import("../src/core/apps.ts");
const { getPool } = await import("../src/core/db.ts");

type Handler = (event: unknown, context?: unknown) => Promise<any>;
const load = async (name: string): Promise<Handler> =>
  (await import(pathToFileURL(`dist/lambda/${name}.mjs`).href)).handler;

let failures = 0;
function check(label: string, ok: boolean, detail = "") {
  console.log(`${ok ? "PASS" : "FAIL"}  ${label}${detail ? `  (${detail})` : ""}`);
  if (!ok) failures++;
}

/** An API Gateway HTTP API (payload v2.0) event, as API Gateway sends it to the Lambda. */
function httpEvent(method: string, path: string, apiKey: string, body?: unknown, headers: Record<string, string> = {}) {
  return {
    version: "2.0",
    routeKey: "$default",
    rawPath: path,
    rawQueryString: "",
    headers: { authorization: `Bearer ${apiKey}`, "content-type": "application/json", host: "api.example.com", ...headers },
    requestContext: {
      accountId: "123456789012",
      apiId: "smoke",
      domainName: "api.example.com",
      domainPrefix: "api",
      http: { method, path, protocol: "HTTP/1.1", sourceIp: "203.0.113.1", userAgent: "smoke" },
      requestId: randomUUID(),
      routeKey: "$default",
      stage: "$default",
      time: new Date().toUTCString(),
      timeEpoch: Date.now(),
    },
    body: body === undefined ? undefined : JSON.stringify(body),
    isBase64Encoded: false,
  };
}

/** A Lambda Kafka trigger event (self-managed Kafka): base64 values grouped by topic-partition. */
function kafkaEvent(topic: string, values: unknown[]) {
  return {
    eventSource: "SelfManagedKafka",
    bootstrapServers: "localhost:19092",
    records: {
      [`${topic}-0`]: values.map((v, i) => ({
        topic,
        partition: 0,
        offset: i,
        timestamp: Date.now(),
        timestampType: "CREATE_TIME",
        key: null,
        value: Buffer.from(JSON.stringify(v)).toString("base64"),
        headers: [],
      })),
    },
  };
}

// ---- a receiver for the webhook ----
const received: { headers: Record<string, string | string[] | undefined>; body: string }[] = [];
const server = createServer(async (req, res) => {
  let body = "";
  for await (const chunk of req) body += chunk;
  received.push({ headers: req.headers, body });
  res.writeHead(200).end();
});
await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
const receiverUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}/hook`;

const { app, apiKey } = await createApp(`smoke-${randomUUID()}`);
const db = getPool();

try {
  const api = await load("api");
  const fanout = await load("fanout");
  const delivery = await load("delivery");
  const retryScheduler = await load("retry-scheduler");
  const outboxSweeper = await load("outbox-sweeper");

  // API: create an endpoint
  const created = await api(httpEvent("POST", "/v1/endpoints", apiKey, { url: receiverUrl, event_types: ["*"] }), {});
  const endpoint = JSON.parse(created.body);
  check("api: POST /v1/endpoints → 201", created.statusCode === 201, `got ${created.statusCode}`);

  // API: publish an event (the bundle also publishes it to Kafka)
  const published = await api(
    httpEvent("POST", "/v1/events", apiKey, { type: "payment.succeeded", payload: { order_id: "SMOKE1" } }, {
      "idempotency-key": randomUUID(),
    }),
    {},
  );
  const event = JSON.parse(published.body);
  check("api: POST /v1/events → 202", published.statusCode === 202, `got ${published.statusCode}`);

  const outbox = await db.query(`SELECT published_at FROM outbox WHERE event_id = $1`, [event.id]);
  check("api: event published to Kafka (outbox marked)", outbox.rows[0]?.published_at != null);

  const unauthorized = await api(httpEvent("GET", "/v1/endpoints", "wrong-key"), {});
  check("api: bad API key → 401", unauthorized.statusCode === 401, `got ${unauthorized.statusCode}`);

  // Fan-out, invoked the way the Kafka trigger invokes it
  await fanout(kafkaEvent("smoke.events", [{ event_id: event.id }]));
  const d = await db.query<{ id: string }>(`SELECT id FROM deliveries WHERE event_id = $1`, [event.id]);
  check("fanout: created the delivery", d.rows.length === 1);

  // Delivery
  await delivery(kafkaEvent("smoke.deliveries", [{ delivery_id: d.rows[0]!.id }]));
  const status = await db.query(`SELECT status, attempt_count FROM deliveries WHERE id = $1`, [d.rows[0]!.id]);
  check("delivery: status success", status.rows[0]?.status === "success", JSON.stringify(status.rows[0]));
  const hit = received[0];
  const signed =
    !!hit &&
    verify(
      endpoint.secret,
      {
        id: hit.headers["webhook-id"] as string,
        timestamp: hit.headers["webhook-timestamp"] as string,
        signature: hit.headers["webhook-signature"] as string,
      },
      hit.body,
    );
  check("delivery: receiver got a correctly signed webhook", received.length === 1 && signed);

  // Scheduled functions, invoked the way EventBridge Scheduler invokes them
  const scheduled = { "detail-type": "Scheduled Event", source: "aws.scheduler", detail: {} };
  const r1 = await retryScheduler(scheduled);
  check("retry-scheduler: ran", typeof r1?.requeued === "number", JSON.stringify(r1));
  const r2 = await outboxSweeper(scheduled);
  check("outbox-sweeper: ran", typeof r2?.republished === "number", JSON.stringify(r2));
} catch (err) {
  console.error(err);
  failures++;
} finally {
  await db.query(`DELETE FROM apps WHERE id = $1`, [app.id]);
  server.close();
}

console.log(failures ? `\n${failures} check(s) failed` : "\nAll bundled Lambda handlers work");
process.exit(failures ? 1 : 0); // bundles keep their own DB pools and Kafka producers open, as on Lambda
