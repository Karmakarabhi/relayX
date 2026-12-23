# RelayX: Build Plan

Distributed webhook delivery platform. Apps publish events; RelayX delivers them to every subscribed endpoint, with retries, isolation, signing and a dead-letter queue.

## 1. Scope

**In (v1):** publish API, endpoint subscriptions, fan-out, retries with exponential backoff, per-endpoint circuit breaker, DLQ + replay, HMAC signing, dashboard, chaos receiver.

**Out (v1):** billing, multi-region, ordered delivery, app-creation UI (apps are created with `npm run seed`).

## 2. Stack

| Layer | Choice |
|---|---|
| Language | TypeScript (Node 20+) |
| HTTP framework | Hono (same app runs on Lambda and locally on Node) |
| API + workers | AWS Lambda + API Gateway, deployed with SST |
| Database | Postgres (Neon serverless in the cloud, Docker locally) |
| Queue | Kafka (Confluent Cloud or Redpanda Serverless; Redpanda in Docker locally) |
| Scheduler | EventBridge cron → Lambda, every minute |
| Dashboard | Next.js on Vercel |
| Testing | Vitest, k6 |
| CI/CD | GitHub Actions |

## 3. Architecture

```
Producer ──POST /v1/events──▶ [API Lambda] ──tx: event + outbox──▶ Postgres
                                   │ publish after commit
                                   ▼
                           Kafka: events ──▶ [Fan-out Lambda]
                                                │ 1 delivery row per matching endpoint
                                                ▼
                           Kafka: deliveries (key = endpoint_id) ──▶ [Delivery Lambda] ──POST──▶ Endpoint
                                                ▲                         │ fail → schedule retry
                                                │                         │ too many → DLQ
                           [Retry Scheduler Lambda] ◀── due retries in Postgres
                           [Outbox Sweeper Lambda]  ──▶ republishes events stuck unpublished
```

## 4. Database

See [db/migrations/001_init.sql](db/migrations/001_init.sql): `apps`, `endpoints`, `events`, `outbox`, `deliveries`, `delivery_attempts`, `endpoint_health`.

## 5. API

Auth on every `/v1` call: `Authorization: Bearer <api_key>`.

| Method | Path | Purpose | Week |
|---|---|---|---|
| POST | `/v1/endpoints` | Register URL + event types; returns signing secret | 1 ✅ |
| GET | `/v1/endpoints`, `/v1/endpoints/:id` | List / read | 1 ✅ |
| PATCH/DELETE | `/v1/endpoints/:id` | Update / delete | 1 ✅ |
| POST | `/v1/endpoints/:id/rotate-secret` | New signing secret | 1 ✅ |
| POST | `/v1/events` | Publish (`Idempotency-Key` header required) → `202` | 1 ✅ |
| GET | `/v1/events/:id`, `/v1/events/:id/deliveries` | Event + delivery status | 1 ✅ |
| GET | `/v1/deliveries?status=dead` | DLQ list | 3 |
| POST | `/v1/deliveries/:id/replay` | Re-queue a dead delivery | 3 |

## 6. Kafka topics

| Topic | Key | Partitions | Consumer |
|---|---|---|---|
| `events` | event_id | 6 | Fan-out |
| `deliveries` | endpoint_id | 12 | Delivery worker |
| `deliveries.dlq` | endpoint_id | 3 | Alerting / logging |

## 7. Core flows

**Publish (API):** validate → one transaction inserts `events` + `outbox` (idempotency-key conflict returns the existing event; same key with a different body → `422`) → publish to `events` → mark `outbox.published_at` → `202`.

**Outbox sweeper (cron, 1 min):** republish `outbox` rows unpublished for more than 30 s.

**Fan-out:** find active endpoints subscribed to the type (or `*`) → `INSERT deliveries … ON CONFLICT DO NOTHING` → publish one message per delivery to `deliveries`.

**Delivery worker:**
1. Load delivery; skip if `success`/`dead` (idempotent).
2. Circuit `open` → reschedule without calling.
3. Sign, POST with 10 s timeout. Process each Kafka batch concurrently (`Promise.allSettled`) so one slow endpoint doesn't stall the batch.
4. Record a `delivery_attempts` row.
5. 2xx → `success`, reset health. Else `attempt_count++`, `next_attempt_at = now + backoff`; after 8 attempts → `dead` + DLQ.

**Retry scheduler (cron, 1 min):**
```sql
SELECT id FROM deliveries
WHERE status = 'failed' AND next_attempt_at <= now()
LIMIT 500 FOR UPDATE SKIP LOCKED;
```
→ republish to `deliveries`.

**Backoff:** 30s → 2m → 10m → 30m → 1h → 3h → 6h → 12h, ±20% jitter (~22 h total).

**Circuit breaker:** 5 consecutive failures → `open` for 5 min → `half_open` (one probe) → success closes, failure reopens.

## 8. Security

- **Signing** (Standard Webhooks style):
  ```
  webhook-id: <delivery_id>
  webhook-timestamp: <unix seconds>
  webhook-signature: v1,<base64(HMAC_SHA256(secret, id.timestamp.body))>
  ```
  Receivers reject timestamps older than 5 minutes.
- **SSRF:** resolve DNS before each call, block private/loopback/link-local ranges (`10.x`, `127.x`, `169.254.x`, `::1`, …). HTTPS only in production.
- **Secrets:** API keys stored as SHA-256 hashes; signing secrets AES-256-GCM encrypted at rest.

## 9. Repo structure

```
relayx/
├─ src/core/             # business logic: db, crypto, endpoints, events, outbox, fanout, delivery, signing, backoff, kafka
├─ src/functions/        # thin Lambda handlers
│   ├─ api/  fanout/  delivery/  (later: retry-scheduler/ outbox-sweeper/)
├─ src/local/            # local API server, Kafka worker, test receiver
├─ chaos-receiver/       # (Week 5) healthy | slow | flaky | 500 | down
├─ dashboard/            # (Week 5) Next.js
├─ db/migrations/
├─ scripts/              # migrate, seed
├─ load-tests/           # (Week 6) k6
├─ test/
├─ docker-compose.yml
└─ sst.config.ts         # (Week 4)
```

## 10. Milestones

| Week | Deliverable | Status |
|---|---|---|
| 1 | docker-compose, migrations, endpoints + events API, idempotency, outbox | ✅ |
| 2 | Kafka producer, fan-out consumer, delivery worker (happy path), signing, outbox sweeper | ✅ |
| 3 | Retries + scheduler, circuit breaker, DLQ + replay, SSRF guard | |
| 4 | Deploy with SST, Kafka → Lambda triggers, CI/CD | |
| 5 | Chaos receiver, dashboard | |
| 6 | k6 + chaos tests, metrics, README with diagram, numbers and demo GIF | |

### Notes carried into Week 3

- The retry scheduler must also re-queue `pending` deliveries older than a minute: a worker can crash after claiming a delivery's lease (it expires after 30 s) or a fan-out publish can fail after the rows are inserted.
- Deliveries for a disabled endpoint are currently left `pending`; decide whether disabling cancels them or pauses them.
- On a delivery that becomes `dead`, publish it to `deliveries.dlq`.

### Decisions made in Week 2

- **Kafka client:** `@platformatic/kafka` (pure JavaScript, maintained). `kafkajs` is unmaintained since 2023; the Confluent client needs a native library built for Lambda's Linux.
- **No `tsx`:** it loaded a second copy of a Kafka-client dependency and broke the client. Node 22.22+ runs the TypeScript directly; imports use `.ts` extensions and `erasableSyntaxOnly` keeps the code runnable.
- **Delivery lease** (`deliveries.locked_until`, migration 002): Kafka is at-least-once, so two workers can get the same delivery; only the one holding the lease sends it.
- **Messages carry IDs only** (`event_id`, `delivery_id`); Postgres is the source of truth, so a replayed message can't send stale data.

## 11. Tests that prove it works

| Test | Pass condition |
|---|---|
| Same `Idempotency-Key` × 50 | 1 event |
| 10k events → 5 endpoints, 1 down | Healthy endpoints' p95 unchanged |
| Down endpoint recovers | 100% delivered, 0 lost |
| Kill delivery worker mid-load | No duplicate `success`, nothing stuck |
| Endpoint always 500 | `dead` after 8 attempts; replay works |
| URL `http://169.254.169.254` | Rejected |

## 12. Metrics

Delivery success rate, p50/p95 delivery latency, retry backlog, DLQ count, Kafka consumer lag, open circuits. Structured JSON logs → CloudWatch.

## 13. Resume line

> Built **RelayX**, a serverless webhook delivery platform (AWS Lambda, Kafka, Postgres) delivering **X events/s at p95 Y ms**, with a transactional outbox, idempotent consumers, exponential-backoff retries, per-endpoint circuit breakers, a DLQ with replay and HMAC signing. Zero events lost under failure-injection tests.
