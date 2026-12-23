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
| GET | `/v1/deliveries?status=&endpoint_id=&limit=&before=` | List deliveries (`status=dead` is the DLQ) | 3 ✅ |
| GET | `/v1/deliveries/:id` | One delivery with its attempt history | 3 ✅ |
| POST | `/v1/deliveries/:id/replay` | Re-send a dead/failed delivery with a fresh retry budget | 3 ✅ |
| POST | `/v1/endpoints/:id/replay-dead` | Replay all dead deliveries of an endpoint | 3 ✅ |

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
1. Claim a 30 s lease, only if the delivery is due (`pending`, or `failed` with `next_attempt_at` reached). Otherwise skip: duplicates and early messages do nothing.
2. Endpoint disabled → `dead` + DLQ (replayable once re-enabled).
3. Circuit `open` → `deferred`: rescheduled for after the cooldown without calling the endpoint or using an attempt.
4. Sign, POST with 10 s timeout through the SSRF-guarded client. Each Kafka batch is processed concurrently so one slow endpoint doesn't stall the batch.
5. Record a `delivery_attempts` row and the circuit result.
6. 2xx → `success`. Else `attempt_count++`, `next_attempt_at = now + backoff`; after 8 attempts → `dead` + DLQ.

**Retry scheduler (cron, 1 min):** re-queues `failed` deliveries whose `next_attempt_at` passed and `pending` ones untouched for 60 s (lost to a crash), skipping any re-queued in the last 5 min (`requeued_at`).
```sql
SELECT id FROM deliveries
WHERE ((status = 'failed' AND next_attempt_at <= now())
    OR (status = 'pending' AND updated_at <= now() - interval '60 seconds'))
  AND (locked_until IS NULL OR locked_until < now())
  AND (requeued_at IS NULL OR requeued_at <= now() - interval '5 minutes')
LIMIT 500 FOR UPDATE SKIP LOCKED;
```

**Backoff:** 30s → 2m → 10m → 30m → 1h → 3h → 6h → 12h, ±20% jitter (~22 h total).

**Circuit breaker:** 5 consecutive failures → `open` for 5 min → `half_open` (exactly one probe; another may start if it hangs for 60 s) → success closes it and makes deferred deliveries due immediately; failure reopens it. Re-enabling an endpoint or changing its URL resets it.

## 8. Security

- **Signing** (Standard Webhooks style):
  ```
  webhook-id: <delivery_id>
  webhook-timestamp: <unix seconds>
  webhook-signature: v1,<base64(HMAC_SHA256(secret, id.timestamp.body))>
  ```
  Receivers reject timestamps older than 5 minutes.
- **SSRF:** API rejects private/reserved IP literals, internal names (`localhost`, `*.internal`, `*.local`) and credentials in URLs. At send time, a custom DNS lookup checks every resolved address as the socket connects (defeats DNS rebinding), IP literals are checked directly, and redirects are never followed. Blocked: `0/8`, `10/8`, `100.64/10`, `127/8`, `169.254/16`, `172.16/12`, `192.168/16`, multicast/reserved, `::1`, `fc00::/7`, `fe80::/10`, and IPv4-mapped forms of all these. HTTPS only in production. `ALLOW_PRIVATE_ENDPOINTS=true` turns it off for local development.
- **Secrets:** API keys stored as SHA-256 hashes; signing secrets AES-256-GCM encrypted at rest.

## 9. Repo structure

```
relayx/
├─ src/core/             # business logic: db, crypto, endpoints, events, outbox, fanout, delivery, signing, backoff, kafka
├─ src/functions/        # thin Lambda handlers
│   ├─ api/  fanout/  delivery/  retry-scheduler/  outbox-sweeper/
├─ src/local/            # local API server, Kafka worker, test receiver
├─ chaos-receiver/       # (Week 5) healthy | slow | flaky | 500 | down
├─ dashboard/            # (Week 5) Next.js
├─ db/migrations/
├─ scripts/              # migrate, seed
├─ load-tests/           # (Week 6) k6
├─ test/
├─ docker-compose.yml
├─ sst.config.ts         # AWS infrastructure (SST)
├─ esbuild-plugins.mjs   # bundling fix shared by SST and scripts/bundle.mjs
├─ DEPLOY.md             # step-by-step deploy + CI/CD setup
└─ .github/workflows/ci.yml
```

## 10. Milestones

| Week | Deliverable | Status |
|---|---|---|
| 1 | docker-compose, migrations, endpoints + events API, idempotency, outbox | ✅ |
| 2 | Kafka producer, fan-out consumer, delivery worker (happy path), signing, outbox sweeper | ✅ |
| 3 | Retries + scheduler, circuit breaker, DLQ + replay, SSRF guard | ✅ |
| 4 | Deploy with SST, Kafka → Lambda triggers, CI/CD | ✅ built and verified locally; first AWS deploy waits on accounts (DEPLOY.md) |
| 5 | Chaos receiver, dashboard | |
| 6 | k6 + chaos tests, metrics, README with diagram, numbers and demo GIF | |

### Notes carried into Week 5

- After the first real deploy, check the Kafka triggers reach `Enabled` and watch the first cold starts (bundles are 2–3 MB; enable minify if cold starts are slow).
- `nodejs.plugins` in SST is marked internal in its source; if an SST upgrade drops it, the fallback is to vendor the wasm-utils bundled file via an import alias in our own code.
- Dashboard (Week 5) needs read endpoints that exist already: `/v1/deliveries`, `/v1/deliveries/:id`, `/v1/events/:id/deliveries`.

### Decisions made in Week 4

- **SST v4 + raw Pulumi for Kafka:** SST has no Kafka component, so the triggers are `aws.lambda.EventSourceMapping` (self-managed Kafka, SASL from a Secrets Manager secret).
- **Lambda: Node 24, arm64, ESM bundles.** Timeouts: API 15 s, fan-out 30 s, delivery 25 s (under the 30 s lease, over the 10 s HTTP timeout), cron jobs 60 s. `DB_POOL_MAX=5` with Neon's pooled URL.
- **Bundles are smoke-tested before deploy** (`npm run bundle && npm run smoke:lambda`): the bundled handlers are invoked with API Gateway, Kafka trigger and Scheduler event shapes against local Postgres + Kafka. This caught a crash that would have hit every Lambda: the Kafka client loads `native.wasm` from disk, which bundling breaks. Fixed with an esbuild plugin (shared by SST and the local bundle script) that swaps in the variant with the wasm embedded.
- **CI deploys via GitHub OIDC** (no stored AWS keys). Migrations and topic creation run before `sst deploy`, so migrations must stay additive. The deploy job is skipped until `AWS_DEPLOY_ROLE_ARN` is set.
- **Scripts use `--env-file-if-exists`,** so they run in CI without a `.env` file.
- **Deployed stages never set the `ALLOW_*` flags:** https only, SSRF protection always on.

### Decisions made in Week 3

- **Disabling an endpoint cancels** its outstanding deliveries (they go `dead` with "endpoint disabled"); after re-enabling, `replay-dead` sends them. Pausing forever would leave deliveries stuck with no end.
- **Due check in the claim:** a duplicate Kafka message can't retry a delivery before its backoff ends (a Week 2 bug, found while building retries).
- **Circuit deferrals don't use attempts,** so an outage doesn't burn every delivery's retry budget. When a probe succeeds, deferred deliveries become due at once instead of waiting their old schedule (found in the live outage test: recovery took ~90 s before, seconds after).
- **SSRF at connect time with undici:** checking DNS before the request leaves a gap (DNS rebinding); the lookup hook checks the exact addresses the socket uses.
- **Replay resets the retry budget but keeps history:** attempt numbers continue, so the timeline shows every attempt ever made.
- **Topic prefix (`KAFKA_TOPIC_PREFIX`):** tests use `test.` topics, so a local worker can run while tests do; deployed stages can share a cluster.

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
