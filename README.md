# RelayX

A distributed webhook delivery platform. Your app publishes an event once; RelayX delivers it to every subscribed endpoint, retrying failures, isolating slow endpoints, signing every request and parking undeliverable events in a dead-letter queue.

Built with TypeScript, Kafka, Postgres and AWS Lambda. Full design and roadmap: [PLAN.md](PLAN.md).

## Status

Weeks 1–4 of 6 done: API, idempotency, transactional outbox, Kafka fan-out, signed delivery, retries with backoff, per-endpoint circuit breaker, dead-letter queue with replay, SSRF protection, AWS infrastructure (SST) and CI/CD. Deploying: see [DEPLOY.md](DEPLOY.md).

## How an event flows

```
POST /v1/events ──▶ Postgres (event + outbox, one transaction) ──▶ Kafka "events"
   ──▶ fan-out: 1 delivery row per subscribed endpoint ──▶ Kafka "deliveries" (key = endpoint_id)
   ──▶ delivery worker: signed POST, 10 s timeout ──▶ success, or failed + next_attempt_at
   ──▶ retry scheduler (every minute) re-queues due retries ──▶ after 8 attempts: dead + "deliveries.dlq"
```

## When an endpoint fails

| Situation | What RelayX does |
|---|---|
| Error, timeout or non-2xx | Retries after 30s, 2m, 10m, 30m, 1h, 3h, 6h, 12h (±20% jitter) |
| 5 failures in a row | Opens the endpoint's circuit: stops calling it for 5 min, then sends one probe |
| Probe succeeds | Closes the circuit; deferred deliveries go out immediately |
| 8 attempts used | Marks the delivery `dead` and publishes it to `deliveries.dlq` |
| Endpoint fixed | `POST /v1/endpoints/:id/replay-dead` re-sends all its dead deliveries |
| Endpoint disabled | Its pending deliveries go `dead`; replay them after re-enabling |
| URL points at a private network | Rejected at registration, and blocked again at connect time |

## Run locally

Requires Node 22.22+ (runs TypeScript directly, no build step) and Docker.

```bash
npm install
cp .env.example .env
npm run gen:key            # paste the output into ENCRYPTION_KEY in .env
npm run db:up              # Postgres, Redpanda (Kafka) and Redpanda Console on http://localhost:18080
npm run migrate
npm run kafka:topics       # events (6 partitions), deliveries (12), deliveries.dlq (3)
npm run seed -- "Demo Payments App"   # prints an API key, shown once
```

Then, in three terminals:

```bash
npm run dev        # API on http://localhost:3000
npm run worker     # fan-out + delivery consumers, retry scheduler, outbox sweeper (stands in for the Lambdas)
npm run receiver   # a test endpoint on http://localhost:4000 that verifies signatures
```

## Try it

```bash
export KEY=rx_...   # from npm run seed

# 1. Subscribe the test receiver. Copy the "secret" from the response.
curl -s localhost:3000/v1/endpoints \
  -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -d '{"url":"http://localhost:4000/hooks","event_types":["payment.succeeded"]}'

# 2. Restart the receiver with that secret so it checks signatures:
#    RECEIVER_SECRET=whsec_... npm run receiver

# 3. Publish an event
curl -s localhost:3000/v1/events \
  -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay_123" \
  -d '{"type":"payment.succeeded","payload":{"order_id":"ORD123","amount":5000}}'

# 4. See the delivery
curl -s localhost:3000/v1/events/<event_id>/deliveries -H "Authorization: Bearer $KEY"
```

The receiver prints `signature=valid`. Run it with `RECEIVER_MODE=fail` (always 500) or `RECEIVER_MODE=slow` (15 s, longer than the timeout) to see failures recorded. A slow endpoint doesn't delay deliveries to other endpoints.

`ALLOW_HTTP_ENDPOINTS=true` and `ALLOW_PRIVATE_ENDPOINTS=true` in `.env` permit `http://localhost` URLs for local testing only. Never set them in production: the second one turns off SSRF protection.

## What receivers get

```
POST <endpoint url>
content-type: application/json
webhook-id: <delivery id, same on every retry: use it to dedupe>
webhook-timestamp: <unix seconds>
webhook-signature: v1,<base64 HMAC-SHA256>

{"id":"<event id>","type":"payment.succeeded","timestamp":"...","data":{...}}
```

Signatures follow the [Standard Webhooks](https://www.standardwebhooks.com) spec, so receivers can verify them with its libraries. See `verify()` in [src/core/signing.ts](src/core/signing.ts).

## Tests

```bash
npm test                 # unit tests always; integration tests when DATABASE_URL is set
npm run typecheck        # app code
npm run typecheck:infra  # sst.config.ts (run `npx sst install` once first)
npm run bundle && npm run smoke:lambda   # bundle the Lambdas and run the bundles locally
```

CI runs all of these on every push ([.github/workflows/ci.yml](.github/workflows/ci.yml)).

## API

| Method | Path | |
|---|---|---|
| POST | `/v1/endpoints` | Create; response includes the signing secret (shown once) |
| GET | `/v1/endpoints` · `/v1/endpoints/:id` | List / read |
| PATCH · DELETE | `/v1/endpoints/:id` | Update (`url`, `event_types`, `description`, `status`) / delete |
| POST | `/v1/endpoints/:id/rotate-secret` | New signing secret |
| POST | `/v1/events` | Publish. `Idempotency-Key` header required. `202` |
| GET | `/v1/events/:id` · `/v1/events/:id/deliveries` | Event and its deliveries |
| GET | `/v1/deliveries?status=dead&endpoint_id=&limit=&before=` | List deliveries, newest first (`status=dead` is the DLQ) |
| GET | `/v1/deliveries/:id` | One delivery with every attempt |
| POST | `/v1/deliveries/:id/replay` | Re-send a dead or failed delivery |
| POST | `/v1/endpoints/:id/replay-dead` | Re-send all dead deliveries of an endpoint |

Errors use one shape: `{ "error": { "code": "...", "message": "...", "details": ... } }`.

## Code map

| Path | |
|---|---|
| `src/core/` | All logic: events, outbox, fanout, delivery, scheduler, circuit, ssrf, http, signing, backoff, kafka |
| `src/functions/*/handler.ts` | Thin AWS Lambda entry points (API, fan-out, delivery, retry scheduler, outbox sweeper) |
| `src/local/` | Local API server, worker (Kafka consumers) and test receiver |
| `db/migrations/` | SQL migrations, applied by `npm run migrate` |
| `sst.config.ts` | AWS infrastructure: API Gateway, 5 Lambdas, Kafka triggers, schedules |
