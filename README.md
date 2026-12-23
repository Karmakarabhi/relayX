# RelayX

A distributed webhook delivery platform. Your app publishes an event once; RelayX delivers it to every subscribed endpoint, retrying failures, isolating slow endpoints, signing every request and parking undeliverable events in a dead-letter queue.

Built with TypeScript, Kafka, Postgres and AWS Lambda. Full design and roadmap: [PLAN.md](PLAN.md).

## Status

Week 1 of 6: endpoints API, events API with idempotency keys, transactional outbox. Kafka delivery comes in Week 2.

## Run locally

Requires Node 20.12+ and Docker.

```bash
npm install
cp .env.example .env
npm run gen:key            # paste the output into ENCRYPTION_KEY in .env
npm run db:up              # Postgres + Redpanda (Kafka) + Redpanda Console on :8080
npm run migrate
npm run seed -- "Demo Payments App"   # prints an API key, shown once
npm run dev                # API on http://localhost:3000
```

## Try it

```bash
export KEY=rx_...   # from npm run seed

# Subscribe an endpoint
curl -s localhost:3000/v1/endpoints \
  -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -d '{"url":"https://example.com/hooks","event_types":["payment.succeeded"]}'

# Publish an event (run it twice: the second call returns the same event)
curl -si localhost:3000/v1/events \
  -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay_123" \
  -d '{"type":"payment.succeeded","payload":{"order_id":"ORD123","amount":5000}}'
```

## Tests

```bash
npm test          # unit tests always; integration tests when DATABASE_URL is set
npm run typecheck
```

## API (so far)

| Method | Path | |
|---|---|---|
| POST | `/v1/endpoints` | Create; response includes the signing secret (shown once) |
| GET | `/v1/endpoints` · `/v1/endpoints/:id` | List / read |
| PATCH · DELETE | `/v1/endpoints/:id` | Update (`url`, `event_types`, `description`, `status`) / delete |
| POST | `/v1/endpoints/:id/rotate-secret` | New signing secret |
| POST | `/v1/events` | Publish. `Idempotency-Key` header required. `202` |
| GET | `/v1/events/:id` · `/v1/events/:id/deliveries` | Event and its deliveries |

Errors use one shape: `{ "error": { "code": "...", "message": "...", "details": ... } }`.
