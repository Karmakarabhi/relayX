-- RelayX initial schema

CREATE TABLE apps (
  id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  name          text NOT NULL,
  api_key_hash  text NOT NULL UNIQUE,
  created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE endpoints (
  id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  app_id       uuid NOT NULL REFERENCES apps(id) ON DELETE CASCADE,
  url          text NOT NULL,
  description  text,
  secret_enc   text NOT NULL,               -- AES-256-GCM encrypted signing secret
  event_types  text[] NOT NULL,             -- e.g. {payment.succeeded} or {*}
  status       text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled')),
  created_at   timestamptz NOT NULL DEFAULT now(),
  updated_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX endpoints_app_idx ON endpoints (app_id);
CREATE INDEX endpoints_event_types_idx ON endpoints USING gin (event_types);

CREATE TABLE events (
  id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  app_id           uuid NOT NULL REFERENCES apps(id) ON DELETE CASCADE,
  type             text NOT NULL,
  payload          jsonb NOT NULL,
  idempotency_key  text NOT NULL,
  request_hash     text NOT NULL,           -- detects key reuse with a different body
  created_at       timestamptz NOT NULL DEFAULT now(),
  UNIQUE (app_id, idempotency_key)
);
CREATE INDEX events_app_created_idx ON events (app_id, created_at DESC);

-- Transactional outbox: written in the same transaction as the event.
CREATE TABLE outbox (
  event_id      uuid PRIMARY KEY REFERENCES events(id) ON DELETE CASCADE,
  created_at    timestamptz NOT NULL DEFAULT now(),
  published_at  timestamptz
);
CREATE INDEX outbox_unpublished_idx ON outbox (created_at) WHERE published_at IS NULL;

CREATE TABLE deliveries (
  id                uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  event_id          uuid NOT NULL REFERENCES events(id) ON DELETE CASCADE,
  endpoint_id       uuid NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
  status            text NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'success', 'failed', 'dead')),
  attempt_count     int NOT NULL DEFAULT 0,
  next_attempt_at   timestamptz,
  last_status_code  int,
  last_error        text,
  created_at        timestamptz NOT NULL DEFAULT now(),
  updated_at        timestamptz NOT NULL DEFAULT now(),
  UNIQUE (event_id, endpoint_id)            -- makes fan-out idempotent
);
CREATE INDEX deliveries_due_idx ON deliveries (next_attempt_at) WHERE status = 'failed';
CREATE INDEX deliveries_dead_idx ON deliveries (endpoint_id) WHERE status = 'dead';

CREATE TABLE delivery_attempts (
  id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  delivery_id  uuid NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
  attempt_no   int NOT NULL,
  status_code  int,
  latency_ms   int,
  error        text,
  created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX delivery_attempts_delivery_idx ON delivery_attempts (delivery_id, attempt_no);

CREATE TABLE endpoint_health (
  endpoint_id           uuid PRIMARY KEY REFERENCES endpoints(id) ON DELETE CASCADE,
  consecutive_failures  int NOT NULL DEFAULT 0,
  circuit               text NOT NULL DEFAULT 'closed'
                        CHECK (circuit IN ('closed', 'open', 'half_open')),
  opened_at             timestamptz
);
