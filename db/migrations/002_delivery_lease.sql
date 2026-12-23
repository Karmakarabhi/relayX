-- A short lease on a delivery while a worker is sending it.
-- Kafka is at-least-once, so the same delivery message can reach two workers at once;
-- only the worker that claims the lease makes the HTTP call.
ALTER TABLE deliveries ADD COLUMN locked_until timestamptz;
