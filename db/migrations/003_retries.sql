-- When the retry scheduler last re-queued a delivery. Stops it from re-publishing the same
-- due delivery every minute while the message waits in Kafka.
ALTER TABLE deliveries ADD COLUMN requeued_at timestamptz;

-- Finds pending deliveries that were never processed (worker crash, lost publish).
CREATE INDEX deliveries_stale_pending_idx ON deliveries (updated_at) WHERE status = 'pending';

-- Listing deliveries by status (e.g. the DLQ view), newest first.
CREATE INDEX deliveries_status_created_idx ON deliveries (status, created_at DESC);
