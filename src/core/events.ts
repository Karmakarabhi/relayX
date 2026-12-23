import { hashRequest } from "./crypto.ts";
import { getPool, withTransaction } from "./db.ts";
import { ApiError, notFound } from "./errors.ts";
import { errorMessage, log } from "./log.ts";
import { publishEventToKafka } from "./outbox.ts";
import type { PublishEventInput } from "./schemas.ts";

export interface EventRecord {
  id: string;
  type: string;
  payload: Record<string, unknown>;
  idempotency_key: string;
  created_at: Date;
}

const COLUMNS = "id, type, payload, idempotency_key, created_at";

/**
 * Stores an event and its outbox row in one transaction.
 * Replaying the same Idempotency-Key returns the original event (created = false);
 * reusing the key with a different body is rejected with 422.
 */
export async function publishEvent(
  appId: string,
  input: PublishEventInput,
  idempotencyKey: string,
): Promise<{ event: EventRecord; created: boolean }> {
  const requestHash = hashRequest(input.type, input.payload);

  const inserted = await withTransaction(async (tx) => {
    const { rows } = await tx.query<EventRecord>(
      `INSERT INTO events (app_id, type, payload, idempotency_key, request_hash)
       VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (app_id, idempotency_key) DO NOTHING
       RETURNING ${COLUMNS}`,
      [appId, input.type, input.payload, idempotencyKey, requestHash],
    );
    const event = rows[0];
    if (event) await tx.query(`INSERT INTO outbox (event_id) VALUES ($1)`, [event.id]);
    return event;
  });

  if (inserted) {
    try {
      await publishEventToKafka(inserted.id);
    } catch (err) {
      // The event is safely committed with an outbox row; the sweeper republishes it.
      log("warn", "kafka publish failed, outbox sweeper will retry", {
        event_id: inserted.id,
        error: errorMessage(err),
      });
    }
    return { event: inserted, created: true };
  }

  const { rows } = await getPool().query<EventRecord & { request_hash: string }>(
    `SELECT ${COLUMNS}, request_hash FROM events WHERE app_id = $1 AND idempotency_key = $2`,
    [appId, idempotencyKey],
  );
  const existing = rows[0];
  if (!existing) throw new Error("Idempotency conflict but no existing event found");
  if (existing.request_hash !== requestHash) {
    throw new ApiError(
      422,
      "idempotency_key_reused",
      "This Idempotency-Key was already used with a different request body",
    );
  }
  const { request_hash: _omit, ...event } = existing;
  return { event, created: false };
}

export async function getEvent(appId: string, id: string): Promise<EventRecord> {
  const { rows } = await getPool().query<EventRecord>(
    `SELECT ${COLUMNS} FROM events WHERE app_id = $1 AND id = $2`,
    [appId, id],
  );
  if (!rows[0]) throw notFound("Event");
  return rows[0];
}

export interface DeliveryRecord {
  id: string;
  endpoint_id: string;
  status: string;
  attempt_count: number;
  next_attempt_at: Date | null;
  last_status_code: number | null;
  last_error: string | null;
}

export async function listDeliveriesForEvent(appId: string, eventId: string): Promise<DeliveryRecord[]> {
  await getEvent(appId, eventId); // 404 if the event isn't this app's
  const { rows } = await getPool().query<DeliveryRecord>(
    `SELECT id, endpoint_id, status, attempt_count, next_attempt_at, last_status_code, last_error
     FROM deliveries WHERE event_id = $1 ORDER BY created_at`,
    [eventId],
  );
  return rows;
}
