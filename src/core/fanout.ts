import { getPool } from "./db.ts";
import { publish, TOPICS, type DeliveryMessage, type Publisher } from "./kafka.ts";
import { log } from "./log.ts";

/**
 * Creates one delivery per active endpoint subscribed to the event's type (or "*"),
 * then queues every still-pending delivery on the "deliveries" topic.
 *
 * Safe to run any number of times for the same event:
 * the UNIQUE(event_id, endpoint_id) constraint stops duplicate rows, and re-queuing
 * pending deliveries covers a crash between the insert and the publish.
 * Endpoints created after the event are not included.
 */
export async function fanOutEvent(eventId: string, send: Publisher = publish): Promise<number> {
  const pool = getPool();

  const inserted = await pool.query(
    `INSERT INTO deliveries (event_id, endpoint_id, next_attempt_at)
     SELECT ev.id, ep.id, now()
     FROM events ev
     JOIN endpoints ep ON ep.app_id = ev.app_id
     WHERE ev.id = $1
       AND ep.status = 'active'
       AND ep.created_at <= ev.created_at
       AND ep.event_types && ARRAY[ev.type, '*']
     ON CONFLICT (event_id, endpoint_id) DO NOTHING`,
    [eventId],
  );

  const { rows } = await pool.query<{ id: string; endpoint_id: string }>(
    `SELECT id, endpoint_id FROM deliveries WHERE event_id = $1 AND status = 'pending'`,
    [eventId],
  );

  await send(
    TOPICS.deliveries,
    rows.map((r) => ({ key: r.endpoint_id, value: { delivery_id: r.id } satisfies DeliveryMessage })),
  );

  log("info", "fanout", { event_id: eventId, created: inserted.rowCount ?? 0, queued: rows.length });
  return rows.length;
}
