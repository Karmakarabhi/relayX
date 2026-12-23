import { getPool, withTransaction } from "./db.ts";
import { publish, TOPICS, type EventMessage, type Publisher } from "./kafka.ts";

/** Publishes one event to Kafka and marks its outbox row as published. */
export async function publishEventToKafka(eventId: string, send: Publisher = publish): Promise<void> {
  const value: EventMessage = { event_id: eventId };
  await send(TOPICS.events, [{ key: eventId, value }]);
  await getPool().query(`UPDATE outbox SET published_at = now() WHERE event_id = $1`, [eventId]);
}

/**
 * Republishes events whose outbox row is still unpublished after `olderThanMs`
 * (the API crashed or Kafka was down right after the commit).
 * SKIP LOCKED lets several sweepers run at once without double-publishing a row.
 */
export async function sweepOutbox(
  { olderThanMs = 30_000, limit = 500 }: { olderThanMs?: number; limit?: number } = {},
  send: Publisher = publish,
): Promise<number> {
  return withTransaction(async (tx) => {
    const { rows } = await tx.query<{ event_id: string }>(
      `SELECT event_id FROM outbox
       WHERE published_at IS NULL AND created_at < now() - make_interval(secs => $1)
       ORDER BY created_at
       LIMIT $2
       FOR UPDATE SKIP LOCKED`,
      [olderThanMs / 1000, limit],
    );
    if (rows.length === 0) return 0;
    await send(
      TOPICS.events,
      rows.map((r) => ({ key: r.event_id, value: { event_id: r.event_id } satisfies EventMessage })),
    );
    await tx.query(`UPDATE outbox SET published_at = now() WHERE event_id = ANY($1::uuid[])`, [
      rows.map((r) => r.event_id),
    ]);
    return rows.length;
  });
}
