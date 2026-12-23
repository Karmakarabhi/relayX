import { withTransaction } from "./db.ts";
import { publish, TOPICS, type DeliveryMessage, type Publisher } from "./kafka.ts";

/** A pending delivery untouched for this long was lost (worker crash, failed publish). */
export const STALE_PENDING_SECONDS = 60;
/** Don't re-queue the same delivery again within this window; its message may still be in Kafka. */
export const REQUEUE_GUARD_SECONDS = 5 * 60;

/**
 * Runs every minute (EventBridge cron in AWS, a timer locally). Puts back on the
 * "deliveries" topic every delivery that should be attempted now:
 *   - failed deliveries whose next_attempt_at has passed (retries, circuit deferrals)
 *   - pending deliveries that were never processed
 * SKIP LOCKED lets several scheduler instances run at once without picking the same rows.
 */
export async function requeueDue({ limit = 500 }: { limit?: number } = {}, send: Publisher = publish): Promise<number> {
  return withTransaction(async (tx) => {
    const { rows } = await tx.query<{ id: string; endpoint_id: string }>(
      `SELECT id, endpoint_id FROM deliveries
       WHERE ((status = 'failed' AND next_attempt_at <= now())
           OR (status = 'pending' AND updated_at <= now() - make_interval(secs => $2)))
         AND (locked_until IS NULL OR locked_until < now())
         AND (requeued_at IS NULL OR requeued_at <= now() - make_interval(secs => $3))
       ORDER BY next_attempt_at NULLS FIRST
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [limit, STALE_PENDING_SECONDS, REQUEUE_GUARD_SECONDS],
    );
    if (rows.length === 0) return 0;

    await send(
      TOPICS.deliveries,
      rows.map((r) => ({ key: r.endpoint_id, value: { delivery_id: r.id } satisfies DeliveryMessage })),
    );
    await tx.query(`UPDATE deliveries SET requeued_at = now() WHERE id = ANY($1::uuid[])`, [rows.map((r) => r.id)]);
    return rows.length;
  });
}
