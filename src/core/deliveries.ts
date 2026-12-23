import { getPool } from "./db.ts";
import { ApiError, notFound } from "./errors.ts";
import { publish, TOPICS, type DeliveryMessage, type Publisher } from "./kafka.ts";
import { errorMessage, log } from "./log.ts";
import type { ListDeliveriesQuery } from "./schemas.ts";

export interface DeliveryView {
  id: string;
  event_id: string;
  endpoint_id: string;
  event_type: string;
  status: string;
  attempt_count: number;
  next_attempt_at: Date | null;
  last_status_code: number | null;
  last_error: string | null;
  created_at: Date;
  updated_at: Date;
}

export interface AttemptView {
  attempt_no: number;
  status_code: number | null;
  latency_ms: number | null;
  error: string | null;
  created_at: Date;
}

const VIEW_COLUMNS = `d.id, d.event_id, d.endpoint_id, ev.type AS event_type, d.status, d.attempt_count,
  d.next_attempt_at, d.last_status_code, d.last_error, d.created_at, d.updated_at`;

/** Newest first. Page with `before` = the last item's created_at. */
export async function listDeliveries(appId: string, q: ListDeliveriesQuery): Promise<DeliveryView[]> {
  const { rows } = await getPool().query<DeliveryView>(
    `SELECT ${VIEW_COLUMNS}
     FROM deliveries d JOIN events ev ON ev.id = d.event_id
     WHERE ev.app_id = $1
       AND ($2::text IS NULL OR d.status = $2)
       AND ($3::uuid IS NULL OR d.endpoint_id = $3)
       AND ($4::timestamptz IS NULL OR d.created_at < $4)
     ORDER BY d.created_at DESC
     LIMIT $5`,
    [appId, q.status ?? null, q.endpoint_id ?? null, q.before ?? null, q.limit],
  );
  return rows;
}

export async function getDelivery(appId: string, id: string): Promise<DeliveryView & { attempts: AttemptView[] }> {
  const pool = getPool();
  const { rows } = await pool.query<DeliveryView>(
    `SELECT ${VIEW_COLUMNS} FROM deliveries d JOIN events ev ON ev.id = d.event_id
     WHERE ev.app_id = $1 AND d.id = $2`,
    [appId, id],
  );
  if (!rows[0]) throw notFound("Delivery");
  const attempts = await pool.query<AttemptView>(
    `SELECT attempt_no, status_code, latency_ms, error, created_at
     FROM delivery_attempts WHERE delivery_id = $1 ORDER BY attempt_no`,
    [id],
  );
  return { ...rows[0], attempts: attempts.rows };
}

/**
 * Sends a dead (or failed) delivery again with a fresh retry budget.
 * Attempt history is kept; attempt numbers continue from where they were.
 */
export async function replayDelivery(appId: string, id: string, send: Publisher = publish): Promise<DeliveryView> {
  const pool = getPool();
  const { rows } = await pool.query<{ status: string; endpoint_status: string }>(
    `SELECT d.status, ep.status AS endpoint_status
     FROM deliveries d JOIN events ev ON ev.id = d.event_id JOIN endpoints ep ON ep.id = d.endpoint_id
     WHERE ev.app_id = $1 AND d.id = $2`,
    [appId, id],
  );
  const current = rows[0];
  if (!current) throw notFound("Delivery");
  if (current.endpoint_status !== "active") {
    throw new ApiError(409, "endpoint_disabled", "The endpoint is disabled; enable it before replaying");
  }
  if (current.status !== "dead" && current.status !== "failed") {
    throw new ApiError(409, "not_replayable", `Only dead or failed deliveries can be replayed (this one is ${current.status})`);
  }

  const reset = await resetForReplay(`d.id = $2`, [appId, id]);
  if (reset.length === 0) throw new ApiError(409, "not_replayable", "The delivery changed state; try again");
  await queue(reset, send);
  return getDelivery(appId, id);
}

/** Replays every dead delivery of one endpoint, e.g. after it comes back from an outage. */
export async function replayDeadForEndpoint(appId: string, endpointId: string, send: Publisher = publish): Promise<number> {
  const { rows } = await getPool().query<{ status: string }>(
    `SELECT status FROM endpoints WHERE app_id = $1 AND id = $2`,
    [appId, endpointId],
  );
  if (!rows[0]) throw notFound("Endpoint");
  if (rows[0].status !== "active") {
    throw new ApiError(409, "endpoint_disabled", "The endpoint is disabled; enable it before replaying");
  }
  const reset = await resetForReplay(`d.endpoint_id = $2 AND d.status = 'dead'`, [appId, endpointId]);
  await queue(reset, send);
  return reset.length;
}

async function resetForReplay(
  where: string,
  params: [string, string],
): Promise<{ id: string; endpoint_id: string }[]> {
  const { rows } = await getPool().query<{ id: string; endpoint_id: string }>(
    `UPDATE deliveries d
     SET status = 'pending', attempt_count = 0, next_attempt_at = now(), last_error = NULL,
         locked_until = NULL, requeued_at = NULL, updated_at = now()
     FROM events ev
     WHERE ev.id = d.event_id AND ev.app_id = $1 AND ${where}
       AND d.status IN ('dead', 'failed')
     RETURNING d.id, d.endpoint_id`,
    params,
  );
  return rows;
}

/** Best effort: if Kafka is down, the retry scheduler picks these up as stale pending deliveries. */
async function queue(rows: { id: string; endpoint_id: string }[], send: Publisher): Promise<void> {
  try {
    for (let i = 0; i < rows.length; i += 500) {
      await send(
        TOPICS.deliveries,
        rows.slice(i, i + 500).map((r) => ({ key: r.endpoint_id, value: { delivery_id: r.id } satisfies DeliveryMessage })),
      );
    }
  } catch (err) {
    log("warn", "replay publish failed, scheduler will pick it up", { count: rows.length, error: errorMessage(err) });
  }
}
