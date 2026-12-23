import type { Queryable } from "./db.ts";
import { getPool } from "./db.ts";

/**
 * Per-endpoint circuit breaker.
 *
 *   closed ──5 failures in a row──▶ open ──after 5 min──▶ half_open (one probe request)
 *     ▲                                                     │ success → closed
 *     └─────────────────────────────────────────────────────┘ failure → open again
 *
 * While open, deliveries for the endpoint are deferred without calling it, so a dead
 * endpoint isn't hammered and doesn't burn its deliveries' retry budget.
 */

export const FAILURE_THRESHOLD = 5;
export const COOLDOWN_SECONDS = 5 * 60;
/** If a probe's worker dies, another probe may start after this long. */
export const PROBE_TIMEOUT_SECONDS = 60;

export type Gate = { allowed: true; probe: boolean } | { allowed: false; retryAt: Date };

/** Decides whether a delivery to this endpoint may be sent now. */
export async function checkCircuit(endpointId: string): Promise<Gate> {
  const pool = getPool();
  const { rows } = await pool.query<{ circuit: string; opened_at: Date | null }>(
    `SELECT circuit, opened_at FROM endpoint_health WHERE endpoint_id = $1`,
    [endpointId],
  );
  const health = rows[0];
  if (!health || health.circuit === "closed") return { allowed: true, probe: false };

  // Try to become the single probe. Only one worker's UPDATE can match.
  const won = await pool.query(
    `UPDATE endpoint_health SET circuit = 'half_open', opened_at = now()
     WHERE endpoint_id = $1
       AND ((circuit = 'open' AND opened_at <= now() - make_interval(secs => $2))
         OR (circuit = 'half_open' AND opened_at <= now() - make_interval(secs => $3)))`,
    [endpointId, COOLDOWN_SECONDS, PROBE_TIMEOUT_SECONDS],
  );
  if (won.rowCount) return { allowed: true, probe: true };

  const waitSeconds = health.circuit === "open" ? COOLDOWN_SECONDS : PROBE_TIMEOUT_SECONDS;
  const opensAt = (health.opened_at?.getTime() ?? Date.now()) + waitSeconds * 1000;
  // Spread deferred deliveries over 30 s so they don't all arrive the moment the circuit closes.
  const retryAt = new Date(Math.max(opensAt, Date.now() + 5_000) + Math.random() * 30_000);
  return { allowed: false, retryAt };
}

/** Records the outcome of a request to the endpoint. Returns the circuit state after it. */
export async function recordResult(db: Queryable, endpointId: string, success: boolean): Promise<string> {
  if (success) {
    await db.query(
      `INSERT INTO endpoint_health (endpoint_id, consecutive_failures, circuit, opened_at)
       VALUES ($1, 0, 'closed', NULL)
       ON CONFLICT (endpoint_id) DO UPDATE
       SET consecutive_failures = 0, circuit = 'closed', opened_at = NULL`,
      [endpointId],
    );
    return "closed";
  }
  const { rows } = await db.query<{ circuit: string }>(
    `INSERT INTO endpoint_health AS h (endpoint_id, consecutive_failures, circuit, opened_at)
     VALUES ($1, 1, CASE WHEN $2 <= 1 THEN 'open' ELSE 'closed' END, CASE WHEN $2 <= 1 THEN now() END)
     ON CONFLICT (endpoint_id) DO UPDATE SET
       consecutive_failures = h.consecutive_failures + 1,
       circuit = CASE
         WHEN h.circuit = 'half_open' THEN 'open'                      -- the probe failed
         WHEN h.circuit = 'closed' AND h.consecutive_failures + 1 >= $2 THEN 'open'
         ELSE h.circuit END,
       opened_at = CASE
         WHEN h.circuit = 'half_open' THEN now()
         WHEN h.circuit = 'closed' AND h.consecutive_failures + 1 >= $2 THEN now()
         ELSE h.opened_at END
     RETURNING circuit`,
    [endpointId, FAILURE_THRESHOLD],
  );
  return rows[0]!.circuit;
}

/** Forget an endpoint's failure history (e.g. when it's re-enabled). */
export async function resetCircuit(endpointId: string): Promise<void> {
  await getPool().query(`DELETE FROM endpoint_health WHERE endpoint_id = $1`, [endpointId]);
}
