import { backoffDelayMs, MAX_ATTEMPTS } from "./backoff.ts";
import { decryptSecret } from "./crypto.ts";
import { getPool, withTransaction } from "./db.ts";
import { errorMessage, log } from "./log.ts";
import { signatureHeaders } from "./signing.ts";

export const DELIVERY_TIMEOUT_MS = 10_000;
/** Must exceed the HTTP timeout, so a lease never expires while its request is still running. */
const LEASE_SECONDS = 30;
const USER_AGENT = "RelayX/0.1";

export type DeliveryOutcome = "success" | "failed" | "dead" | "skipped";

interface ClaimedDelivery {
  id: string;
  attempt_count: number;
  url: string;
  secret_enc: string;
  endpoint_status: string;
  event_id: string;
  type: string;
  payload: Record<string, unknown>;
  event_created_at: Date;
}

/** The JSON body every endpoint receives. */
export function webhookBody(d: Pick<ClaimedDelivery, "event_id" | "type" | "payload" | "event_created_at">): string {
  return JSON.stringify({
    id: d.event_id,
    type: d.type,
    timestamp: d.event_created_at.toISOString(),
    data: d.payload,
  });
}

/**
 * Makes one delivery attempt.
 *
 * Idempotent: returns "skipped" without calling the endpoint if the delivery is already
 * finished (success/dead) or another worker holds its lease right now.
 */
export async function deliver(deliveryId: string): Promise<DeliveryOutcome> {
  const { rows } = await getPool().query<ClaimedDelivery>(
    `UPDATE deliveries d
     SET locked_until = now() + make_interval(secs => $2), updated_at = now()
     FROM endpoints ep, events ev
     WHERE d.id = $1
       AND ep.id = d.endpoint_id
       AND ev.id = d.event_id
       AND d.status IN ('pending', 'failed')
       AND (d.locked_until IS NULL OR d.locked_until < now())
     RETURNING d.id, d.attempt_count, ep.url, ep.secret_enc, ep.status AS endpoint_status,
               ev.id AS event_id, ev.type, ev.payload, ev.created_at AS event_created_at`,
    [deliveryId, LEASE_SECONDS],
  );
  const claimed = rows[0];
  if (!claimed) return "skipped";

  if (claimed.endpoint_status !== "active") {
    // Leave it pending; Week 3 decides what happens to deliveries for disabled endpoints.
    await getPool().query(`UPDATE deliveries SET locked_until = NULL WHERE id = $1`, [deliveryId]);
    return "skipped";
  }

  const body = webhookBody(claimed);
  const attemptNo = claimed.attempt_count + 1;
  const started = performance.now();
  let statusCode: number | null = null;
  let error: string | null = null;

  try {
    const res = await fetch(claimed.url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "user-agent": USER_AGENT,
        ...signatureHeaders(decryptSecret(claimed.secret_enc), claimed.id, body),
      },
      body,
      redirect: "manual", // never follow redirects: a 3xx counts as a failure
      signal: AbortSignal.timeout(DELIVERY_TIMEOUT_MS),
    });
    statusCode = res.status;
    await res.body?.cancel(); // we only need the status; free the socket
    if (!res.ok) error = `HTTP ${res.status}`;
  } catch (err) {
    error =
      err instanceof Error && err.name === "TimeoutError"
        ? `timeout after ${DELIVERY_TIMEOUT_MS}ms`
        : `request failed: ${errorMessage(err)}`;
  }
  const latencyMs = Math.round(performance.now() - started);

  const outcome: DeliveryOutcome = !error ? "success" : attemptNo >= MAX_ATTEMPTS ? "dead" : "failed";
  const nextAttemptAt = outcome === "failed" ? new Date(Date.now() + backoffDelayMs(attemptNo)) : null;

  await withTransaction(async (tx) => {
    await tx.query(
      `INSERT INTO delivery_attempts (delivery_id, attempt_no, status_code, latency_ms, error)
       VALUES ($1, $2, $3, $4, $5)`,
      [claimed.id, attemptNo, statusCode, latencyMs, error],
    );
    await tx.query(
      `UPDATE deliveries
       SET status = $2, attempt_count = $3, last_status_code = $4, last_error = $5,
           next_attempt_at = $6, locked_until = NULL, updated_at = now()
       WHERE id = $1`,
      [claimed.id, outcome, attemptNo, statusCode, error, nextAttemptAt],
    );
  });

  log(outcome === "success" ? "info" : "warn", "delivery", {
    delivery_id: claimed.id,
    event_id: claimed.event_id,
    outcome,
    attempt: attemptNo,
    status_code: statusCode,
    latency_ms: latencyMs,
    error,
  });
  return outcome;
}
