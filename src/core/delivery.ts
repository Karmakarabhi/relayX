import { backoffDelayMs, MAX_ATTEMPTS } from "./backoff.ts";
import { checkCircuit, recordResult } from "./circuit.ts";
import { decryptSecret } from "./crypto.ts";
import { getPool, withTransaction, type Queryable } from "./db.ts";
import { postWebhook } from "./http.ts";
import { publish, TOPICS, type Publisher } from "./kafka.ts";
import { errorMessage, log } from "./log.ts";
import { signatureHeaders } from "./signing.ts";

export const DELIVERY_TIMEOUT_MS = 10_000;
/** Must exceed the HTTP timeout, so a lease never expires while its request is still running. */
const LEASE_SECONDS = 30;
const USER_AGENT = "RelayX/0.1";

/**
 * success   endpoint answered 2xx
 * failed    attempt failed; retried at next_attempt_at
 * dead      out of attempts (or endpoint disabled); published to the DLQ, replayable via the API
 * deferred  not sent: the endpoint's circuit is open; rescheduled without using an attempt
 * skipped   nothing to do: already finished, not due yet, or another worker holds the lease
 */
export type DeliveryOutcome = "success" | "failed" | "dead" | "deferred" | "skipped";

interface ClaimedDelivery {
  id: string;
  endpoint_id: string;
  attempt_count: number;
  url: string;
  secret_enc: string;
  endpoint_status: string;
  event_id: string;
  type: string;
  payload: Record<string, unknown>;
  event_created_at: Date;
}

/** Message on the "deliveries.dlq" topic (key = endpoint_id), for alerting. */
export interface DeadLetterMessage {
  delivery_id: string;
  event_id: string;
  endpoint_id: string;
  attempts: number;
  last_error: string | null;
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
 * Makes one delivery attempt. Safe to call any number of times for the same delivery:
 * Kafka is at-least-once, so duplicates are expected and come back "skipped".
 */
export async function deliver(deliveryId: string, send: Publisher = publish): Promise<DeliveryOutcome> {
  const claimed = await claim(deliveryId);
  if (!claimed) return "skipped";

  if (claimed.endpoint_status !== "active") {
    // Disabling an endpoint cancels its outstanding deliveries. They stay replayable once it's re-enabled.
    await finish(claimed, { status: "dead", error: "endpoint disabled" });
    await publishDeadLetter(claimed, "endpoint disabled", send);
    return "dead";
  }

  const gate = await checkCircuit(claimed.endpoint_id);
  if (!gate.allowed) {
    await finish(claimed, { status: "failed", error: "circuit open: endpoint is failing", nextAttemptAt: gate.retryAt });
    log("info", "delivery deferred", { delivery_id: claimed.id, endpoint_id: claimed.endpoint_id, retry_at: gate.retryAt });
    return "deferred";
  }

  const body = webhookBody(claimed);
  const attemptNo = claimed.attempt_count + 1;
  const started = performance.now();
  const { statusCode, error } = await postWebhook(
    claimed.url,
    {
      "content-type": "application/json",
      "user-agent": USER_AGENT,
      ...signatureHeaders(decryptSecret(claimed.secret_enc), claimed.id, body),
    },
    body,
    DELIVERY_TIMEOUT_MS,
  );
  const latencyMs = Math.round(performance.now() - started);

  const outcome = !error ? "success" : attemptNo >= MAX_ATTEMPTS ? "dead" : "failed";
  const nextAttemptAt = outcome === "failed" ? new Date(Date.now() + backoffDelayMs(attemptNo)) : null;

  const circuit = await withTransaction(async (tx) => {
    await tx.query(
      `INSERT INTO delivery_attempts (delivery_id, attempt_no, status_code, latency_ms, error)
       SELECT $1, COALESCE(MAX(attempt_no), 0) + 1, $2, $3, $4
       FROM delivery_attempts WHERE delivery_id = $1`,
      [claimed.id, statusCode, latencyMs, error],
    );
    await finish(claimed, { status: outcome, error, statusCode, attemptCount: attemptNo, nextAttemptAt }, tx);
    if (gate.probe && !error) {
      // The endpoint is healthy again: deliveries deferred by the open circuit can go now,
      // instead of waiting out the schedule they were given while it was open.
      await tx.query(
        `UPDATE deliveries SET next_attempt_at = now()
         WHERE endpoint_id = $1 AND status = 'failed' AND last_error LIKE 'circuit open%'`,
        [claimed.endpoint_id],
      );
    }
    return recordResult(tx, claimed.endpoint_id, !error);
  });

  if (outcome === "dead") await publishDeadLetter({ ...claimed, attempt_count: attemptNo }, error, send);

  log(outcome === "success" ? "info" : "warn", "delivery", {
    delivery_id: claimed.id,
    event_id: claimed.event_id,
    endpoint_id: claimed.endpoint_id,
    outcome,
    attempt: attemptNo,
    probe: gate.probe,
    circuit,
    status_code: statusCode,
    latency_ms: latencyMs,
    error,
  });
  return outcome;
}

/**
 * Takes a short lease on the delivery if it is due: pending, or failed with its retry time reached.
 * The time check matters: a duplicate Kafka message must not retry a delivery before its backoff ends.
 */
async function claim(deliveryId: string): Promise<ClaimedDelivery | undefined> {
  const { rows } = await getPool().query<ClaimedDelivery>(
    `UPDATE deliveries d
     SET locked_until = now() + make_interval(secs => $2), updated_at = now()
     FROM endpoints ep, events ev
     WHERE d.id = $1
       AND ep.id = d.endpoint_id
       AND ev.id = d.event_id
       AND (d.status = 'pending' OR (d.status = 'failed' AND d.next_attempt_at <= now()))
       AND (d.locked_until IS NULL OR d.locked_until < now())
     RETURNING d.id, d.endpoint_id, d.attempt_count, ep.url, ep.secret_enc, ep.status AS endpoint_status,
               ev.id AS event_id, ev.type, ev.payload, ev.created_at AS event_created_at`,
    [deliveryId, LEASE_SECONDS],
  );
  return rows[0];
}

/** Writes the delivery's new state and releases its lease. */
async function finish(
  d: ClaimedDelivery,
  r: {
    status: Exclude<DeliveryOutcome, "deferred" | "skipped">;
    error: string | null;
    statusCode?: number | null;
    attemptCount?: number;
    nextAttemptAt?: Date | null;
  },
  db: Queryable = getPool(),
): Promise<void> {
  await db.query(
    `UPDATE deliveries
     SET status = $2, last_error = $3,
         last_status_code = COALESCE($4, last_status_code),
         attempt_count = COALESCE($5, attempt_count),
         next_attempt_at = $6,
         locked_until = NULL, requeued_at = NULL, updated_at = now()
     WHERE id = $1`,
    [d.id, r.status, r.error, r.statusCode ?? null, r.attemptCount ?? null, r.nextAttemptAt ?? null],
  );
}

async function publishDeadLetter(d: ClaimedDelivery, lastError: string | null, send: Publisher): Promise<void> {
  const value: DeadLetterMessage = {
    delivery_id: d.id,
    event_id: d.event_id,
    endpoint_id: d.endpoint_id,
    attempts: d.attempt_count,
    last_error: lastError,
  };
  try {
    await send(TOPICS.deliveriesDlq, [{ key: d.endpoint_id, value }]);
  } catch (err) {
    // The delivery is already marked dead in Postgres (the source of truth); the topic is for alerting.
    log("error", "dlq publish failed", { delivery_id: d.id, error: errorMessage(err) });
  }
}
