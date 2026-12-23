import { createHmac, timingSafeEqual } from "node:crypto";

/**
 * Webhook signatures following the Standard Webhooks spec (https://www.standardwebhooks.com):
 *   signed content = `${webhook-id}.${webhook-timestamp}.${body}`
 *   webhook-signature = "v1," + base64(HMAC-SHA256(key, signed content))
 * where key is the base64-decoded part of the "whsec_..." secret.
 */

export const DEFAULT_TOLERANCE_SECONDS = 5 * 60;

function secretKey(secret: string): Buffer {
  return Buffer.from(secret.startsWith("whsec_") ? secret.slice("whsec_".length) : secret, "base64");
}

export function sign(secret: string, msgId: string, timestamp: number, body: string): string {
  const digest = createHmac("sha256", secretKey(secret)).update(`${msgId}.${timestamp}.${body}`).digest("base64");
  return `v1,${digest}`;
}

export interface SignatureHeaders {
  "webhook-id": string;
  "webhook-timestamp": string;
  "webhook-signature": string;
}

export function signatureHeaders(
  secret: string,
  msgId: string,
  body: string,
  nowMs: number = Date.now(),
): SignatureHeaders {
  const timestamp = Math.floor(nowMs / 1000);
  return {
    "webhook-id": msgId,
    "webhook-timestamp": String(timestamp),
    "webhook-signature": sign(secret, msgId, timestamp, body),
  };
}

/**
 * What a receiver runs. Accepts any of several space-separated signatures
 * (sent during secret rotation) and rejects stale timestamps (replay protection).
 */
export function verify(
  secret: string,
  headers: { id?: string | null; timestamp?: string | null; signature?: string | null },
  body: string,
  { nowMs = Date.now(), toleranceSeconds = DEFAULT_TOLERANCE_SECONDS } = {},
): boolean {
  const { id, timestamp, signature } = headers;
  if (!id || !timestamp || !signature) return false;
  const ts = Number(timestamp);
  if (!Number.isInteger(ts) || Math.abs(nowMs / 1000 - ts) > toleranceSeconds) return false;

  const expected = Buffer.from(sign(secret, id, ts, body));
  return signature.split(" ").some((candidate) => {
    const given = Buffer.from(candidate);
    return given.length === expected.length && timingSafeEqual(given, expected);
  });
}
