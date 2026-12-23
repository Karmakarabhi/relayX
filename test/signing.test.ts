import { describe, expect, it } from "vitest";
import { sign, signatureHeaders, verify } from "../src/core/signing.ts";

describe("signing (Standard Webhooks)", () => {
  it("matches the spec's published test vector", () => {
    expect(
      sign("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", "msg_p5jXN8AQM9LWM0D4loKWxJek", 1614265330, '{"test": 2432232314}'),
    ).toBe("v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=");
  });

  const secret = "whsec_" + Buffer.from("a".repeat(32)).toString("base64");
  const body = '{"id":"evt_1","type":"payment.succeeded"}';
  const now = 1_700_000_000_000;
  const h = signatureHeaders(secret, "dlv_1", body, now);
  const headers = { id: h["webhook-id"], timestamp: h["webhook-timestamp"], signature: h["webhook-signature"] };

  it("verifies its own signatures", () => {
    expect(verify(secret, headers, body, { nowMs: now })).toBe(true);
  });

  it("rejects a changed body, wrong secret or missing headers", () => {
    expect(verify(secret, headers, body.replace("evt_1", "evt_2"), { nowMs: now })).toBe(false);
    const other = "whsec_" + Buffer.from("b".repeat(32)).toString("base64");
    expect(verify(other, headers, body, { nowMs: now })).toBe(false);
    expect(verify(secret, { ...headers, signature: null }, body, { nowMs: now })).toBe(false);
  });

  it("rejects stale or future timestamps (replay protection)", () => {
    expect(verify(secret, headers, body, { nowMs: now + 6 * 60_000 })).toBe(false);
    expect(verify(secret, headers, body, { nowMs: now - 6 * 60_000 })).toBe(false);
    expect(verify(secret, headers, body, { nowMs: now + 4 * 60_000 })).toBe(true);
  });

  it("accepts any of several signatures (secret rotation)", () => {
    const multi = { ...headers, signature: `v1,bm90LWEtcmVhbC1zaWduYXR1cmU= ${headers.signature}` };
    expect(verify(secret, multi, body, { nowMs: now })).toBe(true);
  });
});
