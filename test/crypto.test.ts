import { randomBytes } from "node:crypto";
import { beforeAll, describe, expect, it } from "vitest";
import {
  canonicalJson,
  decryptSecret,
  encryptSecret,
  generateApiKey,
  hashApiKey,
  hashRequest,
} from "../src/core/crypto.js";

beforeAll(() => {
  process.env.ENCRYPTION_KEY ??= randomBytes(32).toString("base64");
});

describe("canonicalJson / hashRequest", () => {
  it("ignores object key order", () => {
    expect(canonicalJson({ b: 1, a: { d: 2, c: [3, { f: 4, e: 5 }] } })).toBe(
      canonicalJson({ a: { c: [3, { e: 5, f: 4 }], d: 2 }, b: 1 }),
    );
    expect(hashRequest("x.y", { a: 1, b: 2 })).toBe(hashRequest("x.y", { b: 2, a: 1 }));
  });

  it("changes when the body changes", () => {
    expect(hashRequest("x.y", { a: 1 })).not.toBe(hashRequest("x.y", { a: 2 }));
    expect(hashRequest("x.y", { a: 1 })).not.toBe(hashRequest("x.z", { a: 1 }));
  });
});

describe("secret encryption", () => {
  it("round-trips", () => {
    const enc = encryptSecret("whsec_abc");
    expect(enc).not.toContain("whsec_abc");
    expect(decryptSecret(enc)).toBe("whsec_abc");
  });

  it("uses a fresh IV every time", () => {
    expect(encryptSecret("same")).not.toBe(encryptSecret("same"));
  });

  it("rejects tampered ciphertext", () => {
    const parts = encryptSecret("whsec_abc").split(":");
    const ct = Buffer.from(parts[3]!, "base64");
    ct[0] = ct[0]! ^ 0xff;
    parts[3] = ct.toString("base64");
    expect(() => decryptSecret(parts.join(":"))).toThrow();
  });
});

describe("api keys", () => {
  it("are unique and hashed deterministically", () => {
    const a = generateApiKey();
    expect(a).toMatch(/^rx_/);
    expect(a).not.toBe(generateApiKey());
    expect(hashApiKey(a)).toBe(hashApiKey(a));
  });
});
