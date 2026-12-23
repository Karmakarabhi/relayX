import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { postWebhook } from "../src/core/http.ts";
import { createEndpointBody } from "../src/core/schemas.ts";
import { blockedHostReason, isPrivateAddress } from "../src/core/ssrf.ts";

const saved = { ...process.env };
beforeEach(() => {
  process.env.ALLOW_PRIVATE_ENDPOINTS = "false";
  process.env.ALLOW_HTTP_ENDPOINTS = "true";
});
afterEach(() => {
  process.env.ALLOW_PRIVATE_ENDPOINTS = saved.ALLOW_PRIVATE_ENDPOINTS;
  process.env.ALLOW_HTTP_ENDPOINTS = saved.ALLOW_HTTP_ENDPOINTS;
});

describe("isPrivateAddress", () => {
  it.each([
    "127.0.0.1", "10.1.2.3", "172.16.0.1", "172.31.255.255", "192.168.1.1", "169.254.169.254",
    "100.64.0.1", "0.0.0.0", "224.0.0.1", "255.255.255.255",
    "::1", "::", "fc00::1", "fd12:3456::1", "fe80::1", "::ffff:127.0.0.1", "::ffff:169.254.169.254",
  ])("blocks %s", (ip) => expect(isPrivateAddress(ip)).toBe(true));

  it.each(["8.8.8.8", "1.1.1.1", "172.32.0.1", "93.184.216.34", "2606:4700:4700::1111"])("allows %s", (ip) =>
    expect(isPrivateAddress(ip)).toBe(false),
  );

  it("treats non-IPs as blocked", () => expect(isPrivateAddress("example.com")).toBe(true));
});

describe("endpoint URL validation (API time)", () => {
  const check = (url: string) => createEndpointBody.safeParse({ url, event_types: ["*"] }).success;

  it.each([
    "http://169.254.169.254/latest/meta-data/",
    "http://127.0.0.1:8080/",
    "http://[::1]/",
    "http://0x7f000001/", // hex form of 127.0.0.1: URL parsing normalizes it
    "http://2130706433/", // decimal form of 127.0.0.1
    "http://localhost:3000/",
    "http://db.internal/",
    "http://printer.local/",
    "https://user:pass@example.com/",
    "ftp://example.com/",
  ])("rejects %s", (url) => expect(check(url)).toBe(false));

  it("accepts public URLs", () => {
    expect(check("https://example.com/webhooks")).toBe(true);
    expect(check("https://93.184.216.34/hook")).toBe(true);
  });

  it("allows private hosts only with ALLOW_PRIVATE_ENDPOINTS=true", () => {
    process.env.ALLOW_PRIVATE_ENDPOINTS = "true";
    expect(blockedHostReason(new URL("http://localhost:4000"))).toBeNull();
    expect(check("http://127.0.0.1:4000/")).toBe(true);
  });
});

describe("postWebhook (connect time)", () => {
  let server: Server;
  let port: number;
  let hits = 0;

  beforeAll(async () => {
    server = createServer((_req, res) => {
      hits++;
      res.writeHead(200).end();
    });
    await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
    port = (server.address() as AddressInfo).port;
  });
  afterAll(() => {
    server.close();
  });

  it("blocks a private IP literal without connecting", async () => {
    const before = hits;
    const r = await postWebhook(`http://127.0.0.1:${port}/`, {}, "{}", 2_000);
    expect(r).toEqual({ statusCode: null, error: "blocked: 127.0.0.1 is a private address" });
    expect(hits).toBe(before);
  });

  it("blocks a hostname that resolves to a private IP (DNS rebinding defence)", async () => {
    // "localhost" stands in for an attacker's domain that resolves to 127.0.0.1 at send time,
    // even though it may have looked public when the endpoint was registered.
    const before = hits;
    const r = await postWebhook(`http://localhost:${port}/`, {}, "{}", 2_000);
    expect(r.statusCode).toBeNull();
    expect(r.error).toMatch(/^blocked: localhost resolves to private address/);
    expect(hits).toBe(before);
  });

  it("sends normally when private endpoints are allowed", async () => {
    process.env.ALLOW_PRIVATE_ENDPOINTS = "true";
    const before = hits;
    expect(await postWebhook(`http://localhost:${port}/`, {}, "{}", 2_000)).toEqual({ statusCode: 200, error: null });
    expect(hits).toBe(before + 1);
  });
});
