import { lookup as dnsLookup, type LookupAddress } from "node:dns";
import { BlockList, isIP, type LookupFunction } from "node:net";

/**
 * SSRF protection: webhook URLs are chosen by customers, so without this anyone could make
 * RelayX send requests into its own network (databases, admin panels, the cloud metadata
 * service at 169.254.169.254 that hands out AWS credentials).
 *
 * Two layers:
 *  1. API time: reject URLs whose host is a private IP literal or an internal name.
 *  2. Connect time: `guardedLookup` checks every address DNS returns, right before the socket
 *     opens. Checking at connect time (not earlier) defeats DNS rebinding, where a hostname
 *     resolves to a public IP when validated and a private one when used.
 */

const blocked = new BlockList();
for (const [net, prefix] of [
  ["0.0.0.0", 8], // "this network"
  ["10.0.0.0", 8], // private
  ["100.64.0.0", 10], // carrier-grade NAT
  ["127.0.0.0", 8], // loopback
  ["169.254.0.0", 16], // link-local, includes cloud metadata 169.254.169.254
  ["172.16.0.0", 12], // private
  ["192.0.0.0", 24], // IETF protocol assignments
  ["192.168.0.0", 16], // private
  ["198.18.0.0", 15], // benchmarking
  ["224.0.0.0", 4], // multicast
  ["240.0.0.0", 4], // reserved, includes broadcast
] as const) {
  blocked.addSubnet(net, prefix, "ipv4");
}
for (const [net, prefix] of [
  ["::", 128], // unspecified
  ["::1", 128], // loopback
  // No rule for IPv4-mapped addresses (::ffff:a.b.c.d): BlockList checks them against the
  // IPv4 rules above. A ::ffff:0:0/96 rule here would match every IPv4 address.
  ["64:ff9b:1::", 48], // local-use NAT64
  ["fc00::", 7], // unique local
  ["fe80::", 10], // link-local
  ["ff00::", 8], // multicast
] as const) {
  blocked.addSubnet(net, prefix, "ipv6");
}

export function privateEndpointsAllowed(): boolean {
  return process.env.ALLOW_PRIVATE_ENDPOINTS === "true";
}

/** True for loopback, private, link-local, multicast and reserved addresses (and non-IPs). */
export function isPrivateAddress(address: string): boolean {
  const family = isIP(address);
  if (family === 4) return blocked.check(address, "ipv4");
  if (family === 6) return blocked.check(address, "ipv6");
  return true;
}

export class SsrfError extends Error {
  readonly code = "ERR_SSRF_BLOCKED";
  constructor(message: string) {
    super(message);
    this.name = "SsrfError";
  }
}

/** URL.hostname keeps IPv6 brackets ("[::1]"); strip them. */
export function bareHost(url: URL): string {
  return url.hostname.replace(/^\[(.*)\]$/, "$1");
}

/** API-time check. Returns why the host is not allowed, or null. Names are re-checked at connect time. */
export function blockedHostReason(url: URL): string | null {
  if (privateEndpointsAllowed()) return null;
  const host = bareHost(url).toLowerCase();
  if (isIP(host)) return isPrivateAddress(host) ? "points to a private or reserved IP address" : null;
  if (host === "localhost" || /\.(localhost|local|internal)$/.test(host)) return "points to an internal hostname";
  return null;
}

/** A drop-in for dns.lookup that refuses to connect to private addresses. */
export const guardedLookup: LookupFunction = (hostname, options, callback) => {
  dnsLookup(hostname, { ...options, all: true }, (err, addresses: LookupAddress[]) => {
    if (err) return callback(err, "", 0);
    if (!privateEndpointsAllowed()) {
      const bad = addresses.find((a) => isPrivateAddress(a.address));
      if (bad) {
        return callback(new SsrfError(`blocked: ${hostname} resolves to private address ${bad.address}`), "", 0);
      }
    }
    if (options.all) return (callback as (e: null, a: LookupAddress[]) => void)(null, addresses);
    const first = addresses[0]!;
    callback(null, first.address, first.family);
  });
};
