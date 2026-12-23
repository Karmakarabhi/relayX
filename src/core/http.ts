import { isIP } from "node:net";
import { Agent, request } from "undici";
import { errorMessage } from "./log.ts";
import { bareHost, guardedLookup, isPrivateAddress, privateEndpointsAllowed, SsrfError } from "./ssrf.ts";

export interface SendResult {
  statusCode: number | null;
  error: string | null; // null means a 2xx response
}

let agent: Agent | undefined;

function getAgent(): Agent {
  agent ??= new Agent({
    connect: { lookup: guardedLookup, timeout: 5_000 },
    keepAliveTimeout: 10_000,
  });
  return agent;
}

function findSsrfError(err: unknown): SsrfError | undefined {
  for (let e: unknown = err; e; e = (e as { cause?: unknown }).cause) {
    if (e instanceof SsrfError) return e;
  }
  return undefined;
}

/**
 * POSTs one webhook. Never throws: every outcome becomes a SendResult.
 * Redirects are not followed (a 3xx is a failure), so a redirect can't lead past the SSRF guard.
 */
export async function postWebhook(
  url: string,
  headers: Record<string, string>,
  body: string,
  timeoutMs: number,
): Promise<SendResult> {
  const target = new URL(url);

  // Node skips DNS lookup for IP literals, so guardedLookup never sees them: check here.
  const host = bareHost(target);
  if (isIP(host) && !privateEndpointsAllowed() && isPrivateAddress(host)) {
    return { statusCode: null, error: `blocked: ${host} is a private address` };
  }

  try {
    const res = await request(target, {
      method: "POST",
      headers,
      body,
      dispatcher: getAgent(),
      signal: AbortSignal.timeout(timeoutMs),
    });
    await res.body.dump(); // only the status matters; discard the body and free the socket
    const ok = res.statusCode >= 200 && res.statusCode < 300;
    return { statusCode: res.statusCode, error: ok ? null : `HTTP ${res.statusCode}` };
  } catch (err) {
    const ssrf = findSsrfError(err);
    if (ssrf) return { statusCode: null, error: ssrf.message };
    if (err instanceof Error && err.name === "TimeoutError") {
      return { statusCode: null, error: `timeout after ${timeoutMs}ms` };
    }
    return { statusCode: null, error: `request failed: ${errorMessage(err)}` };
  }
}
