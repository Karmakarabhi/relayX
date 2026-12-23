import { createServer } from "node:http";
import { verify } from "../core/signing.ts";

/**
 * A webhook receiver for local testing. It verifies the RelayX signature and logs each event.
 *   RECEIVER_SECRET  the endpoint's whsec_... secret (optional; without it signatures aren't checked)
 *   RECEIVER_MODE    ok (default) | fail (always 500) | slow (waits 15 s, longer than the 10 s timeout)
 * The full chaos receiver comes in Week 5.
 */
const port = Number(process.env.RECEIVER_PORT ?? 4000);
const secret = process.env.RECEIVER_SECRET;
const mode = process.env.RECEIVER_MODE ?? "ok";

createServer(async (req, res) => {
  const chunks: Buffer[] = [];
  for await (const chunk of req) chunks.push(chunk as Buffer);
  const body = Buffer.concat(chunks).toString("utf8");

  const header = (name: string) => req.headers[name] as string | undefined;
  const verified = secret
    ? verify(
        secret,
        { id: header("webhook-id"), timestamp: header("webhook-timestamp"), signature: header("webhook-signature") },
        body,
      )
    : null;

  let event: { id?: string; type?: string } = {};
  try {
    event = JSON.parse(body);
  } catch {
    // not JSON
  }
  console.log(
    `${new Date().toISOString()}  ${req.method} ${req.url}  type=${event.type} event=${event.id} ` +
      `delivery=${header("webhook-id")} signature=${verified === null ? "unchecked" : verified ? "valid" : "INVALID"}`,
  );

  if (verified === false) {
    res.writeHead(401).end("invalid signature");
    return;
  }
  if (mode === "fail") {
    res.writeHead(500).end("simulated failure");
    return;
  }
  if (mode === "slow") await new Promise((r) => setTimeout(r, 15_000));
  res.writeHead(200, { "content-type": "application/json" }).end('{"received":true}');
}).listen(port, () => console.log(`Webhook receiver on http://localhost:${port} (mode=${mode})`));
