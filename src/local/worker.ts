import { Consumer, stringDeserializers, type MessagesBatch } from "@platformatic/kafka";
import { processAll } from "../core/batch.ts";
import { closePool } from "../core/db.ts";
import { deliver } from "../core/delivery.ts";
import { fanOutEvent } from "../core/fanout.ts";
import { closeProducer, kafkaClientOptions, TOPICS, type DeliveryMessage, type EventMessage } from "../core/kafka.ts";
import { errorMessage, log } from "../core/log.ts";
import { sweepOutbox } from "../core/outbox.ts";

/**
 * Local stand-in for the Lambda Kafka triggers + cron:
 *  - "events" topic     → fanOutEvent    (same code as functions/fanout)
 *  - "deliveries" topic → deliver        (same code as functions/delivery)
 *  - every 10 s         → sweepOutbox
 *
 * Like Lambda, each partition is processed independently and in order, so a slow
 * endpoint on one partition doesn't block the others. Offsets are committed only
 * after a batch succeeds (at-least-once).
 */

type Batch = MessagesBatch<string, string, string, string>;

const BATCH_RETRIES = 3;
const MAX_IN_FLIGHT_BATCHES = 24;
const SWEEP_INTERVAL_MS = 10_000;

const consumers: Consumer<string, string, string, string>[] = [];
const streams: { close(): Promise<void> }[] = [];

async function runWithRetry(label: string, fn: () => Promise<unknown>): Promise<void> {
  for (let attempt = 1; ; attempt++) {
    try {
      await fn();
      return;
    } catch (err) {
      if (attempt >= BATCH_RETRIES) throw err;
      log("warn", "batch failed, retrying", { label, attempt, error: errorMessage(err) });
      await new Promise((r) => setTimeout(r, 1000 * attempt));
    }
  }
}

async function consume(topic: string, groupId: string, handle: (values: string[]) => Promise<unknown>) {
  const consumer = new Consumer<string, string, string, string>({
    ...kafkaClientOptions(`relayx-local-${groupId}`),
    groupId,
    deserializers: stringDeserializers,
  });
  consumers.push(consumer);

  const stream = await consumer.consume({
    topics: [topic],
    batch: true,
    autocommit: false,
    mode: "committed",
    fallbackMode: "earliest", // a new group starts from the beginning, like a Lambda trigger set to TRIM_HORIZON
    maxWaitTime: 500,
  });
  streams.push(stream);

  const chains = new Map<number, Promise<void>>();
  let inFlight = 0;

  stream.on("data", (batch: Batch) => {
    inFlight++;
    if (inFlight >= MAX_IN_FLIGHT_BATCHES) stream.pause();

    const previous = chains.get(batch.partition) ?? Promise.resolve();
    const next = previous.then(async () => {
      const label = `${topic}[${batch.partition}]@${batch.firstOffset}-${batch.lastOffset}`;
      try {
        await runWithRetry(label, () => handle(batch.messages.map((m) => m.value)));
        await batch.commit();
      } catch (err) {
        // Not committed: Kafka redelivers this batch when the worker restarts.
        log("error", "batch failed after retries, offset not committed", { label, error: errorMessage(err) });
      } finally {
        inFlight--;
        if (inFlight < MAX_IN_FLIGHT_BATCHES && stream.isPaused()) stream.resume();
      }
    });
    chains.set(batch.partition, next);
  });

  stream.on("error", (err: unknown) => log("error", "consumer stream error", { topic, error: errorMessage(err) }));
  log("info", "consuming", { topic, groupId });
}

let sweeping = false;
const sweepTimer = setInterval(async () => {
  if (sweeping) return;
  sweeping = true;
  try {
    const n = await sweepOutbox({ olderThanMs: SWEEP_INTERVAL_MS });
    if (n > 0) log("info", "outbox sweep republished events", { count: n });
  } catch (err) {
    log("warn", "outbox sweep failed", { error: errorMessage(err) });
  } finally {
    sweeping = false;
  }
}, SWEEP_INTERVAL_MS);

await consume(TOPICS.events, "relayx-fanout", (values) =>
  processAll(values.map((v) => JSON.parse(v) as EventMessage), (m) => fanOutEvent(m.event_id)),
);
await consume(TOPICS.deliveries, "relayx-delivery", (values) =>
  processAll(values.map((v) => JSON.parse(v) as DeliveryMessage), (m) => deliver(m.delivery_id)),
);

async function shutdown() {
  log("info", "shutting down");
  clearInterval(sweepTimer);
  await Promise.allSettled(streams.map((s) => s.close()));
  await Promise.allSettled(consumers.map((c) => c.close()));
  await closeProducer();
  await closePool();
  process.exit(0);
}
process.once("SIGINT", shutdown);
process.once("SIGTERM", shutdown);
