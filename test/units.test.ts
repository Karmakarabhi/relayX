import { describe, expect, it } from "vitest";
import { backoffDelayMs, MAX_ATTEMPTS, RETRY_SCHEDULE_SECONDS } from "../src/core/backoff.ts";
import { processAll } from "../src/core/batch.ts";
import { parseKafkaRecords, type KafkaLambdaEvent } from "../src/functions/kafka-event.ts";

describe("backoff", () => {
  it("follows the schedule with no jitter at random = 0.5", () => {
    const mid = () => 0.5;
    expect(RETRY_SCHEDULE_SECONDS.map((_, i) => backoffDelayMs(i + 1, mid))).toEqual(
      RETRY_SCHEDULE_SECONDS.map((s) => s * 1000),
    );
    expect(MAX_ATTEMPTS).toBe(8);
  });

  it("stays within ±20%", () => {
    expect(backoffDelayMs(1, () => 0)).toBe(24_000);
    expect(backoffDelayMs(1, () => 1)).toBe(36_000);
  });

  it("caps at the last step", () => {
    expect(backoffDelayMs(50, () => 0.5)).toBe(43_200_000);
  });
});

describe("parseKafkaRecords", () => {
  it("decodes base64 JSON values across partitions", () => {
    const enc = (v: unknown) => Buffer.from(JSON.stringify(v)).toString("base64");
    const event: KafkaLambdaEvent = {
      eventSource: "SelfManagedKafka",
      records: {
        "deliveries-0": [{ topic: "deliveries", partition: 0, offset: 1, timestamp: 0, value: enc({ delivery_id: "a" }) }],
        "deliveries-3": [
          { topic: "deliveries", partition: 3, offset: 9, timestamp: 0, value: enc({ delivery_id: "b" }) },
          { topic: "deliveries", partition: 3, offset: 10, timestamp: 0, value: null },
        ],
      },
    };
    expect(parseKafkaRecords(event)).toEqual([{ delivery_id: "a" }, { delivery_id: "b" }]);
  });
});

describe("processAll", () => {
  it("runs items concurrently", async () => {
    const started = Date.now();
    await processAll([1, 2, 3, 4], () => new Promise((r) => setTimeout(r, 100)));
    expect(Date.now() - started).toBeLessThan(250);
  });

  it("finishes every item, then fails the batch if any item threw", async () => {
    const done: number[] = [];
    await expect(
      processAll([1, 2, 3], async (n) => {
        if (n === 2) throw new Error("db down");
        await new Promise((r) => setTimeout(r, 20));
        done.push(n);
      }),
    ).rejects.toThrow("1 of 3 messages failed");
    expect(done.sort()).toEqual([1, 3]);
  });
});
