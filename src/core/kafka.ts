import { ProduceAcks, Producer, stringSerializers } from "@platformatic/kafka";

/**
 * Optional prefix so several environments can share one Kafka cluster without reading each
 * other's messages (e.g. "test." for the test suite, "staging." for a staging stage).
 */
const prefix = process.env.KAFKA_TOPIC_PREFIX ?? "";

export const TOPICS = {
  events: `${prefix}events`,
  deliveries: `${prefix}deliveries`,
  deliveriesDlq: `${prefix}deliveries.dlq`,
} as const;

export type Topic = (typeof TOPICS)[keyof typeof TOPICS];

/** Partition counts from PLAN.md section 6. */
export const TOPIC_PARTITIONS: Record<keyof typeof TOPICS, number> = {
  events: 6,
  deliveries: 12,
  deliveriesDlq: 3,
};

/** Message on the "events" topic (key = event_id). The database stays the source of truth. */
export interface EventMessage {
  event_id: string;
}

/** Message on the "deliveries" topic (key = endpoint_id). */
export interface DeliveryMessage {
  delivery_id: string;
}

export type Publisher = (topic: Topic, messages: { key: string; value: unknown }[]) => Promise<void>;

/** Broker, TLS and SASL settings from env. Local Redpanda needs only KAFKA_BROKERS. */
export function kafkaClientOptions(clientId: string) {
  const brokers = (process.env.KAFKA_BROKERS ?? "localhost:19092").split(",").map((b) => b.trim());
  const username = process.env.KAFKA_SASL_USERNAME;
  return {
    clientId,
    bootstrapBrokers: brokers,
    connectTimeout: 5_000,
    retries: 3,
    ...(process.env.KAFKA_TLS === "true" ? { tls: {} } : {}),
    ...(username
      ? {
          sasl: {
            mechanism: (process.env.KAFKA_SASL_MECHANISM ?? "PLAIN") as "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512",
            username,
            password: process.env.KAFKA_SASL_PASSWORD ?? "",
          },
        }
      : {}),
  };
}

let producer: Producer<string, string, string, string> | undefined;

function getProducer() {
  producer ??= new Producer({
    ...kafkaClientOptions("relayx-producer"),
    serializers: stringSerializers,
    idempotent: true, // no duplicates from producer retries
    acks: ProduceAcks.ALL, // wait for all in-sync replicas: an acked message survives a broker loss
  });
  return producer;
}

export const publish: Publisher = async (topic, messages) => {
  if (messages.length === 0) return;
  await getProducer().send({
    messages: messages.map((m) => ({ topic, key: m.key, value: JSON.stringify(m.value) })),
  });
};

export async function closeProducer(): Promise<void> {
  if (producer) {
    await producer.close();
    producer = undefined;
  }
}
