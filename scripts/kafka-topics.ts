import { Admin } from "@platformatic/kafka";
import { kafkaClientOptions, TOPIC_PARTITIONS, type Topic } from "../src/core/kafka.ts";

// Creates the RelayX topics if they don't exist. Usage: npm run kafka:topics
const replicas = Number(process.env.KAFKA_REPLICAS ?? 1); // 1 locally; 3 on Confluent/Redpanda Cloud

const admin = new Admin(kafkaClientOptions("relayx-admin"));

try {
  const existing = new Set(await admin.listTopics());
  for (const [topic, partitions] of Object.entries(TOPIC_PARTITIONS) as [Topic, number][]) {
    if (existing.has(topic)) {
      console.log(`exists   ${topic}`);
      continue;
    }
    await admin.createTopics({ topics: [topic], partitions, replicas });
    console.log(`created  ${topic} (${partitions} partitions)`);
  }
} catch (err) {
  console.error(err);
  process.exitCode = 1;
} finally {
  await admin.close();
}
