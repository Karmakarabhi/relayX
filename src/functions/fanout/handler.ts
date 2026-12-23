import { processAll } from "../../core/batch.ts";
import { fanOutEvent } from "../../core/fanout.ts";
import type { EventMessage } from "../../core/kafka.ts";
import { parseKafkaRecords, type KafkaLambdaEvent } from "../kafka-event.ts";

// Lambda triggered by the "events" topic. Wired up with SST in Week 4.
export const handler = async (event: KafkaLambdaEvent): Promise<void> => {
  const messages = parseKafkaRecords<EventMessage>(event);
  await processAll(messages, (m) => fanOutEvent(m.event_id));
};
