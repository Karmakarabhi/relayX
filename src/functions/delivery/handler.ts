import { processAll } from "../../core/batch.ts";
import { deliver } from "../../core/delivery.ts";
import type { DeliveryMessage } from "../../core/kafka.ts";
import { parseKafkaRecords, type KafkaLambdaEvent } from "../kafka-event.ts";

// Lambda triggered by the "deliveries" topic. Wired up with SST in Week 4.
// Lambda's timeout must be longer than DELIVERY_TIMEOUT_MS (10 s).
export const handler = async (event: KafkaLambdaEvent): Promise<void> => {
  const messages = parseKafkaRecords<DeliveryMessage>(event);
  await processAll(messages, (m) => deliver(m.delivery_id));
};
