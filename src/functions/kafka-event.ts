/**
 * The event AWS Lambda receives from a Kafka trigger (Amazon MSK or self-managed Kafka,
 * which covers Confluent Cloud and Redpanda). Keys and values arrive base64-encoded,
 * grouped by "topic-partition".
 */
export interface KafkaLambdaEvent {
  eventSource: string;
  records: Record<
    string,
    {
      topic: string;
      partition: number;
      offset: number;
      timestamp: number;
      key?: string | null;
      value?: string | null;
    }[]
  >;
}

/** Decodes every record's JSON value. Records with no value are skipped. */
export function parseKafkaRecords<T>(event: KafkaLambdaEvent): T[] {
  return Object.values(event.records ?? {})
    .flat()
    .filter((r) => r.value)
    .map((r) => JSON.parse(Buffer.from(r.value!, "base64").toString("utf8")) as T);
}
