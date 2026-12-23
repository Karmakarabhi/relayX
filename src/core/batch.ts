/**
 * Runs `fn` on every item concurrently, so one slow item doesn't hold up the rest.
 * If any item throws (an infrastructure error such as the DB being down, not a failed
 * webhook), the whole batch fails and Kafka redelivers it. That's safe because every
 * handler is idempotent.
 */
export async function processAll<T, R>(items: T[], fn: (item: T) => Promise<R>): Promise<R[]> {
  const results = await Promise.allSettled(items.map(fn));
  const failures = results.filter((r): r is PromiseRejectedResult => r.status === "rejected");
  if (failures.length > 0) {
    throw new AggregateError(
      failures.map((f) => f.reason),
      `${failures.length} of ${items.length} messages failed`,
    );
  }
  return results.map((r) => (r as PromiseFulfilledResult<R>).value);
}
