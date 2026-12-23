/** Delay before retry N (N = attempts already made): 30s, 2m, 10m, 30m, 1h, 3h, 6h, 12h. */
export const RETRY_SCHEDULE_SECONDS = [30, 120, 600, 1_800, 3_600, 10_800, 21_600, 43_200] as const;

/** After this many failed attempts a delivery is dead (goes to the DLQ in Week 3). */
export const MAX_ATTEMPTS = RETRY_SCHEDULE_SECONDS.length;

const JITTER = 0.2;

/**
 * Milliseconds to wait after `attemptsMade` failed attempts, with ±20% jitter so
 * endpoints that failed together don't all get retried in the same second.
 */
export function backoffDelayMs(attemptsMade: number, random: () => number = Math.random): number {
  const index = Math.min(Math.max(attemptsMade, 1), RETRY_SCHEDULE_SECONDS.length) - 1;
  const base = RETRY_SCHEDULE_SECONDS[index]! * 1000;
  const factor = 1 - JITTER + random() * 2 * JITTER;
  return Math.round(base * factor);
}
