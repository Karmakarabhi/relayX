import { log } from "../../core/log.ts";
import { sweepOutbox } from "../../core/outbox.ts";

// Runs every minute on an EventBridge schedule. Wired up with SST in Week 4.
export const handler = async (): Promise<{ republished: number }> => {
  const republished = await sweepOutbox();
  if (republished > 0) log("info", "outbox sweep republished events", { count: republished });
  return { republished };
};
