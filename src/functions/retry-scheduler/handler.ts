import { log } from "../../core/log.ts";
import { requeueDue } from "../../core/scheduler.ts";

// Runs every minute on an EventBridge schedule. Wired up with SST in Week 4.
export const handler = async (): Promise<{ requeued: number }> => {
  const requeued = await requeueDue();
  if (requeued > 0) log("info", "retry scheduler requeued deliveries", { count: requeued });
  return { requeued };
};
