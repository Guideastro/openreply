import { attachPendingNextReels } from "@/lib/automation/attach-next-reel";
import { recordWorkerHeartbeat } from "@/lib/ops/worker-health";
import { reconcileComments } from "@/lib/polling/comment-reconciler";
import { getDMQueue } from "@/lib/queue/client";
import { createDMWorker } from "@/lib/queue/dm-worker";

/**
 * Serverless stand-in for `npm run worker`, for deployments with no always-on
 * host: run the queue worker until nothing is ready to process, then stop.
 * Delayed jobs that are not due yet stay in Redis for the next run.
 */
export async function drainDMQueue(maxMs = 45_000): Promise<void> {
  const deadline = Date.now() + maxMs;
  const queue = getDMQueue();
  const worker = createDMWorker();
  try {
    let idleChecks = 0;
    // Two idle checks in a row, so a job that is just being picked up or
    // promoted from "delayed" is not missed.
    while (idleChecks < 2 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 750));
      const c = await queue.getJobCounts("waiting", "active", "prioritized");
      const busy = (c.waiting ?? 0) + (c.active ?? 0) + (c.prioritized ?? 0);
      idleChecks = busy === 0 ? idleChecks + 1 : 0;
    }
  } finally {
    // Waits for jobs in progress, so a DM is never cut off halfway.
    await worker.close();
  }
}

/** One full worker pass: heartbeat, comment sweep, then the queue. */
export async function runWorkerPass(): Promise<void> {
  try {
    await recordWorkerHeartbeat({ pid: process.pid, hostname: "vercel" });
    await attachPendingNextReels();
    await reconcileComments();
  } catch (error) {
    // Jobs already queued by webhooks must still be sent.
    console.error("[Worker pass] Sweep failed:", error);
  }
  await drainDMQueue();
}
