import { randomUUID } from "node:crypto";
import { attachPendingNextReels } from "@/lib/automation/attach-next-reel";
import { recordWorkerHeartbeat } from "@/lib/ops/worker-health";
import { reconcileComments } from "@/lib/polling/comment-reconciler";
import { getDMQueue, getRedisConnection } from "@/lib/queue/client";
import { createDMWorker } from "@/lib/queue/dm-worker";

const LOCK_KEY = "lock:dm-drain";
const LOCK_MS = 120_000;
const RELEASE_LOCK_SCRIPT = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
end
return 0
`;

async function readyJobs(): Promise<number> {
  const c = await getDMQueue().getJobCounts("waiting", "active", "prioritized");
  return (c.waiting ?? 0) + (c.active ?? 0) + (c.prioritized ?? 0);
}

async function drainOnce(deadline: number): Promise<void> {
  const worker = createDMWorker();
  // Fewer jobs at once than the always-on worker: the database pool is small.
  worker.concurrency = 2;
  try {
    let idleChecks = 0;
    // Two idle checks in a row, so a job that is just being picked up or
    // promoted from "delayed" is not missed.
    while (idleChecks < 2 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 750));
      idleChecks = (await readyJobs()) === 0 ? idleChecks + 1 : 0;
    }
  } finally {
    // Waits for jobs in progress, so a DM is never cut off halfway.
    await worker.close();
  }
}

/**
 * Serverless stand-in for `npm run worker`, for deployments with no always-on
 * host: run the queue worker until nothing is ready to process, then stop.
 * Delayed jobs that are not due yet stay in Redis for the next run.
 *
 * Only one worker runs at a time. Every DM and public reply we send comes back
 * as a webhook, so without the lock each send would start another worker and
 * exhaust a small Redis plan's connections.
 */
export async function drainDMQueue(maxMs = 45_000): Promise<void> {
  const deadline = Date.now() + maxMs;
  const redis = getRedisConnection();
  const token = randomUUID();
  // Checking again after the lock is released covers a job whose own webhook
  // found the lock taken just as this worker was finishing.
  do {
    if (!(await redis.set(LOCK_KEY, token, "PX", LOCK_MS, "NX"))) return;
    try {
      await drainOnce(deadline);
    } finally {
      await redis.eval(RELEASE_LOCK_SCRIPT, 1, LOCK_KEY, token);
    }
  } while (Date.now() < deadline && (await readyJobs()) > 0);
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
