import { createDMWorker } from "@/lib/queue/dm-worker";
import { recordWorkerHeartbeat } from "@/lib/ops/worker-health";
import { reconcileComments } from "@/lib/polling/comment-reconciler";
import { attachPendingNextReels } from "@/lib/automation/attach-next-reel";
import os from "node:os";
import { prisma } from "@/lib/db/client";
import { createInstagramContext } from "@/lib/instagram/context";
import { subscribeInstagramAccountToWebhooks } from "@/lib/meta/client";

const worker = createDMWorker();
const startedAt = new Date().toISOString();
const HEARTBEAT_INTERVAL_MS = 30_000;
// Polling safety net for comments that webhooks miss. Runs in the worker because
// it must fire every few minutes and Vercel's free crons only run once a day.
const POLL_INTERVAL_MS = Number(
  process.env.COMMENT_POLL_INTERVAL_MS ?? 5 * 60_000
);

console.log("[DM Worker] Started");

async function heartbeat() {
  try {
    await recordWorkerHeartbeat({
      pid: process.pid,
      hostname: os.hostname(),
      startedAt,
    });
  } catch (error) {
    const message = error instanceof Error ? error.message : "Unknown error";
    console.error("[DM Worker] Heartbeat failed:", message);
  }
}

void heartbeat();
const heartbeatTimer = setInterval(() => void heartbeat(), HEARTBEAT_INTERVAL_MS);

async function poll() {
  try {
    const attached = await attachPendingNextReels();
    if (attached.bound > 0 || attached.failedAccounts > 0) {
      console.log("[DM Worker] Next-reel attachment:", attached);
    }
    await reconcileComments();
  } catch (error) {
    const message = error instanceof Error ? error.message : "Unknown error";
    console.error("[DM Worker] Comment reconciliation failed:", message);
  }
}

// Re-subscribe connected accounts on boot so newly added webhook fields
// (e.g. messaging_postbacks for button taps) take effect without reconnecting.
async function resubscribeAccounts() {
  try {
    const accounts = await prisma.instagramAccount.findMany({ where: { provider: "META" } });
    for (const account of accounts) {
      try {
        const ctx = await createInstagramContext(account as never);
        if (ctx.provider !== "META") continue;
        const result = await subscribeInstagramAccountToWebhooks(account.instagramId, {
          accessToken: ctx.accessToken,
          unifiedLogin: ctx.unifiedLogin,
        });
        console.log("[DM Worker] Webhook fields resubscribed:", account.instagramId, result);
      } catch (error) {
        console.error("[DM Worker] Resubscribe failed:", account.instagramId, error instanceof Error ? error.message : error);
      }
    }
  } catch (error) {
    console.error("[DM Worker] Resubscribe skipped:", error instanceof Error ? error.message : error);
  }
}
setTimeout(() => void resubscribeAccounts(), 5_000);

// Kick off one sweep shortly after boot, then on a fixed interval.
setTimeout(() => void poll(), 10_000);
const pollTimer = setInterval(() => void poll(), POLL_INTERVAL_MS);

async function shutdown(signal: string) {
  console.log(`[DM Worker] ${signal} received, closing worker`);
  clearInterval(heartbeatTimer);
  clearInterval(pollTimer);
  await worker.close();
  process.exit(0);
}

process.on("SIGINT", () => void shutdown("SIGINT"));
process.on("SIGTERM", () => void shutdown("SIGTERM"));
