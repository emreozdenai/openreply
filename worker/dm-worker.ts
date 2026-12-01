import { createDMWorker } from "@/lib/queue/dm-worker";
import { recordWorkerHeartbeat } from "@/lib/ops/worker-health";
import { reconcileComments } from "@/lib/polling/comment-reconciler";
import { attachPendingNextReels } from "@/lib/automation/attach-next-reel";
import os from "node:os";
import { prisma } from "@/lib/db/client";
import { createInstagramContext } from "@/lib/instagram/context";
import {
  subscribeInstagramAccountToWebhooks,
  getRecentConversationsLite,
} from "@/lib/meta/client";
import { getDMQueue, POSTBACK_JOB_NAME } from "@/lib/queue/client";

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

// Button-tap polling. Meta does not push messaging webhooks for this app, so
// taps on the opening DM's button never arrive. Read the most recent
// conversations instead and hand each fresh tap to the normal postback flow
// (follow check, then link or follow prompt).
const TAP_POLL_INTERVAL_MS = 2 * 60_000;
const TAP_MAX_PER_POLL = 6;
const normText = (s: string | null | undefined) =>
  (s ?? "").replace(/\s+/g, " ").trim();

async function pollButtonTaps() {
  try {
    const accounts = await prisma.instagramAccount.findMany({
      where: { provider: "META" },
    });
    for (const account of accounts) {
      const ctx = await createInstagramContext(account as never);
      if (ctx.provider !== "META") continue;
      const automations = await prisma.automation.findMany({
        where: {
          instagramAccountId: account.id,
          isActive: true,
          openingDmEnabled: true,
        },
        select: {
          id: true,
          requireFollow: true,
          openingDmMessage: true,
          openingDmButtonLabel: true,
          followPromptMessage: true,
          followPromptButtonLabel: true,
        },
      });
      if (automations.length === 0) continue;
      const conversations = await getRecentConversationsLite(
        { accessToken: ctx.accessToken, unifiedLogin: ctx.unifiedLogin },
        account.instagramId,
        20
      );
      let fromUser = 0;
      let queued = 0;
      for (const conv of conversations) {
        if (queued >= TAP_MAX_PER_POLL) break;
        const msgs = conv.messages?.data ?? [];
        const last = msgs[0];
        const senderId = last?.from?.id;
        if (!last || !senderId || senderId === account.instagramId) continue;
        fromUser += 1;
        const created = last.created_time ? Date.parse(last.created_time) : 0;
        if (!created || Date.now() - created > 23 * 3600_000) continue;
        const tapText = normText(last.message);
        if (!tapText) continue;
        const isFollowTap = automations.some(
          (a) => tapText === normText(a.followPromptButtonLabel)
        );
        const isOpenTap = automations.some(
          (a) => tapText === normText(a.openingDmButtonLabel)
        );
        if (!isFollowTap && !isOpenTap) continue;
        const ours = msgs
          .slice(1)
          .find((m) => m.from?.id === account.instagramId);
        const oursText = normText(ours?.message);
        let automation = oursText
          ? automations.find(
              (a) =>
                oursText === normText(a.openingDmMessage) ||
                oursText === normText(a.followPromptMessage)
            )
          : undefined;
        if (!automation) {
          const username = (conv.participants?.data ?? []).find(
            (p) => p.id !== account.instagramId
          )?.username;
          const log = await prisma.dmLog.findFirst({
            where: {
              instagramAccountId: account.id,
              automationId: { in: automations.map((a) => a.id) },
              OR: [
                { commenterId: senderId },
                ...(username ? [{ commenterName: username }] : []),
              ],
            },
            orderBy: { createdAt: "desc" },
            select: { automationId: true },
          });
          automation = automations.find((a) => a.id === log?.automationId);
        }
        if (!automation) continue;
        const payload = isFollowTap
          ? `followcheck:${automation.id}`
          : `${automation.requireFollow ? "followcheck" : "reveal"}:${automation.id}:open`;
        await getDMQueue().add(
          POSTBACK_JOB_NAME,
          {
            instagramAccountId: account.instagramId,
            accountConnectionId: account.id,
            userId: senderId,
            payload,
            mid: `poll_${senderId}_${created}`,
          },
          { jobId: `tap_${senderId}_${created}` }
        );
        queued += 1;
      }
      console.log(
        `[DM Worker] Tap poll: ${conversations.length} conversations, ${fromUser} awaiting reply, ${queued} taps queued`
      );
    }
  } catch (error) {
    console.error(
      "[DM Worker] Tap poll failed:",
      error instanceof Error ? error.message : error
    );
  }
}
setTimeout(() => void pollButtonTaps(), 20_000);
setInterval(() => void pollButtonTaps(), TAP_POLL_INTERVAL_MS);

// One-off connection diagnostics: what the stored token can actually see.
async function diagnoseConnection() {
  try {
    const accounts = await prisma.instagramAccount.findMany({
      where: { provider: "META" },
    });
    for (const account of accounts) {
      const ctx = await createInstagramContext(account as never);
      if (ctx.provider !== "META") continue;
      const base = ctx.unifiedLogin
        ? "https://graph.facebook.com/v25.0"
        : "https://graph.instagram.com/v25.0";
      const ig = account.instagramId;
      const get = async (label: string, path: string) => {
        try {
          const r = await fetch(base + path, {
            headers: { Authorization: "Bearer " + ctx.accessToken },
            signal: AbortSignal.timeout(20_000),
          });
          const t = await r.text();
          console.log("[Diag] " + label + " " + r.status + " " + t.slice(0, 700));
        } catch (error) {
          console.log("[Diag] " + label + " ERR " + (error instanceof Error ? error.message : "unknown"));
        }
      };
      console.log("[Diag] unified=" + String(ctx.unifiedLogin) + " ig=" + ig);
      await get("me", "/me?fields=id,name");
      await get("permissions", "/me/permissions");
      await get("accounts", "/me/accounts?fields=id,name,instagram_business_account");
      await get("conv1", "/" + ig + "/conversations?platform=instagram&limit=1&fields=id,updated_time");
      await get("conv3", "/" + ig + "/conversations?platform=instagram&limit=3&fields=id,updated_time,participants");
      const recent = await prisma.dmLog.findFirst({
        where: { instagramAccountId: account.id },
        orderBy: { createdAt: "desc" },
        select: { commenterId: true },
      });
      if (recent) {
        await get(
          "convuser",
          "/" + ig + "/conversations?platform=instagram&user_id=" + recent.commenterId + "&fields=id,updated_time,messages.limit(3){message,from,created_time}"
        );
      }
      await get("subscribed", "/" + ig + "/subscribed_apps");
    }
  } catch (error) {
    console.log("[Diag] failed " + (error instanceof Error ? error.message : "unknown"));
  }
}
setTimeout(() => void diagnoseConnection(), 12_000);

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
