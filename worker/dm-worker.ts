import { createDMWorker } from "@/lib/queue/dm-worker";
import { recordWorkerHeartbeat } from "@/lib/ops/worker-health";
import { reconcileComments } from "@/lib/polling/comment-reconciler";
import { attachPendingNextReels } from "@/lib/automation/attach-next-reel";
import os from "node:os";
import { prisma } from "@/lib/db/client";
import { createInstagramContext } from "@/lib/instagram/context";
import { subscribeInstagramAccountToWebhooks } from "@/lib/meta/client";
import {
  getDMQueue,
  POSTBACK_JOB_NAME,
  MESSAGE_JOB_NAME,
} from "@/lib/queue/client";
import { zernioRequest } from "@/lib/zernio/client";
import { getConversationMessages } from "@/lib/instagram/read-inbox";

// emreozden.ai: comment DMs were paced at one a minute, which fell behind a
// viral reel. Kept at 80 an hour: upstream saw Instagram refuse every new
// conversation for hours at about 134 an hour, and at about 85 an hour when
// sustained, so this stays under both.
process.env.COMMENT_DM_MAX_PER_HOUR = "80";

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

// Follow-gate polling. Meta does not push messaging webhooks for this app, so
// button taps never arrive. Instagram only answers the follow-status question
// for people who have tapped a button or written to us, so that answer doubles
// as the tap signal: a boolean means "this person is waiting". Followers get
// the link, non-followers get the follow prompt once and are re-checked until
// they follow.
const GATE_POLL_INTERVAL_MS = 2 * 60_000;
const GATE_MAX_CHECKS = 36;
const GATE_HOT_MAX = 16;
const GATE_LOOKBACK_MS = 72 * 3600_000;
const GATE_RETRY_MS = 6 * 3600_000;
const gateLastChecked = new Map<string, number>();
const gateHot = new Map<string, number>();
const gateLinkQueued = new Map<string, number>();
const gatePromptQueued = new Set<string>();
let gateRunning = false;
let gatePolls = 0;

async function pollFollowGate() {
  if (gateRunning) return;
  gateRunning = true;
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
      const automations = await prisma.automation.findMany({
        where: {
          instagramAccountId: account.id,
          isActive: true,
          openingDmEnabled: true,
        },
        select: { id: true, requireFollow: true },
      });
      if (automations.length === 0) continue;
      const ids = automations.map((a) => a.id);
      const since = new Date(Date.now() - GATE_LOOKBACK_MS);
      const [opened, revealed] = await Promise.all([
        prisma.dmLog.findMany({
          where: {
            instagramAccountId: account.id,
            automationId: { in: ids },
            status: "SENT",
            createdAt: { gte: since },
            NOT: { commentId: { startsWith: "reveal:" } },
          },
          orderBy: { createdAt: "desc" },
          select: { automationId: true, commenterId: true, createdAt: true },
          take: 3000,
        }),
        prisma.dmLog.findMany({
          where: {
            instagramAccountId: account.id,
            automationId: { in: ids },
            status: "SENT",
            commentId: { startsWith: "reveal:" },
            updatedAt: { gte: since },
          },
          select: { automationId: true, commenterId: true, updatedAt: true },
        }),
      ]);
      const revealedAt = new Map<string, number>();
      for (const r of revealed) {
        revealedAt.set(r.automationId + "|" + r.commenterId, r.updatedAt.getTime());
      }
      const seen = new Set<string>();
      const candidates: { key: string; automationId: string; userId: string; at: number }[] = [];
      for (const log of opened) {
        if (!log.commenterId || log.commenterId === account.instagramId) continue;
        const key = log.automationId + "|" + log.commenterId;
        if (seen.has(key)) continue;
        seen.add(key);
        if ((revealedAt.get(key) ?? 0) >= log.createdAt.getTime()) continue;
        candidates.push({
          key,
          automationId: log.automationId,
          userId: log.commenterId,
          at: log.createdAt.getTime(),
        });
      }
      const now = Date.now();
      for (const [key, at] of gateHot) {
        if (now - at > 24 * 3600_000 || !seen.has(key)) gateHot.delete(key);
      }
      const hot = candidates.filter((c) => gateHot.has(c.key)).slice(0, GATE_HOT_MAX);
      const rest = candidates
        .filter((c) => !gateHot.has(c.key))
        .sort((x, y) => {
          const lx = gateLastChecked.get(x.key) ?? 0;
          const ly = gateLastChecked.get(y.key) ?? 0;
          return lx !== ly ? lx - ly : y.at - x.at;
        })
        .slice(0, GATE_MAX_CHECKS - hot.length);
      const batch = [...hot, ...rest];
      let following = 0;
      let notFollowing = 0;
      let noTap = 0;
      let linkQueued = 0;
      let promptQueued = 0;
      let usage = "";
      const samples: string[] = [];
      const checkOne = async (c: (typeof batch)[number]) => {
        gateLastChecked.set(c.key, Date.now());
        let follows: boolean | null = null;
        try {
          const r = await fetch(
            base + "/" + c.userId + "?fields=is_user_follow_business",
            {
              headers: { Authorization: "Bearer " + ctx.accessToken },
              signal: AbortSignal.timeout(12_000),
            }
          );
          usage = r.headers.get("x-app-usage") ?? usage;
          const body = (await r.json().catch(() => null)) as
            | { is_user_follow_business?: unknown; error?: { message?: string; code?: number } }
            | null;
          if (r.ok && typeof body?.is_user_follow_business === "boolean") {
            follows = body.is_user_follow_business;
          } else if (samples.length < 2) {
            samples.push(
              r.status + " " + String(body?.error?.code ?? "") + " " + String(body?.error?.message ?? "no field").slice(0, 140)
            );
          }
        } catch (error) {
          if (samples.length < 2) {
            samples.push("ERR " + (error instanceof Error ? error.message : "unknown"));
          }
        }
        if (follows === null) {
          noTap += 1;
          return;
        }
        const automation = automations.find((a) => a.id === c.automationId);
        if (!automation) return;
        const needsFollow = automation.requireFollow && follows === false;
        if (needsFollow) {
          notFollowing += 1;
          gateHot.set(c.key, gateHot.get(c.key) ?? Date.now());
          if (gatePromptQueued.has(c.key)) return;
          gatePromptQueued.add(c.key);
          await getDMQueue().add(
            POSTBACK_JOB_NAME,
            {
              instagramAccountId: account.instagramId,
              accountConnectionId: account.id,
              userId: c.userId,
              payload: "followcheck:" + automation.id + ":open",
              mid: "gate_prompt_" + c.userId,
            },
            { jobId: "gatep_" + automation.id + "_" + c.userId + "_" + Math.floor(Date.now() / GATE_RETRY_MS) }
          );
          promptQueued += 1;
          return;
        }
        following += 1;
        const last = gateLinkQueued.get(c.key) ?? 0;
        if (Date.now() - last < GATE_RETRY_MS) return;
        gateLinkQueued.set(c.key, Date.now());
        const bucket = Math.floor(Date.now() / GATE_RETRY_MS);
        await getDMQueue().add(
          POSTBACK_JOB_NAME,
          {
            instagramAccountId: account.instagramId,
            accountConnectionId: account.id,
            userId: c.userId,
            payload:
              (automation.requireFollow ? "followcheck:" : "reveal:") + automation.id + ":open",
            mid: "gate_link_" + c.userId + "_" + bucket,
          },
          { jobId: "gatel_" + automation.id + "_" + c.userId + "_" + bucket }
        );
        linkQueued += 1;
      };
      for (let i = 0; i < batch.length; i += 6) {
        await Promise.all(batch.slice(i, i + 6).map((c) => checkOne(c)));
      }
      gatePolls += 1;
      console.log(
        "[Gate] waiting=" + candidates.length +
          " checked=" + batch.length +
          " following=" + following +
          " not_following=" + notFollowing +
          " no_tap=" + noTap +
          " link_queued=" + linkQueued +
          " prompt_queued=" + promptQueued +
          " usage=" + usage +
          (samples.length ? " sample=" + samples.join(" || ") : "")
      );
    }
  } catch (error) {
    console.error(
      "[Gate] poll failed:",
      error instanceof Error ? error.message : error
    );
  } finally {
    gateRunning = false;
  }
}
// Disabled: Meta answers every follow-status read with (#200) until the app
// holds Advanced Access to instagram_manage_messages. Re-enable after review.
if (process.env.GATE_POLL_ENABLED === "true") {
  setTimeout(() => void pollFollowGate(), 20_000);
  setInterval(() => void pollFollowGate(), GATE_POLL_INTERVAL_MS);
}

// One-off probes: which inbox endpoints answer for this token.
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
      const page = "1433689326496837";
      const get = async (label: string, path: string) => {
        try {
          const r = await fetch(base + path, {
            headers: { Authorization: "Bearer " + ctx.accessToken },
            signal: AbortSignal.timeout(50_000),
          });
          const t = await r.text();
          console.log("[Diag] " + label + " " + r.status + " " + t.slice(0, 300));
        } catch (error) {
          console.log("[Diag] " + label + " ERR " + (error instanceof Error ? error.message : "unknown"));
        }
      };
      await Promise.all([
        get("ig", "/" + ig + "?fields=id,username"),
        get("page", "/" + page + "?fields=id,name"),
        get("pageconv", "/" + page + "/conversations?platform=instagram&limit=1&fields=id,updated_time"),
        get("igconv50s", "/" + ig + "/conversations?platform=instagram&limit=1&fields=id"),
      ]);
    }
  } catch (error) {
    console.log("[Diag] failed " + (error instanceof Error ? error.message : "unknown"));
  }
}
if (process.env.META_DIAG === "true") setTimeout(() => void diagnoseConnection(), 45_000);

// Inbox recovery for Zernio accounts. Button taps and keyword DMs that arrived
// while messaging events were not being delivered are still sitting unanswered
// in the inbox. Read the recent conversations and hand each unanswered tap or
// keyword to the normal flow (follow check, then link or follow prompt).
// Kept small on purpose: Zernio allows 60 requests a minute and a 429 on a
// comment send pauses every comment DM for 15 minutes.
const RECOVERY_INTERVAL_MS = 2 * 60_000;
const RECOVERY_MAX_PER_RUN = 8;
const recSleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const recoverySeen = new Set<string>();
let recoveryRunning = false;
const recNorm = (s: string | null | undefined) =>
  (s ?? "").replace(/\s+/g, " ").trim();
const recFold = (s: string | null | undefined) =>
  recNorm(s).toLocaleLowerCase("tr");

async function recoverInbox() {
  if (recoveryRunning) return;
  recoveryRunning = true;
  try {
    const accounts = await prisma.instagramAccount.findMany({
      where: { provider: "ZERNIO" },
    });
    for (const account of accounts) {
      const ctx = await createInstagramContext(account as never);
      if (ctx.provider !== "ZERNIO") continue;
      const automations = await prisma.automation.findMany({
        where: { instagramAccountId: account.id, isActive: true },
        select: {
          id: true,
          keywords: true,
          dmTriggerEnabled: true,
          requireFollow: true,
          openingDmEnabled: true,
          openingDmMessage: true,
          openingDmButtonLabel: true,
          followPromptMessage: true,
          followPromptButtonLabel: true,
        },
      });
      if (automations.length === 0) continue;
      type RecList = {
        data: {
          id: string;
          participantId?: string;
          participantUsername?: string;
          updatedTime: string;
          lastMessage: string;
        }[];
        pagination?: { hasMore?: boolean; nextCursor?: string };
      };
      // Page through the inbox (newest first) until conversations are older
      // than the 23 h reply window; a busy inbox pushes waiting taps past page 1.
      const list: RecList = { data: [] };
      let cursor = "";
      for (let page = 0; page < 8; page++) {
        const path =
          "/inbox/conversations?accountId=" +
          encodeURIComponent(ctx.accountId) +
          "&sortOrder=desc&limit=100" +
          (cursor ? "&cursor=" + encodeURIComponent(cursor) : "");
        const res = await zernioRequest<RecList>({ apiKey: ctx.apiKey, path });
        list.data.push(...(res.data ?? []));
        const lastItem = res.data?.[res.data.length - 1];
        const lastAt = lastItem ? Date.parse(lastItem.updatedTime) : 0;
        if (!res.pagination?.hasMore || !res.pagination.nextCursor) break;
        if (lastAt && Date.now() - lastAt > 23 * 3600_000) break;
        cursor = res.pagination.nextCursor;
        await recSleep(1200);
      }
      let fresh = 0;
      let taps = 0;
      let keywords = 0;
      let answered = 0;
      let unknown = 0;
      for (const conv of list.data) {
        if (taps + keywords >= RECOVERY_MAX_PER_RUN) break;
        if (!conv.participantId) continue;
        const updated = Date.parse(conv.updatedTime);
        if (!updated || Date.now() - updated > 23 * 3600_000) continue;
        fresh += 1;
        const key = conv.id + "|" + conv.updatedTime;
        if (recoverySeen.has(key)) continue;
        const last = recNorm(conv.lastMessage);
        if (!last) continue;
        const isFollowTap = automations.some(
          (a) => last === recNorm(a.followPromptButtonLabel)
        );
        const isOpenTap = automations.some(
          (a) => last === recNorm(a.openingDmButtonLabel)
        );
        const keywordAutomation = automations.find(
          (a) =>
            a.dmTriggerEnabled &&
            a.keywords.some((k) => recFold(k) === recFold(last))
        );
        if (!isFollowTap && !isOpenTap && !keywordAutomation) continue;
        await recSleep(1200);
        const msgs = await getConversationMessages({
          context: ctx,
          conversationId: conv.id,
        });
        recoverySeen.add(key);
        const newest = msgs[0];
        if (!newest || newest.from?.id === account.instagramId) {
          answered += 1;
          continue;
        }
        if (isFollowTap || isOpenTap) {
          const ours = msgs.find((m) => m.from?.id === account.instagramId);
          const oursText = recNorm(ours?.message);
          let automation = oursText
            ? automations.find(
                (a) =>
                  oursText === recNorm(a.openingDmMessage) ||
                  oursText === recNorm(a.followPromptMessage)
              )
            : undefined;
          if (!automation) {
            const log = await prisma.dmLog.findFirst({
              where: {
                instagramAccountId: account.id,
                NOT: { commentId: { startsWith: "reveal:" } },
                OR: [
                  { commenterId: conv.participantId },
                  ...(conv.participantUsername
                    ? [{ commenterName: conv.participantUsername }]
                    : []),
                ],
              },
              orderBy: { createdAt: "desc" },
              select: { automationId: true },
            });
            automation = automations.find((a) => a.id === log?.automationId);
          }
          if (!automation) {
            unknown += 1;
            continue;
          }
          const payload = isFollowTap
            ? "followcheck:" + automation.id
            : (automation.requireFollow ? "followcheck:" : "reveal:") +
              automation.id +
              ":open";
          await getDMQueue().add(
            POSTBACK_JOB_NAME,
            {
              instagramAccountId: account.instagramId,
              accountConnectionId: account.id,
              userId: conv.participantId,
              payload,
              mid: "rec_" + conv.id + "_" + updated,
            },
            { jobId: "rec_tap_" + conv.id.replace(/[^A-Za-z0-9]/g, "") + "_" + updated }
          );
          taps += 1;
        } else if (keywordAutomation) {
          await getDMQueue().add(
            MESSAGE_JOB_NAME,
            {
              instagramAccountId: account.instagramId,
              accountConnectionId: account.id,
              messageId: "rec_" + conv.id + "_" + updated,
              messageText: newest.message ?? conv.lastMessage,
              senderId: conv.participantId,
            },
            { jobId: "rec_msg_" + conv.id.replace(/[^A-Za-z0-9]/g, "") + "_" + updated }
          );
          keywords += 1;
        }
      }
      console.log(
        "[Recover] conversations=" + list.data.length +
          " last23h=" + fresh +
          " taps_queued=" + taps +
          " keywords_queued=" + keywords +
          " already_answered=" + answered +
          " unknown_campaign=" + unknown
      );
    }
  } catch (error) {
    console.error(
      "[Recover] failed:",
      error instanceof Error ? error.message : error
    );
  } finally {
    recoveryRunning = false;
  }
}
setTimeout(() => void recoverInbox(), 30_000);
setInterval(() => void recoverInbox(), RECOVERY_INTERVAL_MS);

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
