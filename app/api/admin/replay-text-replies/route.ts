import { NextResponse } from "next/server";
import { getCurrentWorkspaceId } from "@/lib/auth";
import { prisma } from "@/lib/db/client";
import { getDMQueue } from "@/lib/queue/client";
import { parseMessageEvents } from "@/lib/meta/webhook";
import { enqueueTextReplyChecks } from "@/lib/queue/process-webhook";

export const runtime = "nodejs";

// emreozden.ai: re-run the "typed reply counts as a tap" check for DMs that
// arrived before it existed. GET = dry run (counts), POST = enqueue.
async function run(dry: boolean) {
  const workspaceId = await getCurrentWorkspaceId();
  if (!workspaceId) return NextResponse.json({ success: false, error: "Unauthorized" }, { status: 401 });
  const accounts = await prisma.instagramAccount.findMany({ where: { workspaceId }, select: { id: true, instagramId: true } });
  const accMap = new Map<string, string>(accounts.map((a: { id: string; instagramId: string }) => [a.instagramId, a.id] as [string, string]));
  const events = await prisma.webhookEvent.findMany({
    where: { createdAt: { gte: new Date(Date.now() - 72 * 60 * 60 * 1000) } },
    select: { payload: true },
    orderBy: { createdAt: "asc" },
  });
  const senders = new Map<string, string>();
  for (const e of events) {
    for (const m of parseMessageEvents(e.payload as unknown as Parameters<typeof parseMessageEvents>[0])) {
      if (accMap.has(m.instagramAccountId)) senders.set(m.senderId, m.instagramAccountId);
    }
  }
  let queued = 0;
  if (!dry) {
    const queue = getDMQueue();
    let i = 0;
    for (const [userId, igId] of senders) {
      const n = await enqueueTextReplyChecks(queue, igId, accMap.get(igId), userId, i * 90 * 1000);
      if (n) i++;
      queued += n;
    }
  }
  return NextResponse.json({ success: true, webhookEvents: events.length, senders: senders.size, queued });
}

export async function GET() { return run(true); }
export async function POST() { return run(false); }
