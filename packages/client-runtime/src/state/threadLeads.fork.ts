import * as DateTime from "effect/DateTime";

import { scopedThreadKey, scopeThreadRef } from "../environment/scoped.ts";
import type { EnvironmentThreadShell } from "./models.ts";
import { reportOwnerKey, type ReportFolderThread } from "./reportFolders.fork.ts";
import {
  pinOrderKeyBetween,
  planPinnedReorder,
  resolveThreadActivityTimestamp,
} from "./threadSort.ts";
import { resolveThreadListStatus, resolveThreadRequest } from "./threadStatus.ts";

type Thread = EnvironmentThreadShell;
type ReportingThread = Pick<Thread, "environmentId" | "id" | "reportTo">;

const keyOf = (thread: Pick<Thread, "environmentId" | "id">) =>
  scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));

/** The nearest marked thread up the `reportTo` chain; a cycle or an unloaded owner ends the walk. */
export function nearestLead<T extends ReportingThread & Pick<Thread, "lead">>(
  thread: T,
  threadByKey: ReadonlyMap<string, T>,
): T | null {
  const seen = new Set([keyOf(thread)]);
  let ownerKey = reportOwnerKey(thread);
  while (ownerKey !== null && !seen.has(ownerKey)) {
    seen.add(ownerKey);
    const owner = threadByKey.get(ownerKey);
    if (owner === undefined) return null;
    if (owner.lead === true) return owner;
    ownerKey = reportOwnerKey(owner);
  }
  return null;
}

/**
 * The owner each thread folds under when some leads are snoozed: such a lead takes its workers from
 * any depth, as it does while awake, and every other thread keeps its direct owner.
 */
export function ownerKeyUnderSnoozedLeads(input: {
  readonly loaded: ReadonlyArray<Thread>;
  readonly snoozed: ReadonlyArray<Thread>;
}): (thread: ReportFolderThread) => string | null {
  const snoozedLeads = new Set(
    input.snoozed.filter((thread) => thread.lead === true && thread.foldChildren !== false),
  );
  if (snoozedLeads.size === 0) return reportOwnerKey;
  const threadByKey = new Map(input.loaded.map((thread) => [keyOf(thread), thread]));
  const leadKeys = new Set([...snoozedLeads].map(keyOf));
  return (thread) => {
    const loaded = threadByKey.get(keyOf(thread));
    if (loaded !== undefined && loaded.lead !== true) {
      const lead = nearestLead(loaded, threadByKey);
      if (lead !== null && leadKeys.has(keyOf(lead))) return keyOf(lead);
    }
    return reportOwnerKey(thread);
  };
}

/**
 * Whether the thread waits on the user. Approvals and questions leave when answered. A mark steps
 * aside while the user's own later message has no finished turn yet, and is back when that ends.
 */
function threadNeedsUser(thread: Thread): boolean {
  if (resolveThreadRequest(thread) !== null) return true;
  return activeNeedsAttention(thread) !== null;
}

function activeNeedsAttention(thread: Thread) {
  const mark = thread.source.needsAttention;
  if (mark == null) return null;
  const answer = thread.latestUserMessageRun;
  return answer?.completedAt === null && Date.parse(answer.sentAt) > Date.parse(mark.at)
    ? null
    : mark;
}

export type NeedsUserState = "approval" | "input" | "action" | "request" | "marked";

interface NeedsUserDetail {
  readonly state: NeedsUserState;
  /** The agent's own words, when the thread is marked. */
  readonly reason: string | null;
  readonly deadline: string | null;
}

export function needsUserDetail(thread: Thread): NeedsUserDetail {
  const mark = activeNeedsAttention(thread);
  return {
    state: resolveThreadRequest(thread) ?? "marked",
    reason: mark?.reason ?? null,
    deadline: mark?.deadline ?? null,
  };
}

function waitingSince(thread: Thread): number {
  const request = thread.source.pendingRuntimeRequest;
  const since = [
    activeNeedsAttention(thread)?.at,
    request == null ? null : DateTime.formatIso(request.createdAt),
    thread.pendingUserInputAt,
  ].flatMap((value) => (value ? [Date.parse(value)] : []));
  return since.length > 0 ? Math.min(...since) : Date.parse(thread.createdAt);
}

const byIdentity = (left: Thread, right: Thread) =>
  left.id.localeCompare(right.id) || left.environmentId.localeCompare(right.environmentId);

/** The soonest deadline first, then the longest wait. */
function sortNeedsYou(threads: ReadonlyArray<Thread>): Thread[] {
  const rank = new Map(
    threads.map((thread) => {
      const deadline = Date.parse(activeNeedsAttention(thread)?.deadline ?? "");
      return [
        thread,
        { deadline: Number.isNaN(deadline) ? Infinity : deadline, since: waitingSince(thread) },
      ];
    }),
  );
  return [...threads].sort((left, right) => {
    const a = rank.get(left)!;
    const b = rank.get(right)!;
    if (a.deadline !== b.deadline) return a.deadline < b.deadline ? -1 : 1;
    return a.since - b.since || byIdentity(left, right);
  });
}

/** Dragged leads by key, then the others oldest first. Activity never moves a lead. */
export function sortLeads(leads: ReadonlyArray<Thread>): Thread[] {
  return [...leads].sort((left, right) => {
    const a = left.leadOrderKey;
    const b = right.leadOrderKey;
    if (a !== b) {
      if (a === undefined) return 1;
      if (b === undefined) return -1;
      return a < b ? -1 : 1;
    }
    return (
      (a === undefined ? Date.parse(left.createdAt) - Date.parse(right.createdAt) : 0) ||
      byIdentity(left, right)
    );
  });
}

/**
 * The key writes that put the moved lead where `orderedKeys` lists it. Leads without a key list
 * last, so the ones above the drop take a key too; the ones below keep their default place.
 */
export function planLeadReorder(input: {
  readonly orderedKeys: ReadonlyArray<string>;
  readonly movedKey: string;
  /** Every loaded thread, so a hidden lead's key is not given out twice. */
  readonly threads: ReadonlyArray<Pick<Thread, "environmentId" | "id" | "leadOrderKey">>;
}): ReadonlyArray<{ readonly id: string; readonly orderKey: string }> {
  const { orderedKeys, movedKey } = input;
  const movedIndex = orderedKeys.indexOf(movedKey);
  if (movedIndex === -1) return [];
  const keysById = new Map(input.threads.map((thread) => [keyOf(thread), thread.leadOrderKey]));
  const taken = new Set(keysById.values());
  const start = orderedKeys.findIndex((id) => id === movedKey || keysById.get(id) === undefined);
  const upper = keysById.get(orderedKeys[movedIndex + 1] ?? "") ?? null;
  let lower = start === 0 ? null : (keysById.get(orderedKeys[start - 1]!) ?? null);
  const assignments: Array<{ id: string; orderKey: string }> = [];
  for (const id of orderedKeys.slice(start, movedIndex + 1)) {
    let orderKey = pinOrderKeyBetween(lower, upper);
    while (orderKey !== null && taken.has(orderKey)) orderKey = pinOrderKeyBetween(orderKey, upper);
    // Two machines can give neighbors the same key, which leaves no room between them.
    if (orderKey === null)
      return planPinnedReorder({
        orderedIds: orderedKeys,
        keysById,
        movedId: movedKey,
        writableIds: new Set(orderedKeys),
      });
    assignments.push({ id, orderKey });
    lower = orderKey;
  }
  return assignments;
}

const isThreadRunning = (thread: Thread): boolean => {
  const status = resolveThreadListStatus(thread);
  return status === "working" || status === "preparing";
};

const activityMs = (thread: Thread) => {
  const at = Date.parse(resolveThreadActivityTimestamp(thread) ?? thread.createdAt);
  return Number.isNaN(at) ? 0 : at;
};

export interface LeadFolder {
  readonly lead: Thread;
  /** Running first, then the most recent. */
  readonly workers: ReadonlyArray<Thread>;
  readonly runningCount: number;
}

export interface NeedsYouItem {
  readonly thread: Thread;
  readonly lead: Thread | null;
  /** The thread also has its own row in Leads. */
  readonly inLeads: boolean;
}

interface ThreadLeadPlacement {
  readonly needsYou: ReadonlyArray<NeedsYouItem>;
  readonly leads: ReadonlyArray<LeadFolder>;
  /** Threads drawn only in Needs you or Leads; the list below leaves them out. */
  readonly placedKeys: ReadonlySet<string>;
}

const NO_PLACEMENT: ThreadLeadPlacement = { needsYou: [], leads: [], placedKeys: new Set() };

interface ThreadLeadInput {
  /** Listed threads outside Snoozed and Settled. */
  readonly open: ReadonlyArray<Thread>;
  readonly settled: ReadonlyArray<Thread>;
  /** Every loaded thread: an owner can be out of the list's scope. */
  readonly loaded: ReadonlyArray<Thread>;
  /** The report-folder setting; without it workers keep their own places. */
  readonly foldWorkers: boolean;
}

// Move planning only needs membership. Skip sorting workers and computing running counts there.
function collectThreadLeads(input: ThreadLeadInput) {
  const listed = input.settled.length === 0 ? input.open : [...input.open, ...input.settled];
  const leads = input.open.filter((thread) => thread.lead === true);
  const needsYou = listed.filter(threadNeedsUser);
  if (leads.length === 0 && needsYou.length === 0) return null;

  const threadByKey = new Map(input.loaded.map((thread) => [keyOf(thread), thread]));
  const workersByLeadKey = new Map<string, Thread[]>(leads.map((lead) => [keyOf(lead), []]));
  const inLeads = new Set(workersByLeadKey.keys());
  if (input.foldWorkers && leads.length > 0) {
    for (const thread of listed) {
      if (thread.lead === true || thread.reportTo == null) continue;
      const lead = nearestLead(thread, threadByKey);
      if (lead === null || lead.foldChildren === false) continue;
      const workers = workersByLeadKey.get(keyOf(lead));
      if (workers === undefined) continue;
      workers.push(thread);
      inLeads.add(keyOf(thread));
    }
  }
  return {
    leads,
    needsYou,
    threadByKey,
    workersByLeadKey,
    inLeads,
    placedKeys: new Set([...inLeads, ...needsYou.map(keyOf)]),
  };
}

export function placedThreadKeys(input: ThreadLeadInput): ReadonlySet<string> {
  return collectThreadLeads(input)?.placedKeys ?? NO_PLACEMENT.placedKeys;
}

/**
 * Places threads in Needs you and Leads. A thread keeps one row in the whole list, except that a
 * lead or its worker is drawn in both when it needs the user. Snoozed threads are not passed in.
 */
export function placeThreadLeads(input: ThreadLeadInput): ThreadLeadPlacement {
  const groups = collectThreadLeads(input);
  if (groups === null) return NO_PLACEMENT;
  const { leads, needsYou, threadByKey, workersByLeadKey, inLeads, placedKeys } = groups;
  return {
    needsYou: sortNeedsYou(needsYou).map((thread) => ({
      thread,
      lead: thread.lead === true ? null : nearestLead(thread, threadByKey),
      inLeads: inLeads.has(keyOf(thread)),
    })),
    leads: sortLeads(leads).map((lead) => {
      const workers = workersByLeadKey.get(keyOf(lead)) ?? [];
      const running = new Set(workers.filter(isThreadRunning));
      return {
        lead,
        workers: [...workers].sort(
          (left, right) =>
            Number(running.has(right)) - Number(running.has(left)) ||
            activityMs(right) - activityMs(left) ||
            byIdentity(left, right),
        ),
        runningCount: running.size,
      };
    }),
    placedKeys,
  };
}
