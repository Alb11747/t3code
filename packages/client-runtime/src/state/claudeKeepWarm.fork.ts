import {
  canRunNow,
  classifyWait,
  claudeWaitOf,
  type ClaudeWaitKind,
  type ClaudeWaitState,
  holdReserve,
  isHoldAccount,
  hasHoldAccountAlternative,
  hasHoldAccountChoice,
  type ClaudeKeepWarmHold,
  waitsForPinnedAccount,
} from "@t3tools/contracts/claudeKeepWarm.fork";
import {
  isCompactionCommandMessage,
  type DelegateStartHold,
  type OrchestrationV2Run,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  type ThreadAccountState,
  threadAccountChoiceFor,
  threadAccountChoiceStalls,
  ThreadAccountWaits,
  THREAD_ACCOUNT_MOVE_COMPACTION_MIN_TOKENS,
} from "@t3tools/contracts/threadAccount.fork";
import type {
  RouterAccountAlias,
  UsageLimitSourceAccount,
} from "@t3tools/contracts/providerUsageLimits";
import * as Schema from "effect/Schema";
import { mSource, msg } from "gt-i18n";
import type { M } from "gt-i18n";

import type { EnvironmentThreadShell, ThreadStructureTurnItem } from "./models.ts";
import type { ChildWait } from "./childWait.fork.ts";
import { formatUpcomingTime } from "./upcomingTime.fork.ts";
import { isActiveSubagentStatus } from "./subagentRuntime.ts";

/**
 * The hold behind the active run's newest keep-warm stall notice: an open one, or one the user
 * `released` (the server clears that mark at the reset). Null when that run is neither.
 */
export function activeKeepWarmHold(
  turnItems: ReadonlyArray<ThreadStructureTurnItem>,
  activeRunId: RunId | null,
): ClaudeKeepWarmHold | null {
  if (activeRunId === null) return null;
  for (let index = turnItems.length - 1; index >= 0; index -= 1) {
    const item = turnItems[index]!;
    if (item.type === "system_notice" && item.runId === activeRunId && item.keepWarm) {
      return item.status === "running" || item.keepWarm.released ? item.keepWarm : null;
    }
  }
  return null;
}

/** Whether the held run is itself a compaction, such as an earlier account move's. */
export function heldRunIsCompaction(
  projection: {
    readonly runs: ReadonlyArray<{ readonly id: RunId; readonly userMessageId: string }>;
    readonly messages: ReadonlyArray<Parameters<typeof isCompactionCommandMessage>[0]>;
  },
  activeRunId: RunId | null,
): boolean {
  const run = projection.runs.find((candidate) => candidate.id === activeRunId);
  const message = projection.messages.find((candidate) => candidate.id === run?.userMessageId);
  return message !== undefined && isCompactionCommandMessage(message);
}

const threadIsHeld = (
  thread: Pick<OrchestrationV2ThreadShell, "keepWarmStalled" | "codexUsageHold" | "startHeld">,
) => thread.keepWarmStalled === true || thread.codexUsageHold != null || thread.startHeld != null;

/**
 * The native subagent a thread's hold names. It has no run, so its own shell never shows the wait.
 */
const heldNativeSubagent = (
  thread: Pick<OrchestrationV2ThreadShell, "keepWarmStalled" | "keepWarmHold">,
) => (thread.keepWarmStalled === true ? thread.keepWarmHold?.subagentThreadId : undefined);

const NO_STALLED_SUBAGENTS: ReadonlyMap<ThreadId, ReadonlyArray<ThreadId>> = new Map();

/**
 * Each thread's direct subagents that are held, or have a
 * held subagent below them, so a parent waiting on one shows the stall. Side chats are not
 * waited on, so they never count.
 */
export function stalledSubagentsByThread(
  threads: ReadonlyArray<
    Pick<
      OrchestrationV2ThreadShell,
      "id" | "lineage" | "keepWarmStalled" | "keepWarmHold" | "codexUsageHold" | "startHeld"
    >
  >,
): ReadonlyMap<ThreadId, ReadonlyArray<ThreadId>> {
  const isSubagent = (thread: Pick<OrchestrationV2ThreadShell, "lineage">) =>
    thread.lineage.relationshipToParent === "subagent" && thread.lineage.sideChat !== true;
  const held = threads.filter((thread) => isSubagent(thread) && threadIsHeld(thread));
  const stalled = new Map<ThreadId, ThreadId[]>();
  for (const thread of threads) {
    const subagentId = heldNativeSubagent(thread);
    if (subagentId !== undefined) stalled.set(thread.id, [subagentId]);
  }
  if (held.length === 0) return stalled.size === 0 ? NO_STALLED_SUBAGENTS : stalled;
  const byId = new Map(threads.map((thread) => [thread.id, thread] as const));
  for (const thread of held) {
    const seen = new Set<ThreadId>([thread.id]);
    let child = thread;
    while (child.lineage.parentThreadId !== null && !seen.has(child.lineage.parentThreadId)) {
      const parentId = child.lineage.parentThreadId;
      seen.add(parentId);
      const ids = stalled.get(parentId);
      if (ids === undefined) stalled.set(parentId, [child.id]);
      else if (!ids.includes(child.id)) ids.push(child.id);
      const parent = byId.get(parentId);
      if (parent === undefined || !isSubagent(parent)) break;
      child = parent;
    }
  }
  return stalled;
}

/**
 * Fork: a held subagent's wait as its row shows it. `viaSubagent` means the subagent itself is
 * not waiting; `wait` is then the first held subagent below it, for rollup counts. `launch` means
 * T3 has not launched it yet, which every label names instead of the router's kind.
 */
export interface SubagentWait {
  readonly wait: ClaudeWaitState;
  readonly launch?: DelegateStartHold | undefined;
  readonly viaSubagent: boolean;
}

const NO_SUBAGENT_WAITS: ReadonlyMap<ThreadId, SubagentWait> = new Map();
const UNEXPLAINED_STALL: ClaudeWaitState = { kind: "stalled", reason: null };
// A Codex usage hold keeps no cache warm, so it waits as held; the router gives it no reason.
const CODEX_HOLD: ClaudeWaitState = { kind: "held", reason: null };

// A released hold keeps `keepWarmStalled` until its reset; it still names the router's kind.
function heldThreadWait(thread: {
  readonly keepWarmHold?: ClaudeKeepWarmHold | null | undefined;
  readonly keepWarmStalled?: boolean | undefined;
  readonly codexUsageHold?: unknown;
  readonly startHeld?: DelegateStartHold | undefined;
}): Omit<SubagentWait, "viaSubagent"> | null {
  if (thread.keepWarmStalled === true) {
    return {
      wait: thread.keepWarmHold == null ? UNEXPLAINED_STALL : claudeWaitOf(thread.keepWarmHold),
    };
  }
  if (thread.codexUsageHold != null) return { wait: CODEX_HOLD };
  return thread.startHeld == null ? null : { wait: CODEX_HOLD, launch: thread.startHeld };
}

/**
 * Fork: the wait behind every subagent `stalledSubagentsByThread` lists, keyed by the subagent.
 * Same single walk up each held subagent's parent chain, so rows read one entry, never the list.
 */
export function subagentWaitsByThread(
  threads: ReadonlyArray<
    Pick<
      OrchestrationV2ThreadShell,
      "id" | "lineage" | "keepWarmStalled" | "keepWarmHold" | "codexUsageHold" | "startHeld"
    >
  >,
): ReadonlyMap<ThreadId, SubagentWait> {
  const isSubagent = (thread: Pick<OrchestrationV2ThreadShell, "lineage">) =>
    thread.lineage.relationshipToParent === "subagent" && thread.lineage.sideChat !== true;
  const held = threads.filter((thread) => isSubagent(thread) && threadIsHeld(thread));
  const waits = new Map<ThreadId, SubagentWait>();
  for (const thread of threads) {
    const subagentId = heldNativeSubagent(thread);
    if (subagentId !== undefined)
      waits.set(subagentId, { ...heldThreadWait(thread)!, viaSubagent: false });
  }
  if (held.length === 0) return waits.size === 0 ? NO_SUBAGENT_WAITS : waits;
  for (const thread of held) {
    waits.set(thread.id, { ...heldThreadWait(thread)!, viaSubagent: false });
  }
  const byId = new Map(threads.map((thread) => [thread.id, thread] as const));
  for (const thread of held) {
    const wait = waits.get(thread.id)!;
    const seen = new Set<ThreadId>([thread.id]);
    let child = thread;
    while (child.lineage.parentThreadId !== null && !seen.has(child.lineage.parentThreadId)) {
      const parent = byId.get(child.lineage.parentThreadId);
      if (parent === undefined || !isSubagent(parent)) break;
      seen.add(parent.id);
      if (!waits.has(parent.id)) waits.set(parent.id, { ...wait, viaSubagent: true });
      child = parent;
    }
  }
  return waits;
}

/**
 * Fork: a related thread row's wait: the subagent rollup's entry, else the thread's own wait,
 * for rows the rollup skips (side chats, reporting threads, the parent).
 */
export function relatedThreadWait(
  threadId: ThreadId,
  thread:
    | {
        readonly keepWarmHold?: ClaudeKeepWarmHold | null | undefined;
        readonly keepWarmStalled?: boolean | undefined;
        readonly codexUsageHold?: unknown;
        readonly startHeld?: DelegateStartHold | undefined;
      }
    | null
    | undefined,
  waits: ReadonlyMap<ThreadId, SubagentWait>,
): SubagentWait | undefined {
  const entry = waits.get(threadId);
  const wait = entry === undefined && thread != null ? heldThreadWait(thread) : null;
  return wait === null ? entry : { ...wait, viaSubagent: false };
}

/** A held subagent row's status: its own kind, or Subagent waiting; unknown stays generic. */
export function subagentWaitStatusLabel(
  wait: SubagentWait | undefined,
  resolve: M = mSource,
): string {
  if (wait === undefined) return resolve(msg("Stalled or held"));
  return wait.viaSubagent ? resolve(msg("Subagent waiting")) : subagentWaitKindLabel(wait, resolve);
}

// An inherited hold explains a descendant without stopping the running parent's timer.
export type SubagentRowWaitLabel = string | { readonly descendant: string } | null;

export const rowWaitText = (wait: SubagentRowWaitLabel) =>
  typeof wait === "string" ? wait : (wait?.descendant ?? null);

/**
 * The wait a subagent's row shows instead of its run status, or null. A native subagent has no run,
 * so only `waits` knows its hold; an ended subagent shows its result even if the hold lingers.
 */
export function subagentRowWaitLabel(
  subagent: Pick<OrchestrationV2Subagent, "childThreadId" | "status">,
  waits: ReadonlyMap<ThreadId, SubagentWait>,
  resolve: M = mSource,
  childWait?: ChildWait,
): SubagentRowWaitLabel {
  if (subagent.childThreadId === null || !isActiveSubagentStatus(subagent.status)) return null;
  const wait = waits.get(subagent.childThreadId);
  if (wait && !wait.viaSubagent) return subagentWaitStatusLabel(wait, resolve);
  if (childWait === undefined) {
    return wait ? { descendant: subagentWaitStatusLabel(wait, resolve) } : null;
  }
  if (childWait.kind === "queued") return resolve(msg("Queued"));
  // oxlint-disable-next-line effecttsgo/global-date -- Relative to the local day on the phone.
  const time = formatUpcomingTime(childWait.until, Date.now(), resolve);
  return time === ""
    ? resolve(msg("Waiting for limit"))
    : resolve(msg`Waiting for limit · ${{ time }}`);
}

export const subagentWaitKindLabel = (
  { wait, launch }: Pick<SubagentWait, "wait" | "launch">,
  resolve: M = mSource,
) => (launch === undefined ? waitKindLabel(wait.kind, resolve) : resolve(msg("Waiting to launch")));

/** A held subagent row's hover: the router's kind and reason, or which kind it waits on. */
export function subagentWaitDetail(wait: SubagentWait | undefined, resolve: M = mSource): string {
  if (wait === undefined) return resolve(msg("Stalled or held"));
  const label =
    wait.launch === undefined
      ? waitLabel(wait.wait, resolve)
      : startHoldLabel(wait.launch, null, resolve);
  return wait.viaSubagent ? resolve(msg`Waiting on a subagent · ${{ wait: label }}`) : label;
}

/**
 * "2 stalled · 1 held" for a rollup of held rows. A subagent waiting on another counts by the
 * kind below it; a row with no known wait, such as a linked environment's, stays generic.
 */
export function stalledRollupLabel(
  waits: ReadonlyArray<SubagentWait | undefined>,
  resolve: M = mSource,
): string {
  let stalled = 0;
  let held = 0;
  let launching = 0;
  let unknown = 0;
  for (const entry of waits) {
    const kind = entry?.wait.kind;
    if (entry?.launch !== undefined) launching += 1;
    else if (kind === "stalled") stalled += 1;
    else if (kind === "held") held += 1;
    else unknown += 1;
  }
  return [
    stalled > 0 ? resolve(msg`${{ count: stalled }} stalled`) : null,
    held > 0 ? resolve(msg`${{ count: held }} held`) : null,
    launching > 0 ? resolve(msg`${{ count: launching }} waiting to launch`) : null,
    unknown > 0 ? resolve(msg`${{ count: unknown }} stalled or held`) : null,
  ]
    .filter((part) => part !== null)
    .join(" · ");
}

/** The rollup as a thread row's status, capitalized like the other statuses: "2 Stalled · 1 Held". */
export const stalledRollupStatus = (...args: Parameters<typeof stalledRollupLabel>): string =>
  stalledRollupLabel(...args).replace(/\d \p{Ll}/gu, (start) => start.toUpperCase());

/**
 * Whether a thread listed as Working or Waiting shows Stalling instead: its own turn is held,
 * or it is waiting while a subagent below it is held.
 */
export function threadShowsKeepWarmStall(
  thread: Pick<EnvironmentThreadShell, "keepWarmStalled" | "stalledSubagentThreadIds">,
  waiting: boolean,
): boolean {
  return (
    thread.keepWarmStalled === true ||
    (waiting && (thread.stalledSubagentThreadIds?.length ?? 0) > 0)
  );
}

/**
 * Fork: a thread's own Claude router wait, with the router's kind and reason. A shell from a
 * server that sends only `keepWarmStalled` reads as an unexplained stall, as it always showed.
 * A released hold keeps `keepWarmStalled` until its reset and still names the router's kind, so
 * a row showing that wait never falls back to "Subagent waiting".
 */
export function threadWait(
  thread: Pick<EnvironmentThreadShell, "keepWarmHold" | "keepWarmStalled">,
): ClaudeWaitState | null {
  if (thread.keepWarmStalled !== true) return classifyWait(thread.keepWarmHold);
  return thread.keepWarmHold == null ? UNEXPLAINED_STALL : claudeWaitOf(thread.keepWarmHold);
}

/**
 * Fork: why T3's own launch queue has not started a delegated run. The router has not seen the run
 * yet, so this never says Held or Stalled, which name the router's waits. Without `formatTime` it
 * leaves the expected start out.
 */
export function startHoldLabel(
  hold: DelegateStartHold,
  formatTime: ((iso: string) => string) | null,
  resolve: M = mSource,
): string {
  const time = hold.until === null || formatTime === null ? null : formatTime(hold.until);
  switch (hold.reason) {
    case "usage_limit":
      return time === null
        ? resolve(msg("Waiting to launch · usage limit reached"))
        : resolve(msg`Waiting to launch · usage limit until ${{ time }}`);
    case "provider_busy":
      return time === null
        ? resolve(msg("Waiting to launch · provider is busy"))
        : resolve(msg`Waiting to launch · provider is busy until ${{ time }}`);
    case "checkout_busy":
      return resolve(msg("Waiting to launch · worktree in use"));
    case "start_slots":
      return resolve(msg("Waiting to launch · other agents starting first"));
  }
}

/**
 * Fork: why a thread's run has not started: a Codex hold, or T3's own launch queue. Null when
 * neither holds it. A list row omits `formatTime` and names only the wait; an open thread passes it
 * and also gets the queue's reason and expected start.
 */
export function startWaitLabel(
  source: Pick<EnvironmentThreadShell["source"], "codexUsageHold" | "startHeld">,
  resolve: M = mSource,
  formatTime?: (iso: string) => string,
): string | null {
  if (source.codexUsageHold != null) {
    return source.codexUsageHold.reason === "paused"
      ? resolve(msg("Codex is paused"))
      : resolve(msg("Waiting for Codex quota"));
  }
  if (source.startHeld == null) return null;
  return formatTime === undefined
    ? resolve(msg("Waiting to launch"))
    : startHoldLabel(source.startHeld, formatTime, resolve);
}

export const waitKindLabel = (kind: ClaudeWaitKind, resolve: M = mSource): string =>
  kind === "held" ? resolve(msg("Held")) : resolve(msg("Stalled"));

/** A router reason in words; a reason this client doesn't know shows as the router wrote it. */
function routerReasonLabel(reason: string, resolve: M = mSource): string {
  switch (reason) {
    case "protected_reserve":
    case "dispatch_limit":
      return resolve(msg("usage reserve"));
    case "worker_cap":
      return resolve(msg("worker usage reserve"));
    case "short_cap":
      return resolve(msg("short-session cap"));
    case "reserve":
    case "keep_alive_room":
      return resolve(msg("cache refresh reserve"));
    case "worker_pace":
      return resolve(msg("worker pace"));
    case "paced_session":
      return resolve(msg("session pace"));
    case "account_bound":
      return resolve(msg("bound to its account"));
    case "no_room":
    case "admission":
      return resolve(msg("waiting for room"));
    case "capped":
    case "quota_margin":
      return resolve(msg("account near its limit"));
    case "quota_unknown":
      return resolve(msg("account usage unknown"));
    case "excluded":
    case "proxy_excluded":
      return resolve(msg("account unavailable"));
    case "near_reset":
      return resolve(msg("near its reset"));
    default:
      return reason.replaceAll("_", " ");
  }
}

/** "Held · usage reserve": the router's kind and, when it gave one, its reason. */
export function waitLabel(
  wait: Pick<ClaudeWaitState, "kind" | "reason">,
  resolve: M = mSource,
): string {
  const kind = waitKindLabel(wait.kind, resolve);
  return wait.reason === null
    ? kind
    : resolve(msg`${{ kind }} · ${{ reason: routerReasonLabel(wait.reason, resolve) }}`);
}

const isThreadAccountWaits = Schema.is(ThreadAccountWaits);

/**
 * What to tell the user after an account change or hold action, or null. `result` is the command's
 * value: only a change that waits for background work names that work.
 */
export function accountChangeWaitCopy(
  result: unknown,
  resolve: M = mSource,
): { readonly title: string; readonly description: string } | null {
  if (!isThreadAccountWaits(result)) return null;
  return {
    title: resolve(msg("The account changes when background work ends")),
    description: resolve(
      msg`The new account needs a new Claude process. New messages wait, because starting it now would stop: ${{ work: result.waitsForBackgroundWork.join(", ") }}`,
    ),
  };
}

/**
 * The queued run Claude refused because starting it would stop protected work, or null. It can be a
 * notification, which has no row in the queue. A paused queue keeps its own text and controls.
 */
export function parkedClaudeRun<
  T extends Pick<OrchestrationV2Run, "status" | "queueHeld" | "waitsForBackgroundWork">,
>(runs: ReadonlyArray<T>): T | null {
  return (
    runs.find(
      (run) =>
        run.status === "queued" &&
        run.queueHeld !== true &&
        run.waitsForBackgroundWork?.reason === "claude_replacement",
    ) ?? null
  );
}

/** Messages stay in order behind a parked run. Only that run may retry, and only as its own turn. */
export function parkedClaudeRunBlocksSend(
  queue: {
    readonly parkedClaudeRun: Pick<OrchestrationV2Run, "id"> | null;
    readonly canSendNow: boolean;
  },
  runId: RunId | null,
): boolean {
  const parked = queue.parkedClaudeRun;
  return parked !== null && !(parked.id === runId && queue.canSendNow);
}

/** Why the queue waits behind a parked run, and how to end the wait. */
export function parkedClaudeRunCopy(
  parked: Pick<OrchestrationV2Run, "id" | "waitsForBackgroundWork">,
  queuedRuns: ReadonlyArray<{ readonly run: Pick<OrchestrationV2Run, "id"> }>,
  resolve: M = mSource,
): string {
  const work = parked.waitsForBackgroundWork?.work.join(", ") ?? "";
  const notice = resolve(
    msg`Restarting Claude would interrupt this work: ${{ work }}. The waiting message retries automatically when the work ends or relevant settings change. Send now can’t skip it because messages stay in order. You can end the work or recurring job, or restore the previous server setting if appropriate.`,
  );
  return queuedRuns.some(({ run }) => run.id === parked.id)
    ? `${notice} ${resolve(msg("You can also remove the waiting message."))}`
    : notice;
}

/**
 * The line under a queued message that is not simply queued, or null. A message that waits for
 * background work names it, since a phone has no hover to ask. For a parked run the notice above
 * the queue names it instead.
 */
export function queuedRunStatusLine(
  entry: {
    readonly delivery: "queued" | "pending" | "delivering";
    readonly deliveryLabel: string;
    readonly run: Pick<
      OrchestrationV2Run,
      "status" | "queueHeld" | "deliveryUncertain" | "waitsForBackgroundWork"
    >;
  },
  resolve: M = mSource,
): string | null {
  const { run } = entry;
  const deliveryLabel = resolve(entry.deliveryLabel);
  if (run.deliveryUncertain === true || parkedClaudeRun([run]) !== null) return deliveryLabel;
  if (run.waitsForBackgroundWork !== undefined) {
    return `${deliveryLabel} · ${run.waitsForBackgroundWork.work.join(", ")}`;
  }
  return entry.delivery === "queued" ? null : deliveryLabel;
}

/**
 * How Run now lifts a hold: a router with usage hold overrides offers a timed override (and one
 * until the reset when it is ahead); an older router releases the conversation until the reset.
 */
export type KeepWarmRunNow =
  | { readonly kind: "override"; readonly untilReset: boolean }
  | { readonly kind: "until_reset" };

/** Read the wait at selection time, since a pause may expire while the menu is open. */
export function compactAndSwitchInput(
  thread: Pick<OrchestrationV2ThreadShell, "id" | "modelSelection" | "accountChoice">,
  account: RouterAccountAlias,
  now: number,
) {
  const choice = threadAccountChoiceFor(thread.accountChoice, thread.modelSelection.instanceId);
  return {
    threadId: thread.id,
    account,
    stall: choice !== null && threadAccountChoiceStalls(choice, now),
    compactFirst: true,
    requireCompaction: true,
  } as const;
}

/** The actions a stall banner or card offers for a live (not released) hold. */
export interface KeepWarmHoldActions {
  readonly runNow: KeepWarmRunNow | null;
  /** Whether the end and limits of a running Run now can change without turning it off. */
  readonly changeRunNow: boolean;
  /**
   * Opens the account picker. The router's own switch waits for a new user prompt, and a waiting
   * turn is almost always between tool calls, so only a chosen account moves it.
   */
  readonly switchAccount: boolean;
  /** Stop waiting for the pinned account until its reset (the `stop_waiting` action). */
  readonly allowFallback: boolean;
  readonly pause: boolean;
  readonly snooze: boolean;
  readonly compact: boolean;
  /**
   * Accounts a warm stall can compact for and then move to (a `compactFirst` set): the compaction
   * runs on the warm cache, so the new account writes only the summary. Empty when not offered.
   */
  readonly compactAndSwitch: ReadonlyArray<UsageLimitSourceAccount>;
  /** Offered only when nothing else would end the wait. */
  readonly stopTurn: boolean;
}

/**
 * Fork: one decision for web and mobile. `accounts` is the thread's account state, null when the
 * provider has no hub with two or more accounts, undefined while it loads; `model` is the thread's.
 */
export function keepWarmHoldActions(input: {
  readonly hold: ClaudeKeepWarmHold;
  readonly accounts: ThreadAccountState | undefined;
  readonly model: string | null;
  readonly now: number;
  /** The conversation's context size, null when unknown. */
  readonly contextTokens?: number | null;
  /** The held run is itself a compaction, which the server never stops for another. */
  readonly heldCompaction?: boolean;
}): KeepWarmHoldActions {
  const { hold, accounts, model, now } = input;
  const resetAhead = hold.resetUnknown !== true && Date.parse(hold.resetAt) > now;
  const waitsForPin = waitsForPinnedAccount(hold);
  const runNow: KeepWarmRunNow | null = !canRunNow(hold)
    ? null
    : hold.usageHoldOverride
      ? { kind: "override", untilReset: resetAhead }
      : resetAhead
        ? { kind: "until_reset" }
        : null;
  const switchAccount = hasHoldAccountChoice(accounts ?? undefined, hold.account);
  const allowFallback =
    waitsForPin &&
    model !== null &&
    hasHoldAccountAlternative(accounts ?? undefined, hold.account, model, now);
  // The router sends a warm stall's compaction past its reserves and caps, though not past the
  // account's own limit. A cold hold's compaction would wait too.
  const compact = hold.kind !== "pin" && !hold.accountSpent;
  // A pause resumes at the reset, so it needs a known one; the server refuses it otherwise.
  const pause = hold.resetUnknown !== true;
  return {
    runNow,
    changeRunNow:
      (hold.released === true || hold.activeRelease === true) &&
      hold.usageHoldOverride === true &&
      !hold.accountSpent,
    switchAccount,
    allowFallback,
    pause,
    snooze: hold.resetUnknown !== true,
    compact,
    // A smaller context gains little from compacting, and older hosts would switch at once.
    compactAndSwitch:
      compact &&
      input.heldCompaction !== true &&
      accounts?.compactsHeld === true &&
      (input.contextTokens ?? 0) >= THREAD_ACCOUNT_MOVE_COMPACTION_MIN_TOKENS
        ? accounts.accounts.filter((account) => !isHoldAccount(account, hold.account))
        : [],
    // Until account state loads, a switch or fallback may still appear; don't flash Stop turn.
    stopTurn:
      accounts !== undefined && runNow === null && !switchAccount && !allowFallback && !pause,
  };
}

/** Why a Run now with a usage ceiling is not running the turn, and the numbers behind a reserve. */
function holdQuotaText(hold: ClaudeKeepWarmHold, resolve: M): ReadonlyArray<string> {
  // At 0% left, the share the router keeps back no longer matters.
  const reserve = hold.accountSpent ? null : holdReserve(hold);
  return [
    ...(!hold.activeRelease
      ? []
      : [
          hold.maxUsedPercent === undefined
            ? resolve(msg("Run now is on, but the router still cannot send this turn."))
            : hold.scope === "overall"
              ? resolve(
                  msg`Run now applies only up to ${{ percent: hold.maxUsedPercent }}% used across Claude accounts.`,
                )
              : resolve(msg`Run now applies only up to ${{ percent: hold.maxUsedPercent }}% used.`),
        ]),
    ...(reserve === null
      ? []
      : [
          hold.window === "7d"
            ? resolve(msg`${{ percent: reserve.left }}% of the weekly limit is left.`)
            : resolve(msg`${{ percent: reserve.left }}% of the 5-hour limit is left.`),
          hold.routerReason === "worker_cap"
            ? resolve(
                msg`The router keeps the last ${{ percent: reserve.kept }}% from agent-started work.`,
              )
            : resolve(msg`The router keeps the last ${{ percent: reserve.kept }}% in reserve.`),
        ]),
  ];
}

/**
 * Fork: a stall banner's or card's title and description, shared by web and mobile. `formatTime`
 * renders an upcoming ISO time in the client's format.
 */
export function keepWarmHoldCopy(
  hold: ClaudeKeepWarmHold,
  formatTime: (iso: string) => string,
  resolve: M = mSource,
): { readonly title: string; readonly description: string } {
  const { title, description } = holdWaitCopy(hold, formatTime, resolve);
  // First, because the banner shows only the start of its description.
  if (hold.released) return { title, description };
  const parts = [...holdQuotaText(hold, resolve), description];
  if (hold.kind === "pin" && hold.cache === "warm" && hold.cacheExpiresAt) {
    const expires = formatTime(hold.cacheExpiresAt);
    parts.push(
      resolve(
        msg`The cache stays warm until ${{ expires }}. Switching accounts rewrites the context.`,
      ),
    );
  }
  return { title, description: parts.join(" ") };
}

function holdWaitCopy(
  hold: ClaudeKeepWarmHold,
  formatTime: (iso: string) => string,
  resolve: M,
): { readonly title: string; readonly description: string } {
  const resetAt = formatTime(hold.resetAt);
  const releaseAt = formatTime(hold.releaseAt);
  if (hold.released) {
    return {
      title: resolve(msg("Run now is on")),
      description: [
        hold.permanent
          ? resolve(msg("Until you turn it off."))
          : resolve(msg`Until ${{ time: formatTime(hold.overrideUntil ?? hold.resetAt) }}.`),
        ...(hold.maxUsedPercent === undefined
          ? []
          : [
              hold.scope === "overall"
                ? resolve(
                    msg`Up to ${{ percent: hold.maxUsedPercent }}% used across Claude accounts.`,
                  )
                : resolve(msg`Up to ${{ percent: hold.maxUsedPercent }}% used.`),
            ]),
        ...(hold.tier === "priority" ? [resolve(msg("Priority threads go first."))] : []),
      ].join(" "),
    };
  }
  if (hold.accountSpent) {
    const account = hold.account ?? resolve(msg("This account"));
    return {
      title: resolve(msg("Usage limit reached")),
      description: hold.resetUnknown
        ? resolve(msg`${{ account }} has no usage left. The router checks again ${{ releaseAt }}.`)
        : hold.window === "7d"
          ? resolve(msg`${{ account }}'s weekly limit resets ${{ resetAt }}.`)
          : resolve(msg`${{ account }}'s limit resets ${{ resetAt }}.`),
    };
  }
  // Router rule wait-reports: every surface names the router's kind and reason.
  const title = waitLabel(claudeWaitOf(hold), resolve);
  if (hold.protectedReserve) {
    const account = hold.account ?? resolve(msg("the chosen account"));
    return {
      title,
      description: hold.resetUnknown
        ? resolve(
            msg`The router protects the usage reserve on ${{ account }} and checks again ${{ releaseAt }}.`,
          )
        : resolve(
            msg`The router is protecting the usage reserve on ${{ account }}. The usage window resets ${{ resetAt }}. The router checks again ${{ releaseAt }}.`,
          ),
    };
  }
  if (hold.reason === "short_cap") {
    const account = hold.account ?? resolve(msg("This account"));
    return {
      title,
      description: resolve(
        msg`${{ account }} reached its short-session cap. The rest of its 5-hour limit, which resets ${{ resetAt }}, is kept for long-running threads. It checks again ${{ releaseAt }}.`,
      ),
    };
  }
  if (hold.kind === "pin") {
    const account = hold.account ?? resolve(msg("the chosen account"));
    return {
      title,
      description: hold.resetUnknown
        ? resolve(
            msg`The router cannot use ${{ account }} right now. It checks again ${{ releaseAt }}.`,
          )
        : hold.waitingForAccount
          ? resolve(
              msg`This thread is set to wait for ${{ account }}, which resets ${{ resetAt }}.`,
            )
          : resolve(
              msg`The router is holding requests on ${{ account }}. The usage window resets ${{ resetAt }}.`,
            ),
    };
  }
  const account = hold.account
    ? resolve(msg`Claude account ${{ account: hold.account }}`)
    : "Claude";
  if (hold.resetUnknown) {
    return {
      title,
      description: resolve(
        msg`The prompt cache on ${{ account }} is kept warm while it waits. The router knows no reset and checks again ${{ releaseAt }}.`,
      ),
    };
  }
  if (hold.routerReason) {
    return {
      title,
      description: resolve(
        msg`The prompt cache on ${{ account }} is kept warm while it waits. The usage window resets ${{ resetAt }}. Next request ${{ releaseAt }}.`,
      ),
    };
  }
  return {
    title,
    description:
      hold.window === "7d"
        ? resolve(
            msg`${{ account }} is nearly out of its weekly limit, which resets ${{ resetAt }}. Next request ${{ releaseAt }}.`,
          )
        : resolve(
            msg`${{ account }} is nearly out of its 5-hour limit, which resets ${{ resetAt }}. Next request ${{ releaseAt }}.`,
          ),
  };
}
