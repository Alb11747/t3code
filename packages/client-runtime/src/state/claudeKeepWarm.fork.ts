import {
  isCompactionCommandMessage,
  isStalledClaudeHold,
  claudeHoldWaitStatus,
  type ClaudeQuotaWaitStatus,
  hasHoldAccountAlternative,
  hasHoldAccountChoice,
  type ClaudeKeepWarmHold,
  type OrchestrationV2ThreadShell,
  threadAccountChoiceFor,
  type ModelSelection,
  type OrchestrationV2Run,
  type RunId,
  type ThreadAccountChoice,
  type ThreadAccountState,
  type ThreadId,
  THREAD_ACCOUNT_MOVE_COMPACTION_MIN_TOKENS,
  type UsageLimitSourceAccount,
} from "@t3tools/contracts";
import { mFallback, msg } from "gt-i18n";
import type { M } from "gt-i18n";

import { getUserQueuedThreadRuns } from "./threadWorkflows.ts";

import type {
  EnvironmentThreadShell,
  ThreadRunSummary,
  ThreadRuntimeSummary,
  ThreadStructureTurnItem,
} from "./models.ts";

type PacedWaitShell =
  | Pick<OrchestrationV2ThreadShell, "pacedUntil" | "status" | "activeRunId" | "activityRunStatus">
  | {
      readonly pacedUntil?: string | null | undefined;
      readonly latestRun: Pick<ThreadRunSummary, "status"> | null;
      readonly runtime: Pick<ThreadRuntimeSummary, "status" | "activeRunId"> | null;
    };

/**
 * A paced Codex thread whose queued turn waits for `pacedUntil`. The server clears `pacedUntil`
 * when the wait ends, so no clock is needed. Takes wire or presented shells.
 */
export function threadPacedWait(thread: PacedWaitShell): boolean {
  if (thread.pacedUntil == null) return false;
  if ("runtime" in thread) {
    // Pending background work parks a presented runtime at idle.
    return (
      thread.latestRun?.status === "queued" &&
      thread.runtime?.activeRunId == null &&
      (thread.runtime?.status === "queued" || thread.runtime?.status === "idle")
    );
  }
  return (
    thread.status === "queued" &&
    thread.activeRunId === null &&
    (thread.activityRunStatus ?? null) === null
  );
}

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

const NO_STALLED_SUBAGENTS: ReadonlyMap<ThreadId, ReadonlyArray<ThreadId>> = new Map();

/**
 * Each thread's direct subagents that are stalled or have a stalled subagent below them.
 * Side chats can run independently of the parent, so they do not affect its status.
 */
export function stalledSubagentsByThread<
  T extends Pick<OrchestrationV2ThreadShell, "id" | "lineage" | "keepWarmStalled" | "keepWarmHold">,
>(
  threads: ReadonlyArray<T>,
  waits: (thread: T) => boolean = (thread) => claudeThreadWaitStatus(thread) === "stalled",
): ReadonlyMap<ThreadId, ReadonlyArray<ThreadId>> {
  const isSubagent = (thread: Pick<OrchestrationV2ThreadShell, "lineage">) =>
    thread.lineage.relationshipToParent === "subagent" && thread.lineage.sideChat !== true;
  const held = threads.filter((thread) => isSubagent(thread) && waits(thread));
  if (held.length === 0) return NO_STALLED_SUBAGENTS;
  const byId = new Map(threads.map((thread) => [thread.id, thread] as const));
  const stalled = new Map<ThreadId, ThreadId[]>();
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

export function claudeThreadWaitStatus(
  thread: Pick<OrchestrationV2ThreadShell, "keepWarmHold" | "keepWarmStalled">,
): ClaudeQuotaWaitStatus | undefined {
  const hold = thread.keepWarmHold;
  if (hold?.released) return undefined;
  if (hold) return claudeHoldWaitStatus(hold);
  return thread.keepWarmStalled === true ? "stalled" : undefined;
}

/**
 * Whether a thread listed as Working or Waiting shows Stalled instead: its own turn is stalled,
 * or it is waiting while a subagent below it is stalled.
 */
export function threadShowsKeepWarmStall(
  thread: Pick<
    EnvironmentThreadShell,
    "keepWarmStalled" | "keepWarmHold" | "stalledSubagentThreadIds"
  >,
  waiting: boolean,
): boolean {
  return (
    claudeThreadWaitStatus(thread) === "stalled" ||
    (waiting && (thread.stalledSubagentThreadIds?.length ?? 0) > 0)
  );
}

/**
 * How Run now lifts a hold: a router with usage hold overrides offers a timed override (and one
 * until the reset when it is ahead); an older router releases the conversation until the reset.
 */
export type KeepWarmRunNow =
  | { readonly kind: "override"; readonly untilReset: boolean }
  | { readonly kind: "until_reset" };

/** The actions a stall banner or card offers for a live (not released) hold. */
export interface KeepWarmHoldActions {
  readonly runNow: KeepWarmRunNow | null;
  /** `picker` opens the account picker; `router` asks the router to move the conversation. */
  readonly switchAccount: "picker" | "router" | null;
  /** A warm stall's secondary "Choose account…", next to a router switch. */
  readonly chooseAccount: boolean;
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

const isHoldAccount = (account: UsageLimitSourceAccount, held: string | undefined) =>
  held !== undefined &&
  (account.routerAlias === held || account.email?.toLowerCase() === held.toLowerCase());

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
  const waitsWithWarmCache = claudeHoldWaitStatus(hold) === "waiting";
  const resetAhead = hold.resetUnknown !== true && Date.parse(hold.resetAt) > now;
  const pinLike =
    hold.kind === "pin" || hold.protectedReserve === true || hold.reason === "short_cap";
  const waitsForPin =
    hold.kind === "pin" &&
    hold.waitingForAccount === true &&
    hold.reason === undefined &&
    hold.protectedReserve !== true;
  // An override sends a waiting pin to its own account even when spent, so an account that is
  // out (not merely ahead of pace) gets fallback instead of a Run now that hits its limit.
  const runNow: KeepWarmRunNow | null =
    hold.accountSpent ||
    hold.releaseBlocked ||
    waitsWithWarmCache ||
    (waitsForPin && hold.paced !== true) ||
    (hold.kind === "pin" && !hold.usageHoldOverride)
      ? null
      : hold.usageHoldOverride
        ? { kind: "override", untilReset: resetAhead }
        : resetAhead
          ? { kind: "until_reset" }
          : null;
  const hasChoice = hasHoldAccountChoice(accounts ?? undefined, hold.account);
  const hasAlternative =
    model !== null && hasHoldAccountAlternative(accounts ?? undefined, hold.account, model, now);
  const switchAccount =
    hold.accountSpent && !hasAlternative
      ? null
      : pinLike
        ? hasChoice
          ? "picker"
          : null
        : accounts?.owner
          ? hasChoice
            ? "picker"
            : null
          : (hold.account === undefined ? hasChoice : hasAlternative)
            ? "router"
            : null;
  const allowFallback = waitsForPin && !accounts?.owner && hasAlternative;
  const pause = !waitsWithWarmCache && (!pinLike || hold.resetUnknown !== true);
  return {
    runNow,
    switchAccount,
    chooseAccount: !pinLike && switchAccount === "router" && hasChoice,
    allowFallback,
    pause,
    snooze: !waitsWithWarmCache && hold.resetUnknown !== true,
    compact: !pinLike && !hold.accountSpent && !hold.releaseBlocked && isStalledClaudeHold(hold),
    // A smaller context gains little from compacting, and older hosts would switch at once.
    compactAndSwitch:
      !pinLike &&
      !hold.accountSpent &&
      !hold.releaseBlocked &&
      isStalledClaudeHold(hold) &&
      input.heldCompaction !== true &&
      accounts?.compactsHeld === true &&
      (input.contextTokens ?? 0) >= THREAD_ACCOUNT_MOVE_COMPACTION_MIN_TOKENS
        ? accounts.accounts.filter((account) => !isHoldAccount(account, hold.account))
        : [],
    // Until account state loads, a switch or fallback may still appear; don't flash Stop turn.
    stopTurn:
      accounts !== undefined &&
      !waitsWithWarmCache &&
      runNow === null &&
      switchAccount === null &&
      !allowFallback &&
      !pause,
  };
}

/**
 * Fork: the account a paced Codex thread waits on, as the server reads it: the thread's chosen
 * account, else the router's next pick. Null when neither is known.
 */
export function pacedWaitAccount(
  thread: {
    readonly accountChoice?: ThreadAccountChoice | null | undefined;
    readonly modelSelection: ModelSelection;
  },
  accounts: ThreadAccountState | undefined,
): string | null {
  const alias =
    threadAccountChoiceFor(thread.accountChoice, thread.modelSelection.instanceId)?.account ??
    accounts?.next ??
    null;
  if (alias === null) return null;
  const account = accounts?.accounts.find((entry) => entry.routerAlias === alias);
  return account?.email ?? alias;
}

/**
 * Fork: the queued run a paced thread's Run now starts despite the pacing: the first user message
 * in queue order. The server refuses reports and notifications, so they are skipped.
 */
export function pacedWaitRunId(
  projection: Parameters<typeof getUserQueuedThreadRuns>[0],
): RunId | null {
  let next: OrchestrationV2Run | null = null;
  for (const run of getUserQueuedThreadRuns(projection)) {
    if (
      run.queueHeld === true ||
      run.boundaryOffer !== undefined ||
      !projection.messages.some((message) => message.id === run.userMessageId)
    ) {
      continue;
    }
    const position = run.queuePosition ?? run.ordinal;
    const best = next === null ? null : (next.queuePosition ?? next.ordinal);
    if (best === null || position < best || (position === best && run.ordinal < next!.ordinal)) {
      next = run;
    }
  }
  return next?.id ?? null;
}

/**
 * Fork: a stall banner's or card's title and description, shared by web and mobile. `formatTime`
 * renders an upcoming ISO time in the client's format.
 */
export function keepWarmHoldCopy(
  hold: ClaudeKeepWarmHold,
  formatTime: (iso: string) => string,
  resolve: M = mFallback,
): { readonly title: string; readonly description: string } {
  const resetAt = formatTime(hold.resetAt);
  const releaseAt = formatTime(hold.releaseAt);
  if (hold.released) {
    return {
      title: resolve(msg("Usage hold overridden")),
      description: resolve(
        msg`Requests may run until ${{ time: formatTime(hold.overrideUntil ?? hold.resetAt) }}.`,
      ),
    };
  }
  const status = claudeHoldWaitStatus(hold);
  const stalled = status === "stalled";
  const waitingTitle = status === "waiting" ? resolve(msg("Waiting for the router")) : null;
  const cache =
    status !== "waiting"
      ? ""
      : hold.cacheExpiresAt === undefined
        ? resolve(msg("The prompt cache is still warm."))
        : resolve(msg`The prompt cache expires ${{ time: formatTime(hold.cacheExpiresAt) }}.`);
  const withCache = (description: string) =>
    cache === "" ? description : `${cache} ${description}`;
  if (hold.accountSpent || hold.releaseBlocked) {
    const account = hold.account ?? resolve(msg("the chosen account"));
    const timing = hold.accountSpent
      ? resolve(msg`The router checks again ${{ releaseAt }}.`)
      : resolve(
          msg`The router cannot use ${{ account }} right now. It checks again ${{ releaseAt }}.`,
        );
    const title = hold.accountSpent
      ? status === "waiting"
        ? resolve(msg`Waiting because ${{ account }} is out of quota`)
        : resolve(msg`Held because ${{ account }} is out of quota`)
      : (waitingTitle ??
        (stalled
          ? resolve(msg`Stalled waiting for ${{ account }}`)
          : resolve(msg`Held waiting for ${{ account }}`)));
    return { title, description: withCache(timing) };
  }
  if (hold.protectedReserve) {
    const account = hold.account ?? resolve(msg("the chosen account"));
    return {
      title:
        waitingTitle ??
        (stalled
          ? resolve(msg("Stalled by the router’s usage reserve"))
          : resolve(msg("Held by the router’s usage reserve"))),
      description: withCache(
        hold.resetUnknown
          ? resolve(
              msg`The router protects the usage reserve on ${{ account }} and checks again ${{ releaseAt }}.`,
            )
          : resolve(
              msg`The router is protecting the usage reserve on ${{ account }}. The usage window resets ${{ resetAt }}. The router checks again ${{ releaseAt }}.`,
            ),
      ),
    };
  }
  if (hold.reason === "short_cap") {
    const account = hold.account ?? resolve(msg("This account"));
    return {
      title:
        waitingTitle ??
        (stalled
          ? resolve(msg`Stalled at ${{ account }}’s short-session cap`)
          : resolve(msg`Held at ${{ account }}’s short-session cap`)),
      description: withCache(
        resolve(
          msg`The rest of its 5-hour limit, which resets ${{ resetAt }}, is kept for long-running threads. It checks again ${{ releaseAt }}.`,
        ),
      ),
    };
  }
  // The account has quota left; the router spreads it over the window, whatever the thread's pin.
  if (hold.paced) {
    const account = hold.account ?? resolve(msg("This account"));
    return {
      title:
        waitingTitle ??
        (stalled
          ? resolve(msg`Stalled while ${{ account }} is ahead of pace`)
          : resolve(msg`Held while ${{ account }} is ahead of pace`)),
      description: withCache(
        resolve(
          msg`${{ account }} is ahead of its usage pace, so this thread waits until it is back on pace ${{ resetAt }}. It checks again ${{ releaseAt }}.`,
        ),
      ),
    };
  }
  if (hold.kind === "pin" || hold.waitingForAccount) {
    const account = hold.account ?? resolve(msg("the chosen account"));
    return {
      title:
        waitingTitle ??
        (stalled
          ? resolve(msg`Stalled waiting for ${{ account }}`)
          : resolve(msg`Held waiting for ${{ account }}`)),
      description: withCache(
        hold.resetUnknown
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
      ),
    };
  }
  const account = hold.account
    ? resolve(msg`Claude account ${{ account: hold.account }}`)
    : "Claude";
  return {
    title:
      waitingTitle ??
      (stalled ? resolve(msg("Stalled to keep cache warm")) : resolve(msg("Held by the router"))),
    description: withCache(
      hold.window === "7d"
        ? resolve(
            msg`${{ account }} is nearly out of its weekly limit, which resets ${{ resetAt }}. Next request ${{ releaseAt }}.`,
          )
        : resolve(
            msg`${{ account }} is nearly out of its 5-hour limit, which resets ${{ resetAt }}. Next request ${{ releaseAt }}.`,
          ),
    ),
  };
}
