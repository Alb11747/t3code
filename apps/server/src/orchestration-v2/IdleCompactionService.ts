import {
  CommandId,
  MessageId,
  type RunId,
  type ThreadId,
  type ProviderThreadId,
} from "@t3tools/contracts/baseSchemas";
import {
  IDLE_COMPACTION_TEXT,
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import { type ScheduledTask, scheduledTaskThreadMode } from "@t3tools/contracts/scheduledTask";
import {
  resolveIdleCompaction,
  resolveProjectProviderInstanceEnabled,
  type ServerSettings,
  compactSnoozedThreadsOf,
  IDLE_COMPACTION_DEFAULT_COMPACTS_AT_TOKENS,
  idleCompactionTiersOf,
  storedIdleCompactionTiersOf,
} from "@t3tools/contracts/settings";
import { IDLE_COMPACTION_MESSAGE_PREFIX } from "@t3tools/contracts/idleCompactionRun.fork";
import { pendingGuestMessageCount } from "@t3tools/contracts/guestShare";
import { effectiveCompactionLimits } from "@t3tools/contracts/resolveCompactionLimits.fork";
import type { CompactionRules } from "@t3tools/contracts/compactionLimits.fork";
import type {
  PrepareRestartInput,
  PrepareRestartResult,
  PrepareRestartSkipReason,
} from "@t3tools/contracts/prepareRestart.fork";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import type * as Scope from "effect/Scope";
import * as Context from "effect/Context";
import * as Layer from "effect/Layer";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettingsService from "../serverSettings.ts";

import { ScheduledTaskService } from "../scheduledTasks/ScheduledTaskService.ts";
import { BackgroundCompactions } from "./BackgroundCompactionService.ts";
import {
  idleCompactionWindow,
  compactOnceApplies,
  hasBlockingIdleCompactionWork,
  idleCompactionCompacts,
  idleCompactionScope,
  idleCompactionUsageFilter,
  idleWaitSignal,
  isPendingMessageUserInput,
  lastStartedOrPendingRun,
  type IdleCompactionRecords,
} from "./IdleCompaction.ts";
import { IdleWaitingThreads } from "./IdleWaitingThreads.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import {
  makePrepareRestart,
  type ClaudeIdleEvaluation,
  type PrepareRestartError,
} from "./PrepareRestart.fork.ts";
import { watchDomainEvents } from "./DomainEventWatch.fork.ts";
import { exceededDispatchModeLimit } from "./DispatchModeLimit.ts";
import { isThreadAlias, threadForBinding } from "./ThreadAlias.fork.ts";
import { FyiFlush } from "./FyiFlush.fork.ts";
import { isPassiveInboxRun } from "./QueuedRunOrder.ts";

export class IdleCompactionService extends Context.Service<
  IdleCompactionService,
  {
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    readonly prepareRestart: (
      input: PrepareRestartInput,
    ) => Effect.Effect<PrepareRestartResult, PrepareRestartError>;
  }
>()("t3/orchestration-v2/IdleCompactionService") {}

function lowestCompactionLimit(
  thread: OrchestrationV2AppThread,
  rules: CompactionRules,
): number | undefined {
  const { instanceId: providerInstanceId, model } = thread.modelSelection;
  const { autoCompact, provider } = effectiveCompactionLimits({
    thread,
    rules,
    driver: "claudeAgent",
    providerInstanceId,
    model,
    models: [],
  });
  const limits = [autoCompact, provider].filter((limit) => limit !== "off");
  return limits.length === 0 ? undefined : Math.min(...limits);
}

function canAddIdleWake(event: OrchestrationV2DomainEvent): boolean {
  switch (event.type) {
    case "thread.guest-share-updated":
      return pendingGuestMessageCount(event.payload.guestShare) > 0;
    case "runtime-request.updated":
      return isPendingMessageUserInput(event.payload);
    case "plan.updated":
      return event.payload.kind === "proposed_plan" && event.payload.status === "active";
    default:
      return false;
  }
}

/** Fork: a scheduled task whose check can end its run without a turn, so the cache may expire unused. */
const mayStartNothing = (task: ScheduledTask) =>
  task.script !== undefined || task.gateScript !== undefined;

/**
 * Schedules a visible `/compact` turn before Claude's prompt cache expires.
 * Timers live in memory and are rearmed by thread events.
 */
export const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const settings = yield* ServerSettingsService.ServerSettingsService;
  const scheduledTasks = yield* ScheduledTaskService;
  const backgroundCompactions = yield* BackgroundCompactions;
  const fyiFlush = yield* Effect.serviceOption(FyiFlush);
  const idleWaitingThreads = yield* Effect.serviceOption(IdleWaitingThreads);
  // Fork: the latest list from the subscription in start(), so retention checks skip a table read.
  let latestTasks: ReadonlyArray<ScheduledTask> | undefined;
  const isClaudeInstance = (current: ServerSettings, providerInstanceId: ProviderInstanceId) =>
    Object.hasOwn(current.providerInstances, providerInstanceId)
      ? current.providerInstances[providerInstanceId]?.driver === "claudeAgent"
      : providerInstanceId === "claudeAgent";
  const providerSessions = yield* ProviderSessionManager.ProviderSessionManagerV2;

  const scopeOf = (
    current: ServerSettings,
    selected: {
      readonly providerInstanceId: ProviderInstanceId;
      readonly compactBeforeCacheExpires?: boolean | null | undefined;
    },
    compactOnce: boolean,
  ) =>
    idleCompactionScope(
      resolveIdleCompaction(current, selected.providerInstanceId),
      selected.compactBeforeCacheExpires,
      compactOnce,
    );

  /** Scheduled tasks that will next send to this thread, through aliases and dispatch limits. */
  const wakeTasksFor = (
    tasks: ReadonlyArray<ScheduledTask>,
    current: ServerSettings,
    threadId: ThreadId,
    thread: IdleCompactionRecords["thread"],
  ) =>
    tasks.filter(
      (task) =>
        task.enabled &&
        scheduledTaskThreadMode(task) === "continue" &&
        task.blockedByPolicy === undefined &&
        threadForBinding(current.threadAliases, task.threadId) === threadId &&
        (task.threadId === null ||
          !isThreadAlias(task.threadId) ||
          (task.projectId === thread.projectId &&
            exceededDispatchModeLimit(task, thread) === undefined)),
    );

  const loadRecords = Effect.fn("IdleCompactionService.loadRecords")(function* (
    threadId: ThreadId,
    activeProviderThreadId: ProviderThreadId | null,
    runId: RunId | undefined,
  ) {
    const activeProviderThreadIds = activeProviderThreadId === null ? [] : [activeProviderThreadId];
    return yield* projections.getThreadRecords(
      threadId,
      [
        "runs",
        "messages",
        "providerThreads",
        "providerTurns",
        "runtimeRequests",
        "turnItems",
        "contextTransfers",
      ],
      {
        messageRunIds: runId === undefined ? [] : [runId],
        turnItemTypes: ["command_execution", "dynamic_tool", "subagent"],
        turnItemStatuses: ["pending", "running", "waiting"],
        // Include older runs that can still block compaction, and rolled-back runs whose
        // background items should be ignored.
        runStatuses: ["queued", "preparing", "starting", "running", "waiting", "rolled_back"],
        includeLatestRun: true,
        // Without an active provider thread there is no session to compact.
        providerThreadIds: activeProviderThreadIds,
        ...idleCompactionUsageFilter(activeProviderThreadId),
        runtimeRequestStatuses: ["pending"],
        contextTransferStatuses: ["pending"],
      },
    );
  });

  // Untraced: evaluateClaude below owns the span, so the annotations here land on it.
  const decideClaude = Effect.fnUntraced(function* (
    threadId: ThreadId,
    initialRunId: RunId | undefined,
    options?: {
      readonly horizonMs?: number;
      readonly tasks?: ReadonlyArray<ScheduledTask>;
    },
  ) {
    const skip = (
      reason: Exclude<PrepareRestartSkipReason, "budget_exhausted">,
    ): Extract<ClaudeIdleEvaluation, { readonly kind: "skip" }> => ({ kind: "skip", reason });

    let runId = initialRunId;
    while (true) {
      const current = yield* settings.getSettings;
      const thread = yield* projections.getThread(threadId);
      const claudeInstance = isClaudeInstance(current, thread.providerInstanceId);
      // Staleness needs the runs, so any mark passes this pre-filter.
      const likelyScope = scopeOf(current, thread, thread.compactOnceRequestedAt != null);
      if (
        !claudeInstance ||
        likelyScope === null ||
        (likelyScope === "tiers" &&
          !Object.values(storedIdleCompactionTiersOf(current)).some((tier) => tier.enabled)) ||
        !resolveProjectProviderInstanceEnabled(current, thread.projectId, thread.providerInstanceId)
      ) {
        return skip("not_eligible");
      }

      const records = yield* loadRecords(threadId, thread.activeProviderThreadId, runId);
      if (
        !resolveProjectProviderInstanceEnabled(
          current,
          records.thread.projectId,
          records.thread.providerInstanceId,
        )
      ) {
        return skip("not_eligible");
      }
      if (hasBlockingIdleCompactionWork(records)) return skip("busy");

      const latestRun = lastStartedOrPendingRun(records.runs);
      if (
        latestRun === undefined ||
        latestRun.completedAt === null ||
        (latestRun.status !== "completed" && latestRun.status !== "interrupted")
      ) {
        return skip("not_eligible");
      }
      if (latestRun.id !== runId) {
        runId = latestRun.id;
        continue;
      }

      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      const scope = scopeOf(
        current,
        records.thread,
        compactOnceApplies(records.thread.compactOnceRequestedAt, records.runs),
      );
      if (scope === null) return skip("not_eligible");

      const compactSnoozed = compactSnoozedThreadsOf(current);
      if (records.thread.deletedAt !== null || records.thread.archivedAt !== null) {
        return skip("not_eligible");
      }
      // Pulling a snoozed thread forward while still snoozed would bypass compactSnoozed=false,
      // which normally relies on sleeping until window.startMs after the snooze ends.
      if (
        options?.horizonMs !== undefined &&
        !compactSnoozed &&
        records.thread.snoozedUntil != null &&
        DateTime.toEpochMillis(records.thread.snoozedUntil) > nowMs
      ) {
        return skip("snoozed");
      }

      const tasks = options?.tasks ?? (yield* scheduledTasks.list()).tasks;
      const wakes = wakeTasksFor(tasks, current, threadId, records.thread);
      const window = idleCompactionWindow(records, nowMs, {
        compactSnoozed,
        scheduledWakesMs: wakes.flatMap((task) =>
          task.nextRunAt === null || mayStartNothing(task) ? [] : [Date.parse(task.nextRunAt)],
        ),
      });
      if (window === null || window.runId !== runId) return skip("not_eligible");

      // Where this thread compacts on its own: measured, else the lower of the limits that compact
      // (only Claude threads get here; a rule naming a model alias is not matched), else Claude's
      // window. A set limit gets no 100K floor: one at or under the compacted size drops the continuation
      // term, and one past the model's window only makes idle compaction rarer, so neither churns.
      const compactsAtTokens =
        (yield* projections.getLastCompactionTokens(threadId)) ??
        lowestCompactionLimit(records.thread, current.compactionRules) ??
        IDLE_COMPACTION_DEFAULT_COMPACTS_AT_TOKENS;
      const tiers = idleCompactionTiersOf(
        current,
        records.thread.modelSelection.model,
        compactsAtTokens,
      );
      const hasWakeSignal =
        window.hasWakeSignal ||
        wakes.some((task) => task.schedule.type === "webhook" || task.nextRunAt !== null);
      const compacts = yield* idleCompactionCompacts(
        scope,
        tiers,
        { ...window, hasWakeSignal },
        projections.hasIdleCompactionWait(threadId),
      );
      yield* Effect.annotateCurrentSpan({
        "idleCompaction.scope": scope,
        "idleCompaction.usedTokens": window.usedTokens,
        "idleCompaction.compactsAtTokens": compactsAtTokens,
        "idleCompaction.settled": window.settled,
        "idleCompaction.hasWakeSignal": hasWakeSignal,
        ...Object.fromEntries(
          Object.entries(tiers).flatMap(([name, tier]) => [
            [`idleCompaction.tier.${name}.minTokens`, tier.minTokens],
            [`idleCompaction.tier.${name}.enabled`, tier.enabled],
          ]),
        ),
        "idleCompaction.compacts": compacts,
      });
      if (!compacts) {
        // The skip reason contract has no below-threshold case; the span keeps it distinct.
        yield* Effect.annotateCurrentSpan({ "idleCompaction.skipDetail": "below_threshold" });
        return skip("not_eligible");
      }
      const decidedMs = DateTime.toEpochMillis(yield* DateTime.now);
      if (decidedMs >= window.endMs) return skip("outside_window");

      const dispatch = {
        kind: "dispatch" as const,
        runId,
        endMs: window.endMs,
        checkpointId: latestRun.checkpointId ?? null,
        activeProviderThreadId: records.thread.activeProviderThreadId,
        activeProviderThread: records.providerThreads.find(
          (candidate) => candidate.id === records.thread.activeProviderThreadId,
        ),
      };
      if (decidedMs >= window.startMs) return dispatch;
      if (options?.horizonMs !== undefined) {
        return window.endMs <= options.horizonMs ? dispatch : skip("outside_window");
      }
      return { kind: "sleep" as const, runId, sleepMs: window.startMs - decidedMs };
    }
  });

  const evaluateClaude = Effect.fn("IdleCompactionService.evaluateClaude")(function* (
    threadId: ThreadId,
    initialRunId: RunId | undefined,
    options?: Parameters<typeof decideClaude>[2],
  ) {
    yield* Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": threadId });
    const decision = yield* decideClaude(threadId, initialRunId, options);
    yield* Effect.annotateCurrentSpan({
      "idleCompaction.decision": decision.kind,
      ...(decision.kind === "skip" ? { "idleCompaction.skipReason": decision.reason } : {}),
    });
    return decision;
  });

  const dispatchClaude = Effect.fn("IdleCompactionService.dispatchClaude")(function* (
    threadId: ThreadId,
    runId: RunId,
  ) {
    return yield* orchestrator.dispatch({
      type: "message.dispatch",
      // One compaction per completed run, even across duplicate events.
      commandId: CommandId.make(`server:idle-compact:${threadId}:${runId}`),
      messageId: MessageId.make(`${IDLE_COMPACTION_MESSAGE_PREFIX}${threadId}:${runId}`),
      threadId,
      text: IDLE_COMPACTION_TEXT,
      attachments: [],
      createdBy: "agent",
      creationSource: "server",
      idleCompaction: "beforeCacheExpires",
      dispatchMode: { type: "start_immediately" },
    });
  });

  /**
   * Fork: when this thread's FYIs with deadlines should go out to catch its warm cache, or
   * undefined when none wait or the cache expiry is unknown. Every Claude thread gets this check,
   * whatever its compaction setting: the FYI turn refreshes the cache, so it replaces a compaction.
   */
  const timedFyiWindowStart = Effect.fn("IdleCompactionService.timedFyiWindowStart")(function* (
    threadId: ThreadId,
  ) {
    if (fyiFlush._tag === "None") return undefined;
    if ((yield* fyiFlush.value.nextDeadline(threadId)) === undefined) return undefined;
    const current = yield* settings.getSettings;
    const thread = yield* projections.getThread(threadId);
    if (!isClaudeInstance(current, thread.providerInstanceId)) return undefined;
    // The window needs the last executed run's prompt, which loads only by that run's id.
    const first = yield* loadRecords(threadId, thread.activeProviderThreadId, undefined);
    const latest = lastStartedOrPendingRun(first.runs.filter((run) => !isPassiveInboxRun(run)));
    if (latest === undefined) return undefined;
    const records = yield* loadRecords(threadId, thread.activeProviderThreadId, latest.id);
    // The flush delivers every pending FYI, so none of them keeps the cache from being used.
    const window = idleCompactionWindow(
      { ...records, runs: records.runs.filter((run) => !isPassiveInboxRun(run)) },
      DateTime.toEpochMillis(yield* DateTime.now),
      { compactSnoozed: true, scheduledWakesMs: [] },
    );
    return window?.startMs;
  });

  const compactWhenDue = Effect.fn("IdleCompactionService.compactWhenDue")(
    // Without a run, takes the latest completed run.
    function* (threadId: ThreadId, completedRunId: RunId | undefined) {
      yield* Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": threadId });
      let runId = completedRunId;
      // Loops after the wait or a retarget: the thread may have moved on.
      while (true) {
        // Fork: one cache-expiry decision. Waiting timed FYIs are sent; otherwise a thread with
        // compaction on compacts; otherwise nothing happens.
        const fyiStartMs = yield* timedFyiWindowStart(threadId);
        if (fyiStartMs !== undefined && fyiFlush._tag === "Some") {
          const waitMs = fyiStartMs - DateTime.toEpochMillis(yield* DateTime.now);
          if (waitMs > 0) {
            yield* Effect.sleep(Duration.millis(waitMs));
            continue;
          }
          // A refused flush (a turn or held queue came first) leaves the compaction decision.
          const flushed = yield* fyiFlush.value.flush(threadId);
          yield* Effect.annotateCurrentSpan({ "idleCompaction.fyiFlushed": flushed });
          if (flushed) return;
        }
        const decision = yield* evaluateClaude(threadId, runId);
        if (decision.kind === "skip") return;
        if (decision.kind === "sleep") {
          runId = decision.runId;
          yield* Effect.sleep(Duration.millis(decision.sleepMs));
          continue;
        }
        // Dispatch treats the run as busy until its turn-end capture commits, and that commit
        // reports the run again, with its checkpoint, before the capture effect settles.
        if (
          decision.checkpointId === null &&
          (yield* orchestrator.hasUnsettledCheckpointCapture(threadId))
        )
          return;
        // A copy still being prepared answers this /compact once ready; a second compaction now
        // would discard it. If it is dropped instead, the next pass sends a plain /compact.
        // Past the cache expiry the window closes, so a copy that never settles sends nothing.
        if (decision.activeProviderThreadId !== null) {
          const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
          const waited = yield* backgroundCompactions
            .settled(decision.activeProviderThreadId)
            .pipe(Effect.timeoutOption(Duration.millis(Math.max(0, decision.endMs - nowMs))));
          if (Option.isNone(waited) || waited.value) continue;
        }
        // An owed wake is about to start its own run; a /compact now would get ahead of it.
        const { activeProviderThread } = decision;
        if (activeProviderThread?.providerSessionId != null) {
          const session = yield* providerSessions.get(activeProviderThread.providerSessionId);
          if (
            Option.isSome(session) &&
            session.value.owesBackgroundWake !== undefined &&
            (yield* session.value.owesBackgroundWake(activeProviderThread))
          )
            return;
        }
        yield* dispatchClaude(threadId, decision.runId);
        return;
      }
    },
    (effect, threadId) =>
      effect.pipe(
        Effect.catch((cause) => Effect.logWarning("idle compaction skipped", { threadId, cause })),
      ),
  );

  /**
   * Fork: whether an idle thread is in the waiting tier, by the same signals compaction uses but
   * whatever its provider, compaction setting, tier switches or token count. Providers for these
   * threads stay loaded for at least an hour (rules.md#prompt-cache-reuse).
   */
  const isWaitingThread = Effect.fn("IdleCompactionService.isWaitingThread")(function* (
    threadId: ThreadId,
  ) {
    const thread = yield* projections.getThread(threadId);
    if (
      thread.deletedAt !== null ||
      thread.archivedAt !== null ||
      thread.lineage.sideChat === true ||
      thread.lineage.workflowStep === true
    ) {
      return false;
    }
    const records = yield* loadRecords(threadId, thread.activeProviderThreadId, undefined);
    const latestRun = lastStartedOrPendingRun(records.runs);
    // Anything else is still working or blocked, which the session manager already keeps loaded.
    if (
      latestRun === undefined ||
      (latestRun.status !== "completed" && latestRun.status !== "interrupted") ||
      hasBlockingIdleCompactionWork(records)
    ) {
      return false;
    }
    const current = yield* settings.getSettings;
    const wakes = wakeTasksFor(
      latestTasks ?? (yield* scheduledTasks.list()).tasks,
      current,
      threadId,
      records.thread,
    );
    const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
    return (
      idleWaitSignal(
        records,
        latestRun,
        nowMs,
        wakes.flatMap((task) => (task.nextRunAt === null ? [] : [Date.parse(task.nextRunAt)])),
      ) ||
      wakes.some((task) => task.schedule.type === "webhook") ||
      (yield* projections.hasIdleCompactionWait(threadId))
    );
  });

  const start = Effect.fn("IdleCompactionService.start")(function* () {
    if (idleWaitingThreads._tag === "Some") {
      idleWaitingThreads.value.register(isWaitingThread);
    }
    // Keyed by thread: a newer completed run replaces the waiting timer.
    const timers = yield* FiberMap.make<ThreadId>();
    // A wake may appear after the run completed. Rechecks replace the thread's timer rather
    // than defer to it, so a change seen mid-check is never dropped; checks are idempotent.
    const recheck = (threadId: ThreadId) =>
      FiberMap.run(timers, threadId, compactWhenDue(threadId, undefined));
    // Fork: timers live in memory, so after a restart every thread whose cache can still be warm
    // gets its check again; without it each restart let those caches expire uncompacted.
    const resume = projections.getRecoveryThreadIds("idle-compactions").pipe(
      Effect.flatMap((threadIds) => Effect.forEach(threadIds, recheck, { discard: true })),
      Effect.catch((cause) =>
        Effect.logWarning("idle compaction could not resume timers after start", { cause }),
      ),
    );
    yield* forkParked(
      watchDomainEvents(orchestrator, { name: "idle compaction", catchUp: resume }, (event) => {
        if (
          event.type === "run.updated" &&
          (event.payload.status === "completed" || event.payload.status === "interrupted")
        )
          return FiberMap.run(
            timers,
            event.threadId,
            compactWhenDue(event.threadId, event.payload.id),
          );
        if (
          event.type === "thread.metadata-updated" ||
          event.type === "thread.snoozed" ||
          event.type === "thread.settled" ||
          event.type === "thread.unsettled" ||
          // Fork: choosing an auto-settle behavior clears a needs-attention mark.
          event.type === "thread.auto-settle-set" ||
          event.type === "thread.pull-request-link-updated" ||
          (event.type === "thread.pull-request-synced" &&
            event.payload.pullRequests?.some((pr) => pr.watch !== undefined) === true) ||
          canAddIdleWake(event) ||
          // Fork: a queued run or a blocking request held the check, and its end rearms nothing.
          (event.type === "run.updated" && event.payload.status === "cancelled") ||
          // Fork: a timed FYI on an idle thread goes out before its warm cache expires.
          (event.type === "run.created" && event.payload.inboxFlushAt !== undefined) ||
          (event.type === "runtime-request.updated" && event.payload.status !== "pending")
        )
          return recheck(event.threadId);
        return Effect.void;
      }),
    );
    // Removing or retargeting a task can make its former thread eligible, so recheck both lists.
    let boundThreadIds = new Set<ThreadId>();
    let taskBindings: ReadonlyArray<ThreadId> = [];
    const recheckBindings = (
      aliases: ServerSettings["threadAliases"],
      emittedTargets: ReadonlyArray<ThreadId> = [],
    ) => {
      const previous = boundThreadIds;
      boundThreadIds = new Set(
        taskBindings.flatMap((binding) => {
          const target = threadForBinding(aliases, binding);
          return target === null ? [] : [target];
        }),
      );
      return Effect.forEach(new Set([...previous, ...boundThreadIds, ...emittedTargets]), recheck, {
        discard: true,
      });
    };
    yield* forkParked(
      Stream.runForEach(
        scheduledTasks.subscribeList(),
        Effect.fnUntraced(function* ({ tasks }) {
          const { threadAliases } = yield* settings.getSettings;
          latestTasks = tasks;
          taskBindings = tasks.flatMap(({ threadId }) => (threadId === null ? [] : [threadId]));
          yield* recheckBindings(threadAliases);
        }),
      ).pipe(
        Effect.catch((cause) =>
          Effect.logWarning("idle compaction lost scheduled task updates; resubscribing", {
            cause,
          }),
        ),
        Effect.andThen(Effect.sleep(Duration.minutes(1))),
        Effect.forever,
      ),
    );
    yield* forkParked(
      Stream.runForEach(settings.streamChanges, ({ threadAliases }) =>
        // Recheck transient targets even if the active alias map advanced or the task list moved.
        recheckBindings(threadAliases, Object.values(threadAliases)),
      ),
    );
  });

  const prepareRestart = makePrepareRestart({
    orchestrator,
    projections,
    scheduledTasks,
    evaluateClaude,
    dispatchClaude,
  });

  return IdleCompactionService.of({ start, prepareRestart });
});

export const layer = Layer.effect(IdleCompactionService, make);
