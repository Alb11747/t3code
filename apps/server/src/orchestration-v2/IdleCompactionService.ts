import {
  CommandId,
  compactSnoozedThreadsOf,
  IDLE_COMPACTION_DEFAULT_COMPACTS_AT_TOKENS,
  IDLE_COMPACTION_MESSAGE_PREFIX,
  IDLE_COMPACTION_TEXT,
  idleCompactionTiersOf,
  MessageId,
  pendingGuestMessageCount,
  resolveIdleCompaction,
  resolveProjectProviderInstanceEnabled,
  resolveProjectAutoCompactLimit,
  scheduledTaskThreadMode,
  storedIdleCompactionTiersOf,
  type OrchestrationV2DomainEvent,
  type PrepareRestartInput,
  type PrepareRestartResult,
  type PrepareRestartSkipReason,
  type ProviderInstanceId,
  type ProviderThreadId,
  type RunId,
  type ScheduledTask,
  type ServerSettings,
  type ThreadId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { forkParked } from "../serverActivation.ts";
import { watchDomainEvents } from "./DomainEventWatch.fork.ts";
import { ScheduledTaskService } from "../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettingsService from "../serverSettings.ts";
import {
  compactOnceApplies,
  hasBlockingIdleCompactionWork,
  idleCompactionCompacts,
  idleCompactionScope,
  idleCompactionUsageFilter,
  idleCompactionWindow,
  isPendingMessageUserInput,
  lastStartedOrPendingRun,
} from "./IdleCompaction.ts";
import { exceededDispatchModeLimit } from "./DispatchModeLimit.ts";
import { isThreadAlias, threadForBinding } from "./ThreadAlias.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";
import {
  makePrepareRestart,
  type ClaudeIdleEvaluation,
  type PrepareRestartError,
} from "./PrepareRestart.fork.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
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

/**
 * Schedules a visible `/compact` turn before Claude's prompt cache expires.
 * Timers live in memory and are rearmed by thread events.
 */
export const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const settings = yield* ServerSettingsService.ServerSettingsService;
  const scheduledTasks = yield* ScheduledTaskService;
  const fyiFlush = yield* Effect.serviceOption(FyiFlush);
  const isClaudeInstance = (current: ServerSettings, providerInstanceId: ProviderInstanceId) =>
    Object.hasOwn(current.providerInstances, providerInstanceId)
      ? current.providerInstances[providerInstanceId]?.driver === "claudeAgent"
      : providerInstanceId === "claudeAgent";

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
    ): ClaudeIdleEvaluation => ({ kind: "skip", reason });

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
      const wakes = tasks.filter(
        (task) =>
          task.enabled &&
          scheduledTaskThreadMode(task) === "continue" &&
          task.blockedByPolicy === undefined &&
          threadForBinding(current.threadAliases, task.threadId) === threadId &&
          (task.threadId === null ||
            !isThreadAlias(task.threadId) ||
            (task.projectId === records.thread.projectId &&
              exceededDispatchModeLimit(task, records.thread) === undefined)),
      );
      const window = idleCompactionWindow(records, nowMs, {
        compactSnoozed,
        scheduledWakesMs: wakes.flatMap((task) =>
          task.nextRunAt === null ? [] : [Date.parse(task.nextRunAt)],
        ),
      });
      if (window === null || window.runId !== runId) return skip("not_eligible");

      // Where this thread compacts on its own: measured, else its limit or its project's (only
      // Claude threads get here), else Claude's window; the instance's per-model map is not read.
      // A set limit gets no 100K floor: one at or under the compacted size drops the continuation
      // term, and one past the model's window only makes idle compaction rarer, so neither churns.
      const compactsAtTokens =
        (yield* projections.getLastCompactionTokens(threadId)) ??
        records.thread.autoCompactLimit ??
        resolveProjectAutoCompactLimit(current, records.thread.projectId, "claudeAgent") ??
        IDLE_COMPACTION_DEFAULT_COMPACTS_AT_TOKENS;
      const tiers = idleCompactionTiersOf(
        current,
        records.thread.modelSelection.model,
        compactsAtTokens,
      );
      const hasWakeSignal =
        window.hasWakeSignal || wakes.some((task) => task.schedule.type === "webhook");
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

      if (decidedMs >= window.startMs) {
        return { kind: "dispatch" as const, runId, endMs: window.endMs };
      }
      if (options?.horizonMs !== undefined) {
        return window.endMs <= options.horizonMs
          ? { kind: "dispatch" as const, runId, endMs: window.endMs }
          : skip("outside_window");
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
        yield* dispatchClaude(threadId, decision.runId);
        return;
      }
    },
    (effect, threadId) =>
      effect.pipe(
        Effect.catch((cause) => Effect.logWarning("idle compaction skipped", { threadId, cause })),
      ),
  );

  const start = Effect.fn("IdleCompactionService.start")(function* () {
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
    yield* resume;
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
