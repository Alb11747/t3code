/**
 * Fork: holds and recovers a thread whose Codex turn stopped in a compaction loop
 * (rules.md#compaction-loop). The loop failure keeps automation off the thread until a person acts
 * or one verified check passes; only the server's own marked continuation passes the hold.
 */
import * as NodeUtil from "node:util";
import { EventId, MessageId, type RunId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  isDelegatedAppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import {
  latestExecutedRun,
  latestRootProviderFailure,
} from "@t3tools/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import {
  CODEX_COMPACTION_LOOP_CODE,
  COMPACTION_LOOP_CHECK_SIGNAL,
  COMPACTION_LOOP_CONTINUATION_PREFIX,
  COMPACTION_LOOP_RESULT_SIGNAL,
} from "./Adapters/CodexCompactionLoop.fork.ts";
import { isActiveRun } from "./CommandPolicy.ts";
import type * as EventSink from "./EventSink.ts";
import type * as ProjectionStore from "./ProjectionStore.ts";
import type { ProviderSessionManagerV2Shape } from "./ProviderSessionManager.ts";
import type { RuntimePolicyV2Shape } from "./RuntimePolicy.ts";
import type * as ServerSettings from "../serverSettings.ts";
import { codexRouteKey } from "../usage/CodexRouteAdmission.fork.ts";
import { codexThreadFunding } from "../usage/codexThreadFunding.fork.ts";
import { codexFundingPolicy, codexUsageAdmission } from "../usage/codexUsageAdmission.fork.ts";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";

type FailureScan = Pick<OrchestrationV2ThreadProjection, "runs" | "turnItems">;

/** Clients are always stamped `createdBy: "user"`, so only the server can mark this message. */
export const isCompactionLoopContinuation = (message: {
  readonly messageId?: string;
  readonly id?: string;
  readonly createdBy: OrchestrationV2ConversationMessage["createdBy"];
  readonly creationSource: OrchestrationV2ConversationMessage["creationSource"];
}) =>
  message.createdBy === "agent" &&
  message.creationSource === "server" &&
  (message.messageId ?? message.id ?? "").startsWith(COMPACTION_LOOP_CONTINUATION_PREFIX);

export const compactionLoopContinuationId = (threadId: ThreadId, runId: RunId) =>
  MessageId.make(`${COMPACTION_LOOP_CONTINUATION_PREFIX}${threadId}:${runId}`);

// Dispatch may apply a pending switch before starting the continuation.
export const recoverySelectionMatches = (
  thread: OrchestrationV2ThreadProjection["thread"],
  verified: OrchestrationV2Run["modelSelection"],
) =>
  modelSelectionsEqual(thread.modelSelection, verified) &&
  (thread.pendingModelSelection === undefined ||
    modelSelectionsEqual(thread.pendingModelSelection, verified));

/** The latest executed run when it is a compaction-loop failure, which holds automation. */
export function compactionLoopHoldingRun(projection: FailureScan): OrchestrationV2Run | undefined {
  const latest = latestExecutedRun(projection.runs);
  return latest !== null &&
    latestRootProviderFailure(latest, projection.turnItems)?.code === CODEX_COMPACTION_LOOP_CODE
    ? latest
    : undefined;
}

export function compactionLoopNotice(input: {
  readonly threadId: ThreadId;
  readonly run: OrchestrationV2Run;
  readonly signal: typeof COMPACTION_LOOP_CHECK_SIGNAL | typeof COMPACTION_LOOP_RESULT_SIGNAL;
  readonly level: "info" | "warning";
  readonly title: string;
  readonly message: string;
  readonly now: DateTime.Utc;
}): OrchestrationV2DomainEvent {
  const { threadId, run, now } = input;
  const id = derive.runSignalTurnItem({ runId: run.id, signal: input.signal });
  return {
    id: EventId.make(`event:${id}`),
    type: "turn-item.updated",
    threadId,
    runId: run.id,
    ...(run.rootNodeId === null ? {} : { nodeId: run.rootNodeId }),
    providerInstanceId: run.providerInstanceId,
    occurredAt: now,
    payload: {
      id,
      type: "system_notice",
      level: input.level,
      threadId,
      runId: run.id,
      nodeId: run.rootNodeId,
      providerThreadId: run.providerThreadId,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 0,
      status: "completed",
      title: input.title,
      message: input.message,
      startedAt: now,
      completedAt: now,
      updatedAt: now,
    },
  };
}

const threadClosed = (thread: {
  readonly archivedAt: unknown;
  readonly deletedAt: unknown;
  readonly settledOverride?: unknown;
  readonly settledAt?: unknown;
}) =>
  thread.archivedAt !== null ||
  thread.deletedAt !== null ||
  thread.settledOverride === "settled" ||
  thread.settledAt != null;

/**
 * The admission a turn start would apply to the sample, with no credit grant: the run's own grant
 * does not carry over to an automatic check. Mirrors ProviderTurnStartService.checkCodexUsage and
 * its route check. A string is the reason to stay held; `fingerprint` names everything that
 * decides funding, so a recheck can refuse any change.
 */
const admitCompactionLoopSample = Effect.fn("CompactionLoopRecovery.admitSample")(function* (
  deps: {
    readonly projectionStore: ProjectionStore.ProjectionStoreV2Shape;
    readonly runtimePolicy: RuntimePolicyV2Shape;
    readonly serverSettings: Pick<ServerSettings.ServerSettingsService["Service"], "getSettings">;
  },
  input: {
    readonly threadId: ThreadId;
    readonly modelSelection: OrchestrationV2Run["modelSelection"];
    readonly nativeSession: string | undefined;
    readonly runtime: ProviderAdapter.ProviderAdapterSessionRuntime;
  },
) {
  const settings = yield* deps.serverSettings.getSettings;
  if (settings.codexPaused) return "Codex is paused.";
  const { thread } = yield* deps.projectionStore.getThreadRecords(input.threadId, []);
  if (threadClosed(thread)) return "The thread is archived or settled.";
  const resolved = yield* deps.runtimePolicy.resolve({
    thread,
    modelSelection: input.modelSelection,
  });
  const { funding, wait } = codexThreadFunding(thread);
  const { planUsageOnly, allowCodexCredits } = codexFundingPolicy(settings, { funding });
  const threadUsage = yield* ThreadUsage.ThreadUsageCheck;
  const reading = yield* threadUsage.check({
    modelSelection: input.modelSelection,
    accountChoice: thread.accountChoice,
    planUsageOnly,
    allowCodexCredits,
    cwd: resolved.cwd ?? undefined,
    nativeSession: input.nativeSession,
    ...(thread.routerCoordinator === true ? { coordinator: true } : {}),
    refresh: true,
  });
  const admission = codexUsageAdmission({
    now: DateTime.toEpochMillis(yield* DateTime.now),
    paused: settings.codexPaused,
    wait,
    quota: reading,
  });
  if (admission.kind !== "allow") return "Codex usage is limited or held for this thread.";
  const admittedRoute = reading.config ? codexRouteKey(reading.config) : undefined;
  if (admittedRoute !== undefined) {
    const reported = yield* input.runtime.codexRoute?.({ cwd: resolved.cwd }) ?? Effect.undefined;
    if (reported?.route !== admittedRoute) {
      return "The Codex session does not use the route its usage check admitted.";
    }
  }
  const policy: ProviderAdapter.ProviderAdapterRuntimePolicy = {
    ...resolved,
    planUsageOnly,
    allowCodexCredits,
    ...(reading.config === undefined
      ? {}
      : {
          codexAdmission: {
            config: reading.config ?? undefined,
            nativeRoute: reading.nativeRoute === true,
          },
        }),
  };
  return {
    policy,
    // Fresh Codex config/read processes can serialize identical maps in different orders.
    fundingAndRoute: [
      planUsageOnly,
      allowCodexCredits,
      thread.accountChoice ?? null,
      admittedRoute ?? null,
      reading.nativeRoute === true,
      reading.config ?? null,
    ],
  };
});

export type CompactionLoopRecoveryPlan =
  | { readonly kind: "skip" }
  | { readonly kind: "hold"; readonly reason: string }
  | {
      readonly kind: "check";
      readonly run: OrchestrationV2Run;
      readonly runtime: ProviderAdapter.ProviderAdapterSessionRuntime;
      readonly input: Parameters<
        NonNullable<ProviderAdapter.ProviderAdapterSessionRuntime["checkCompactionLoopRecovery"]>
      >[0];
    };

/**
 * Whether the loop failure `runId` may get its one automatic check, and its inputs. Delegated
 * tasks stay with their owner; plan-only funding would need a fresh admission, so it waits for a
 * person rather than spend on an unproven route.
 */
export const planCompactionLoopRecovery = Effect.fn("CompactionLoopRecovery.plan")(function* (
  deps: {
    readonly projectionStore: ProjectionStore.ProjectionStoreV2Shape;
    readonly providerSessions: ProviderSessionManagerV2Shape;
    readonly runtimePolicy: RuntimePolicyV2Shape;
    readonly serverSettings: Pick<ServerSettings.ServerSettingsService["Service"], "getSettings">;
  },
  input: { readonly threadId: ThreadId; readonly runId: RunId },
) {
  // Bounded reads: long threads have thousands of runs and provider turns.
  const records = yield* deps.projectionStore.getThreadRecords(
    input.threadId,
    ["runs", "turnItems", "runtimeRequests"],
    {
      recentCommandRuns: { keepRunIds: [input.runId], omitOlderCompletedRuns: true },
      turnItemRunIds: [input.runId],
      runtimeRequestStatuses: ["pending"],
    },
  );
  const { thread } = records;
  const run = compactionLoopHoldingRun(records);
  const noticeIds = new Set(
    [COMPACTION_LOOP_CHECK_SIGNAL, COMPACTION_LOOP_RESULT_SIGNAL].map((signal) =>
      derive.runSignalTurnItem({ runId: input.runId, signal }),
    ),
  );
  if (
    run?.id !== input.runId ||
    thread.archivedAt !== null ||
    thread.deletedAt !== null ||
    records.runs.some(isActiveRun) ||
    // One attempt: a notice from an earlier check, even one cut short by a restart, ends it.
    records.turnItems.some((item) => noticeIds.has(item.id))
  ) {
    return { kind: "skip" } as const satisfies CompactionLoopRecoveryPlan;
  }
  const hold = (reason: string) => ({ kind: "hold", reason }) as const;
  if (isDelegatedAppThread(thread)) {
    return hold("This is a delegated task, so its owner decides how to continue.");
  }
  const related = yield* deps.projectionStore.getThreadRecords(
    input.threadId,
    ["messages", "providerThreads", "providerTurns"],
    {
      messageIds: [run.userMessageId],
      providerThreadIds: run.providerThreadId === null ? [] : [run.providerThreadId],
      providerTurnAttemptIds: run.activeAttemptId === null ? [] : [run.activeAttemptId],
    },
  );
  const message = related.messages.find((candidate) => candidate.id === run.userMessageId);
  if (message !== undefined && isCompactionLoopContinuation(message)) {
    return hold("The loop came back after one automatic recovery.");
  }
  if (records.runtimeRequests.some((request) => request.status === "pending")) {
    return hold("The thread is waiting for a response to a request.");
  }
  const settings = yield* deps.serverSettings.getSettings;
  if (settings.codexPaused) return hold("Codex is paused.");
  const providerThread = related.providerThreads.find(
    (candidate) => candidate.id === run.providerThreadId,
  );
  const providerTurn = related.providerTurns
    .filter(
      (turn) =>
        turn.providerThreadId === run.providerThreadId &&
        turn.runAttemptId !== null &&
        turn.runAttemptId === run.activeAttemptId,
    )
    .toSorted((left, right) => right.ordinal - left.ordinal)[0];
  const expectedNativeTurnId = providerTurn?.nativeTurnRef?.nativeId ?? undefined;
  const recordedWindow = providerTurn?.tokenUsage?.maxTokens;
  if (
    providerThread?.providerSessionId == null ||
    expectedNativeTurnId === undefined ||
    recordedWindow == null ||
    recordedWindow <= 0
  ) {
    return hold("The stopped turn's Codex session or context window is unknown.");
  }
  if (thread.settledOverride === "settled" || thread.settledAt != null) {
    return hold("The thread is settled.");
  }
  const runtime = yield* deps.providerSessions.get(providerThread.providerSessionId);
  if (Option.isNone(runtime) || runtime.value.checkCompactionLoopRecovery === undefined) {
    return hold("The Codex session that ran this thread is no longer available.");
  }
  const runtimeValue = runtime.value;
  const admit = () =>
    admitCompactionLoopSample(deps, {
      threadId: input.threadId,
      modelSelection: run.modelSelection,
      nativeSession: providerThread.nativeThreadRef?.nativeId ?? undefined,
      runtime: runtimeValue,
    });
  const admitted = yield* admit();
  if (typeof admitted === "string") return hold(admitted);
  // The native close can take minutes; nothing may have changed when the sample would spend.
  const beforeSample = Effect.gen(function* () {
    // Quota is read first: that read is slow, and the thread can change while it runs.
    const again = yield* admit();
    if (typeof again === "string") return again;
    if (!NodeUtil.isDeepStrictEqual(again.fundingAndRoute, admitted.fundingAndRoute)) {
      return "The thread's funding or route changed during the check.";
    }
    const current = yield* deps.projectionStore.getThreadRecords(
      input.threadId,
      ["runs", "turnItems", "runtimeRequests"],
      {
        recentCommandRuns: { keepRunIds: [input.runId], omitOlderCompletedRuns: true },
        turnItemTypes: ["error"],
        turnItemRunIds: [input.runId],
        runtimeRequestStatuses: ["pending"],
      },
    );
    if (
      compactionLoopHoldingRun(current)?.id !== input.runId ||
      !recoverySelectionMatches(current.thread, run.modelSelection) ||
      current.runs.some(isActiveRun) ||
      current.runtimeRequests.length > 0 ||
      threadClosed(current.thread) ||
      (yield* deps.projectionStore.hasRunInterruptRequest(input.threadId, input.runId))
    ) {
      return "The thread changed during the check.";
    }
    return undefined;
  }).pipe(Effect.orElseSucceed(() => "The thread's state could not be rechecked."));
  return {
    kind: "check",
    run,
    runtime: runtime.value,
    input: {
      providerThread,
      modelSelection: run.modelSelection,
      runtimePolicy: admitted.policy,
      expectedNativeTurnId,
      recordedWindow,
      beforeSample,
    },
  } as const satisfies CompactionLoopRecoveryPlan;
});

const CHECK_MESSAGE =
  "T3 Code reloads this Codex thread once and measures its next request without running it. " +
  "If no result follows, the check was cut short and the thread stays held until you resume it.";
const HELD_SUFFIX =
  "The thread's queue stays held. Resume or send a message when ready; a paused Codex goal stays paused.";

/**
 * Runs the one automatic check for the loop failure `runId`. `verified` means the reloaded
 * context measured normal and the caller may dispatch the marked continuation.
 */
export const checkCompactionLoop = Effect.fn("CompactionLoopRecovery.check")(function* (
  deps: Parameters<typeof planCompactionLoopRecovery>[0] & {
    readonly eventSink: Pick<EventSink.EventSinkV2Shape, "write">;
  },
  input: { readonly threadId: ThreadId; readonly runId: RunId },
) {
  const plan = yield* planCompactionLoopRecovery(deps, input);
  if (plan.kind === "skip") return "skipped" as const;
  const noticeIds = [COMPACTION_LOOP_CHECK_SIGNAL, COMPACTION_LOOP_RESULT_SIGNAL].map((signal) =>
    derive.runSignalTurnItem({ runId: input.runId, signal }),
  );
  // Claimed at commit time, so two servers or a repeated event cannot check twice.
  const unclaimed = deps.projectionStore
    .getThreadRecords(input.threadId, ["turnItems"], { turnItemRunIds: [input.runId] })
    .pipe(
      Effect.map(({ turnItems }) => !turnItems.some((item) => noticeIds.includes(item.id))),
      Effect.orElseSucceed(() => false),
    );
  const writeNotice = (
    notice: Parameters<typeof compactionLoopNotice>[0],
    onlyIf?: Effect.Effect<boolean>,
  ) =>
    deps.eventSink.write({
      events: [compactionLoopNotice(notice)],
      ...(onlyIf === undefined ? {} : { onlyIf }),
    });
  const now = yield* DateTime.now;
  if (plan.kind === "hold") {
    const runs = yield* deps.projectionStore.getThreadRecords(input.threadId, ["runs"], {
      runIds: [input.runId],
    });
    const run = runs.runs.find((candidate) => candidate.id === input.runId);
    if (run === undefined) return "skipped" as const;
    yield* writeNotice(
      {
        threadId: input.threadId,
        run,
        signal: COMPACTION_LOOP_RESULT_SIGNAL,
        level: "warning",
        title: "Automatic recovery is not available",
        message: `${plan.reason} ${HELD_SUFFIX}`,
        now,
      },
      unclaimed,
    );
    return "held" as const;
  }
  const claimed = yield* writeNotice(
    {
      threadId: input.threadId,
      run: plan.run,
      signal: COMPACTION_LOOP_CHECK_SIGNAL,
      level: "info",
      title: "Checking the context before continuing",
      message: CHECK_MESSAGE,
      now,
    },
    unclaimed,
  );
  if (claimed.length === 0) return "skipped" as const;
  // Waits for the stop to settle (2 min), the native close (2 min) and the sample (45 s).
  const sample = yield* plan.runtime.checkCompactionLoopRecovery!(plan.input).pipe(
    Effect.timeoutOption("6 minutes"),
    Effect.map(
      Option.getOrElse((): ProviderAdapter.CompactionLoopRecoveryCheck => ({
        ok: false,
        reason: "The check did not finish in time.",
      })),
    ),
    Effect.catchCause((cause) =>
      Effect.logWarning("orchestration-v2.compaction-loop.check-failed", {
        threadId: input.threadId,
        cause,
      }).pipe(
        Effect.as<ProviderAdapter.CompactionLoopRecoveryCheck>({
          ok: false,
          reason: "Codex could not complete the check.",
        }),
      ),
    ),
  );
  // A person may have started a newer run meanwhile; this result no longer describes the thread.
  const currentThread = deps.projectionStore
    .getThreadRecords(input.threadId, ["runs"], {
      recentCommandRuns: { keepRunIds: [input.runId], omitOlderCompletedRuns: true },
    })
    .pipe(
      Effect.map(({ thread, runs }) =>
        latestExecutedRun(runs)?.id === input.runId && !runs.some(isActiveRun) ? thread : undefined,
      ),
      Effect.orElseSucceed(() => undefined),
    );
  const thread = yield* currentThread;
  if (thread === undefined) return "skipped" as const;
  const result =
    sample.ok && !recoverySelectionMatches(thread, plan.input.modelSelection)
      ? { ok: false as const, reason: "The selected model changed during the check." }
      : sample;
  if (!result.ok) {
    // The check may have unloaded the native thread; the next turn must load it again.
    const providerSessionId = plan.input.providerThread.providerSessionId;
    if (providerSessionId !== null) {
      yield* deps.providerSessions.forgetLoadedProviderThread({
        providerSessionId,
        threadId: input.threadId,
        providerThread: plan.input.providerThread,
        modelSelection: plan.input.modelSelection,
        runtimePolicy: plan.input.runtimePolicy,
      });
    }
  }
  const written = yield* writeNotice(
    {
      threadId: input.threadId,
      run: plan.run,
      signal: COMPACTION_LOOP_RESULT_SIGNAL,
      level: result.ok ? "info" : "warning",
      title: result.ok ? "Context is back to a normal size" : "Automatic recovery stopped",
      message: result.ok
        ? `${result.detail} T3 Code continues the thread.`
        : `${result.reason} ${HELD_SUFFIX}`,
      now: yield* DateTime.now,
    },
    currentThread.pipe(
      Effect.map(
        (current) =>
          current !== undefined &&
          (!result.ok || recoverySelectionMatches(current, plan.input.modelSelection)),
      ),
    ),
  );
  if (written.length === 0) return "skipped" as const;
  return result.ok ? ("verified" as const) : ("held" as const);
});
