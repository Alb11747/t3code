import { assert } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProviderThreadId,
  ProviderTurnId,
  type RunId,
  type ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { IDLE_COMPACTION_MESSAGE_PREFIX } from "@t3tools/contracts/idleCompactionRun.fork";
import type { OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ServerSettings from "../serverSettings.ts";
import { continueRestartedRun, restartStopRequested } from "./RestartContinuation.ts";

/** Seeds a parent whose delegated child is still running its original task's first run. */
export type SeedRunningChild<E, R> = (name: string) => Effect.Effect<
  {
    readonly parentThreadId: ThreadId;
    readonly childThreadId: ThreadId;
    readonly taskId: NodeId;
    readonly childRunId: RunId;
  },
  E,
  R
>;

/** Seeds a parent whose delegated child has finished its original task. */
export type SeedFinishedChild<E, R> = (
  name: string,
  options: { readonly parentBusy: boolean },
) => Effect.Effect<{ readonly parentThreadId: ThreadId; readonly childThreadId: ThreadId }, E, R>;

const REPORT = "REPORT-OK: the audit found nothing.";

/**
 * The run reports, backgrounds a native subagent and ends its turn, leaving a warm cache the
 * idle compaction may use.
 */
const reportWhileSubagentRuns = (
  name: string,
  childThreadId: ThreadId,
  run: OrchestrationV2Run,
  options: { readonly awaited?: true } = {},
) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const now = yield* DateTime.now;
    const child = yield* orchestrator.getThreadProjection(childThreadId);
    const parentThreadId = child.thread.lineage.parentThreadId!;
    const task = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
      (row) => row.childThreadId === childThreadId,
    )!;
    const providerThreadId = ProviderThreadId.make(`provider-thread:${name}`);
    const nodeId = run.rootNodeId ?? NodeId.make(`node:${name}-root`);
    yield* eventSink.write({
      commandId: CommandId.make(`command:${name}:report-while-subagent-runs`),
      events: [
        {
          id: EventId.make(`event:${name}:provider-thread`),
          type: "provider-thread.updated",
          threadId: childThreadId,
          driver: task.driver,
          providerInstanceId: child.thread.providerInstanceId,
          occurredAt: now,
          payload: {
            id: providerThreadId,
            driver: task.driver,
            providerInstanceId: child.thread.providerInstanceId,
            providerSessionId: null,
            appThreadId: childThreadId,
            ownerNodeId: null,
            nativeThreadRef: null,
            nativeConversationHeadRef: null,
            status: "idle",
            firstRunOrdinal: 1,
            lastRunOrdinal: run.ordinal,
            handoffIds: [],
            forkedFrom: null,
            pendingBackgroundTasks: [
              { taskId: `native:${name}`, kind: "subagent", runId: run.id, ...options },
            ],
            createdAt: now,
            updatedAt: now,
          },
        },
        {
          id: EventId.make(`event:${name}:active-provider-thread`),
          type: "thread.metadata-updated",
          threadId: childThreadId,
          providerInstanceId: child.thread.providerInstanceId,
          occurredAt: now,
          payload: { ...child.thread, activeProviderThreadId: providerThreadId, updatedAt: now },
        },
        {
          id: EventId.make(`event:${name}:report`),
          type: "message.updated",
          threadId: childThreadId,
          runId: run.id,
          occurredAt: now,
          payload: {
            id: MessageId.make(`message:${name}:report`),
            threadId: childThreadId,
            runId: run.id,
            nodeId,
            role: "assistant",
            text: REPORT,
            attachments: [],
            streaming: false,
            createdBy: "agent",
            creationSource: "server",
            createdAt: now,
            updatedAt: now,
          },
        },
        {
          id: EventId.make(`event:${name}:cache-usage`),
          type: "provider-turn.updated",
          threadId: childThreadId,
          occurredAt: now,
          payload: {
            id: ProviderTurnId.make(`provider-turn:${name}`),
            providerThreadId,
            nodeId,
            runAttemptId: null,
            nativeTurnRef: null,
            ordinal: 1,
            status: "completed",
            startedAt: now,
            completedAt: now,
            tokenUsage: {
              usedTokens: 250_000,
              updatedAt: DateTime.formatIso(now),
              promptCacheExpiresAt: DateTime.formatIso(DateTime.add(now, { minutes: 2 })),
            },
          },
        },
        {
          id: EventId.make(`event:${name}:report-run-completed`),
          type: "run.updated",
          threadId: childThreadId,
          runId: run.id,
          occurredAt: now,
          payload: {
            ...run,
            providerThreadId,
            status: "completed",
            startedAt: run.startedAt ?? now,
            completedAt: now,
          },
        },
      ],
    });
    yield* orchestrator.recoverDelegatedTasks;
    return { parentThreadId, providerThreadId };
  });

/** What IdleCompactionService sends before the child's prompt cache expires. */
const idleCompact = (childThreadId: ThreadId, after: RunId) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const messageId = MessageId.make(`${IDLE_COMPACTION_MESSAGE_PREFIX}${childThreadId}:${after}`);
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`server:idle-compact:${childThreadId}:${after}`),
      threadId: childThreadId,
      messageId,
      text: "/compact",
      attachments: [],
      createdBy: "agent",
      creationSource: "server",
      idleCompaction: "beforeCacheExpires",
      dispatchMode: { type: "start_immediately" },
    });
    const compaction = (yield* orchestrator.getThreadProjection(childThreadId)).runs.find(
      (run) => run.userMessageId === messageId,
    );
    assert.isDefined(compaction, "the idle compaction was refused");
    return compaction!;
  });

// An idle delegated child waiting on a backgrounded native subagent paid a full cold rewrite on
// the wake, because idle compaction skipped it so its /compact could not become the task's result
// (backlog finding 5, Dec 10, 2026 held-subagent design). Now it compacts, and a cancel that
// stops the compaction still ends the task with the report the child already wrote.
export const verifyCancelDuringIdleCompactionKeepsReport = <E, R>(seed: SeedRunningChild<E, R>) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const name = "cancel-during-idle-compaction";
    const { parentThreadId, childThreadId, taskId, childRunId } = yield* seed(name);
    const report = (yield* orchestrator.getThreadProjection(childThreadId)).runs.find(
      (run) => run.id === childRunId,
    )!;
    yield* reportWhileSubagentRuns(name, childThreadId, report);
    const waiting = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
      (row) => row.id === taskId,
    )!;
    assert.isNull(waiting.result, "the task waits for its native subagent");

    const queued = yield* idleCompact(childThreadId, report.id);
    // The provider has started the compaction when the parent cancels.
    const startedAt = yield* DateTime.now;
    const compaction = { ...queued, status: "running" as const, startedAt, completedAt: null };
    yield* eventSink.write({
      commandId: CommandId.make(`command:${name}:compaction-started`),
      events: [
        {
          id: EventId.make(`event:${name}:compaction-started`),
          type: "run.updated",
          threadId: childThreadId,
          runId: compaction.id,
          occurredAt: startedAt,
          payload: compaction,
        },
      ],
    });
    yield* orchestrator.cancelDelegatedTask({
      parentThreadId,
      taskId,
      command: {
        type: "thread.stop",
        commandId: CommandId.make(`command:${name}:cancel`),
        threadId: childThreadId,
        stopDelegatedTasks: false,
      },
      stopDescendants: () => Effect.void,
    });
    const stopped = (yield* orchestrator.getThreadProjection(childThreadId)).runs.find(
      (run) => run.id === compaction.id,
    )!;
    if (stopped.completedAt === null) {
      const now = yield* DateTime.now;
      yield* eventSink.write({
        commandId: CommandId.make(`command:${name}:compaction-stopped`),
        events: [
          {
            id: EventId.make(`event:${name}:compaction-stopped`),
            type: "run.updated",
            threadId: childThreadId,
            runId: compaction.id,
            occurredAt: now,
            payload: {
              ...stopped,
              status: "interrupted",
              startedAt: stopped.startedAt ?? now,
              completedAt: now,
            },
          },
        ],
      });
    }
    yield* orchestrator.recoverDelegatedTasks;

    const task = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
      (row) => row.id === taskId,
    )!;
    assert.include(task.result ?? "", REPORT);
    assert.equal(task.status, "interrupted");
    assert.equal(task.completionDelivery?.state, "disposed");
    // The cancel stopped the compaction; the task settles from the report run it covers.
    assert.equal(task.cancelledRunId, report.id);
  });

// A follow-up's idle compaction belongs to that follow-up, so a restart, cancel or wake after
// the compaction still finds it (backlog finding 5).
export const verifyIdleCompactionJoinsFollowUp = <E, R>(seed: SeedFinishedChild<E, R>) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const name = "follow-up-idle-compaction";
    const { parentThreadId, childThreadId } = yield* seed(name, { parentBusy: true });
    yield* orchestrator.recoverDelegatedTasks;
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      createdBy: "agent",
      creationSource: "mcp",
      commandId: CommandId.make(`command:${name}:follow-up`),
      threadId: childThreadId,
      senderThreadId: parentThreadId,
      messageId: MessageId.make(`message:${name}:follow-up`),
      text: "Audit the rest.",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
    });
    const followUp = (yield* orchestrator.getThreadProjection(childThreadId)).runs.find(
      (run) => run.userMessageId === MessageId.make(`message:${name}:follow-up`),
    )!;
    assert.isDefined(followUp.delegatedTaskId);
    // An every_turn follow-up reports at turn end unless the child marked the work it awaits.
    yield* reportWhileSubagentRuns(name, childThreadId, followUp, { awaited: true });
    const open = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
      (row) => row.id === followUp.delegatedTaskId,
    );
    assert.isNull(open?.result, "the follow-up waits for its native subagent");
    const compaction = yield* idleCompact(childThreadId, followUp.id);
    assert.equal(compaction.delegatedTaskId, followUp.delegatedTaskId);

    // The compaction fails; the subagent's wake still continues the follow-up it waits for.
    const eventSink = yield* EventSink.EventSinkV2;
    const now = yield* DateTime.now;
    yield* eventSink.write({
      commandId: CommandId.make(`command:${name}:compaction-failed`),
      events: [
        {
          id: EventId.make(`event:${name}:compaction-failed`),
          type: "run.updated",
          threadId: childThreadId,
          runId: compaction.id,
          occurredAt: now,
          payload: { ...compaction, status: "failed", startedAt: now, completedAt: now },
        },
      ],
    });
    const wakeMessageId = MessageId.make(`message:${name}:wake`);
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      createdBy: "agent",
      creationSource: "server",
      commandId: CommandId.make(`command:${name}:wake`),
      threadId: childThreadId,
      messageId: wakeMessageId,
      text: "Background activity updated",
      notification: {
        source: { kind: "command" },
        outcome: "completed",
        summary: "The native subagent finished",
      },
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
    });
    const wake = (yield* orchestrator.getThreadProjection(childThreadId)).runs.find(
      (run) => run.userMessageId === wakeMessageId,
    );
    assert.equal(wake?.delegatedTaskId, followUp.delegatedTaskId);
  });

/**
 * A follow-up that reported, backgrounded a native subagent and ended its turn, with T3's idle
 * compaction now running on the child's warm cache.
 */
const followUpCompacting = <E, R>(name: string, seed: SeedFinishedChild<E, R>) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const { parentThreadId, childThreadId } = yield* seed(name, { parentBusy: true });
    yield* orchestrator.recoverDelegatedTasks;
    const followUpMessageId = MessageId.make(`message:${name}:follow-up`);
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      createdBy: "agent",
      creationSource: "mcp",
      commandId: CommandId.make(`command:${name}:follow-up`),
      threadId: childThreadId,
      senderThreadId: parentThreadId,
      messageId: followUpMessageId,
      text: "Audit the rest.",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
    });
    const followUp = (yield* orchestrator.getThreadProjection(childThreadId)).runs.find(
      (run) => run.userMessageId === followUpMessageId,
    )!;
    const taskId = followUp.delegatedTaskId!;
    assert.isDefined(taskId);
    yield* reportWhileSubagentRuns(name, childThreadId, followUp, { awaited: true });
    const queued = yield* idleCompact(childThreadId, followUp.id);
    const startedAt = yield* DateTime.now;
    const compaction = { ...queued, status: "running" as const, startedAt, completedAt: null };
    yield* eventSink.write({
      commandId: CommandId.make(`command:${name}:compaction-started`),
      events: [
        {
          id: EventId.make(`event:${name}:compaction-started`),
          type: "run.updated",
          threadId: childThreadId,
          runId: compaction.id,
          occurredAt: startedAt,
          payload: compaction,
        },
      ],
    });
    return { parentThreadId, childThreadId, taskId, followUp, compaction };
  });

const endRun = (
  name: string,
  threadId: ThreadId,
  run: OrchestrationV2Run,
  status: "interrupted" | "cancelled",
) =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    yield* (yield* EventSink.EventSinkV2).write({
      commandId: CommandId.make(`command:${name}:${run.id}:${status}`),
      events: [
        {
          id: EventId.make(`event:${name}:${run.id}:${status}`),
          type: "run.updated",
          threadId,
          runId: run.id,
          occurredAt: now,
          payload: { ...run, status, startedAt: run.startedAt ?? now, completedAt: now },
        },
      ],
    });
  });

// Gap left by the Dec 11, 2026 delegated idle compaction fix: the parent cancels a follow-up while
// its idle compaction runs. The cancel must cover the follow-up's report run, so the task ends
// with the report instead of staying open or reading the stopped /compact.
export const verifyFollowUpCancelDuringIdleCompaction = <E, R>(seed: SeedFinishedChild<E, R>) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const name = "follow-up-cancel-during-idle-compaction";
    const { parentThreadId, childThreadId, taskId, followUp, compaction } =
      yield* followUpCompacting(name, seed);
    yield* orchestrator.cancelDelegatedTask({
      parentThreadId,
      taskId,
      command: {
        type: "thread.stop",
        commandId: CommandId.make(`command:${name}:cancel`),
        threadId: childThreadId,
        stopDelegatedTasks: false,
      },
      stopDescendants: () => Effect.void,
    });
    const stopped = (yield* orchestrator.getThreadProjection(childThreadId)).runs.find(
      (run) => run.id === compaction.id,
    )!;
    if (stopped.completedAt === null) yield* endRun(name, childThreadId, stopped, "interrupted");
    yield* orchestrator.recoverDelegatedTasks;

    const task = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
      (row) => row.id === taskId,
    )!;
    assert.include(task.result ?? "", REPORT);
    assert.equal(task.status, "interrupted");
    assert.equal(task.completionDelivery?.state, "disposed");
    // The cancel stopped the compaction; the task settles from the report run it covers.
    assert.equal(task.cancelledRunId, followUp.id);
  });

// Gap left by the Dec 11, 2026 delegated idle compaction fix: a follow-up's idle compaction
// finished while its native subagent ran, then T3 restarted and stopped the subagent, so the
// restart continuation's source run is the compaction. The follow-up must stay open for that
// continuation, the continuation must belong to it, and a parent Stop of it must block it.
export const verifyRestartContinuationFromIdleCompaction = <E, R>(seed: SeedFinishedChild<E, R>) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const name = "restart-from-idle-compaction";
    const { parentThreadId, childThreadId, taskId, compaction } = yield* followUpCompacting(
      name,
      seed,
    );
    // Startup recovery: the compaction had completed, the restart stopped the subagent the
    // follow-up awaits, recorded it on the latest run and queued that run's continuation.
    const now = yield* DateTime.now;
    const commandId = CommandId.make(`command:${name}:restart`);
    const restarted = yield* orchestrator.getThreadProjection(childThreadId);
    const providerThread = restarted.providerThreads.find(
      (thread) => thread.id === restarted.thread.activeProviderThreadId,
    )!;
    yield* eventSink.writeWithEffects({
      commandId,
      events: [
        {
          id: EventId.make(`event:${name}:background-cleared`),
          type: "provider-thread.updated",
          threadId: childThreadId,
          driver: providerThread.driver,
          providerInstanceId: providerThread.providerInstanceId,
          occurredAt: now,
          payload: { ...providerThread, pendingBackgroundTasks: [], updatedAt: now },
        },
        {
          id: EventId.make(`event:${name}:compaction-restart-cancelled`),
          type: "run.updated",
          threadId: childThreadId,
          runId: compaction.id,
          occurredAt: now,
          payload: {
            ...compaction,
            status: "completed",
            completedAt: now,
            restartCancelledBackgroundWork: [
              { kind: "subagent", label: "Native audit", id: `native:${name}`, awaited: true },
            ],
          },
        },
      ],
      effects: [
        {
          id: `effect:restart-continuation:${compaction.id}`,
          commandId,
          threadId: childThreadId,
          request: { type: "provider-runtime.continue", sourceRunId: compaction.id },
        },
      ],
    });
    yield* orchestrator.recoverDelegatedTasks;
    const held = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
      (row) => row.id === taskId,
    )!;
    assert.isNull(held.result, "the follow-up waits for its restart continuation");
    assert.isTrue(yield* orchestrator.delegatedTaskResultPending(childThreadId, taskId));

    const source = (yield* orchestrator.getThreadProjection(childThreadId)).runs.find(
      (run) => run.id === compaction.id,
    )!;
    const child = (yield* orchestrator.getThreadProjection(childThreadId)).thread;
    assert.isFalse(
      yield* restartStopRequested(orchestrator.getThreadRecords, child, source),
      "nothing stopped the follow-up yet",
    );
    // The idle compaction is a /compact, which a restart never repeats, but the work the restart
    // stopped still needs its note.
    yield* continueRestartedRun({ threadId: childThreadId, sourceRunId: source.id }).pipe(
      Effect.provide(ServerSettings.layerTest({ continueThreadsAfterServerUpdate: true })),
    );
    const continuation = (yield* orchestrator.getThreadProjection(childThreadId)).runs.find(
      (run) => run.restartContinuationOfRunId === source.id,
    );
    assert.isDefined(continuation, "the continuation was declined");
    assert.equal(continuation?.delegatedTaskId, taskId);
    const note = (yield* orchestrator.getThreadProjection(childThreadId)).messages.find(
      (message) => message.id === continuation?.userMessageId,
    );
    assert.include(note?.text ?? "", "Native audit");
    const continuing = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
      (row) => row.id === taskId,
    )!;
    assert.isNull(continuing.result, "the follow-up waits for its continuation's result");

    // The parent's Stop committed, but the restart cut the effect that stops its children.
    const parent = yield* orchestrator.getThreadProjection(parentThreadId);
    const parentRun = parent.runs.find((run) => run.id === held.runId)!;
    yield* eventSink.write({
      commandId: CommandId.make(`command:${name}:parent-stop`),
      events: [
        {
          id: EventId.make(`event:${name}:parent-interrupt-request`),
          type: "turn-item.updated",
          threadId: parentThreadId,
          runId: parentRun.id,
          ...(parentRun.rootNodeId === null ? {} : { nodeId: parentRun.rootNodeId }),
          providerInstanceId: parent.thread.providerInstanceId,
          occurredAt: now,
          payload: {
            id: TurnItemId.make(`turn-item:${name}:parent-interrupt-request`),
            type: "run_interrupt_request",
            threadId: parentThreadId,
            runId: parentRun.id,
            nodeId: parentRun.rootNodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 90,
            status: "completed",
            title: "Interrupt requested",
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            message: "Stopped by user",
          },
        },
      ],
    });
    assert.isTrue(yield* restartStopRequested(orchestrator.getThreadRecords, child, source));
  });
