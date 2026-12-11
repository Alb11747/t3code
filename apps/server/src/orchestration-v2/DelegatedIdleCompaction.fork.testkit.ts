import { assert } from "@effect/vitest";
import {
  CommandId,
  EventId,
  IDLE_COMPACTION_MESSAGE_PREFIX,
  MessageId,
  NodeId,
  type OrchestrationV2Run,
  ProviderThreadId,
  ProviderTurnId,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";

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
