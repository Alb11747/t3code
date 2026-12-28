import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as DelegatedTaskHoldReactor from "./DelegatedTaskHoldReactor.fork.ts";
import { ROUTER_WORK_QUOTA_PAUSE } from "./RouterQuotaPause.fork.ts";
import * as Exit from "effect/Exit";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  CheckpointId,
  CommandId,
  ContextTransferId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  RuntimeRequestId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ProviderThread,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import * as TestClock from "effect/testing/TestClock";

import * as ServerSettings from "../serverSettings.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import {
  delegatedTaskRuns,
  pendingStoppedDelegatedTasks,
  stoppedDelegatedTasksNote,
} from "./RestartBackgroundNote.ts";
import { continueRestartedRun } from "./RestartContinuation.ts";
import { limitRecoveryCommand } from "./UsageLimitRecoveryWorker.ts";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { PROVIDER_STOP_REASON_SIGNAL } from "@t3tools/provider-core/server/subagentProjection";
import {
  verifyCodexHoldWakesOwner,
  verifyHeldFollowUpWakesOwner,
  verifyHoldBeforeActivation,
  verifyUsageHoldWakesOwner,
  verifySettledFollowUpSaysUnread,
} from "./DelegatedTaskHold.fork.testkit.ts";
import {
  verifyCancelDuringIdleCompactionKeepsReport,
  verifyFollowUpCancelDuringIdleCompaction,
  verifyIdleCompactionJoinsFollowUp,
  verifyRestartContinuationFromIdleCompaction,
} from "./DelegatedIdleCompaction.fork.testkit.ts";
import {
  modelSelection,
  driver,
  layerTest as layerTestWithoutHttp,
  seedParentWithTerminalTask,
  parentProviderThreadId,
  reconcileCommandId,
  runEvent,
  seedRestartCancelledChild,
  layerRestartTest as layerRestartTestWithoutHttp,
  buildNotices,
  takeWake,
} from "./DelegatedCompletionDelivery.fork.testkit.ts";

// The merged runtime layer needs an HTTP client; these tests make no requests through it.
const layerTest = layerTestWithoutHttp.pipe(Layer.provide(FetchHttpClient.layer));
const layerRestartTest = layerRestartTestWithoutHttp.pipe(Layer.provide(FetchHttpClient.layer));

// The runtime has already captured these services. Decorate the shared instance only
// for the racing operation, so the real queue and transaction still run.
function duringRace<S extends object, K extends keyof S>(service: S, key: K, run: S[K]) {
  const original = service[key];
  service[key] = run;
  return {
    [Symbol.dispose]() {
      service[key] = original;
    },
  };
}

const wakeMessage = (
  threadId: ThreadId,
  runId: RunId,
  parentRunId: RunId,
  taskIds: ReadonlyArray<NodeId>,
  now: DateTime.Utc,
) => ({
  id: EventId.make(`event:${runId}:wake`),
  type: "message.updated" as const,
  threadId,
  runId,
  occurredAt: now,
  payload: {
    id: MessageId.make(`message:${runId}`),
    threadId,
    runId,
    nodeId: null,
    role: "user" as const,
    text: "Delegated task finished.",
    attachments: [],
    streaming: false,
    createdBy: "agent" as const,
    creationSource: "server" as const,
    delegatedCompletion: { parentRunId, generation: 1, taskIds },
    createdAt: now,
    updatedAt: now,
  },
});

it.layer(layerTest)("delegated completion delivery repairs", (it) => {
  it.effect.each([
    {
      name: "oversized UTF-8 result",
      first: "界".repeat(6_000),
      second: "small result",
      inlineFirst: false,
      inlineSecond: true,
    },
    {
      name: "combined results",
      first: "a".repeat(10_000),
      second: "b".repeat(10_000),
      inlineFirst: false,
      inlineSecond: true,
    },
  ])("uses task_status for $name beyond the inline budget", (testCase) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make(`thread:inline-budget:${testCase.name}`);
      const runId = RunId.make(`run:inline-budget:${testCase.name}`);
      const firstTaskId = NodeId.make(`node:inline-first:${testCase.name}`);
      const secondTaskId = NodeId.make(`node:inline-second:${testCase.name}`);
      const messageId = MessageId.make(`message:delegated-delivery:${threadId}`);
      yield* seedParentWithTerminalTask({
        threadId,
        projectId: ProjectId.make(`project:inline-budget:${testCase.name}`),
        runId,
        rootNodeId: NodeId.make(`node:inline-budget:${testCase.name}`),
        taskId: firstTaskId,
        deliveryState: "claimed",
        completionWake: "always",
        deliveryTaskIds: [firstTaskId, secondTaskId],
        now,
      });
      const parent = yield* orchestrator.getThreadProjection(threadId);
      const task = parent.subagents[0]!;
      yield* sink.write({
        events: [
          { id: firstTaskId, result: testCase.first, status: "failed" as const },
          { id: secondTaskId, result: testCase.second, status: "cancelled" as const },
        ].map(({ id, result, status }) => ({
          id: EventId.make(`event:inline-budget:${id}`),
          type: "subagent.updated" as const,
          threadId,
          runId,
          nodeId: id,
          occurredAt: now,
          payload: {
            ...task,
            id,
            result,
            status,
            title: "Inspect regression",
            childThreadId: ThreadId.make(`thread:inline-budget-child:${id}`),
          },
        })),
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`command:inline-budget:${testCase.name}`),
        threadId,
        messageId,
        text: "Delegated tasks completed.",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
        delegatedCompletion: {
          parentRunId: runId,
          generation: 1,
          taskIds: [firstTaskId, secondTaskId],
        },
      });
      const projection = yield* orchestrator.getThreadProjection(threadId);
      const message = projection.messages.find((candidate) => candidate.id === messageId)!;
      assert.equal(message.text.includes(testCase.first), testCase.inlineFirst);
      assert.equal(message.text.includes(testCase.second), testCase.inlineSecond);
      const deferredTaskId = testCase.inlineFirst ? secondTaskId : firstTaskId;
      assert.include(
        message.text,
        `Delegated task "Inspect regression" [${testCase.inlineFirst ? "cancelled" : "failed"}] in child thread thread:inline-budget-child:${deferredTaskId} (…${deferredTaskId.slice(-4)})`,
      );
      assert.include(message.text, `Use task_status with taskId ${deferredTaskId}`);
      assert.deepEqual(message.delegatedCompletion?.taskIds, [firstTaskId, secondTaskId]);
      assert.equal(
        projection.subagents.find((candidate) => candidate.id === deferredTaskId)?.result,
        testCase.inlineFirst ? testCase.second : testCase.first,
      );
    }),
  );

  it.effect.each([
    { name: "no result is waiting", delivery: "none", compacts: true },
    { name: "a result is waiting to be sent", delivery: "pending", compacts: false },
    { name: "a result was just sent", delivery: "sent", compacts: false },
  ] as const)("compacts before the cache expires only when $name", ({ delivery, compacts }) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make(`thread:idle-compaction-delivery-${delivery}`);
      const runId = RunId.make(`run:idle-compaction-delivery-${delivery}`);
      const taskId = NodeId.make(`node:idle-compaction-delivery-${delivery}-task`);

      yield* seedParentWithTerminalTask({
        threadId,
        projectId: ProjectId.make(`project:idle-compaction-delivery-${delivery}`),
        runId,
        rootNodeId: NodeId.make(`node:idle-compaction-delivery-${delivery}-root`),
        taskId,
        deliveryState: delivery === "none" ? "delivered" : "claimed",
        completionWake: "always",
        parentRunStatus: "completed",
        ...(delivery === "none" ? {} : { deliveryTaskIds: [taskId] }),
        now,
      });
      if (delivery === "sent") {
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`command:idle-compaction-delivery-${delivery}`),
          threadId,
          messageId: MessageId.make(`message:delegated-delivery:${threadId}`),
          text: `Delegated task ${taskId} reached a terminal state.`,
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
          delegatedCompletion: { parentRunId: runId, generation: 1, taskIds: [taskId] },
        });
      }

      const sink = yield* EventSink.EventSinkV2;
      const beforeCompaction = yield* orchestrator.getThreadProjection(threadId);
      const providerThreadId = beforeCompaction.thread.activeProviderThreadId!;
      yield* sink.write({
        events: [
          {
            id: EventId.make(`event:cache-usage:${threadId}`),
            type: "provider-turn.updated",
            threadId,
            occurredAt: now,
            payload: {
              id: ProviderTurnId.make(`provider-turn:cache-usage:${threadId}`),
              providerThreadId,
              nodeId: beforeCompaction.runs[0]!.rootNodeId!,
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
        ],
      });
      const compactionId = MessageId.make(`idle-compact:${threadId}:${runId}`);
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`server:idle-compact:${threadId}:${runId}`),
        threadId,
        messageId: compactionId,
        text: "/compact",
        attachments: [],
        createdBy: "agent",
        creationSource: "server",
        idleCompaction: "beforeCacheExpires",
        dispatchMode: { type: "start_immediately" },
      });

      const projection = yield* orchestrator.getThreadProjection(threadId);
      assert.equal(
        projection.messages.some((message) => message.id === compactionId),
        compacts,
      );
    }),
  );
});

it.layer(Layer.merge(layerTest, ProviderContinuationRequests.layer))(
  "subagent follow-ups",
  (it) => {
    const outcomes = [
      "completed",
      "failed",
      "sibling-failed",
      "interrupted",
      "restarted",
      "stopped",
      "overlapping",
      "after-cancel",
      "cancelled",
    ] as const;
    it.effect.each(outcomes)(
      "delivers a %s follow-up independently of the original task",
      (scenario) =>
        Effect.gen(function* () {
          const siblingSend = scenario === "sibling-failed";
          const outcome = siblingSend ? "failed" : scenario;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
          const now = yield* DateTime.now;
          const parentThreadId = ThreadId.make(`thread:followup-${scenario}`);
          const projectId = ProjectId.make(`project:followup-${scenario}`);
          const parentRunId = RunId.make(`run:followup-${scenario}`);
          const rootNodeId = NodeId.make(`node:followup-${scenario}`);
          yield* seedParentWithTerminalTask({
            threadId: parentThreadId,
            projectId,
            runId: parentRunId,
            rootNodeId,
            taskId: NodeId.make(`node:seed-${scenario}`),
            deliveryState: "acknowledged",
            now,
          });
          const child = yield* seedRestartCancelledChild({
            parentThreadId,
            projectId,
            parentRunId,
            rootNodeId,
            name: `followup-child-${scenario}`,
            completionWake: "always",
            continuationPending: false,
            runStatus: "completed",
            now,
          });
          yield* orchestrator.recoverDelegatedTasks;
          let firstWake = yield* takeWake(requests);
          while (firstWake.threadId !== parentThreadId) firstWake = yield* takeWake(requests);
          assert.equal(firstWake.delegatedCompletion?.parentRunId, parentRunId);
          yield* orchestrator.dispatch({
            type: "delegated_task.completion-delivery.acknowledge",
            commandId: CommandId.make(`command:followup-ack-${scenario}`),
            parentThreadId,
            taskId: child.taskId,
            observedByRunId: parentRunId,
          });
          if (outcome === "after-cancel") {
            // A follow-up is its own task, even after task_cancel reached the original.
            const settled = (yield* orchestrator.getThreadProjection(
              parentThreadId,
            )).subagents.find((task) => task.id === child.taskId)!;
            // The follow-up starts in the same millisecond the cancel was recorded.
            yield* eventSink.write({
              commandId: reconcileCommandId("followup-original-cancelled"),
              events: [
                {
                  id: EventId.make("event:followup-original-cancelled"),
                  type: "subagent.updated",
                  threadId: parentThreadId,
                  nodeId: settled.id,
                  occurredAt: now,
                  payload: { ...settled, cancelledRunId: child.childRunId },
                },
              ],
            });
          }
          const original = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
            (task) => task.id === child.taskId,
          )!;
          const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs.find(
            (run) => run.id === parentRunId,
          )!;
          yield* eventSink.write({
            commandId: reconcileCommandId(`followup-parent-finished-${scenario}`),
            events: [
              {
                id: EventId.make(`event:followup-parent-finished-${scenario}`),
                type: "run.updated",
                threadId: parentThreadId,
                runId: parentRunId,
                occurredAt: now,
                payload: { ...parentRun, status: "completed", completedAt: now },
              },
            ],
          });
          const siblingThreadId = ThreadId.make(`thread:followup-${scenario}:sender`);
          if (siblingSend) {
            const target = (yield* orchestrator.getThreadProjection(child.childThreadId)).thread;
            yield* eventSink.write({
              events: [
                {
                  id: EventId.make(`event:followup-${scenario}:sender-created`),
                  type: "thread.created",
                  threadId: siblingThreadId,
                  occurredAt: now,
                  payload: { ...target, id: siblingThreadId, activeProviderThreadId: null },
                },
              ],
            });
          }
          const messageId = MessageId.make(`message:followup-${scenario}`);
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            createdBy: scenario === "failed" ? "user" : "agent",
            creationSource: scenario === "failed" ? "web" : "mcp",
            commandId: CommandId.make(`command:followup-send-${scenario}`),
            threadId: child.childThreadId,
            // `t3 thread send` and unscoped MCP sessions carry no sender thread.
            ...(outcome === "completed"
              ? {}
              : { senderThreadId: siblingSend ? siblingThreadId : parentThreadId }),
            messageId,
            text: "Check the same work again.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
          });
          const childProjection = yield* orchestrator.getThreadProjection(child.childThreadId);
          let run = childProjection.runs.find((row) => row.userMessageId === messageId)!;
          assert.isDefined(run.delegatedTaskId);
          const workingParent = yield* orchestrator.getShellSnapshot();
          const backgroundTask = workingParent.threads
            .find((thread) => thread.id === parentThreadId)
            ?.pendingBackgroundTasks?.find((task) => task.kind === "subagent");
          assert.equal(backgroundTask?.childThreadId, child.childThreadId);
          if (outcome === "overlapping") {
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "agent",
              creationSource: "mcp",
              commandId: CommandId.make("command:overlapping-followup"),
              threadId: child.childThreadId,
              senderThreadId: parentThreadId,
              messageId: MessageId.make("message:overlapping-followup"),
              text: "Keep working on another follow-up.",
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
            });
          }
          if (outcome === "restarted") {
            const cut = { ...run, status: "cancelled" as const, startedAt: now, completedAt: now };
            yield* eventSink.writeWithEffects({
              commandId: reconcileCommandId("followup-restart-cut"),
              events: [
                {
                  id: EventId.make("event:followup-restart-cut"),
                  type: "run.updated",
                  threadId: child.childThreadId,
                  runId: run.id,
                  occurredAt: now,
                  payload: cut,
                },
              ],
              effects: [
                {
                  id: `effect:restart-continuation:${run.id}`,
                  commandId: reconcileCommandId("followup-restart-cut"),
                  threadId: child.childThreadId,
                  request: { type: "provider-runtime.continue", sourceRunId: run.id },
                },
              ],
            });
            yield* orchestrator.recoverDelegatedTasks;
            assert.isNull(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === run.delegatedTaskId,
              )!.result,
            );
            const continuationMessageId = MessageId.make("message:followup-restart-continuation");
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "agent",
              creationSource: "server",
              commandId: CommandId.make("command:followup-restart-continuation"),
              threadId: child.childThreadId,
              restartContinuationOfRunId: run.id,
              messageId: continuationMessageId,
              text: "Continue where you left off.",
              attachments: [],
              dispatchMode: { type: "start_immediately" },
            });
            const continuation = (yield* orchestrator.getThreadProjection(
              child.childThreadId,
            )).runs.find((row) => row.userMessageId === continuationMessageId)!;
            assert.equal(continuation.delegatedTaskId, run.delegatedTaskId);
            run = continuation;
          }
          if (outcome === "stopped") {
            yield* orchestrator.dispatch({
              type: "thread.stop",
              threadId: parentThreadId,
              commandId: CommandId.make(`command:followup-stop-${scenario}`),
            });
          }
          if (outcome === "cancelled") {
            // task_cancel reaches the follow-up after its turn ended, while background work runs.
            yield* eventSink.write({
              commandId: reconcileCommandId("followup-waiting"),
              events: [
                {
                  id: EventId.make("event:followup-waiting"),
                  type: "run.updated",
                  threadId: child.childThreadId,
                  runId: run.id,
                  occurredAt: now,
                  payload: { ...run, status: "waiting", startedAt: now },
                },
              ],
            });
            yield* orchestrator.cancelDelegatedTask({
              parentThreadId,
              taskId: run.delegatedTaskId!,
              command: {
                type: "thread.stop",
                commandId: CommandId.make(`cancel-followup-${scenario}`),
                threadId: child.childThreadId,
                stopDelegatedTasks: false,
              },
              stopDescendants: () => Effect.void,
            });
          }
          yield* eventSink.write({
            commandId: reconcileCommandId(`followup-finish-${scenario}`),
            events: [
              {
                id: EventId.make(`event:followup-question-${scenario}`),
                type: "runtime-request.updated",
                threadId: child.childThreadId,
                runId: run.id,
                occurredAt: now,
                payload: {
                  id: RuntimeRequestId.make(`request:followup-${scenario}`),
                  nodeId: run.rootNodeId!,
                  providerTurnId: null,
                  nativeRequestRef: null,
                  kind: "user_input",
                  status: "pending",
                  responseCapability: { type: "message" },
                  createdAt: now,
                  resolvedAt: null,
                },
              },
              {
                id: EventId.make(`event:followup-finish-${scenario}`),
                type: "run.updated",
                threadId: child.childThreadId,
                runId: run.id,
                occurredAt: now,
                payload: {
                  ...run,
                  status:
                    outcome === "stopped"
                      ? "interrupted"
                      : outcome === "restarted" ||
                          outcome === "overlapping" ||
                          outcome === "after-cancel" ||
                          outcome === "cancelled"
                        ? "completed"
                        : outcome,
                  startedAt: now,
                  completedAt: now,
                },
              },
            ],
          });
          yield* orchestrator.recoverDelegatedTasks;
          // Only an interrupted or cancelled follow-up ends its question, even after the original
          // was cancelled.
          const ended =
            outcome === "stopped" || outcome === "interrupted" || outcome === "cancelled";
          const { runtimeRequests } = yield* orchestrator.getThreadProjection(child.childThreadId);
          assert.equal(runtimeRequests[0]?.status, ended ? "resolved" : "pending");
          const finished = yield* orchestrator.getThreadProjection(parentThreadId);
          assert.deepEqual(
            finished.subagents.find((task) => task.id === child.taskId),
            original,
          );
          const followup = finished.subagents.find((task) => task.id === run.delegatedTaskId)!;
          if (outcome === "overlapping") {
            const later = finished.subagents.find(
              (task) =>
                task.childThreadId === child.childThreadId &&
                task.id !== child.taskId &&
                task.id !== followup.id,
            )!;
            assert.equal(later.status, "pending");
            assert.isNull(later.result);
          }
          assert.equal(
            followup.status,
            outcome === "stopped" || outcome === "cancelled"
              ? "interrupted"
              : outcome === "restarted" || outcome === "overlapping" || outcome === "after-cancel"
                ? "completed"
                : outcome,
          );
          assert.equal(
            followup.completionDelivery?.state,
            outcome === "stopped" || outcome === "cancelled" ? "disposed" : "claimed",
          );
          assert.equal(followup.cancelledRunId, outcome === "cancelled" ? run.id : undefined);
          if (outcome !== "stopped" && outcome !== "cancelled") {
            let wake = yield* takeWake(requests);
            while (
              wake.threadId !== parentThreadId ||
              wake.delegatedCompletion?.messageId === firstWake.delegatedCompletion?.messageId
            ) {
              wake = yield* takeWake(requests);
            }
            assert.equal(wake.delegatedCompletion?.parentRunId, parentRunId);
            assert.notEqual(
              wake.delegatedCompletion?.messageId,
              firstWake.delegatedCompletion?.messageId,
            );
          }
          assert.equal(
            finished.contextTransfers.filter(
              (transfer) =>
                transfer.type === "subagent_result" &&
                transfer.sourceThreadId === child.childThreadId,
            ).length,
            2,
          );
          yield* orchestrator.recoverDelegatedTasks;
          const recovered = yield* orchestrator.getThreadProjection(parentThreadId);
          assert.equal(recovered.contextTransfers.length, finished.contextTransfers.length);
          if (outcome === "completed") {
            const automaticMessageId = MessageId.make("message:followup-automatic-wake");
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "agent",
              creationSource: "server",
              commandId: CommandId.make("command:followup-automatic-wake"),
              threadId: child.childThreadId,
              messageId: automaticMessageId,
              text: "A monitor reported new output.",
              attachments: [],
              notification: {
                source: { kind: "monitor" },
                outcome: "updated",
                summary: "Monitor updated",
              },
              dispatchMode: { type: "queue_after_active" },
            });
            const automatic = (yield* orchestrator.getThreadProjection(
              child.childThreadId,
            )).runs.find((run) => run.userMessageId === automaticMessageId)!;
            assert.isUndefined(automatic.delegatedTaskId);
            yield* eventSink.write({
              commandId: reconcileCommandId("followup-automatic-finished"),
              events: [
                {
                  id: EventId.make("event:followup-automatic-finished"),
                  type: "run.updated",
                  threadId: child.childThreadId,
                  runId: automatic.id,
                  occurredAt: now,
                  payload: { ...automatic, status: "completed", startedAt: now, completedAt: now },
                },
              ],
            });
            yield* orchestrator.recoverDelegatedTasks;
            const afterAutomatic = yield* orchestrator.getThreadProjection(parentThreadId);
            assert.deepEqual(afterAutomatic.subagents, recovered.subagents);
            assert.equal(afterAutomatic.contextTransfers.length, recovered.contextTransfers.length);
            const control = yield* seedRestartCancelledChild({
              parentThreadId,
              projectId,
              parentRunId,
              rootNodeId,
              name: "followup-control-child",
              completionWake: "always",
              continuationPending: false,
              runStatus: "completed",
              now,
            });
            yield* orchestrator.recoverDelegatedTasks;
            const afterControl = yield* orchestrator.getThreadProjection(parentThreadId);
            assert.equal(
              afterControl.subagents.find((task) => task.id === control.taskId)?.completionDelivery
                ?.state,
              "claimed",
            );
            assert.equal(
              afterControl.contextTransfers.filter(
                (transfer) =>
                  transfer.type === "subagent_result" &&
                  transfer.sourceThreadId === control.childThreadId,
              ).length,
              1,
            );
          }
        }),
    );

    it.effect.each(["live", "checkpoint-retry", "checkpoint-offer-retry"] as const)(
      "delivers the run a background command's wake starts after the original result (%s)",
      (delivery) =>
        Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
          const now = yield* DateTime.now;
          const parentThreadId = ThreadId.make(`thread:background-wake-parent-${delivery}`);
          const projectId = ProjectId.make(`project:background-wake-${delivery}`);
          const parentRunId = RunId.make(`run:background-wake-parent-${delivery}`);
          const rootNodeId = NodeId.make(`node:background-wake-parent-${delivery}`);
          yield* seedParentWithTerminalTask({
            threadId: parentThreadId,
            projectId,
            runId: parentRunId,
            rootNodeId,
            taskId: NodeId.make(`node:background-wake-seed-${delivery}`),
            deliveryState: "acknowledged",
            now,
          });
          const child = yield* seedRestartCancelledChild({
            parentThreadId,
            projectId,
            parentRunId,
            rootNodeId,
            name: `background-wake-child-${delivery}`,
            completionWake: "always",
            continuationPending: false,
            runStatus: "completed",
            now,
          });
          yield* orchestrator.recoverDelegatedTasks;
          let firstWake = yield* takeWake(requests);
          while (firstWake.threadId !== parentThreadId) firstWake = yield* takeWake(requests);
          yield* orchestrator.dispatch({
            type: "delegated_task.completion-delivery.acknowledge",
            commandId: CommandId.make(`command:background-wake-ack-${delivery}`),
            parentThreadId,
            taskId: child.taskId,
            observedByRunId: parentRunId,
          });
          const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs.find(
            (run) => run.id === parentRunId,
          )!;
          yield* eventSink.write({
            commandId: reconcileCommandId(`background-wake-parent-finished-${delivery}`),
            events: [
              {
                id: EventId.make(`event:background-wake-parent-finished-${delivery}`),
                type: "run.updated",
                threadId: parentThreadId,
                runId: parentRunId,
                occurredAt: now,
                payload: { ...parentRun, status: "completed", completedAt: now },
              },
            ],
          });

          // The shape ProviderContinuationService dispatches when the provider
          // reports a background command (wire kind `background_command`) ended.
          const wakeMessageId = MessageId.make(`message:background-wake-${delivery}`);
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            createdBy: "agent",
            creationSource: "provider",
            commandId:
              delivery === "live"
                ? CommandId.make(`command:background-wake-${delivery}`)
                : reconcileCommandId(`background-wake-${delivery}`),
            threadId: child.childThreadId,
            messageId: wakeMessageId,
            text: "Background activity updated",
            // A monitor that ends is finished work too; only its per-line updates are progress.
            notification:
              delivery === "live"
                ? {
                    source: { kind: "monitor" },
                    outcome: "completed",
                    summary: 'Monitor "sleep 60" finished',
                  }
                : {
                    source: { kind: "command" },
                    outcome: "completed",
                    summary: 'Command "sleep 60" finished',
                  },
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
          });
          const childProjection = yield* orchestrator.getThreadProjection(child.childThreadId);
          const run = childProjection.runs.find((row) => row.userMessageId === wakeMessageId)!;
          const scopeId = childProjection.nodes.find(
            (node) => node.id === run.rootNodeId,
          )!.checkpointScopeId!;
          const commandId =
            delivery === "live"
              ? CommandId.make(`command:background-wake-finished-${delivery}`)
              : reconcileCommandId(`background-wake-finished-${delivery}`);
          if (delivery !== "live") {
            const outbox = yield* EffectOutbox.EffectOutboxV2;
            yield* outbox.cancelUnsettled({
              threadId: child.childThreadId,
              effectTypes: ["provider-turn.start"],
              reason: "The turn already finished before its checkpoint retry.",
            });
          }
          const afterSequence = yield* eventSink.latestSequence();
          assert.isDefined(run.delegatedTaskId);
          yield* eventSink.writeWithEffects({
            commandId,
            effects:
              delivery === "live"
                ? []
                : [
                    {
                      id: `effect:background-wake-checkpoint-retry-${delivery}`,
                      commandId,
                      threadId: child.childThreadId,
                      request: { type: "checkpoint.capture", runId: run.id, scopeId },
                    },
                  ],
            events: [
              {
                id: EventId.make(`event:background-wake-result-${delivery}`),
                type: "message.updated",
                threadId: child.childThreadId,
                runId: run.id,
                occurredAt: now,
                payload: {
                  id: MessageId.make(`message:background-wake-result-${delivery}`),
                  threadId: child.childThreadId,
                  runId: run.id,
                  nodeId: null,
                  role: "assistant",
                  text: "The background command finished cleanly.",
                  attachments: [],
                  streaming: false,
                  createdBy: "agent",
                  creationSource: "server",
                  createdAt: now,
                  updatedAt: now,
                },
              },
              {
                id: EventId.make(`event:background-wake-finished-${delivery}`),
                type: "run.updated",
                threadId: child.childThreadId,
                runId: run.id,
                occurredAt: now,
                payload: {
                  ...run,
                  status: "completed",
                  startedAt: now,
                  completedAt: now,
                  checkpointId:
                    delivery === "live"
                      ? null
                      : CheckpointId.make(`checkpoint:background-wake-${delivery}`),
                },
              },
            ],
          });
          if (delivery !== "live") {
            const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
            if (delivery === "checkpoint-offer-retry") {
              const offer = requests.offer;
              let parentOffers = 0;
              using _offer = duringRace(requests, "offer", (request) => {
                if (request.threadId === parentThreadId && ++parentOffers === 1)
                  return Effect.die("wake offer failed");
                return offer(request);
              });
              const first = yield* Effect.exit(
                orchestrator.recoverDelegatedTask(child.childThreadId),
              );
              assert.isTrue(Exit.isFailure(first));
              const committed = (yield* orchestrator.getThreadProjection(
                parentThreadId,
              )).subagents.find((task) => task.id === run.delegatedTaskId)!;
              assert.equal(committed.result, "The background command finished cleanly.");
              yield* worker.drain();
              assert.equal(parentOffers, 2);
            } else {
              yield* worker.drain();
            }
          } else {
            yield* eventSink.stream({ afterSequence, eventType: "subagent.updated" }).pipe(
              Stream.filter(
                (stored) =>
                  stored.event.type === "subagent.updated" &&
                  stored.event.payload.id === run.delegatedTaskId &&
                  stored.event.payload.status === "completed",
              ),
              Stream.take(1),
              Stream.runDrain,
            );
          }
          const completed = yield* orchestrator.getThreadProjection(parentThreadId);
          const followup = completed.subagents.find((task) => task.id === run.delegatedTaskId)!;
          assert.lengthOf(
            completed.contextTransfers.filter(
              (transfer) =>
                transfer.type === "subagent_result" &&
                transfer.sourceThreadId === child.childThreadId,
            ),
            2,
          );
          assert.equal(followup.status, "completed");
          assert.equal(followup.result, "The background command finished cleanly.");
          assert.equal(followup.completionDelivery?.state, "claimed");
          let wake = yield* takeWake(requests);
          while (
            wake.threadId !== parentThreadId ||
            wake.delegatedCompletion?.messageId === firstWake.delegatedCompletion?.messageId
          ) {
            wake = yield* takeWake(requests);
          }
          assert.equal(wake.delegatedCompletion?.parentRunId, parentRunId);
        }),
    );

    it.effect.each([false, true])(
      "recovers a reserved delivery without loading conversation history (missing parent binding: %s)",
      (missingBinding) =>
        Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const sink = yield* EventSink.EventSinkV2;
          const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
          const now = yield* DateTime.now;
          const suffix = missingBinding ? "missing-provider-thread" : "bound-provider-thread";
          const threadId = ThreadId.make(`thread:bounded-delivery-recovery:${suffix}`);
          const runId = RunId.make(`run:bounded-delivery-recovery:${suffix}`);
          const taskId = NodeId.make(`task:bounded-delivery-recovery:${suffix}`);
          yield* seedParentWithTerminalTask({
            threadId,
            runId,
            taskId,
            projectId: ProjectId.make(`project:bounded-delivery-recovery:${suffix}`),
            rootNodeId: NodeId.make(`node:bounded-delivery-recovery:${suffix}`),
            deliveryState: "claimed",
            deliveryTaskIds: [taskId],
            completionWake: "always",
            now,
          });
          if (missingBinding) {
            const { thread, runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
            const parent = runs.find((run) => run.id === runId)!;
            yield* sink.write({
              events: [
                {
                  id: EventId.make("event:missing-wake-provider-thread"),
                  type: "run.updated",
                  threadId,
                  runId,
                  occurredAt: now,
                  payload: {
                    ...parent,
                    providerThreadId: ProviderThreadId.make("thread:missing-parent-provider"),
                  },
                },
                {
                  id: EventId.make("event:missing-wake-active-pointer"),
                  type: "thread.metadata-updated",
                  threadId,
                  occurredAt: now,
                  payload: { ...thread, activeProviderThreadId: parent.providerThreadId },
                },
              ],
            });
          }
          for (const message of ["first", "second"]) {
            yield* sink.write({
              events: [
                {
                  id: EventId.make(`event:bounded-delivery-history:${suffix}:${message}`),
                  type: "message.updated",
                  threadId,
                  occurredAt: now,
                  payload: {
                    id: MessageId.make(`message:bounded-delivery-history:${suffix}:${message}`),
                    threadId,
                    runId: null,
                    nodeId: null,
                    createdBy: "user",
                    creationSource: "web",
                    role: "user",
                    text: "Unrelated historical input",
                    attachments: [],
                    streaming: false,
                    createdAt: now,
                    updatedAt: now,
                  },
                },
              ],
            });
          }
          const statements: string[] = [];
          const tracer = Tracer.make({
            span(options) {
              const span = new Tracer.NativeSpan(options);
              const end = span.end.bind(span);
              span.end = (time, exit) => {
                end(time, exit);
                const query = span.attributes.get("db.query.text");
                if (typeof query === "string") statements.push(query);
              };
              return span;
            },
          });
          yield* orchestrator.recoverDelegatedTasks.pipe(Effect.withTracer(tracer));
          assert.isFalse(statements.some((query) => query.includes("MIN(ordinal)")));
          const messageReads = statements.filter((query) =>
            query.includes("FROM orchestration_v2_projection_messages"),
          );
          assert.isNotEmpty(messageReads);
          assert.isTrue(messageReads.every((query) => query.includes("message_id IN")));
          if (missingBinding) {
            const { turnItems } = yield* orchestrator.getThreadRecords(threadId, ["turnItems"]);
            assert.isTrue(turnItems.some((item) => item.title === "Delegated completion held"));
          } else {
            let wake = yield* takeWake(requests);
            while (wake.threadId !== threadId) wake = yield* takeWake(requests);
            assert.equal(wake.delegatedCompletion?.parentRunId, runId);
          }
          yield* orchestrator.dispatch({
            type: "delegated_task.completion-delivery.acknowledge",
            commandId: CommandId.make(`command:ack-bounded-delivery:${suffix}`),
            parentThreadId: threadId,
            taskId,
            observedByRunId: runId,
          });
        }),
    );
    it.effect.each([
      "holds a delegated completion with no authorized conversation",
      "holds a delegated completion with only an unrelated scheduled conversation",
      "holds a delegated completion with an unrelated active conversation",
      "notifies the reportTo owner of a hold with ordinary reporting disabled",
      "notifies the nearest addressable ancestor when the parent is a subagent",
      "delivers a delegated completion to its exact scheduled conversation",
    ])("%s", (variant) =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const now = yield* DateTime.now;
        const exactScheduled = variant.startsWith("delivers");
        const reportingDisabled = variant.includes("reporting disabled");
        const nested = variant.includes("nearest addressable ancestor");
        const scheduled = variant.includes("scheduled");
        const sideActive = scheduled || variant.includes("unrelated active");
        const suffix = variant.replaceAll(" ", "-");
        const threadId = ThreadId.make(`thread:bounded-delivery-recovery:${suffix}`);
        const runId = RunId.make(`run:bounded-delivery-recovery:${suffix}`);
        const taskId = NodeId.make(`task:bounded-delivery-recovery:${suffix}`);
        yield* seedParentWithTerminalTask({
          threadId,
          runId,
          taskId,
          projectId: ProjectId.make(`project:bounded-delivery-recovery:${suffix}`),
          rootNodeId: NodeId.make(`node:bounded-delivery-recovery:${suffix}`),
          deliveryState: "claimed",
          deliveryTaskIds: [taskId],
          completionWake: "always",
          parentRunStatus: "completed",
          now,
        });
        const ownerId = ThreadId.make(`thread:held-completion-owner:${suffix}`);
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make(`command:create-held-completion-owner:${suffix}`),
          threadId: ownerId,
          projectId: ProjectId.make(`project:bounded-delivery-recovery:${suffix}`),
          title: "Wake owner",
          createdBy: "user",
          creationSource: "web",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
        });
        const lineageParentId = nested
          ? ThreadId.make(`thread:hold-subagent-parent:${suffix}`)
          : ownerId;
        if (nested) {
          const { thread: owner } = yield* orchestrator.getThreadRecords(ownerId, ["runs"]);
          yield* sink.write({
            events: [
              {
                id: EventId.make(`event:hold-subagent-parent:${suffix}`),
                type: "thread.created",
                threadId: lineageParentId,
                occurredAt: now,
                payload: {
                  ...owner,
                  id: lineageParentId,
                  lineage: {
                    parentThreadId: ownerId,
                    relationshipToParent: "subagent",
                    rootThreadId: ownerId,
                  },
                },
              },
            ],
          });
        }
        const side = ProviderThreadId.make("native:unrelated-side");
        {
          const { thread, runs, providerThreads } = yield* orchestrator.getThreadRecords(threadId, [
            "runs",
            "providerThreads",
          ]);
          const parent = runs.find((run) => run.id === runId)!;
          const sourceNative = providerThreads.find((row) => row.id === parent.providerThreadId)!;
          const sideRun = RunId.make(`run:unrelated-side:${suffix}`);
          const sideMessage = MessageId.make(`message:unrelated-scheduled-side:${suffix}`);
          if (sideActive) {
            yield* sink.write({
              commandId: CommandId.make(`command:part-a-side-events:${suffix}`),
              events: [
                {
                  id: EventId.make(`event:part-a-probe-unrelated-side-provider:${suffix}`),
                  type: "provider-thread.updated",
                  threadId,
                  occurredAt: now,
                  payload: {
                    ...sourceNative,
                    id: side,
                    ownerNodeId: null,
                    firstRunOrdinal: 2,
                    lastRunOrdinal: 2,
                    nativeThreadRef: {
                      driver,
                      nativeId: "native:unrelated-side",
                      strength: "strong",
                    },
                  },
                },
                {
                  id: EventId.make(`event:part-a-probe-unrelated-side-run:${suffix}`),
                  type: "run.updated",
                  threadId,
                  runId: sideRun,
                  occurredAt: now,
                  payload: {
                    ...parent,
                    id: sideRun,
                    rootNodeId: null,
                    providerThreadId: side,
                    ordinal: 2,
                    freshContext: scheduled,
                    delegatedCompletion: undefined,
                    userMessageId: sideMessage,
                  },
                },
                {
                  id: EventId.make(`event:part-a-probe-unrelated-side-prompt:${suffix}`),
                  type: "turn-item.updated",
                  threadId,
                  runId: sideRun,
                  occurredAt: now,
                  payload: {
                    id: TurnItemId.make(`item:unrelated-side-prompt:${suffix}`),
                    type: "user_message",
                    threadId,
                    runId: sideRun,
                    providerThreadId: side,
                    providerTurnId: null,
                    nodeId: null,
                    nativeItemRef: null,
                    parentItemId: null,
                    ordinal: 2,
                    status: "completed",
                    title: null,
                    text: "Scheduled work",
                    messageId: sideMessage,
                    inputIntent: "turn_start",
                    attachments: [],
                    createdBy: "agent",
                    creationSource: "server",
                    ...(scheduled
                      ? { scheduledTaskId: ScheduledTaskId.make("schedule:side") }
                      : {}),
                    startedAt: now,
                    completedAt: now,
                    updatedAt: now,
                  },
                },
              ],
            });
          }
          yield* sink.write({
            events: [
              {
                id: EventId.make(`event:missing-wake-provider-thread:${suffix}`),
                type: "run.updated",
                threadId,
                runId,
                occurredAt: now,
                payload: {
                  ...parent,
                  providerThreadId: exactScheduled
                    ? side
                    : ProviderThreadId.make("thread:missing-parent-provider"),
                },
              },
              {
                id: EventId.make(`event:missing-wake-active-pointer:${suffix}`),
                type: "thread.metadata-updated",
                threadId,
                occurredAt: now,
                payload: {
                  ...thread,
                  activeProviderThreadId: sideActive ? side : null,
                  ...(reportingDisabled
                    ? { reportTo: { threadId: ownerId, on: "never" as const } }
                    : sideActive
                      ? { reportTo: { threadId: ownerId } }
                      : { lineage: { ...thread.lineage, parentThreadId: lineageParentId } }),
                },
              },
            ],
          });
        }
        const beforeRecovery = yield* sink.latestSequence();
        yield* orchestrator.recoverDelegatedTasks;
        if (exactScheduled) {
          const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
          let wake = yield* takeWake(requests);
          while (wake.threadId !== threadId) wake = yield* takeWake(requests);
          assert.equal(wake.providerThreadId, side);
        }
        const delivery = {
          parentRunId: runId,
          generation: 1,
          messageId: MessageId.make(`message:delegated-delivery:${threadId}`),
        };
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`command:attempt-held-wake:${suffix}`),
          threadId,
          messageId: delivery.messageId,
          text: "Delegated result ready",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
          delegatedCompletion: {
            parentRunId: delivery.parentRunId,
            generation: delivery.generation,
            taskIds: [taskId],
          },
        });
        const delivered = yield* orchestrator.getThreadRecords(threadId, [
          "messages",
          "runs",
          "providerThreads",
        ]);
        const started = delivered.runs.find((run) => run.userMessageId === delivery.messageId);
        if (exactScheduled) {
          assert.equal(started?.providerThreadId, side);
          return;
        }
        assert.isUndefined(started);
        const parent = delivered.runs.find((run) => run.id === runId);
        assert.equal(parent?.delegatedCompletion?.delivery?.messageId, delivery.messageId);
        const holdEvents = yield* sink
          .stream({
            afterSequence: beforeRecovery,
            eventType: "turn-item.updated",
          })
          .pipe(
            Stream.filter(
              ({ event }) =>
                event.type === "turn-item.updated" &&
                event.threadId === threadId &&
                event.payload.type === "error" &&
                event.payload.title === "Delegated completion held",
            ),
            Stream.take(1),
            Stream.runCollect,
          );
        assert.lengthOf(holdEvents, 1);
        const notices = yield* buildNotices;
        yield* notices.handle(holdEvents[0]!.event);
        yield* notices.handle(holdEvents[0]!.event);
        const owner = yield* orchestrator.getThreadRecords(ownerId, ["messages", "runs"]);
        const reports = owner.messages.filter(
          (message) => message.notification?.summary === "Delegated completion held",
        );
        if (nested) {
          const directParent = yield* orchestrator.getThreadRecords(lineageParentId, ["messages"]);
          assert.isEmpty(directParent.messages);
        }
        assert.lengthOf(reports, 1);
        assert.include(reports[0]!.text, threadId);
        assert.isTrue(owner.runs.some((run) => run.userMessageId === reports[0]!.id));
      }),
    );
    const seedFinishedChild = (name: string, { parentBusy }: { readonly parentBusy: boolean }) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const parentThreadId = ThreadId.make(`thread:${name}-parent`);
        const projectId = ProjectId.make(`project:${name}`);
        const parentRunId = RunId.make(`run:${name}-parent`);
        const rootNodeId = NodeId.make(`node:${name}-parent`);
        yield* seedParentWithTerminalTask({
          threadId: parentThreadId,
          projectId,
          runId: parentRunId,
          rootNodeId,
          taskId: NodeId.make(`node:${name}-seed`),
          deliveryState: "acknowledged",
          parentRunStatus: parentBusy ? "running" : "completed",
          now,
        });
        const child = yield* seedRestartCancelledChild({
          parentThreadId,
          projectId,
          parentRunId,
          rootNodeId,
          name: `${name}-child`,
          completionWake: "always",
          continuationPending: false,
          runStatus: "completed",
          now,
        });
        return { parentThreadId, childThreadId: child.childThreadId };
      });
    it.effect("a held follow-up wakes its owner once", () =>
      verifyHeldFollowUpWakesOwner(seedFinishedChild).pipe(Effect.provide(NodeCrypto.layerDigest)),
    );
    it.effect("a held follow-up wakes its owner after Claude parking", () =>
      verifyHeldFollowUpWakesOwner(seedFinishedChild, true).pipe(
        Effect.provide(NodeCrypto.layerDigest),
      ),
    );
    it.effect("a hold made before activation still wakes its owner", () =>
      verifyHoldBeforeActivation(seedFinishedChild).pipe(Effect.provide(NodeCrypto.layerDigest)),
    );
    it.effect("a delegated usage hold wakes its owner once", () =>
      verifyUsageHoldWakesOwner(seedFinishedChild).pipe(Effect.provide(NodeCrypto.layerDigest)),
    );
    it.effect("a delegated Codex admission hold wakes its owner until release", () =>
      verifyCodexHoldWakesOwner(seedFinishedChild).pipe(Effect.provide(NodeCrypto.layerDigest)),
    );
    it.effect("a follow-up settled unread says it never ran", () =>
      verifySettledFollowUpSaysUnread(seedFinishedChild),
    );
    it.effect("a cancel during a delegate's idle compaction keeps its report", () =>
      verifyCancelDuringIdleCompactionKeepsReport((name) =>
        Effect.gen(function* () {
          const now = yield* DateTime.now;
          const parentThreadId = ThreadId.make(`thread:${name}-parent`);
          const projectId = ProjectId.make(`project:${name}`);
          const parentRunId = RunId.make(`run:${name}-parent`);
          const rootNodeId = NodeId.make(`node:${name}-parent`);
          yield* seedParentWithTerminalTask({
            threadId: parentThreadId,
            projectId,
            runId: parentRunId,
            rootNodeId,
            taskId: NodeId.make(`node:${name}-seed`),
            deliveryState: "delivered",
            now,
          });
          const child = yield* seedRestartCancelledChild({
            parentThreadId,
            projectId,
            parentRunId,
            rootNodeId,
            name: `${name}-child`,
            completionWake: "always",
            continuationPending: false,
            runStatus: "running",
            now,
          });
          return { parentThreadId, ...child };
        }),
      ),
    );
    it.effect("a follow-up's idle compaction belongs to the follow-up", () =>
      verifyIdleCompactionJoinsFollowUp(seedFinishedChild),
    );
    it.effect("a follow-up cancelled during its idle compaction keeps its report", () =>
      verifyFollowUpCancelDuringIdleCompaction(seedFinishedChild),
    );
    it.effect("a restart continuation from a follow-up's idle compaction stays its own", () =>
      verifyRestartContinuationFromIdleCompaction(seedFinishedChild),
    );

    it.effect("checkpoint retry releases a pending sibling after its wake offer failed", () =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread:checkpoint-own-delivery");
        const originRunId = RunId.make("run:checkpoint-own-delivery:origin");
        const firstId = NodeId.make("node:checkpoint-own-delivery:first");
        const siblingId = NodeId.make("node:checkpoint-own-delivery:sibling");
        yield* seedParentWithTerminalTask({
          threadId,
          projectId: ProjectId.make("project:checkpoint-own-delivery"),
          runId: originRunId,
          rootNodeId: NodeId.make("node:checkpoint-own-delivery:root"),
          taskId: firstId,
          deliveryState: "claimed",
          deliveryTaskIds: [firstId],
          parentRunStatus: "completed",
          now,
        });
        const original = yield* orchestrator.getThreadProjection(threadId);
        const first = original.subagents.find((task) => task.id === firstId)!;
        const delivery = original.runs.find((run) => run.id === originRunId)!.delegatedCompletion!
          .delivery!;
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "agent",
          creationSource: "server",
          commandId: reconcileCommandId("checkpoint-own-delivery-wake"),
          threadId,
          messageId: delivery.messageId,
          text: "First result",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          delegatedCompletion: {
            parentRunId: originRunId,
            generation: delivery.generation,
            taskIds: delivery.taskIds,
          },
        });
        const started = yield* orchestrator.getThreadProjection(threadId);
        const run = started.runs.find(
          (candidate) => candidate.userMessageId === delivery.messageId,
        )!;
        const scopeId = started.nodes.find(
          (node) => node.id === run.rootNodeId,
        )!.checkpointScopeId!;
        yield* outbox.cancelUnsettled({
          threadId,
          effectTypes: ["provider-turn.start"],
          reason: "The delivery turn already completed.",
        });
        const commandId = reconcileCommandId("checkpoint-own-delivery-finished");
        yield* sink.writeWithEffects({
          commandId,
          events: [
            {
              id: EventId.make("event:checkpoint-own-delivery:sibling"),
              type: "subagent.updated",
              threadId,
              runId: originRunId,
              nodeId: siblingId,
              occurredAt: now,
              payload: {
                ...first,
                id: siblingId,
                completionDelivery: { state: "pending", observedByRunId: null },
              },
            },
            {
              id: EventId.make("event:checkpoint-own-delivery:finished"),
              type: "run.updated",
              threadId,
              runId: run.id,
              occurredAt: now,
              payload: {
                ...run,
                status: "completed",
                startedAt: now,
                completedAt: now,
                checkpointId: CheckpointId.make("checkpoint:own-delivery"),
              },
            },
          ],
          effects: [
            {
              id: "effect:checkpoint-own-delivery",
              commandId,
              threadId,
              request: { type: "checkpoint.capture", runId: run.id, scopeId },
            },
          ],
        });
        const originalOffer = requests.offer;
        let injectedFailure = false;
        const offers: Array<
          ProviderContinuationRequests.ProviderContinuationRequest["delegatedCompletion"]
        > = [];
        using _offer = duringRace(requests, "offer", (request) => {
          if (request.threadId === threadId) offers.push(request.delegatedCompletion);
          if (request.threadId === threadId && !injectedFailure) {
            injectedFailure = true;
            return Effect.die("successor wake offer failed");
          }
          return originalOffer(request);
        });
        const firstAttempt = yield* Effect.exit(
          orchestrator.recoverDelegatedTask(threadId, { completedRunId: run.id }),
        );
        assert.isTrue(Exit.isFailure(firstAttempt));
        const reserved = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (candidate) => candidate.id === originRunId,
        )!.delegatedCompletion!.delivery!;
        assert.deepEqual(reserved.taskIds, [siblingId]);
        yield* worker.drain();
        const expectedWake = {
          parentRunId: originRunId,
          generation: delivery.generation + 1,
          messageId: reserved.messageId,
        };
        assert.deepEqual(offers, [expectedWake, expectedWake]);
        const completed = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(
          completed.subagents.find((task) => task.id === firstId)?.completionDelivery?.state,
          "delivered",
        );
        assert.equal(
          completed.subagents.find((task) => task.id === siblingId)?.completionDelivery?.state,
          "claimed",
        );
        assert.deepEqual(
          completed.runs.find((candidate) => candidate.id === originRunId)?.delegatedCompletion
            ?.delivery?.taskIds,
          [siblingId],
        );
        let wake = yield* takeWake(requests);
        while (wake.threadId !== threadId) wake = yield* takeWake(requests);
        assert.equal(wake.delegatedCompletion?.generation, delivery.generation + 1);
      }),
    );

    it.effect("holds a follow-up open while the child's own subagent still runs", () =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const now = yield* DateTime.now;
        const parentThreadId = ThreadId.make("thread:followup-grandchild-parent");
        const projectId = ProjectId.make("project:followup-grandchild");
        const parentRunId = RunId.make("run:followup-grandchild-parent");
        const rootNodeId = NodeId.make("node:followup-grandchild-parent");
        yield* seedParentWithTerminalTask({
          threadId: parentThreadId,
          projectId,
          runId: parentRunId,
          rootNodeId,
          taskId: NodeId.make("node:followup-grandchild-seed"),
          deliveryState: "acknowledged",
          now,
        });
        const child = yield* seedRestartCancelledChild({
          parentThreadId,
          projectId,
          parentRunId,
          rootNodeId,
          name: "followup-grandchild-child",
          notifyParent: "settled",
          completionWake: "always",
          continuationPending: false,
          runStatus: "completed",
          now,
        });
        yield* orchestrator.recoverDelegatedTasks;
        assert.equal(
          (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
            (task) => task.id === child.taskId,
          )?.status,
          "completed",
        );

        const followupMessageId = MessageId.make("message:followup-grandchild-send");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "agent",
          creationSource: "mcp",
          commandId: CommandId.make("command:followup-grandchild-send"),
          threadId: child.childThreadId,
          senderThreadId: parentThreadId,
          messageId: followupMessageId,
          text: "Now delegate the next step.",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
        });
        const followupRun = (yield* orchestrator.getThreadProjection(
          child.childThreadId,
        )).runs.find((run) => run.userMessageId === followupMessageId)!;
        assert.isDefined(followupRun.delegatedTaskId);
        const followupTaskId = followupRun.delegatedTaskId!;

        const grandchildId = NodeId.make("node:followup-grandchild-grandchild");
        const grandchild = {
          id: grandchildId,
          threadId: child.childThreadId,
          runId: followupRun.id,
          parentNodeId: NodeId.make("node:followup-grandchild-child-root"),
          origin: "app_owned" as const,
          createdBy: "agent" as const,
          driver,
          providerInstanceId: modelSelection.instanceId,
          providerThreadId: null,
          childThreadId: ThreadId.make("thread:followup-grandchild-grandchild"),
          nativeTaskRef: null,
          prompt: "Do the next step.",
          title: null,
          model: null,
          completionWake: "always" as const,
          status: "running" as const,
          result: null,
          startedAt: now,
          completedAt: null,
          updatedAt: now,
        };
        yield* eventSink.write({
          commandId: reconcileCommandId("followup-grandchild-turn-ended"),
          events: [
            {
              id: EventId.make("event:followup-grandchild-started"),
              type: "subagent.updated",
              threadId: child.childThreadId,
              runId: followupRun.id,
              nodeId: grandchildId,
              driver,
              providerInstanceId: modelSelection.instanceId,
              occurredAt: now,
              payload: grandchild,
            },
            {
              id: EventId.make("event:followup-grandchild-run-completed"),
              type: "run.updated",
              threadId: child.childThreadId,
              runId: followupRun.id,
              occurredAt: now,
              payload: { ...followupRun, status: "completed", startedAt: now, completedAt: now },
            },
          ],
        });
        yield* orchestrator.recoverDelegatedTasks;

        const waiting = yield* orchestrator.getThreadProjection(parentThreadId);
        const heldFollowup = waiting.subagents.find((task) => task.id === followupTaskId);
        assert.isNull(
          heldFollowup?.result ?? null,
          "the follow-up closed while the child's own subagent was still running",
        );
        assert.equal(heldFollowup?.status, "running");
        assert.equal(
          waiting.contextTransfers.filter(
            (transfer) =>
              transfer.type === "subagent_result" &&
              transfer.sourceThreadId === child.childThreadId,
          ).length,
          1,
        );

        // Another turn in the child does not release the hold while the grandchild runs.
        for (const status of ["running", "completed"] as const) {
          yield* eventSink.write({
            commandId: reconcileCommandId(`followup-grandchild-user-${status}`),
            events: [
              runEvent({
                threadId: child.childThreadId,
                runId: RunId.make("run:followup-grandchild-user"),
                ordinal: followupRun.ordinal + 1,
                status,
                now,
              }),
            ],
          });
          yield* orchestrator.recoverDelegatedTasks;
          assert.isNull(
            (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
              (task) => task.id === followupTaskId,
            )?.result ?? null,
            `the follow-up closed while another child run was ${status}`,
          );
        }

        // The grandchild's completion wakes the child in a run without a delegatedTaskId.
        const wakeRunId = RunId.make("run:followup-grandchild-wake");
        const wakeRun = (status: "running" | "completed") =>
          runEvent({
            threadId: child.childThreadId,
            runId: wakeRunId,
            ordinal: followupRun.ordinal + 2,
            status,
            now,
          });
        yield* eventSink.write({
          commandId: reconcileCommandId("followup-grandchild-settled"),
          events: [
            {
              id: EventId.make("event:followup-grandchild-completed"),
              type: "subagent.updated",
              threadId: child.childThreadId,
              runId: followupRun.id,
              nodeId: grandchildId,
              driver,
              providerInstanceId: modelSelection.instanceId,
              occurredAt: now,
              payload: {
                ...grandchild,
                status: "completed",
                result: "grandchild finished",
                completionDelivery: { state: "acknowledged", observedByRunId: wakeRunId },
                completedAt: now,
              },
            },
            {
              id: EventId.make("event:followup-grandchild-wake-message"),
              type: "message.updated",
              threadId: child.childThreadId,
              runId: wakeRunId,
              occurredAt: now,
              payload: {
                id: MessageId.make(`message:${wakeRunId}`),
                threadId: child.childThreadId,
                runId: wakeRunId,
                nodeId: null,
                role: "user",
                text: "Delegated task finished.",
                attachments: [],
                streaming: false,
                createdBy: "agent",
                creationSource: "server",
                delegatedCompletion: {
                  parentRunId: followupRun.id,
                  generation: 1,
                  taskIds: [grandchildId],
                },
                createdAt: now,
                updatedAt: now,
              },
            },
            wakeRun("running"),
          ],
        });
        yield* orchestrator.recoverDelegatedTasks;
        const waking = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
          (task) => task.id === followupTaskId,
        );
        assert.isNull(waking?.result ?? null, "the follow-up closed before the child's wake ended");

        yield* eventSink.write({
          commandId: reconcileCommandId("followup-grandchild-wake-finished"),
          events: [
            {
              id: EventId.make("event:followup-grandchild-wake-result"),
              type: "message.updated",
              threadId: child.childThreadId,
              runId: wakeRunId,
              occurredAt: now,
              payload: {
                id: MessageId.make("message:followup-grandchild-wake-result"),
                threadId: child.childThreadId,
                runId: wakeRunId,
                nodeId: null,
                role: "assistant",
                text: "The grandchild finished the next step.",
                attachments: [],
                streaming: false,
                createdBy: "agent",
                creationSource: "server",
                createdAt: now,
                updatedAt: now,
              },
            },
            wakeRun("completed"),
          ],
        });
        yield* orchestrator.recoverDelegatedTasks;
        const settled = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
          (task) => task.id === followupTaskId,
        );
        assert.equal(settled?.status, "completed");
        assert.equal(settled?.result, "The grandchild finished the next step.");
      }),
    );

    it.effect("releases an every_turn wake turn that ends on unmarked background work", () =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const now = yield* DateTime.now;
        const parentThreadId = ThreadId.make("thread:unmarked-wake-parent");
        const projectId = ProjectId.make("project:unmarked-wake");
        const parentRunId = RunId.make("run:unmarked-wake-parent");
        const rootNodeId = NodeId.make("node:unmarked-wake-parent");
        yield* seedParentWithTerminalTask({
          threadId: parentThreadId,
          projectId,
          runId: parentRunId,
          rootNodeId,
          taskId: NodeId.make("node:unmarked-wake-seed"),
          deliveryState: "acknowledged",
          now,
        });
        const child = yield* seedRestartCancelledChild({
          parentThreadId,
          projectId,
          parentRunId,
          rootNodeId,
          name: "unmarked-wake-child",
          completionWake: "always",
          continuationPending: false,
          runStatus: "completed",
          now,
        });
        yield* orchestrator.recoverDelegatedTasks;
        yield* orchestrator.dispatch({
          type: "delegated_task.completion-delivery.acknowledge",
          commandId: CommandId.make("command:unmarked-wake-ack"),
          parentThreadId,
          taskId: child.taskId,
          observedByRunId: parentRunId,
        });
        const providerThread = {
          id: ProviderThreadId.make("provider-thread:unmarked-wake-child"),
          driver,
          providerInstanceId: modelSelection.instanceId,
          providerSessionId: null,
          appThreadId: child.childThreadId,
          ownerNodeId: null,
          nativeThreadRef: null,
          nativeConversationHeadRef: null,
          status: "idle" as const,
          firstRunOrdinal: 1,
          lastRunOrdinal: 1,
          handoffIds: [],
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
        };
        const wake = Effect.fn("wake")(function* (key: string) {
          const messageId = MessageId.make(`message:unmarked-wake-${key}`);
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            createdBy: "agent",
            creationSource: "provider",
            commandId: CommandId.make(`command:unmarked-wake-${key}`),
            threadId: child.childThreadId,
            messageId,
            text: "Background activity updated",
            notification: {
              source: { kind: "command" },
              outcome: "completed",
              summary: `Command "build ${key}" finished`,
            },
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
          });
          return (yield* orchestrator.getThreadProjection(child.childThreadId)).runs.find(
            (row) => row.userMessageId === messageId,
          )!;
        });
        const finish = (
          run: OrchestrationV2Run,
          text: string,
          pendingBackgroundTasks: OrchestrationV2ProviderThread["pendingBackgroundTasks"],
        ) =>
          eventSink.write({
            commandId: reconcileCommandId(`unmarked-wake-finished-${run.id}`),
            events: [
              {
                id: EventId.make(`event:unmarked-wake-roster-${run.id}`),
                type: "provider-thread.updated",
                threadId: child.childThreadId,
                driver,
                providerInstanceId: modelSelection.instanceId,
                occurredAt: now,
                payload: { ...providerThread, pendingBackgroundTasks },
              },
              {
                id: EventId.make(`event:unmarked-wake-result-${run.id}`),
                type: "message.updated",
                threadId: child.childThreadId,
                runId: run.id,
                occurredAt: now,
                payload: {
                  id: MessageId.make(`message:unmarked-wake-result-${run.id}`),
                  threadId: child.childThreadId,
                  runId: run.id,
                  nodeId: null,
                  role: "assistant",
                  text,
                  attachments: [],
                  streaming: false,
                  createdBy: "agent",
                  creationSource: "server",
                  createdAt: now,
                  updatedAt: now,
                },
              },
              {
                id: EventId.make(`event:unmarked-wake-run-${run.id}`),
                type: "run.updated",
                threadId: child.childThreadId,
                runId: run.id,
                occurredAt: now,
                payload: { ...run, status: "completed", startedAt: now, completedAt: now },
              },
            ],
          });
        const followupOf = (run: OrchestrationV2Run) =>
          orchestrator
            .getThreadProjection(parentThreadId)
            .pipe(
              Effect.map((projection) =>
                projection.subagents.find((task) => task.id === run.delegatedTaskId)!,
              ),
            );

        // Background subagents and tasks hold only the first result under every_turn.
        const first = yield* wake("first");
        yield* finish(first, "Started the audit agent.", [
          { taskId: "audit", kind: "subagent" },
          { taskId: "index", kind: "background_task" },
        ]);
        yield* orchestrator.recoverDelegatedTasks;
        const released = yield* followupOf(first);
        assert.equal(released.result, "Started the audit agent.");
      }),
    );

    it.effect("holds a wake turn that ends on awaited work until the next wake finishes it", () =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const now = yield* DateTime.now;
        const parentThreadId = ThreadId.make("thread:awaited-wake-parent");
        const projectId = ProjectId.make("project:awaited-wake");
        const parentRunId = RunId.make("run:awaited-wake-parent");
        const rootNodeId = NodeId.make("node:awaited-wake-parent");
        yield* seedParentWithTerminalTask({
          threadId: parentThreadId,
          projectId,
          runId: parentRunId,
          rootNodeId,
          taskId: NodeId.make("node:awaited-wake-seed"),
          deliveryState: "acknowledged",
          now,
        });
        const child = yield* seedRestartCancelledChild({
          parentThreadId,
          projectId,
          parentRunId,
          rootNodeId,
          name: "awaited-wake-child",
          completionWake: "always",
          continuationPending: false,
          runStatus: "completed",
          now,
        });
        yield* orchestrator.recoverDelegatedTasks;
        yield* orchestrator.dispatch({
          type: "delegated_task.completion-delivery.acknowledge",
          commandId: CommandId.make("command:awaited-wake-ack"),
          parentThreadId,
          taskId: child.taskId,
          observedByRunId: parentRunId,
        });
        const providerThread = {
          id: ProviderThreadId.make("provider-thread:awaited-wake-child"),
          driver,
          providerInstanceId: modelSelection.instanceId,
          providerSessionId: null,
          appThreadId: child.childThreadId,
          ownerNodeId: null,
          nativeThreadRef: null,
          nativeConversationHeadRef: null,
          status: "idle" as const,
          firstRunOrdinal: 1,
          lastRunOrdinal: 1,
          handoffIds: [],
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
        };
        const wake = Effect.fn("wake")(function* (key: string) {
          const messageId = MessageId.make(`message:awaited-wake-${key}`);
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            createdBy: "agent",
            creationSource: "provider",
            commandId: CommandId.make(`command:awaited-wake-${key}`),
            threadId: child.childThreadId,
            messageId,
            text: "Background activity updated",
            notification: {
              source: { kind: "command" },
              outcome: "completed",
              summary: `Command "build ${key}" finished`,
            },
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
          });
          return (yield* orchestrator.getThreadProjection(child.childThreadId)).runs.find(
            (row) => row.userMessageId === messageId,
          )!;
        });
        const finish = (
          run: OrchestrationV2Run,
          text: string,
          pendingBackgroundTasks: OrchestrationV2ProviderThread["pendingBackgroundTasks"],
        ) =>
          eventSink.write({
            commandId: reconcileCommandId(`awaited-wake-finished-${run.id}`),
            events: [
              {
                id: EventId.make(`event:awaited-wake-roster-${run.id}`),
                type: "provider-thread.updated",
                threadId: child.childThreadId,
                runId: run.id,
                driver,
                providerInstanceId: modelSelection.instanceId,
                occurredAt: now,
                payload: { ...providerThread, pendingBackgroundTasks },
              },
              {
                id: EventId.make(`event:awaited-wake-result-${run.id}`),
                type: "message.updated",
                threadId: child.childThreadId,
                runId: run.id,
                occurredAt: now,
                payload: {
                  id: MessageId.make(`message:awaited-wake-result-${run.id}`),
                  threadId: child.childThreadId,
                  runId: run.id,
                  nodeId: null,
                  role: "assistant",
                  text,
                  attachments: [],
                  streaming: false,
                  createdBy: "agent",
                  creationSource: "server",
                  createdAt: now,
                  updatedAt: now,
                },
              },
              {
                id: EventId.make(`event:awaited-wake-run-${run.id}`),
                type: "run.updated",
                threadId: child.childThreadId,
                runId: run.id,
                occurredAt: now,
                payload: { ...run, status: "completed", startedAt: now, completedAt: now },
              },
            ],
          });
        const followupOf = (run: OrchestrationV2Run) =>
          orchestrator
            .getThreadProjection(parentThreadId)
            .pipe(
              Effect.map((projection) =>
                projection.subagents.find((task) => task.id === run.delegatedTaskId)!,
              ),
            );

        // Under every_turn too, a turn that ends waiting on marked work is not an answer.
        const first = yield* wake("first");
        yield* finish(first, "The rebuild is running; I'll continue when it completes.", [
          { taskId: "rebuild", kind: "command", awaited: true },
        ]);
        yield* orchestrator.recoverDelegatedTasks;
        const held = yield* followupOf(first);
        assert.isNull(held.result);
        assert.notEqual(held.completionDelivery?.state, "claimed");

        // The parent asks the child something meanwhile; that follow-up is running.
        const askedMessageId = MessageId.make("message:awaited-wake-asked");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "agent",
          creationSource: "mcp",
          commandId: CommandId.make("command:awaited-wake-asked"),
          threadId: child.childThreadId,
          senderThreadId: parentThreadId,
          messageId: askedMessageId,
          text: "Which tests does the rebuild cover?",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
        });
        const asked = (yield* orchestrator.getThreadProjection(child.childThreadId)).runs.find(
          (row) => row.userMessageId === askedMessageId,
        )!;
        assert.isDefined(asked.delegatedTaskId);
        assert.notEqual(asked.delegatedTaskId, first.delegatedTaskId);

        // The wake the work's end starts continues the follow-up held on that work, not the
        // newest or a running one, instead of opening another.
        const second = yield* wake("second");
        assert.equal(second.delegatedTaskId, first.delegatedTaskId);
        // A wake behind a follow-up whose newest run has not finished never takes its answer.
        const third = yield* wake("third");
        assert.notEqual(third.delegatedTaskId, first.delegatedTaskId);
        assert.notEqual(third.delegatedTaskId, asked.delegatedTaskId);
        // Work it leaves running unmarked does not hold the answer; the notice names it.
        yield* finish(second, "The rebuild passed.", [
          { taskId: "dev", kind: "command", description: "vp run dev" },
        ]);
        yield* orchestrator.recoverDelegatedTasks;
        const released = yield* followupOf(second);
        assert.equal(released.status, "completed");
        assert.equal(released.result, "The rebuild passed.");
        assert.equal(released.completionDelivery?.state, "claimed");
        assert.deepEqual(released.backgroundWork, [{ kind: "command", description: "vp run dev" }]);
        const delivery = (yield* orchestrator.getThreadProjection(parentThreadId)).runs.find(
          (row) => row.id === parentRunId,
        )?.delegatedCompletion?.delivery;
        assert.isDefined(delivery ?? undefined);
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("command:awaited-wake-delivery"),
          threadId: parentThreadId,
          messageId: delivery!.messageId,
          text: "Delegated task reached a terminal state.",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
          delegatedCompletion: {
            parentRunId,
            generation: delivery!.generation,
            taskIds: delivery!.taskIds,
          },
        });
        const notice = (yield* orchestrator.getThreadProjection(parentThreadId)).messages.find(
          (message) => message.id === delivery!.messageId,
        );
        assert.include(
          notice?.text ?? "",
          `[completed; background work still running: \`vp run dev\` (command)] in child thread ${released.childThreadId} (…${released.id.slice(-4)}):\nThe rebuild passed.`,
        );
      }),
    );

    it.effect.each(["completed", "restart-interrupted"] as const)(
      "releases a %s settled follow-up only as its outcome allows",
      (variant) =>
        Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
          const now = yield* DateTime.now;
          const parentThreadId = ThreadId.make(`thread:settled-parent-${variant}`);
          const projectId = ProjectId.make(`project:settled-${variant}`);
          const parentRunId = RunId.make(`run:settled-parent-${variant}`);
          const rootNodeId = NodeId.make(`node:settled-parent-${variant}`);
          yield* seedParentWithTerminalTask({
            threadId: parentThreadId,
            projectId,
            runId: parentRunId,
            rootNodeId,
            taskId: NodeId.make(`node:settled-seed-${variant}`),
            deliveryState: "acknowledged",
            now,
          });
          const child = yield* seedRestartCancelledChild({
            parentThreadId,
            projectId,
            parentRunId,
            rootNodeId,
            name: `settled-child-${variant}`,
            completionWake: "always",
            notifyParent: "settled",
            continuationPending: false,
            runStatus: "completed",
            now,
          });
          yield* orchestrator.recoverDelegatedTasks;
          let firstWake = yield* takeWake(requests);
          while (firstWake.threadId !== parentThreadId) firstWake = yield* takeWake(requests);
          yield* orchestrator.dispatch({
            type: "delegated_task.completion-delivery.acknowledge",
            commandId: CommandId.make(`command:settled-ack-${variant}`),
            parentThreadId,
            taskId: child.taskId,
            observedByRunId: parentRunId,
          });
          const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs.find(
            (run) => run.id === parentRunId,
          )!;
          yield* eventSink.write({
            commandId: reconcileCommandId(`settled-parent-finished-${variant}`),
            events: [
              {
                id: EventId.make(`event:settled-parent-finished-${variant}`),
                type: "run.updated",
                threadId: parentThreadId,
                runId: parentRunId,
                occurredAt: now,
                payload: { ...parentRun, status: "completed", completedAt: now },
              },
            ],
          });

          const wakeMessageId = MessageId.make(`message:settled-wake-${variant}`);
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            createdBy: "user",
            creationSource: "web",
            commandId: CommandId.make(`command:settled-wake-${variant}`),
            threadId: child.childThreadId,
            messageId: wakeMessageId,
            text: "Start the player.",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
          });
          yield* orchestrator.resumeQueuedRuns;
          const run = (yield* orchestrator.getThreadProjection(child.childThreadId)).runs.find(
            (row) => row.userMessageId === wakeMessageId,
          )!;
          // The child's own delegation inherits the policy its parent chose for it.
          yield* orchestrator.dispatch({
            type: "delegated_task.request",
            createdBy: "agent",
            creationSource: "mcp",
            commandId: CommandId.make(`command:settled-grandchild-${variant}`),
            parentThreadId: child.childThreadId,
            parentRunId: run.id,
            parentNodeId: run.rootNodeId!,
            task: "Play the event",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
          });
          const grandchild = (yield* orchestrator.getThreadProjection(child.childThreadId))
            .subagents[0]!;
          assert.equal(grandchild.notifyParent, "settled");

          const started = (yield* orchestrator.getThreadProjection(child.childThreadId)).runs.find(
            (row) => row.id === run.id,
          )!;
          yield* eventSink.write({
            commandId: reconcileCommandId(`settled-turn-finished-${variant}`),
            events: [
              {
                id: EventId.make(`event:settled-turn-result-${variant}`),
                type: "message.updated",
                threadId: child.childThreadId,
                runId: run.id,
                occurredAt: now,
                payload: {
                  id: MessageId.make(`message:settled-turn-result-${variant}`),
                  threadId: child.childThreadId,
                  runId: run.id,
                  nodeId: null,
                  role: "assistant",
                  text: "The player is running.",
                  attachments: [],
                  streaming: false,
                  createdBy: "agent",
                  creationSource: "server",
                  createdAt: now,
                  updatedAt: now,
                },
              },
              {
                id: EventId.make(`event:settled-turn-finished-${variant}`),
                type: "run.updated",
                threadId: child.childThreadId,
                runId: run.id,
                occurredAt: now,
                payload: {
                  ...started,
                  status: "completed",
                  completedAt: now,
                  ...(variant === "restart-interrupted"
                    ? {
                        restartCancelledBackgroundWork: [
                          { kind: "monitor" as const, label: "Player", awaited: true },
                        ],
                      }
                    : {}),
                },
              },
            ],
          });
          yield* orchestrator.recoverDelegatedTasks;
          const held = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
            (task) => task.id === run.delegatedTaskId,
          )!;
          assert.equal(held.notifyParent, "settled");
          if (variant === "restart-interrupted") {
            // Lost awaited work makes the turn interrupted, which must not wait for the grandchild.
            assert.equal(held.status, "interrupted");
            assert.equal(held.completionDelivery?.state, "claimed");
            return;
          }
          assert.isNull(held.result);
          assert.notEqual(held.completionDelivery?.state, "claimed");

          yield* eventSink.write({
            commandId: reconcileCommandId(`settled-grandchild-finished-${variant}`),
            events: [
              {
                id: EventId.make(`event:settled-grandchild-finished-${variant}`),
                type: "subagent.updated",
                threadId: child.childThreadId,
                nodeId: grandchild.id,
                driver,
                providerInstanceId: modelSelection.instanceId,
                occurredAt: now,
                payload: {
                  ...grandchild,
                  status: "completed",
                  result: "Event cleared.",
                  completionDelivery: { state: "delivered", observedByRunId: null },
                  completedAt: now,
                  updatedAt: now,
                },
              },
            ],
          });
          yield* orchestrator.recoverDelegatedTasks;
          const released = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
            (task) => task.id === run.delegatedTaskId,
          )!;
          assert.equal(released.status, "completed");
          assert.equal(released.result, "The player is running.");
          assert.equal(released.completionDelivery?.state, "claimed");
          let wake = yield* takeWake(requests);
          while (
            wake.threadId !== parentThreadId ||
            wake.delegatedCompletion?.messageId === firstWake.delegatedCompletion?.messageId
          ) {
            wake = yield* takeWake(requests);
          }
          assert.equal(wake.delegatedCompletion?.parentRunId, parentRunId);
        }),
    );

    it.effect.each([false, true])(
      "resumes a child after its usage limit (router pause: %s)",
      (routerPause) =>
        Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const now = yield* DateTime.now;
          const resetAt = DateTime.formatIso(DateTime.add(now, { minutes: 1 }));
          const parentThreadId = ThreadId.make(`thread:limit-resume-parent-${routerPause}`);
          const projectId = ProjectId.make(`project:limit-resume-${routerPause}`);
          const parentRunId = RunId.make(`run:limit-resume-parent-${routerPause}`);
          const rootNodeId = NodeId.make(`node:limit-resume-parent-${routerPause}`);
          yield* seedParentWithTerminalTask({
            threadId: parentThreadId,
            projectId,
            runId: parentRunId,
            rootNodeId,
            taskId: NodeId.make(`node:limit-resume-seed-${routerPause}`),
            deliveryState: "acknowledged",
            now,
          });
          const child = yield* seedRestartCancelledChild({
            parentThreadId,
            projectId,
            parentRunId,
            rootNodeId,
            name: `limit-resume-child-${routerPause}`,
            completionWake: "always",
            continuationPending: false,
            runStatus: routerPause ? "running" : "completed",
            now,
          });
          const childRun = (yield* orchestrator.getThreadProjection(child.childThreadId)).runs[0]!;
          const write = {
            commandId: reconcileCommandId(`limit-resume-child-limited-${routerPause}`),
            events: [
              {
                id: EventId.make(`event:limit-resume-child-failed-${routerPause}`),
                type: "run.updated",
                threadId: child.childThreadId,
                runId: childRun.id,
                occurredAt: now,
                payload: { ...childRun, status: "failed", completedAt: now },
              },
              {
                id: EventId.make(`event:limit-resume-child-error-${routerPause}`),
                type: "turn-item.updated",
                threadId: child.childThreadId,
                occurredAt: now,
                payload: {
                  id: TurnItemId.make(`turn-item:limit-resume-child-error-${routerPause}`),
                  type: "error",
                  threadId: child.childThreadId,
                  runId: childRun.id,
                  nodeId: childRun.rootNodeId,
                  providerThreadId: null,
                  providerTurnId: null,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 1,
                  status: "failed",
                  title: "Usage limit reached",
                  startedAt: now,
                  completedAt: now,
                  updatedAt: now,
                  failure: {
                    class: "usage_limit",
                    message: "Plan limit reached.",
                    code: routerPause ? ROUTER_WORK_QUOTA_PAUSE : "usageLimitExceeded",
                    retryable: null,
                    resetAt,
                  },
                },
              },
            ],
          } satisfies Parameters<typeof eventSink.write>[0];
          yield* eventSink.write(write);
          yield* orchestrator.recoverDelegatedTasks;
          if (routerPause) {
            assert.isTrue(yield* orchestrator.delegatedTaskResultPending(child.childThreadId));
            const holds = yield* DelegatedTaskHoldReactor.DelegatedTaskHoldReactor;
            yield* holds.handle(write.events[1]!);
            const parent = yield* orchestrator.getThreadProjection(parentThreadId);
            assert.isNull(parent.subagents.find((task) => task.id === child.taskId)?.result);
            assert.isTrue(
              parent.messages.some(
                (message) =>
                  message.notification?.outcome === "updated" &&
                  message.text.includes(`hit a usage limit that resets at ${resetAt}`),
              ),
            );
          }
          const childShell = Effect.map(orchestrator.getShellSnapshot(), (snapshot) =>
            snapshot.threads.find((thread) => thread.id === child.childThreadId),
          );
          const candidate = routerPause
            ? (yield* (yield* ProjectionStore.ProjectionStoreV2).getLimitRecoveryCandidates({
                now,
                autoResume: false,
                snooze: false,
              })).find((row) => row.id === child.childThreadId)
            : yield* childShell;
          const arm = limitRecoveryCommand(candidate!, !routerPause, DateTime.toEpochMillis(now));
          assert(arm?.type === "thread.metadata.update" && arm.limitRecovery != null);
          yield* orchestrator.autoArmLimitRecovery({
            commandId: arm.commandId,
            threadId: arm.threadId,
            limitRecovery: arm.limitRecovery,
          });
          yield* TestClock.adjust("1 minute");
          const resume = limitRecoveryCommand(
            (yield* childShell)!,
            true,
            DateTime.toEpochMillis(yield* DateTime.now),
          );
          assert(resume?.type === "message.dispatch");
          yield* orchestrator.dispatch(resume);

          const resumed = (yield* orchestrator.getThreadProjection(child.childThreadId)).runs.find(
            (run) => run.userMessageId === resume.messageId,
          );
          assert.isDefined(resumed);
          if (routerPause) {
            const parent = yield* orchestrator.getThreadProjection(parentThreadId);
            assert.isNull(parent.subagents.find((task) => task.id === child.taskId)?.result);
            return;
          }
          assert.isDefined(resumed?.delegatedTaskId);
          const followup = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
            (task) => task.id === resumed?.delegatedTaskId,
          );
          assert.equal(followup?.childThreadId, child.childThreadId);
          assert.isNull(followup?.result);
        }).pipe(
          Effect.provide(
            DelegatedTaskHoldReactor.layer.pipe(
              Layer.provideMerge(ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest))),
            ),
          ),
        ),
    );

    it.effect.each(["thread.settle", "thread.archive", "thread.stop", "task_cancel"] as const)(
      "ends a router-paused child's task once %s stops its recovery",
      (exit) =>
        Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const now = yield* DateTime.now;
          const name = `router-pause-exit-${exit}`;
          const parentThreadId = ThreadId.make(`thread:${name}-parent`);
          const projectId = ProjectId.make(`project:${name}`);
          const parentRunId = RunId.make(`run:${name}-parent`);
          const rootNodeId = NodeId.make(`node:${name}-parent`);
          yield* seedParentWithTerminalTask({
            threadId: parentThreadId,
            projectId,
            runId: parentRunId,
            rootNodeId,
            taskId: NodeId.make(`node:${name}-seed`),
            deliveryState: "acknowledged",
            now,
          });
          const child = yield* seedRestartCancelledChild({
            parentThreadId,
            projectId,
            parentRunId,
            rootNodeId,
            name: `${name}-child`,
            completionWake: "always",
            continuationPending: false,
            runStatus: "running",
            now,
          });
          const childRun = (yield* orchestrator.getThreadProjection(child.childThreadId)).runs[0]!;
          yield* eventSink.write({
            commandId: reconcileCommandId(`${name}-limited`),
            events: [
              {
                id: EventId.make(`event:${name}-failed`),
                type: "run.updated",
                threadId: child.childThreadId,
                runId: childRun.id,
                occurredAt: now,
                payload: { ...childRun, status: "failed", completedAt: now },
              },
              {
                id: EventId.make(`event:${name}-error`),
                type: "turn-item.updated",
                threadId: child.childThreadId,
                occurredAt: now,
                payload: {
                  id: TurnItemId.make(`turn-item:${name}-error`),
                  type: "error",
                  threadId: child.childThreadId,
                  runId: childRun.id,
                  nodeId: childRun.rootNodeId,
                  providerThreadId: null,
                  providerTurnId: null,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 1,
                  status: "failed",
                  title: "Usage limit reached",
                  startedAt: now,
                  completedAt: now,
                  updatedAt: now,
                  failure: {
                    class: "usage_limit",
                    message: "Plan limit reached.",
                    code: ROUTER_WORK_QUOTA_PAUSE,
                    retryable: null,
                    resetAt: DateTime.formatIso(DateTime.add(now, { hours: 1 })),
                  },
                },
              },
            ],
          });
          yield* orchestrator.recoverDelegatedTasks;
          const taskResult = orchestrator
            .getThreadProjection(parentThreadId)
            .pipe(
              Effect.map(
                (parent) => parent.subagents.find((task) => task.id === child.taskId)?.result,
              ),
            );
          assert.isNull(yield* taskResult);

          if (exit === "thread.stop" || exit === "task_cancel") {
            yield* orchestrator.autoArmLimitRecovery({
              commandId: CommandId.make(`command:${name}-arm`),
              threadId: child.childThreadId,
              limitRecovery: {
                runId: childRun.id,
                resetAt: DateTime.formatIso(DateTime.add(now, { hours: 1 })),
                autoResume: true,
              },
            });
            const recovery = orchestrator
              .getThreadProjection(child.childThreadId)
              .pipe(Effect.map(({ thread }) => thread.limitRecovery?.autoResume));
            assert.isTrue(yield* recovery);
            if (exit === "task_cancel") {
              yield* orchestrator.cancelDelegatedTask({
                parentThreadId,
                taskId: child.taskId,
                command: {
                  type: "thread.stop",
                  commandId: CommandId.make(`command:${name}`),
                  threadId: child.childThreadId,
                  stopDelegatedTasks: false,
                },
                stopDescendants: () => Effect.void,
              });
              assert.isFalse(yield* recovery);
              assert.isNotNull(yield* taskResult);
              return;
            }
            yield* orchestrator.dispatch({
              type: exit,
              commandId: CommandId.make(`command:${name}`),
              threadId: parentThreadId,
            });
            // Startup recovers terminal children before replaying the parent's Stop effect.
            yield* orchestrator.recoverDelegatedTasks;
            assert.isNull(yield* taskResult);
            yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
            assert.isFalse(yield* recovery);
            assert.isNotNull(yield* taskResult);
            const parent = yield* orchestrator.getThreadProjection(parentThreadId);
            // A sibling that failed before Stop can also have its pending delivery disposed.
            const failed = {
              ...parent.subagents.find((task) => task.id === child.taskId)!,
              id: NodeId.make("node:failed-before-stop"),
              status: "failed" as const,
              completedAt: now,
            };
            const tasks = pendingStoppedDelegatedTasks({
              ...parent,
              subagents: [...parent.subagents, failed],
              providerThreadId: parentProviderThreadId(parentThreadId),
              compactionMessageIds: new Set(),
            });
            assert.deepEqual(
              tasks.map((task) => task.id),
              [child.taskId],
            );
            assert.include(stoppedDelegatedTasksNote(tasks), child.taskId);
            return;
          }
          yield* orchestrator.dispatch({
            type: exit,
            commandId: CommandId.make(`command:${name}`),
            threadId: child.childThreadId,
          });
          // Nothing reads the task again; the exit itself must end it with the failure.
          assert.isNotNull(yield* taskResult);
        }),
    );
  },
);
it.layer(layerRestartTest)("delegated tasks across a server restart", (it) => {
  // regression: in December 2026 a parent got 28 held results of one child as separate notices.
  it.effect("follow-ups held until the child settles are reported together", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const now = yield* DateTime.now;
      const parentThreadId = ThreadId.make("thread:held-burst");
      const projectId = ProjectId.make("project:held-burst");
      const rootNodeId = NodeId.make("node:held-burst");
      const senders = ["first", "second", "third", "own-task"].map((name) =>
        RunId.make(`run:held-burst-${name}`),
      );
      yield* seedParentWithTerminalTask({
        threadId: parentThreadId,
        projectId,
        runId: senders[0]!,
        rootNodeId,
        taskId: NodeId.make("node:held-burst-seed"),
        deliveryState: "acknowledged",
        now,
      });
      const child = yield* seedRestartCancelledChild({
        parentThreadId,
        projectId,
        parentRunId: senders[0]!,
        rootNodeId,
        name: "held-burst-child",
        notifyParent: "settled",
        completionWake: "always",
        continuationPending: false,
        runStatus: "running",
        now,
      });
      const parentRuns = Effect.map(
        orchestrator.getThreadProjection(parentThreadId),
        ({ runs }) => runs,
      );
      for (const [index, sender] of senders.entries()) {
        const first = (yield* parentRuns)[0]!;
        const running = runEvent({
          threadId: parentThreadId,
          runId: sender,
          ordinal: index + 1,
          status: "running",
          now,
        });
        const { delegatedCompletion: _open, ...fresh } = first;
        if (index > 0)
          yield* eventSink.write({
            commandId: reconcileCommandId(`held-burst-sender-${index}`),
            events: [
              ...(yield* parentRuns).map((run) => ({
                ...running,
                id: EventId.make(`event:held-burst-ended-${index}-${run.id}`),
                runId: run.id,
                payload: { ...run, status: "completed" as const, completedAt: now },
              })),
              {
                ...running,
                payload: {
                  ...fresh,
                  id: sender,
                  ordinal: index + 1,
                  status: "running" as const,
                  completedAt: null,
                  providerThreadId: first.providerThreadId,
                  // A parent that is a delegate itself answers each of its own tasks separately.
                  ...(index === 3
                    ? { delegatedTaskId: NodeId.make("node:held-burst-own-task") }
                    : {}),
                },
              },
            ],
          });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "agent",
          creationSource: "mcp",
          commandId: CommandId.make(`command:held-burst-${index}`),
          threadId: child.childThreadId,
          // Its own messages are follow-ups even while the original task waits for its result.
          senderThreadId: child.childThreadId,
          messageId: MessageId.make(`message:held-burst-${index}`),
          text: `Follow-up ${index}`,
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
        });
      }
      const childRuns = (yield* orchestrator.getThreadProjection(child.childThreadId)).runs;
      const original = childRuns.find((run) => run.delegatedTaskId === undefined)!;
      const followUps = childRuns.filter((run) => run.delegatedTaskId !== undefined);
      assert.equal(followUps.length, 4);
      const grandchildId = NodeId.make("node:held-burst-grandchild");
      const wake = {
        ...original,
        id: RunId.make("run:held-burst-wake"),
        userMessageId: MessageId.make("message:run:held-burst-wake"),
        ordinal: 6,
      };
      const grandchild = (status: "running" | "completed") => ({
        id: EventId.make(`event:held-burst-grandchild-${status}`),
        type: "subagent.updated" as const,
        threadId: child.childThreadId,
        runId: original.id,
        nodeId: grandchildId,
        driver,
        providerInstanceId: modelSelection.instanceId,
        occurredAt: now,
        payload: {
          id: grandchildId,
          threadId: child.childThreadId,
          runId: original.id,
          parentNodeId: NodeId.make("node:held-burst-child-root"),
          origin: "app_owned" as const,
          createdBy: "agent" as const,
          driver,
          providerInstanceId: modelSelection.instanceId,
          providerThreadId: null,
          childThreadId: ThreadId.make("thread:held-burst-grandchild"),
          nativeTaskRef: null,
          prompt: "Work in the background.",
          title: null,
          model: null,
          completionWake: "always" as const,
          status,
          result: status === "completed" ? "Done." : null,
          ...(status === "completed"
            ? { completionDelivery: { state: "acknowledged" as const, observedByRunId: wake.id } }
            : {}),
          startedAt: now,
          completedAt: status === "completed" ? now : null,
          updatedAt: now,
        },
      });
      const ended = (run: OrchestrationV2Run, minutes: number, joinedRunId?: RunId) => ({
        id: EventId.make(`event:held-burst-ended-${run.id}`),
        type: "run.updated" as const,
        threadId: child.childThreadId,
        runId: run.id,
        occurredAt: now,
        payload: {
          ...run,
          status: joinedRunId === undefined ? ("completed" as const) : ("cancelled" as const),
          startedAt: now,
          completedAt: DateTime.add(now, { minutes }),
          ...(joinedRunId === undefined ? {} : { joinedRunId }),
        },
      });
      // The first follow-up joined the original turn, which left a subagent at work. The others had
      // their own turns meanwhile, and Send now ran the third before the second.
      const minutes = [0, 2, 1, 3];
      yield* eventSink.write({
        commandId: reconcileCommandId("held-burst-turns-ended"),
        events: [
          grandchild("running"),
          ended(original, 0),
          ...followUps.flatMap((run, index) => [
            {
              id: EventId.make(`event:held-burst-answer-${index}`),
              type: "message.updated" as const,
              threadId: child.childThreadId,
              runId: run.id,
              occurredAt: now,
              payload: {
                id: MessageId.make(`message:held-burst-answer-${index}`),
                threadId: child.childThreadId,
                runId: run.id,
                nodeId: null,
                role: "assistant" as const,
                text: `Answer ${index}`,
                attachments: [],
                streaming: false,
                createdBy: "agent" as const,
                creationSource: "server" as const,
                createdAt: now,
                updatedAt: now,
              },
            },
            ended(run, minutes[index]!, index === 0 ? original.id : undefined),
          ]),
        ],
      });
      const deliveries = Effect.map(parentRuns, (runs) =>
        runs.flatMap((run) => run.delegatedCompletion?.delivery ?? []),
      );
      yield* orchestrator.recoverDelegatedTasks;
      assert.deepEqual(yield* deliveries, [], "reported while the subagent still ran");
      yield* eventSink.write({
        commandId: reconcileCommandId("held-burst-settled"),
        events: [
          grandchild("completed"),
          wakeMessage(child.childThreadId, wake.id, original.id, [grandchildId], now),
          ended(wake, 4),
        ],
      });
      yield* orchestrator.recoverDelegatedTasks;
      const booked = yield* deliveries;
      const [firstTask, secondTask, thirdTask, ownTask] = followUps.map(
        (run) => run.delegatedTaskId!,
      );
      // The wake answered last, for the original task and the follow-up that joined its turn. The
      // notice writes that answer once, so the order of these two means nothing.
      assert.deepEqual(
        booked.map(({ taskIds }) => taskIds),
        [[thirdTask!, secondTask!, firstTask!, child.taskId], [ownTask!]],
      );
      // Another restart offers the same two notices again.
      yield* orchestrator.recoverDelegatedTasks;
      assert.deepEqual(yield* deliveries, booked);
    }),
  );

  it.effect("a turn that ended before the restart reports once per conversation and task", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const now = yield* DateTime.now;
      const parentThreadId = ThreadId.make("thread:shared-report");
      const projectId = ProjectId.make("project:shared-report");
      const rootNodeId = NodeId.make("node:shared-report");
      // regression: a delegated parent answered one of its own tasks with an interim answer, because
      // the result that task waited for was booked on the run of another one.
      const ownTaskId = NodeId.make("node:shared-report-own-task");
      const senders = ["first", "later", "own-task", "cleared"].map((name) =>
        RunId.make(`run:shared-report-${name}`),
      );
      yield* seedParentWithTerminalTask({
        threadId: parentThreadId,
        projectId,
        runId: senders[0]!,
        rootNodeId,
        taskId: NodeId.make("node:shared-report-seed"),
        deliveryState: "acknowledged",
        now,
      });
      const child = yield* seedRestartCancelledChild({
        parentThreadId,
        projectId,
        parentRunId: senders[0]!,
        rootNodeId,
        name: "shared-report-child",
        completionWake: "always",
        continuationPending: false,
        runStatus: "completed",
        now,
      });
      yield* orchestrator.recoverDelegatedTasks;
      yield* orchestrator.dispatch({
        type: "delegated_task.completion-delivery.acknowledge",
        commandId: CommandId.make("command:shared-report-read"),
        parentThreadId,
        taskId: child.taskId,
        observedByRunId: senders[0]!,
      });
      const parentRuns = Effect.map(
        orchestrator.getThreadProjection(parentThreadId),
        ({ runs }) => runs,
      );
      for (const [index, sender] of senders.entries()) {
        const first = (yield* parentRuns)[0]!;
        const running = runEvent({
          threadId: parentThreadId,
          runId: sender,
          ordinal: index + 1,
          status: "running",
          now,
        });
        const { delegatedCompletion: _open, ...fresh } = first;
        if (index > 0)
          yield* eventSink.write({
            commandId: reconcileCommandId(`shared-report-sender-${index}`),
            events: [
              ...(yield* parentRuns).map((run) => ({
                ...running,
                id: EventId.make(`event:shared-report-ended-${index}-${run.id}`),
                runId: run.id,
                payload: { ...run, status: "completed" as const, completedAt: now },
              })),
              {
                ...running,
                payload: {
                  ...fresh,
                  id: sender,
                  ordinal: index + 1,
                  status: "running" as const,
                  completedAt: null,
                  providerThreadId:
                    index === 3
                      ? ProviderThreadId.make("provider-thread:shared-report-cleared")
                      : first.providerThreadId,
                  ...(index === 2 ? { delegatedTaskId: ownTaskId } : {}),
                },
              },
            ],
          });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "agent",
          creationSource: "mcp",
          commandId: CommandId.make(`command:shared-report-${index}`),
          threadId: child.childThreadId,
          senderThreadId: parentThreadId,
          messageId: MessageId.make(`message:shared-report-${index}`),
          text: `Follow-up ${index}`,
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
        });
      }
      const followUps = (yield* orchestrator.getThreadProjection(child.childThreadId)).runs.filter(
        (run) => run.delegatedTaskId !== undefined,
      );
      const [carrier] = followUps;
      yield* eventSink.write({
        commandId: reconcileCommandId("shared-report-turn-ended"),
        events: [
          {
            id: EventId.make("event:shared-report-answer"),
            type: "message.updated",
            threadId: child.childThreadId,
            runId: carrier!.id,
            occurredAt: now,
            payload: {
              id: MessageId.make("message:shared-report-answer"),
              threadId: child.childThreadId,
              runId: carrier!.id,
              nodeId: null,
              role: "assistant",
              text: "All is well.",
              attachments: [],
              streaming: false,
              createdBy: "agent",
              creationSource: "server",
              createdAt: now,
              updatedAt: now,
            },
          },
          ...followUps.map((run) => ({
            id: EventId.make(`event:shared-report-ended-${run.id}`),
            type: "run.updated" as const,
            threadId: child.childThreadId,
            runId: run.id,
            occurredAt: now,
            payload:
              run === carrier
                ? { ...run, status: "completed" as const, startedAt: now, completedAt: now }
                : {
                    ...run,
                    status: "cancelled" as const,
                    completedAt: now,
                    joinedRunId: carrier!.id,
                  },
          })),
        ],
      });
      const [first, later, ownTask, cleared] = followUps.map((run) => run.delegatedTaskId!);
      const deliveries = Effect.map(parentRuns, (runs) =>
        runs.map((run) => run.delegatedCompletion?.delivery ?? null),
      );
      yield* orchestrator.recoverDelegatedTasks;
      const booked = yield* deliveries;
      assert.deepEqual(
        booked.map((delivery) => delivery?.taskIds),
        [[first!, later!], undefined, [ownTask!], [cleared!]],
      );
      // Another restart offers the same two reports again.
      yield* orchestrator.recoverDelegatedTasks;
      assert.deepEqual(yield* deliveries, booked);
    }),
  );

  it.effect.each([false, true])(
    "wakes the parent for a settled_only result with a running continuation: %s",
    (runningContinuation) =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const now = yield* DateTime.now;
        const suffix = runningContinuation ? "running" : "idle";
        const threadId = ThreadId.make(`thread:settled-only-restart-${suffix}`);
        const projectId = ProjectId.make(`project:settled-only-restart-${suffix}`);
        const runId = RunId.make(`run:settled-only-restart-${suffix}`);
        const rootNodeId = NodeId.make(`node:settled-only-restart-root-${suffix}`);
        yield* seedParentWithTerminalTask({
          threadId,
          projectId,
          runId,
          rootNodeId,
          taskId: NodeId.make(`node:settled-only-restart-settled-${suffix}`),
          deliveryState: "delivered",
          now,
        });
        yield* eventSink.write({
          commandId: reconcileCommandId(`settled-only-restart-${suffix}`),
          events: [
            runEvent({
              threadId,
              runId,
              ordinal: 1,
              status: "cancelled",
              now,
              providerThreadId: parentProviderThreadId(threadId),
              userMessageId: MessageId.make(`message:seed-user:${threadId}`),
              delegatedCompletion: { disposition: "open", nextGeneration: 2, delivery: null },
            }),
            ...(runningContinuation
              ? [
                  runEvent({
                    threadId,
                    runId: RunId.make(`run:settled-only-restart:continuation-${suffix}`),
                    ordinal: 2,
                    status: "running",
                    now,
                    providerThreadId: parentProviderThreadId(threadId),
                  }),
                ]
              : []),
          ],
        });
        const child = yield* seedRestartCancelledChild({
          parentThreadId: threadId,
          projectId,
          parentRunId: runId,
          rootNodeId,
          name: `settled-only-restart-child-${suffix}`,
          completionWake: "settled_only",
          continuationPending: false,
          now,
        });

        yield* orchestrator.dispatch({
          type: "delegated_task.completion-delivery.acknowledge",
          commandId: CommandId.make(`command:settled-only-late-read-${suffix}`),
          parentThreadId: threadId,
          taskId: child.taskId,
          observedByRunId: null,
        });
        yield* orchestrator.recoverDelegatedTasks;

        const projection = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(
          projection.subagents.find((row) => row.id === child.taskId)?.completionDelivery?.state,
          "claimed",
        );
        assert.deepEqual(
          projection.runs.find((row) => row.id === runId)?.delegatedCompletion?.delivery?.taskIds,
          [child.taskId],
        );
      }),
  );

  it.effect.each([
    { gap: "2 hours", stops: false },
    { gap: "1 second", stops: true },
  ] as const)("recovers repeated process losses spaced $gap apart", ({ gap, stops }) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const now = yield* DateTime.now;
      const name = `crash-loop-${stops}`;
      const parentThreadId = ThreadId.make(`thread:${name}:parent`);
      const projectId = ProjectId.make(`project:${name}`);
      const parentRunId = RunId.make(`run:${name}:parent`);
      const rootNodeId = NodeId.make(`node:${name}:parent`);
      yield* seedParentWithTerminalTask({
        threadId: parentThreadId,
        projectId,
        runId: parentRunId,
        rootNodeId,
        taskId: NodeId.make(`node:${name}:seed`),
        deliveryState: "acknowledged",
        parentRunStatus: "completed",
        now,
      });
      const { childThreadId: threadId, taskId } = yield* seedRestartCancelledChild({
        parentThreadId,
        projectId,
        parentRunId,
        rootNodeId,
        name,
        completionWake: "always",
        continuationPending: false,
        runStatus: "running",
        now,
      });
      const { providerThreads } = yield* orchestrator.getThreadProjection(parentThreadId);
      const providerThreadId = ProviderThreadId.make(`provider-thread:${name}`);

      for (let loss = 1; loss <= 4; loss += 1) {
        const { runs } = yield* orchestrator.getThreadProjection(threadId);
        const run = runs.at(-1)!;
        const startedAt = yield* DateTime.now;
        const providerSessionId = ProviderSessionId.make(`session:${run.id}`);
        const providerTurnId = ProviderTurnId.make(`provider-turn:${run.id}`);
        const attemptId = run.activeAttemptId ?? RunAttemptId.make(`attempt:${run.id}`);
        const nodeId = run.rootNodeId ?? NodeId.make(`node:${run.id}`);
        // Recreate the durable state left once the provider accepts a prompt.
        yield* eventSink.write({
          events: [
            {
              id: EventId.make(`event:${run.id}:session`),
              type: "provider-session.attached",
              threadId,
              occurredAt: startedAt,
              payload: {
                id: providerSessionId,
                driver,
                providerInstanceId: modelSelection.instanceId,
                status: "ready",
                cwd: "/repo",
                model: modelSelection.model,
                capabilities: CodexProviderCapabilities,
                createdAt: startedAt,
                updatedAt: startedAt,
                lastError: null,
              },
            },
            {
              id: EventId.make(`event:${run.id}:provider-thread`),
              type: "provider-thread.updated",
              threadId,
              occurredAt: startedAt,
              payload: {
                ...providerThreads[0]!,
                id: providerThreadId,
                appThreadId: threadId,
                ownerNodeId: null,
                providerSessionId,
                nativeThreadRef: { driver, nativeId: `native:${threadId}`, strength: "strong" },
                status: "active",
              },
            },
            {
              id: EventId.make(`event:${run.id}:accepted`),
              type: "run.updated",
              threadId,
              runId: run.id,
              occurredAt: startedAt,
              payload: {
                ...run,
                providerThreadId,
                rootNodeId: nodeId,
                activeAttemptId: attemptId,
                status: "running",
                startedAt,
              },
            },
            {
              id: EventId.make(`event:${run.id}:provider-turn`),
              type: "provider-turn.updated",
              threadId,
              occurredAt: startedAt,
              payload: {
                id: providerTurnId,
                providerThreadId,
                nodeId,
                runAttemptId: attemptId,
                nativeTurnRef: null,
                ordinal: loss,
                status: "running",
                startedAt,
                completedAt: null,
              },
            },
            {
              id: EventId.make(`event:${run.id}:attempt`),
              type: "run-attempt.updated",
              threadId,
              runId: run.id,
              occurredAt: startedAt,
              payload: {
                id: attemptId,
                runId: run.id,
                attemptOrdinal: 1,
                rootNodeId: nodeId,
                providerInstanceId: modelSelection.instanceId,
                providerThreadId,
                providerTurnId,
                reason: "initial",
                status: "running",
                startedAt,
                completedAt: null,
              },
            },
          ],
        });
        yield* TestClock.adjust(gap);
        yield* recovery.reconcile("startup");
        yield* orchestrator.recoverDelegatedTasks;

        const effectId = `effect:restart-continuation:${run.id}`;
        const effectStatus = outbox
          .get(effectId)
          .pipe(Effect.map((record) => Option.getOrUndefined(record)?.status));
        assert.equal(yield* effectStatus, "pending", `after loss ${loss}`);
        for (let step = 0; step < 10; step += 1) {
          if ((yield* effectStatus) !== "pending") break;
          assert.isTrue(yield* worker.runOnce());
        }
        assert.equal(yield* effectStatus, "succeeded");
        if (stops && loss === 4) {
          // Replaying after the notice committed must still reach delegated recovery.
          yield* continueRestartedRun({
            threadId,
            sourceRunId: run.id,
            processLossCount: 4,
            lastProcessLossAtMs: DateTime.toEpochMillis(yield* DateTime.now),
          }).pipe(
            Effect.provide(ServerSettings.layerTest({ continueThreadsAfterServerUpdate: true })),
          );
        }
        const after = yield* orchestrator.getThreadProjection(threadId);
        const parent = yield* orchestrator.getThreadProjection(parentThreadId);
        const task = parent.subagents.find((candidate) => candidate.id === taskId);
        if (stops && loss === 4) {
          assert.lengthOf(after.runs, loss);
          const notices = after.turnItems.filter(
            (item) =>
              item.runId === run.id && item.type === "system_notice" && item.level === "warning",
          );
          assert.lengthOf(notices, 1);
          assert.equal(notices[0]?.title, "Automatic continuation stopped after repeated restarts");
          assert.include(task?.result ?? "", "resume this thread");
          assert.equal(task?.completionDelivery?.state, "claimed");
          assert.deepEqual(
            parent.runs.find((candidate) => candidate.id === parentRunId)?.delegatedCompletion
              ?.delivery?.taskIds,
            [taskId],
          );
        } else {
          assert.lengthOf(after.runs, loss + 1);
          assert.equal(after.runs.at(-1)?.restartContinuationOfRunId, run.id);
          assert.equal(task?.status, "running");
        }
      }
    }),
  );

  it.effect("queues a child result and freezes its offered text", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread:frozen-result-message-parent");
      const projectId = ProjectId.make("project:frozen-result-message");
      const runId = RunId.make("run:frozen-result-message-parent");
      const rootNodeId = NodeId.make("node:frozen-result-message-parent");
      yield* seedParentWithTerminalTask({
        threadId,
        projectId,
        runId,
        rootNodeId,
        taskId: NodeId.make("node:frozen-result-message-seed"),
        deliveryState: "acknowledged",
        now,
      });
      const child = yield* seedRestartCancelledChild({
        parentThreadId: threadId,
        projectId,
        parentRunId: runId,
        rootNodeId,
        name: "frozen-result-message-child",
        completionWake: "always",
        continuationPending: false,
        runStatus: "completed",
        now,
      });
      const parent = yield* orchestrator.getThreadProjection(threadId);
      const childProjection = yield* orchestrator.getThreadProjection(child.childThreadId);
      const providerThreadId = ProviderThreadId.make("provider-thread:frozen-result-message-child");
      yield* eventSink.write({
        commandId: CommandId.make("command:frozen-result-message-child-provider"),
        events: [
          {
            id: EventId.make("event:frozen-result-message-child-provider"),
            type: "provider-thread.updated",
            threadId: child.childThreadId,
            occurredAt: now,
            payload: {
              ...parent.providerThreads[0]!,
              id: providerThreadId,
              appThreadId: child.childThreadId,
            },
          },
          {
            id: EventId.make("event:frozen-result-message-child-run"),
            type: "run.updated",
            threadId: child.childThreadId,
            runId: child.childRunId,
            occurredAt: now,
            payload: { ...childProjection.runs[0]!, providerThreadId },
          },
        ],
      });

      yield* orchestrator.recoverDelegatedTasks;
      const recovered = yield* orchestrator.getThreadProjection(threadId);
      const task = recovered.subagents.find((candidate) => candidate.id === child.taskId)!;
      assert.equal(task.status, "completed");
      assert.isNotNull(task.result);
      assert.isEmpty(recovered.contextHandoffs);
      assert.equal(recovered.contextTransfers.length, 1);

      const delivery = recovered.runs.find((candidate) => candidate.id === runId)!
        .delegatedCompletion!.delivery!;
      const messageId = delivery.messageId;
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("command:frozen-result-message-delivery"),
        threadId,
        messageId,
        text: "Delegated task finished.",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
        delegatedCompletion: {
          parentRunId: runId,
          generation: delivery.generation,
          taskIds: [child.taskId],
        },
      });
      const queued = yield* orchestrator.getThreadProjection(threadId);
      assert.include(
        queued.messages.find((message) => message.id === messageId)?.text ?? "",
        task.result!,
      );
      const offeredRun = queued.runs.find((run) => run.userMessageId === messageId)!;
      const offeredMessage = queued.messages.find((message) => message.id === messageId)!;
      const offeredTurnId = ProviderTurnId.make("provider-turn:offered-completion");
      const offeredAttemptId = RunAttemptId.make("attempt:offered-completion");
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("event:offer-completion"),
            type: "run.updated",
            threadId,
            runId: offeredRun.id,
            occurredAt: now,
            payload: {
              ...offeredRun,
              boundaryOffer: {
                id: "offered-completion",
                targetRunId: runId,
                providerTurnId: offeredTurnId,
              },
            },
          },
          {
            id: EventId.make("event:offered-completion-attempt"),
            type: "run-attempt.updated",
            threadId,
            runId,
            occurredAt: now,
            payload: {
              id: offeredAttemptId,
              runId,
              attemptOrdinal: 1,
              rootNodeId,
              providerInstanceId: modelSelection.instanceId,
              providerThreadId: parent.providerThreads[0]!.id,
              providerTurnId: offeredTurnId,
              reason: "initial",
              status: "running",
              startedAt: now,
              completedAt: null,
            },
          },
          {
            id: EventId.make("event:offered-completion-turn"),
            type: "provider-turn.updated",
            threadId,
            occurredAt: now,
            payload: {
              id: offeredTurnId,
              providerThreadId: parent.providerThreads[0]!.id,
              nodeId: rootNodeId,
              runAttemptId: offeredAttemptId,
              nativeTurnRef: null,
              ordinal: 1,
              status: "running",
              startedAt: now,
              completedAt: null,
            },
          },
        ],
      });
      const later = yield* seedRestartCancelledChild({
        parentThreadId: threadId,
        projectId,
        parentRunId: runId,
        rootNodeId,
        name: "frozen-result-message-later-child",
        completionWake: "always",
        continuationPending: false,
        runStatus: "completed",
        now,
      });
      yield* orchestrator.recoverDelegatedTasks;
      const afterLater = yield* orchestrator.getThreadProjection(threadId);
      assert.deepEqual(
        afterLater.messages.find((message) => message.id === messageId),
        offeredMessage,
      );
      assert.equal(
        afterLater.subagents.find((row) => row.id === later.taskId)?.completionDelivery?.state,
        "pending",
      );
      const beforeReceipt = afterLater.runs.find((run) => run.id === runId)!;
      const checkpointId = CheckpointId.make("checkpoint:receipt-first-completion");
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("event:receipt-first-completion-waiting"),
            type: "run.updated",
            threadId,
            runId,
            occurredAt: now,
            payload: { ...beforeReceipt, status: "waiting" },
          },
        ],
      });
      const commit = eventSink.commitCommand;
      const receiptCommandId = CommandId.make("receipt-first-completion");
      const offeredSuccessors: MessageId[] = [];
      const offer = requests.offer;
      {
        using _recorded = duringRace(requests, "offer", (request) => {
          if (request.delegatedCompletion !== undefined)
            offeredSuccessors.push(request.delegatedCompletion.messageId);
          return offer(request);
        });
        using _checkpoint = duringRace(eventSink, "commitCommand", (input) =>
          Effect.gen(function* () {
            if (input.commandId === receiptCommandId) {
              yield* commit({
                commandId: CommandId.make("command:receipt-first-completion-checkpoint"),
                threadId,
                commandType: "checkpoint.capture",
                acceptedAt: now,
                effects: [],
                events: [
                  {
                    id: EventId.make("event:receipt-first-completion-checkpoint"),
                    type: "run.updated",
                    threadId,
                    runId,
                    occurredAt: now,
                    payload: {
                      ...beforeReceipt,
                      status: "completed",
                      completedAt: now,
                      checkpointId,
                    },
                  },
                ],
              });
            }
            return yield* commit(input);
          }),
        );
        yield* orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: receiptCommandId,
          threadId,
          queuedRunId: offeredRun.id,
          targetRunId: runId,
          boundaryOffer: { id: "offered-completion", step: "receipt" },
        });
      }
      const received = yield* orchestrator.getThreadProjection(threadId);
      assert.equal(
        received.subagents.find((row) => row.id === child.taskId)?.completionDelivery?.state,
        "delivered",
      );
      assert.equal(
        received.subagents.find((row) => row.id === later.taskId)?.completionDelivery?.state,
        "claimed",
      );
      assert.deepEqual(
        received.runs.find((run) => run.id === runId)?.delegatedCompletion?.delivery?.taskIds,
        [later.taskId],
      );
      const receivedParent = received.runs.find((run) => run.id === runId)!;
      assert.deepEqual(offeredSuccessors, [
        receivedParent.delegatedCompletion!.delivery!.messageId,
      ]);
      assert.deepEqual(
        [receivedParent.status, receivedParent.completedAt, receivedParent.checkpointId],
        ["completed", now, checkpointId],
      );
    }),
  );

  it.effect("settles declined child restarts and preserves maintenance continuations", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread:restart-declined-parent");
      const projectId = ProjectId.make("project:restart-declined-parent");
      const runId = RunId.make("run:restart-declined-parent");
      const rootNodeId = NodeId.make("node:restart-declined-parent-root");
      yield* seedParentWithTerminalTask({
        threadId,
        projectId,
        runId,
        rootNodeId,
        taskId: NodeId.make("node:restart-declined-parent-settled"),
        deliveryState: "delivered",
        now,
      });
      const child = yield* seedRestartCancelledChild({
        parentThreadId: threadId,
        projectId,
        parentRunId: runId,
        rootNodeId,
        name: "restart-declined-child",
        completionWake: "always",
        continuationPending: true,
        now,
      });
      yield* orchestrator.recoverDelegatedTasks;
      const held = yield* orchestrator.getThreadProjection(threadId);
      assert.equal(held.subagents.find((row) => row.id === child.taskId)?.status, "running");

      yield* continueRestartedRun({
        threadId: child.childThreadId,
        sourceRunId: child.childRunId,
      }).pipe(
        Effect.provide(ServerSettings.layerTest({ continueThreadsAfterServerUpdate: false })),
      );

      const settled = yield* orchestrator.getThreadProjection(threadId);
      const task = settled.subagents.find((row) => row.id === child.taskId);
      assert.equal(task?.status, "cancelled");
      assert.equal(task?.completionDelivery?.state, "claimed");

      // The parent's Stop committed, but the restart cut the effect that stops its children.
      const stoppedChild = yield* seedRestartCancelledChild({
        parentThreadId: threadId,
        projectId,
        parentRunId: runId,
        rootNodeId,
        name: "restart-parent-stopped-child",
        completionWake: "always",
        continuationPending: true,
        now,
      });
      yield* (yield* EventSink.EventSinkV2).write({
        commandId: CommandId.make("command:restart-declined-parent:stop"),
        events: [
          {
            id: EventId.make("event:restart-declined-parent:interrupt-request"),
            type: "turn-item.updated",
            threadId,
            runId,
            nodeId: rootNodeId,
            providerInstanceId: modelSelection.instanceId,
            occurredAt: now,
            payload: {
              id: TurnItemId.make("turn-item:restart-declined-parent:interrupt-request"),
              type: "run_interrupt_request",
              threadId,
              runId,
              nodeId: rootNodeId,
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
      yield* continueRestartedRun({
        threadId: stoppedChild.childThreadId,
        sourceRunId: stoppedChild.childRunId,
      }).pipe(Effect.provide(ServerSettings.layerTest({ continueThreadsAfterServerUpdate: true })));
      const afterStop = yield* orchestrator.getThreadProjection(threadId);
      assert.equal(
        afterStop.subagents.find((row) => row.id === stoppedChild.taskId)?.status,
        "cancelled",
      );
      assert.deepEqual(
        (yield* orchestrator.getThreadProjection(stoppedChild.childThreadId)).runs.map(
          (run) => run.id,
        ),
        [stoppedChild.childRunId],
      );

      const maintenanceChild = yield* seedRestartCancelledChild({
        parentThreadId: threadId,
        projectId,
        parentRunId: runId,
        rootNodeId,
        name: "restart-maintenance-child",
        completionWake: "always",
        continuationPending: true,
        now,
      });
      const interruptRequest = afterStop.turnItems.find(
        (item) => item.type === "run_interrupt_request",
      )!;
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          {
            id: EventId.make("event:restart-maintenance-parent:interrupt-request"),
            type: "turn-item.updated",
            threadId,
            runId,
            occurredAt: now,
            payload: { ...interruptRequest, preserveDelegatedTasks: true },
          },
        ],
      });
      yield* continueRestartedRun({
        threadId: maintenanceChild.childThreadId,
        sourceRunId: maintenanceChild.childRunId,
      }).pipe(Effect.provide(ServerSettings.layerTest({ continueThreadsAfterServerUpdate: true })));
      const continued = yield* orchestrator.getThreadProjection(maintenanceChild.childThreadId);
      assert.isTrue(
        continued.runs.some(
          (run) => run.restartContinuationOfRunId === maintenanceChild.childRunId,
        ),
      );

      const stoppedCohortChild = yield* seedRestartCancelledChild({
        parentThreadId: threadId,
        projectId,
        parentRunId: runId,
        rootNodeId,
        name: "restart-stopped-maintenance-child",
        completionWake: "always",
        continuationPending: true,
        now,
      });
      const parent = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.id === runId,
      )!;
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          {
            id: EventId.make("event:restart-maintenance-parent:later-stop"),
            type: "run.updated",
            threadId,
            runId,
            occurredAt: now,
            payload: {
              ...parent,
              delegatedCompletion: {
                ...parent.delegatedCompletion!,
                disposition: "stopped",
              },
            },
          },
        ],
      });
      yield* continueRestartedRun({
        threadId: stoppedCohortChild.childThreadId,
        sourceRunId: stoppedCohortChild.childRunId,
      }).pipe(Effect.provide(ServerSettings.layerTest({ continueThreadsAfterServerUpdate: true })));
      assert.deepEqual(
        (yield* orchestrator.getThreadProjection(stoppedCohortChild.childThreadId)).runs.map(
          (run) => run.id,
        ),
        [stoppedCohortChild.childRunId],
      );
    }),
  );

  // regression: #34401 a parent's Stop killed a child's background build but its task read completed
  it.effect("cancelling a task as its child finishes keeps the newest completed result", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread:cancel-finished-parent");
      const projectId = ProjectId.make("project:cancel-finished-parent");
      const runId = RunId.make("run:cancel-finished-parent");
      const rootNodeId = NodeId.make("node:cancel-finished-parent-root");
      yield* seedParentWithTerminalTask({
        threadId,
        projectId,
        runId,
        rootNodeId,
        taskId: NodeId.make("node:cancel-finished-parent-settled"),
        deliveryState: "delivered",
        now,
      });
      const child = yield* seedRestartCancelledChild({
        parentThreadId: threadId,
        projectId,
        parentRunId: runId,
        rootNodeId,
        name: "cancel-finished-child",
        completionWake: "always",
        continuationPending: false,
        runStatus: "running",
        now,
      });
      const stopReason = "sessionStart hook (user): Plugin guard blocked this session.";
      yield* eventSink.write({
        commandId: CommandId.make("command:cancel-finished-child:stop-reason"),
        events: [
          {
            id: EventId.make("event:cancel-finished-child:stop-reason"),
            type: "turn-item.updated",
            threadId: child.childThreadId,
            runId: child.childRunId,
            nodeId: rootNodeId,
            providerInstanceId: modelSelection.instanceId,
            occurredAt: now,
            payload: {
              id: IdAllocator.derive.runSignalTurnItem({
                runId: child.childRunId,
                signal: PROVIDER_STOP_REASON_SIGNAL,
              }),
              type: "system_notice",
              level: "warning",
              threadId: child.childThreadId,
              runId: child.childRunId,
              nodeId: rootNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 98,
              status: "completed",
              title: "Stopped by the provider",
              startedAt: now,
              completedAt: now,
              updatedAt: now,
              message: stopReason,
            },
          },
        ],
      });
      const parent = yield* orchestrator.getThreadProjection(threadId);
      const prototype = parent.subagents.find(
        (row) => row.id === NodeId.make("node:cancel-finished-parent-settled"),
      )!;
      const older = NodeId.make("node:cancel-finished-older");
      const latest = NodeId.make("node:cancel-finished-latest");
      yield* eventSink.write({
        events: [older, latest].map((id, index) => ({
          id: EventId.make(`event:${id}`),
          type: "subagent.updated" as const,
          threadId,
          runId,
          nodeId: id,
          occurredAt: now,
          payload: {
            ...prototype,
            id,
            childThreadId: child.childThreadId,
            result: `Prior report ${index}`,
            completedAt: DateTime.subtract(now, { seconds: 2 - index }),
            completionDelivery: { state: "pending" as const, observedByRunId: null },
          },
        })),
      });
      const childRun = (yield* orchestrator.getThreadProjection(child.childThreadId)).runs.find(
        (run) => run.id === child.childRunId,
      )!;
      const commandId = CommandId.make("cancel-finished-child");
      const commitCommand = eventSink.commitCommand;
      let providerFinished = false;
      {
        using _finish = duringRace(eventSink, "commitCommand", (input) =>
          Effect.gen(function* () {
            if (input.commandId === commandId && !providerFinished) {
              // The provider commits without the child command lock after Stop planned its write.
              assert.isDefined(input.validatePlan);
              providerFinished = true;
              yield* eventSink.write({
                events: [
                  {
                    id: EventId.make("event:child-finishes-before-stop-commits"),
                    type: "run.updated",
                    threadId: child.childThreadId,
                    runId: childRun.id,
                    occurredAt: now,
                    payload: { ...childRun, status: "completed", completedAt: now },
                  },
                ],
              });
            }
            return yield* commitCommand(input);
          }),
        );
        yield* orchestrator.cancelDelegatedTask({
          parentThreadId: threadId,
          taskId: child.taskId,
          command: {
            type: "thread.stop",
            commandId,
            threadId: child.childThreadId,
            stopDelegatedTasks: false,
          },
          stopDescendants: () => Effect.void,
        });
      }
      assert.isTrue(providerFinished);
      const { subagents } = yield* orchestrator.getThreadProjection(threadId);
      const earlierReport = subagents.find((row) => row.id === older);
      assert.equal(earlierReport?.completionDelivery?.state, "disposed");
      assert.equal(earlierReport?.result, "Prior report 0");
      const lastReport = subagents.find((row) => row.id === latest);
      assert.isDefined(lastReport);
      assert.equal(lastReport?.completionDelivery?.state, "disposed");
      const task = subagents.find((row) => row.id === child.taskId);
      assert.equal(task?.status, "completed");
      assert.notEqual(task?.completionDelivery?.state, "disposed");
      assert.equal(
        task?.result,
        `Child task completed without an assistant result.\n\n${stopReason}`,
      );
      assert.isUndefined(task?.cancelledRunId);

      // Codex 0.169 reports a hook-stopped turn as interrupted; its reason is the interrupt result.
      const interrupted = yield* seedRestartCancelledChild({
        parentThreadId: threadId,
        projectId,
        parentRunId: runId,
        rootNodeId,
        name: "cancel-finished-interrupted-child",
        completionWake: "always",
        continuationPending: false,
        runStatus: "interrupted",
        now,
      });
      yield* eventSink.write({
        commandId: CommandId.make("command:cancel-finished-interrupted-child:result"),
        events: [
          {
            id: EventId.make("event:cancel-finished-interrupted-child:result"),
            type: "turn-item.updated",
            threadId: interrupted.childThreadId,
            runId: interrupted.childRunId,
            nodeId: rootNodeId,
            providerInstanceId: modelSelection.instanceId,
            occurredAt: now,
            payload: {
              id: IdAllocator.derive.runSignalTurnItem({
                runId: interrupted.childRunId,
                signal: "interrupt-result",
              }),
              type: "run_interrupt_result",
              threadId: interrupted.childThreadId,
              runId: interrupted.childRunId,
              nodeId: rootNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 98,
              status: "interrupted",
              title: "Interrupted",
              startedAt: now,
              completedAt: now,
              updatedAt: now,
              message: stopReason,
            },
          },
        ],
      });
      yield* orchestrator.cancelDelegatedTask({
        parentThreadId: threadId,
        taskId: interrupted.taskId,
        command: {
          type: "thread.stop",
          commandId: CommandId.make("cancel-finished-interrupted-child"),
          threadId: interrupted.childThreadId,
          stopDelegatedTasks: false,
        },
        stopDescendants: () => Effect.void,
      });
      const interruptedTask = (yield* orchestrator.getThreadProjection(threadId)).subagents.find(
        (row) => row.id === interrupted.taskId,
      );
      assert.equal(
        interruptedTask?.result,
        `Child task ended with status interrupted.\n\n${stopReason}`,
      );
    }),
  );
});

// A parent waited on two local delegates forever. Each child had completed run 1 and then
// had only a queued inboxOnly FYI with no timer. The FYI read as work, and startup recovery skipped
// the child because its latest run was queued. Reconcile command ids keep the live run reaction off,
// so recovery alone has to settle this stuck state, as it does after a restart.
it.layer(layerTest)("unread FYIs at delegated completion", (it) => {
  it.effect("startup recovery settles children whose only queued runs are unread FYIs", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("thread:fyi-completion-parent");
      const projectId = ProjectId.make("project:fyi-completion-parent");
      const runId = RunId.make("run:fyi-completion-parent");
      const rootNodeId = NodeId.make("node:fyi-completion-root");
      yield* seedParentWithTerminalTask({
        threadId,
        projectId,
        runId,
        rootNodeId,
        taskId: NodeId.make("node:fyi-completion-earlier"),
        deliveryState: "acknowledged",
        parentRunStatus: "completed",
        now,
      });
      const seedChild = Effect.fn(function* (
        name: string,
        fyis: ReadonlyArray<Partial<OrchestrationV2Run>>,
      ) {
        const child = yield* seedRestartCancelledChild({
          parentThreadId: threadId,
          projectId,
          parentRunId: runId,
          rootNodeId,
          name,
          completionWake: "settled_only",
          continuationPending: false,
          runStatus: "completed",
          now,
        });
        yield* eventSink.write({
          commandId: reconcileCommandId(`${name}-fyis`),
          events: [
            {
              id: EventId.make(`event:${name}:reply`),
              type: "message.updated",
              threadId: child.childThreadId,
              runId: child.childRunId,
              occurredAt: now,
              payload: {
                id: MessageId.make(`message:${name}:reply`),
                threadId: child.childThreadId,
                runId: child.childRunId,
                nodeId: null,
                role: "assistant",
                text: `${name} reply`,
                attachments: [],
                streaming: false,
                createdBy: "agent",
                creationSource: "server",
                createdAt: now,
                updatedAt: now,
              },
            },
            ...fyis.map((fyi, index) => {
              const event = runEvent({
                threadId: child.childThreadId,
                runId: RunId.make(`run:${name}:fyi-${index}`),
                ordinal: index + 2,
                status: "queued",
                now,
              });
              return {
                ...event,
                payload: {
                  ...event.payload,
                  startedAt: null,
                  completedAt: null,
                  inboxOnly: true as const,
                  ...fyi,
                },
              };
            }),
          ],
        });
        return child;
      });
      const flushAt = DateTime.add(now, { hours: 1 });
      const timed = yield* seedChild("fyi-timed", [{ inboxFlushAt: flushAt }]);
      // More unread FYIs than the bounded control read's window of finished runs.
      const many = yield* seedChild(
        "fyi-many",
        Array.from({ length: 25 }, () => ({})),
      );
      // An FYI a turn already took leaves its run cancelled before it started.
      const consumed = yield* seedChild("fyi-consumed", [
        { status: "cancelled", completedAt: now },
      ]);
      // A delivery that may have reached the provider is still the child's work.
      const uncertain = yield* seedChild("fyi-uncertain", [{ deliveryUncertain: true }]);
      const children = [timed, many, consumed, uncertain];
      const runsBefore = yield* Effect.forEach(children, (child) =>
        orchestrator.getThreadProjection(child.childThreadId).pipe(Effect.map((p) => p.runs)),
      );

      // Recovery may run on every start; a second pass must not report or wake again.
      yield* orchestrator.recoverDelegatedTasks;
      yield* orchestrator.recoverDelegatedTasks;

      const parent = yield* orchestrator.getThreadProjection(threadId);
      const task = (child: { readonly taskId: NodeId }) =>
        parent.subagents.find((candidate) => candidate.id === child.taskId)!;
      // The result stays the child's verbatim reply; the count is the envelope's.
      assert.deepInclude(task(timed), {
        status: "completed",
        result: "fyi-timed reply",
        unreadFyiCount: 1,
      });
      assert.deepInclude(task(many), {
        status: "completed",
        result: "fyi-many reply",
        unreadFyiCount: 25,
      });
      assert.equal(task(consumed).status, "completed");
      assert.isUndefined(task(consumed).unreadFyiCount);
      assert.equal(task(uncertain).status, "running");
      assert.isNull(task(uncertain).result);
      for (const child of children) {
        assert.lengthOf(
          parent.contextTransfers.filter(
            (transfer) =>
              transfer.type === "subagent_result" &&
              transfer.sourceThreadId === child.childThreadId,
          ),
          child === uncertain ? 0 : 1,
          child.childThreadId,
        );
      }
      // One wake reports every settled task.
      const delivery = parent.runs.find((candidate) => candidate.id === runId)!.delegatedCompletion!
        .delivery!;
      assert.sameMembers([...delivery.taskIds], [timed.taskId, many.taskId, consumed.taskId]);
      // The FYIs stay unread and unstarted, and the timed one keeps its deadline.
      for (const [index, child] of children.entries()) {
        assert.deepEqual(
          (yield* orchestrator.getThreadProjection(child.childThreadId)).runs,
          runsBefore[index],
          child.childThreadId,
        );
      }

      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("command:fyi-completion-delivery"),
        threadId,
        messageId: delivery.messageId,
        text: "Delegated task finished.",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
        delegatedCompletion: {
          parentRunId: runId,
          generation: delivery.generation,
          taskIds: delivery.taskIds,
        },
      });
      const text =
        (yield* orchestrator.getThreadProjection(threadId)).messages.find(
          (message) => message.id === delivery.messageId,
        )?.text ?? "";
      assert.include(
        text,
        `[completed; the child had 1 unread FYI in its inbox at completion] in child thread ${timed.childThreadId} (…${timed.taskId.slice(-4)}):\nfyi-timed reply`,
      );
      assert.include(
        text,
        `[completed; the child had 25 unread FYIs in its inbox at completion] in child thread ${many.childThreadId} (…${many.taskId.slice(-4)}):\nfyi-many reply`,
      );
      assert.include(
        text,
        `[completed] in child thread ${consumed.childThreadId} (…${consumed.taskId.slice(-4)}):\nfyi-consumed reply`,
      );
    }),
  );
});

// Dec 2026 incident: a child compacted itself while its original task waited on a subagent.
// The original task then reported the wake of a subagent its follow-up had started. That left
// the follow-up running forever and held every settled task above it.
it.layer(layerTest)("follow-up ownership after compact-and-send", (it) => {
  const assistant = (threadId: ThreadId, runId: RunId, text: string, now: DateTime.Utc) => ({
    id: EventId.make(`event:${runId}:assistant`),
    type: "message.updated" as const,
    threadId,
    runId,
    occurredAt: now,
    payload: {
      id: MessageId.make(`message:${runId}:assistant`),
      threadId,
      runId,
      nodeId: null,
      role: "assistant" as const,
      text,
      attachments: [],
      streaming: false,
      createdBy: "agent" as const,
      creationSource: "server" as const,
      createdAt: now,
      updatedAt: now,
    },
  });
  it.effect(
    "a restart keeps the primary wake owner even with another completion in the batch",
    () =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread:ownership");
        const task = NodeId.make("node:followup");
        const makeRun = (ordinal: number) =>
          runEvent({
            threadId,
            runId: RunId.make(`run:ownership-${ordinal}`),
            ordinal,
            status: "completed",
            now,
          }).payload;
        const original = makeRun(1);
        const tagged = { ...makeRun(2), delegatedTaskId: task };
        const wake = makeRun(3);
        const resumed = { ...makeRun(4), restartContinuationOfRunId: wake.id };
        const projection = {
          runs: [original, tagged, wake, resumed],
          messages: [
            {
              ...wakeMessage(threadId, original.id, tagged.id, [task], now).payload,
              id: MessageId.make("message:steered"),
            },
            wakeMessage(threadId, wake.id, tagged.id, [task], now).payload,
            {
              ...wakeMessage(threadId, wake.id, original.id, [task], now).payload,
              id: MessageId.make("message:batched"),
            },
          ],
        };
        assert.deepEqual(
          delegatedTaskRuns(projection, task).map((run) => run.id),
          [tagged.id, wake.id, resumed.id],
        );
      }),
  );
  const grandchildEvent = (
    threadId: ThreadId,
    runId: RunId,
    id: NodeId,
    now: DateTime.Utc,
    observedByRunId?: RunId,
  ) => ({
    id: EventId.make(`event:${id}:${observedByRunId === undefined ? "running" : "done"}`),
    type: "subagent.updated" as const,
    threadId,
    runId,
    nodeId: id,
    driver,
    providerInstanceId: modelSelection.instanceId,
    occurredAt: now,
    payload: {
      id,
      threadId,
      runId,
      parentNodeId: NodeId.make(`${id}:root`),
      origin: "app_owned" as const,
      createdBy: "agent" as const,
      driver,
      providerInstanceId: modelSelection.instanceId,
      providerThreadId: null,
      childThreadId: ThreadId.make(`thread:${id}`),
      nativeTaskRef: null,
      prompt: "Do the step.",
      title: null,
      model: null,
      completionWake: "always" as const,
      ...(observedByRunId === undefined
        ? { status: "running" as const, result: null, completedAt: null }
        : {
            status: "completed" as const,
            result: "step done",
            completionDelivery: { state: "acknowledged" as const, observedByRunId },
            completedAt: now,
          }),
      startedAt: now,
      updatedAt: now,
    },
  });

  it.effect.each([true, false])(
    "a self-compacted follow-up keeps its own wake (descendant: %s)",
    (descendant) =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const now = yield* DateTime.now;
        const name = `self-compact-${descendant}`;
        const parentThreadId = ThreadId.make(`thread:${name}-parent`);
        const parentRunId = RunId.make(`run:${name}-parent`);
        const rootNodeId = NodeId.make(`node:${name}-parent`);
        yield* seedParentWithTerminalTask({
          threadId: parentThreadId,
          projectId: ProjectId.make(`project:${name}`),
          runId: parentRunId,
          rootNodeId,
          taskId: NodeId.make(`node:${name}-seed`),
          deliveryState: "acknowledged",
          now,
        });
        const child = yield* seedRestartCancelledChild({
          parentThreadId,
          projectId: ProjectId.make(`project:${name}`),
          parentRunId,
          rootNodeId,
          name: `${name}-child`,
          notifyParent: "settled",
          completionWake: "always",
          continuationPending: false,
          runStatus: "completed",
          now,
        });
        const childThreadId = child.childThreadId;
        // The original task's own subagent keeps it open through the follow-up.
        const originalGrandchild = NodeId.make(`node:${name}-original-grandchild`);
        yield* eventSink.write({
          commandId: reconcileCommandId(`${name}-original-turn`),
          events: [
            assistant(childThreadId, child.childRunId, "ORIGINAL RESULT", now),
            grandchildEvent(childThreadId, child.childRunId, originalGrandchild, now),
          ],
        });
        yield* orchestrator.recoverDelegatedTasks;
        const tasks = () =>
          orchestrator
            .getThreadProjection(parentThreadId)
            .pipe(Effect.map((projection) => projection.subagents));
        assert.isNull((yield* tasks()).find((task) => task.id === child.taskId)?.result ?? null);

        // The child compacts its own thread and continues: a follow-up task with its compaction.
        const sendId = MessageId.make(`message:${name}-self-send`);
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "agent",
          creationSource: "mcp",
          commandId: CommandId.make(`command:${name}-self-send`),
          threadId: childThreadId,
          senderThreadId: childThreadId,
          messageId: sendId,
          text: "Continue after compacting.",
          attachments: [],
          compactFirst: true,
          modelSelection,
          dispatchMode: { type: "queue_after_active" },
        });
        const childRuns = () =>
          orchestrator
            .getThreadProjection(childThreadId)
            .pipe(Effect.map((projection) => projection.runs));
        const compaction = (yield* childRuns()).find(
          (run) => run.userMessageId === MessageId.make(`${sendId}:compact`),
        )!;
        yield* eventSink.write({
          events: [
            {
              id: EventId.make(`event:${name}-compaction-ended`),
              type: "run.updated",
              threadId: childThreadId,
              runId: compaction.id,
              occurredAt: now,
              payload: { ...compaction, status: "completed", startedAt: now, completedAt: now },
            },
            {
              id: EventId.make(`event:${name}-compaction-item`),
              type: "turn-item.updated",
              threadId: childThreadId,
              runId: compaction.id,
              occurredAt: now,
              payload: {
                id: TurnItemId.make(`item:${name}-compaction`),
                type: "compaction",
                threadId: childThreadId,
                runId: compaction.id,
                nodeId: compaction.rootNodeId,
                providerThreadId: compaction.providerThreadId,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1,
                driver,
                status: "completed",
                title: "Compaction result",
                startedAt: now,
                completedAt: now,
                updatedAt: now,
              },
            },
          ],
        });
        yield* orchestrator.resumeQueuedRuns;
        const continuation = (yield* childRuns()).find((run) => run.userMessageId === sendId)!;
        assert.equal(continuation.ordinal, compaction.ordinal + 1);
        const followupId = continuation.delegatedTaskId!;
        assert.isDefined(followupId);
        const followupGrandchild = NodeId.make(`node:${name}-followup-grandchild`);
        yield* eventSink.write({
          commandId: reconcileCommandId(`${name}-continuation-ended`),
          events: [
            ...(descendant
              ? [grandchildEvent(childThreadId, continuation.id, followupGrandchild, now)]
              : []),
            assistant(childThreadId, continuation.id, "CONTINUATION RESULT", now),
            {
              id: EventId.make(`event:${name}-continuation-ended`),
              type: "run.updated",
              threadId: childThreadId,
              runId: continuation.id,
              occurredAt: now,
              payload: {
                ...continuation,
                status: "completed",
                startedAt: continuation.startedAt ?? now,
                completedAt: now,
              },
            },
          ],
        });
        yield* orchestrator.recoverDelegatedTasks;

        // Each subagent's wake ends in its own untagged run, the original's first.
        const wakes = [
          { parentRunId: child.childRunId, grandchild: originalGrandchild, text: "ORIGINAL WAKE" },
          ...(descendant
            ? [
                {
                  parentRunId: continuation.id,
                  grandchild: followupGrandchild,
                  text: "FOLLOW-UP WAKE",
                },
              ]
            : []),
        ];
        for (const [index, wake] of wakes.entries()) {
          const wakeRunId = RunId.make(`run:${name}-wake-${index}`);
          const ordinal = continuation.ordinal + 1 + index;
          yield* eventSink.write({
            commandId: reconcileCommandId(`${name}-wake-${index}`),
            events: [
              grandchildEvent(childThreadId, wake.parentRunId, wake.grandchild, now, wakeRunId),
              wakeMessage(childThreadId, wakeRunId, wake.parentRunId, [wake.grandchild], now),
              runEvent({
                threadId: childThreadId,
                runId: wakeRunId,
                ordinal,
                status: "running",
                now,
              }),
            ],
          });
          yield* orchestrator.recoverDelegatedTasks;
          yield* eventSink.write({
            commandId: reconcileCommandId(`${name}-wake-${index}-ended`),
            events: [
              assistant(childThreadId, wakeRunId, wake.text, now),
              runEvent({
                threadId: childThreadId,
                runId: wakeRunId,
                ordinal,
                status: "completed",
                now,
              }),
            ],
          });
          yield* orchestrator.recoverDelegatedTasks;
        }

        const afterWakes = yield* tasks();
        assert.equal(
          afterWakes.find((task) => task.id === child.taskId)?.result,
          "ORIGINAL WAKE",
          "the original task reported a run its follow-up owns",
        );
        assert.equal(
          afterWakes.find((task) => task.id === followupId)?.result,
          descendant ? "FOLLOW-UP WAKE" : "CONTINUATION RESULT",
        );

        // A later follow-up from the parent reports its own turn.
        const laterId = MessageId.make(`message:${name}-later`);
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "agent",
          creationSource: "mcp",
          commandId: CommandId.make(`command:${name}-later`),
          threadId: childThreadId,
          senderThreadId: parentThreadId,
          messageId: laterId,
          text: "One more thing.",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
        });
        const later = (yield* childRuns()).find((run) => run.userMessageId === laterId)!;
        assert.isDefined(later.delegatedTaskId);
        yield* eventSink.write({
          commandId: reconcileCommandId(`${name}-later-ended`),
          events: [
            assistant(childThreadId, later.id, "LATER RESULT", now),
            {
              id: EventId.make(`event:${name}-later-ended`),
              type: "run.updated",
              threadId: childThreadId,
              runId: later.id,
              occurredAt: now,
              payload: { ...later, status: "completed", startedAt: now, completedAt: now },
            },
          ],
        });
        yield* orchestrator.recoverDelegatedTasks;
        yield* orchestrator.recoverDelegatedTasks;

        const settled = yield* tasks();
        const resultOf = (id: NodeId) => settled.find((task) => task.id === id);
        assert.equal(resultOf(followupId)?.status, "completed");
        assert.equal(resultOf(later.delegatedTaskId!)?.result, "LATER RESULT");
        const transfers = (yield* orchestrator.getThreadProjection(parentThreadId)).contextTransfers
          .filter((transfer) => transfer.type === "subagent_result")
          .map((transfer) => transfer.sourcePoint.runId);
        assert.equal(transfers.length, 3);
        assert.equal(new Set(transfers).size, 3);
      }),
  );

  it.effect.each([
    {
      variant: "own-owner",
      sameParentRun: false,
      claimed: "delivered",
      originalOutsideWindow: false,
    },
    {
      variant: "shared-owner",
      sameParentRun: true,
      claimed: "delivered",
      originalOutsideWindow: false,
    },
    {
      variant: "acknowledged",
      sameParentRun: false,
      claimed: "acknowledged",
      originalOutsideWindow: false,
    },
    {
      variant: "old-original",
      sameParentRun: false,
      claimed: "delivered",
      originalOutsideWindow: true,
    },
  ] as const)(
    "settles a follow-up whose run the original task reported, and the tasks it held ($variant)",
    ({ variant, sameParentRun, claimed, originalOutsideWindow }) =>
      Effect.gen(function* () {
        const name = `misreported-${variant}`;
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const now = yield* DateTime.now;
        const projectId = ProjectId.make(`project:${name}`);
        const rootThreadId = ThreadId.make(`thread:${name}-root`);
        const rootRunId = RunId.make(`run:${name}-root`);
        const rootNodeId = NodeId.make(`node:${name}-root`);
        yield* seedParentWithTerminalTask({
          threadId: rootThreadId,
          projectId,
          runId: rootRunId,
          rootNodeId,
          taskId: NodeId.make(`node:${name}-seed`),
          deliveryState: "acknowledged",
          now,
        });
        // The outer child finished its original task; a follow-up from the root then ran there.
        const outer = yield* seedRestartCancelledChild({
          parentThreadId: rootThreadId,
          projectId,
          parentRunId: rootRunId,
          rootNodeId,
          name: `${name}-outer`,
          notifyParent: "settled",
          completionWake: "always",
          continuationPending: false,
          runStatus: "completed",
          now,
        });
        yield* orchestrator.recoverDelegatedTasks;
        const outerSendId = MessageId.make(`message:${name}-outer-send`);
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "agent",
          creationSource: "mcp",
          commandId: CommandId.make(`command:${name}-outer-send`),
          threadId: outer.childThreadId,
          senderThreadId: rootThreadId,
          messageId: outerSendId,
          text: "Follow up.",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
        });
        const outerRun = (yield* orchestrator.getThreadProjection(outer.childThreadId)).runs.find(
          (run) => run.userMessageId === outerSendId,
        )!;
        const outerFollowupId = outerRun.delegatedTaskId!;
        assert.isDefined(outerFollowupId);

        // The leaf under the outer child, in the state the misreport left on disk.
        const leaf = yield* seedRestartCancelledChild({
          parentThreadId: outer.childThreadId,
          projectId,
          parentRunId: outer.childRunId,
          rootNodeId: NodeId.make(`node:${name}-outer-root`),
          name: `${name}-leaf`,
          notifyParent: "settled",
          completionWake: "always",
          continuationPending: false,
          runStatus: "completed",
          now,
        });
        const leafThreadId = leaf.childThreadId;
        const compactionMessageId = MessageId.make(`message:${name}-leaf-send:compact`);
        const compactionRunId = RunId.make(`run:${name}-leaf-compaction`);
        const continuationRunId = RunId.make(`run:${name}-leaf-continuation`);
        const wakeRunId = RunId.make(`run:${name}-leaf-wake`);
        const leafFollowupId = NodeId.make(`node:${name}-leaf-followup`);
        const grandchildId = NodeId.make(`node:${name}-leaf-grandchild`);
        // The original task and the follow-up may share their owner run on the outer child.
        const leafFollowupOwner = sameParentRun ? outer.childRunId : outerRun.id;
        const leafTask = (yield* orchestrator.getThreadProjection(
          outer.childThreadId,
        )).subagents.find((task) => task.id === leaf.taskId)!;
        const continuation = runEvent({
          threadId: leafThreadId,
          runId: continuationRunId,
          ordinal: 3,
          status: "completed",
          userMessageId: MessageId.make(`message:${name}-leaf-send`),
          now,
        });
        yield* eventSink.write({
          commandId: reconcileCommandId(`${name}-leaf-history`),
          events: [
            assistant(leafThreadId, leaf.childRunId, "ORIGINAL RESULT", now),
            runEvent({
              threadId: leafThreadId,
              runId: compactionRunId,
              ordinal: 2,
              status: "completed",
              userMessageId: compactionMessageId,
              now,
            }),
            {
              ...continuation,
              payload: {
                ...continuation.payload,
                delegatedTaskId: leafFollowupId,
                afterCompactionMessageId: compactionMessageId,
              },
            },
            assistant(leafThreadId, continuationRunId, "CONTINUATION RESULT", now),
            grandchildEvent(leafThreadId, continuationRunId, grandchildId, now, wakeRunId),
            wakeMessage(leafThreadId, wakeRunId, continuationRunId, [grandchildId], now),
            runEvent({
              threadId: leafThreadId,
              runId: wakeRunId,
              ordinal: 4,
              status: "completed",
              now,
            }),
            assistant(leafThreadId, wakeRunId, "FOLLOW-UP WAKE", now),
            // Later sends pushed the original task's run out of the control read's window.
            ...(originalOutsideWindow
              ? Array.from({ length: 25 }, (_, index) =>
                  runEvent({
                    threadId: leafThreadId,
                    runId: RunId.make(`run:${name}-leaf-later-${index}`),
                    ordinal: 5 + index,
                    status: "completed",
                    now: DateTime.add(now, { seconds: index + 1 }),
                  }),
                )
              : []),
            {
              id: EventId.make(`event:${name}-leaf-original`),
              type: "subagent.updated",
              threadId: outer.childThreadId,
              runId: outer.childRunId,
              nodeId: leaf.taskId,
              driver,
              providerInstanceId: modelSelection.instanceId,
              occurredAt: now,
              payload: {
                ...leafTask,
                status: "completed",
                result: "FOLLOW-UP WAKE",
                completionDelivery: {
                  state: claimed,
                  observedByRunId: claimed === "acknowledged" ? outer.childRunId : null,
                },
                completedAt: now,
                updatedAt: now,
              },
            },
            {
              id: EventId.make(`event:${name}-leaf-transfer`),
              type: "context-transfer.created",
              threadId: outer.childThreadId,
              runId: outer.childRunId,
              occurredAt: now,
              payload: {
                id: ContextTransferId.make(`transfer:${name}-leaf`),
                type: "subagent_result",
                sourceThreadId: leafThreadId,
                targetThreadId: outer.childThreadId,
                sourcePoint: { threadId: leafThreadId, runId: wakeRunId },
                basePoint: null,
                sourceProviderInstanceId: modelSelection.instanceId,
                targetProviderInstanceId: modelSelection.instanceId,
                targetRunId: outer.childRunId,
                status: "consumed",
                resolution: null,
                createdBy: "system",
                error: null,
                createdAt: now,
                updatedAt: now,
                consumedAt: now,
              },
            },
            {
              id: EventId.make(`event:${name}-leaf-followup`),
              type: "subagent.updated",
              threadId: outer.childThreadId,
              runId: leafFollowupOwner,
              nodeId: leafFollowupId,
              driver,
              providerInstanceId: modelSelection.instanceId,
              occurredAt: now,
              payload: {
                ...leafTask,
                id: leafFollowupId,
                runId: leafFollowupOwner,
                prompt: "Continue after compacting.",
                status: "running",
                result: null,
                completionDelivery: { state: "pending", observedByRunId: null },
                completedAt: null,
                updatedAt: now,
              },
            },
          ],
        });
        // The outer follow-up's turn ended long ago, far outside the control read's run window.
        yield* eventSink.write({
          commandId: reconcileCommandId(`${name}-outer-history`),
          events: [
            assistant(outer.childThreadId, outerRun.id, "OUTER RESULT", now),
            {
              id: EventId.make(`event:${name}-outer-run`),
              type: "run.updated",
              threadId: outer.childThreadId,
              runId: outerRun.id,
              occurredAt: now,
              payload: { ...outerRun, status: "completed", startedAt: now, completedAt: now },
            },
            ...Array.from({ length: 25 }, (_, index) =>
              runEvent({
                threadId: outer.childThreadId,
                runId: RunId.make(`run:${name}-outer-later-${index}`),
                ordinal: outerRun.ordinal + 1 + index,
                status: "completed",
                now: DateTime.add(now, { seconds: index + 1 }),
              }),
            ),
          ],
        });
        const transfersInto = (threadId: ThreadId) =>
          orchestrator
            .getThreadProjection(threadId)
            .pipe(
              Effect.map((projection) =>
                projection.contextTransfers.filter(
                  (transfer) =>
                    transfer.type === "subagent_result" && transfer.targetThreadId === threadId,
                ),
              ),
            );
        const leafTransfers = (yield* transfersInto(outer.childThreadId)).length;
        const rootTransfers = (yield* transfersInto(rootThreadId)).length;
        const outerRuns = (yield* orchestrator.getThreadProjection(outer.childThreadId)).runs
          .length;

        for (const pass of [1, 2]) {
          yield* orchestrator.recoverDelegatedTasks;
          const outerTasks = (yield* orchestrator.getThreadProjection(outer.childThreadId))
            .subagents;
          const leafFollowup = outerTasks.find((task) => task.id === leafFollowupId);
          assert.equal(leafFollowup?.status, "completed", `pass ${pass}`);
          assert.equal(leafFollowup?.result, "FOLLOW-UP WAKE");
          // Its result already reached the outer child; no second transfer or wake.
          assert.deepEqual(leafFollowup?.completionDelivery, {
            state: "delivered",
            observedByRunId: null,
          });
          assert.equal((yield* transfersInto(outer.childThreadId)).length, leafTransfers);
          assert.equal(
            (yield* orchestrator.getThreadProjection(outer.childThreadId)).runs.length,
            outerRuns,
          );
          assert.equal(
            outerTasks.find((task) => task.id === leaf.taskId)?.result,
            "FOLLOW-UP WAKE",
          );
          // Released from the leaf, the outer follow-up reports its own turn once.
          const outerFollowup = (yield* orchestrator.getThreadProjection(
            rootThreadId,
          )).subagents.find((task) => task.id === outerFollowupId);
          assert.equal(outerFollowup?.status, "completed");
          assert.equal(outerFollowup?.result, "OUTER RESULT");
          const intoRoot = yield* transfersInto(rootThreadId);
          assert.equal(intoRoot.length, rootTransfers + 1);
          assert.equal(intoRoot.at(-1)?.sourcePoint.runId, outerRun.id);
        }
      }),
  );
});
