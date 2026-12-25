import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  ProviderTurnId,
  RuntimeRequestId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ServerCommand,
  OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const parentThreadId = ThreadId.make("thread:question-parent");
const childThreadId = ThreadId.make("thread:question-child");
const taskId = NodeId.make("node:question-task");
const requestId = RuntimeRequestId.make("request:question");

// The upstream reactor's notice, captured before a concurrent Stop or disposal.
const questionNotification = (
  threadId: ThreadId,
  task: OrchestrationV2Subagent,
  childThreadId: ThreadId,
  request: { requestId: RuntimeRequestId },
) =>
  ({
    type: "message.dispatch",
    commandId: CommandId.make(`server:delegated-task-question:${threadId}:${request.requestId}`),
    threadId,
    messageId: MessageId.make(`message:delegated-task-question:${threadId}:${request.requestId}`),
    text: `Read it with t3_pending_request_read using threadId ${childThreadId} and requestId ${request.requestId}.`,
    notification: {
      source: { kind: "delegated_task", taskIds: [task.id], childThreadId },
      outcome: "updated",
      summary: "Delegated task has a question",
    },
    attachments: [],
    dispatchMode: { type: "queue_after_active" },
    createdBy: "agent",
    creationSource: "server",
  }) satisfies OrchestrationV2ServerCommand;

const driver = ProviderDriverKind.make("codex");
const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "test-model" };

it.effect.each([
  {
    interruptsTools: false,
    stop: false,
    boundary: false,
    label: "steers a question into a running parent turn",
  },
  {
    interruptsTools: true,
    stop: false,
    boundary: false,
    label: "queues and deduplicates retryable questions",
  },
  {
    interruptsTools: true,
    stop: true,
    boundary: false,
    label: "Stop drops question notices from earlier cohorts",
  },
  {
    interruptsTools: true,
    stop: false,
    boundary: true,
    label: "joins a question to the running parent turn at its tool boundary",
  },
])("$label", ({ interruptsTools, stop, boundary }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const cwd = yield* checkpointWorkspace(
        `delegated-question-${interruptsTools}-${stop}-${boundary}`,
      );
      const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
      const started: Array<ProviderAdapter.ProviderAdapterTurnInput> = [];
      const steered: Array<string> = [];
      const capabilities = {
        ...CodexProviderCapabilities,
        turns: {
          ...CodexProviderCapabilities.turns,
          supportsActiveSteering: true,
          activeSteeringInterruptsTools: interruptsTools,
        },
      };
      const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
        instanceId,
        driver,
        getCapabilities: () => Effect.succeed(capabilities),
        planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
        openSession: (input) =>
          Effect.gen(function* () {
            const now = yield* DateTime.now;
            return {
              instanceId,
              driver,
              providerSessionId: input.providerSessionId,
              providerSession: {
                id: input.providerSessionId,
                driver,
                providerInstanceId: instanceId,
                status: "ready",
                cwd,
                model: modelSelection.model,
                capabilities,
                createdAt: now,
                updatedAt: now,
                lastError: null,
              },
              events: Stream.fromQueue(events),
              ensureThread: ({ threadId }) =>
                Effect.succeed({
                  id: ProviderThreadId.make(`provider-thread:${threadId}`),
                  driver,
                  providerInstanceId: instanceId,
                  providerSessionId: input.providerSessionId,
                  appThreadId: threadId,
                  ownerNodeId: null,
                  nativeThreadRef: { driver, nativeId: "native-thread", strength: "strong" },
                  nativeConversationHeadRef: null,
                  status: "idle",
                  firstRunOrdinal: null,
                  lastRunOrdinal: null,
                  handoffIds: [],
                  forkedFrom: null,
                  createdAt: now,
                  updatedAt: now,
                }),
              resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
              startTurn: (turn) =>
                Effect.gen(function* () {
                  started.push(turn);
                  yield* Queue.offer(events, {
                    type: "provider_turn.updated",
                    driver,
                    providerTurn: {
                      id: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
                      providerThreadId: turn.providerThread.id,
                      nodeId: turn.rootNodeId,
                      runAttemptId: turn.attemptId,
                      nativeTurnRef: {
                        driver,
                        nativeId: `native:${turn.attemptId}`,
                        strength: "strong",
                      },
                      ordinal: turn.providerTurnOrdinal,
                      status: "running",
                      startedAt: now,
                      completedAt: null,
                    },
                  });
                }),
              steerTurn: (turn) =>
                Effect.sync(() => {
                  steered.push(turn.message.text);
                }),
              interruptTurn: () => Effect.void,
              respondToRuntimeRequest: () => Effect.void,
              readThreadSnapshot: () => Effect.die("unused"),
              rollbackThread: () => Effect.die("unused"),
              forkThread: () => Effect.die("unused"),
            };
          }),
      };
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const sink = yield* EventSink.EventSinkV2;
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create"),
          threadId: parentThreadId,
          projectId: ProjectId.make("project:delegated-question"),
          title: "Parent",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
          createdBy: "user",
          creationSource: "web",
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("first"),
          threadId: parentThreadId,
          messageId: MessageId.make("message:first"),
          text: "first",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        const running = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event: OrchestrationV2DomainEvent) =>
              event.type === "provider-turn.updated" && event.payload.status === "running",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* worker.drain();
        yield* Fiber.join(running);
        const first = started[0]!;
        const now = yield* DateTime.now;
        const delegated: OrchestrationV2Subagent = {
          id: taskId,
          threadId: parentThreadId,
          runId: first.runId,
          parentNodeId: first.rootNodeId,
          origin: "app_owned",
          createdBy: "agent",
          driver,
          providerInstanceId: instanceId,
          providerThreadId: null,
          childThreadId,
          nativeTaskRef: null,
          prompt: "Fix the bug.",
          title: "Bug fix",
          model: null,
          completionWake: "always",
          status: "running",
          result: null,
          startedAt: now,
          completedAt: null,
          updatedAt: now,
        };
        yield* sink.write({
          events: [
            {
              id: EventId.make("event:question-task"),
              type: "subagent.updated",
              threadId: parentThreadId,
              runId: first.runId,
              nodeId: taskId,
              occurredAt: now,
              payload: delegated,
            },
          ],
        });

        const seedQuestion = Effect.fn("DelegatedTaskQuestionDispatch.seedQuestion")(function* (
          childId: ThreadId,
          questionId: RuntimeRequestId,
        ) {
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make(`create:${childId}`),
            threadId: childId,
            projectId: ProjectId.make("project:delegated-question"),
            title: "Question child",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "agent",
            creationSource: "mcp",
          });
          yield* sink.write({
            events: [
              {
                id: EventId.make(`event:pending:${questionId}`),
                type: "runtime-request.updated",
                threadId: childId,
                occurredAt: now,
                payload: {
                  id: questionId,
                  nodeId: NodeId.make(`node:${questionId}`),
                  providerTurnId: null,
                  nativeRequestRef: null,
                  kind: "user_input",
                  status: "pending",
                  responseCapability: { type: "message" },
                  createdAt: now,
                  resolvedAt: null,
                },
              },
            ],
          });
        });
        yield* seedQuestion(childThreadId, requestId);

        const notice = questionNotification(parentThreadId, delegated, childThreadId, {
          requestId,
        });
        if (interruptsTools && !stop) {
          yield* sink.commitRejectedCommand({
            commandId: notice.commandId,
            threadId: parentThreadId,
            commandType: "message.dispatch",
            rejectedAt: now,
            error: "Thread has a pending merge-back transfer.",
          });
        }
        yield* orchestrator.dispatch(notice);
        yield* orchestrator.dispatch(notice);
        yield* worker.drain();

        const messageId = notice.messageId;
        const projection = yield* orchestrator.getThreadProjection(parentThreadId);
        assert.lengthOf(
          projection.messages.filter((message) => message.id === messageId),
          1,
        );
        // Either way the parent's running turn is never restarted for it.
        assert.lengthOf(started, 1);
        if (interruptsTools) {
          assert.lengthOf(steered, 0);
          assert.equal(
            projection.runs.find((run) => run.userMessageId === messageId)?.status,
            "queued",
          );
        } else {
          assert.lengthOf(steered, 1);
          assert.include(steered[0], "t3_pending_request_read");
          assert.equal(
            projection.messages.find((message) => message.id === messageId)?.runId,
            first.runId,
          );
        }

        if (boundary) {
          const queued = projection.runs.find((run) => run.userMessageId === messageId)!;
          const providerTurnId = projection.providerTurns.find(
            (turn) => turn.status === "running",
          )!.id;
          const offer = {
            type: "queued-message.promote-to-steer",
            threadId: parentThreadId,
            queuedRunId: queued.id,
            targetRunId: first.runId,
          } as const;
          yield* orchestrator.dispatch({
            ...offer,
            commandId: CommandId.make("offer-question-at-tool-boundary"),
            boundaryOffer: { id: "offer-question", step: "offer", providerTurnId },
          });
          yield* orchestrator.dispatch({
            ...offer,
            commandId: CommandId.make("receive-question-at-tool-boundary"),
            boundaryOffer: { id: "offer-question", step: "receipt" },
          });
          yield* worker.drain();
          assert.lengthOf(started, 1);
          assert.lengthOf(steered, 0);
        }
        const delivered = yield* orchestrator.getThreadProjection(parentThreadId);
        assert.deepEqual(
          delivered.messages.find((message) => message.id === messageId)?.notification,
          notice.notification,
        );
        if (!interruptsTools || boundary) {
          assert.equal(
            delivered.messages.find((message) => message.id === messageId)?.runId,
            first.runId,
          );
          assert.deepEqual(
            delivered.turnItems
              .filter((item) => item.type === "notification")
              .map(({ source, outcome, summary }) => ({ source, outcome, summary })),
            [notice.notification],
          );
          assert.isFalse(
            delivered.turnItems.some(
              (item) => item.type === "user_message" && item.messageId === messageId,
            ),
          );
        }

        let earlierMessageId: MessageId | undefined;
        if (stop) {
          // Stop must cover an earlier task's queued notice even when its
          // parent run is absent from the available records.
          const earlierChildThreadId = ThreadId.make("thread:earlier-question-child");
          const earlierTask: OrchestrationV2Subagent = {
            ...delegated,
            id: NodeId.make("node:earlier-question-task"),
            runId: RunId.make("run:earlier-parent"),
            childThreadId: earlierChildThreadId,
          };
          yield* sink.write({
            events: [
              {
                id: EventId.make("event:earlier-question-task"),
                type: "subagent.updated",
                threadId: parentThreadId,
                runId: earlierTask.runId!,
                nodeId: earlierTask.id,
                occurredAt: now,
                payload: earlierTask,
              },
            ],
          });
          const earlierNotice = questionNotification(
            parentThreadId,
            earlierTask,
            earlierChildThreadId,
            { requestId: RuntimeRequestId.make("request:earlier-question") },
          );
          earlierMessageId = earlierNotice.messageId;
          yield* seedQuestion(
            earlierChildThreadId,
            RuntimeRequestId.make("request:earlier-question"),
          );
          yield* orchestrator.dispatch(earlierNotice);
          yield* orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("stop-question-parent"),
            threadId: parentThreadId,
            runId: first.runId,
            reason: "User stopped the parent.",
            holdQueue: true,
          });
        } else {
          yield* orchestrator.dispatch({
            type: "delegated_task.completion-delivery.dispose",
            commandId: CommandId.make("drop-question-task"),
            parentThreadId,
            taskId,
          });
        }
        const dropped = yield* orchestrator.getThreadProjection(parentThreadId);
        if (interruptsTools && !boundary) {
          assert.equal(
            dropped.runs.find((run) => run.userMessageId === messageId)?.status,
            "cancelled",
          );
        }
        if (earlierMessageId !== undefined) {
          assert.equal(
            dropped.runs.find((run) => run.userMessageId === earlierMessageId)?.status,
            "cancelled",
          );
        }
        // An already-prepared relay dispatch cannot revive the dropped task.
        const lateNotice = questionNotification(parentThreadId, delegated, childThreadId, {
          requestId: RuntimeRequestId.make("request:late-question"),
        });
        // task_cancel can leave a cancelled task without disposing delivery yet.
        if (!stop) {
          yield* sink.write({
            events: [
              {
                id: EventId.make("event:cancelled-question-task"),
                type: "subagent.updated",
                threadId: parentThreadId,
                occurredAt: now,
                payload: { ...delegated, status: "cancelled", completedAt: now },
              },
            ],
          });
        }
        const skipped = yield* orchestrator.dispatch(lateNotice);
        assert.lengthOf(skipped.storedEvents, 0);
        assert.isFalse(
          (yield* orchestrator.getThreadProjection(parentThreadId)).messages.some(
            (message) => message.id === lateNotice.messageId,
          ),
        );
      }).pipe(
        Effect.provide(
          ProviderReplayHarness.layerWithRegistry(
            { name: `delegated-question-${interruptsTools}` },
            ProviderAdapterRegistry.layerSingle(adapter),
            { runEffectWorker: false },
          ),
        ),
      );
    }),
  ),
);
