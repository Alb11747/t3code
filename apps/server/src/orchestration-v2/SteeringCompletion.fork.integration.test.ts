import { selfSelection } from "./PendingSelection.fork.ts";
import { makeNode, makeTurnItem, turnItemUpdatedEvent } from "../../testkit/PersistenceFixtures.ts";
import { withSummary } from "./CompactionSummary.fork.ts";
import { ProviderSessionManagerV2 } from "./ProviderSessionManager.ts";
import { DispatchModeLimit } from "./DispatchModeLimit.ts";
import { startAccountNoticeId } from "./StartAccountNotice.fork.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as Tracer from "effect/Tracer";
import * as SqlClient from "effect/sql/SqlClient";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { AcpRequestError } from "effect-acp/errors";
import type { ChatAttachment } from "@t3tools/contracts/chatAttachment";
import type { OrchestrationV2Command } from "@t3tools/contracts/orchestrationV2";

import * as Layer from "effect/Layer";
import * as ThreadManagement from "./ThreadManagementService.ts";
import { assert, it } from "@effect/vitest";
import * as TestClock from "effect/testing/TestClock";
import {
  CheckpointScopeId,
  CommandId,
  ContextHandoffId,
  ContextTransferId,
  EnvironmentId,
  MessageId,
  RunId,
  EventId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RuntimeRequestId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ConversationMessage,
  OrchestrationV2ProviderTurn,
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import {
  expandAssistantCitationsForProvider,
  serializeAssistantCitation,
} from "@t3tools/shared/assistantCitations";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import { makeClaudeBoundaryReceiptRecovery } from "./ClaudeBoundaryReceipts.fork.ts";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import * as TurnItemPositionStore from "./TurnItemPositionStore.ts";
import { groupAgentReportOffers } from "./AgentMessageBatch.fork.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import { subscriptionNoticeId } from "./SubscriptionNotice.fork.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ClaudeKeepWarm } from "../provider/ClaudeKeepWarm.fork.ts";
import { ThreadAccountRouting } from "../provider/ThreadAccountRouting.fork.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  driver,
  instanceId,
  runSelection,
  composerSelection,
  nextTurnSelectionHarness,
  queueReportingNotice,
  startCompletionWake,
  restartCompletionWake,
  imageAttachment,
  supervised,
  goalHarness,
  seedClaimedMailbox,
  seedRemoteTasks,
} from "./SteeringCompletion.integration.fork.testkit.ts";

const QUOTED_REPLY = serializeAssistantCitation({
  version: 1,
  environmentId: EnvironmentId.make("env"),
  threadId: ThreadId.make("thread"),
  messageId: MessageId.make("assistant"),
  text: "Option A or option B?",
  start: 0,
  end: 21,
  prefix: "",
  suffix: "",
  comment: "Pick option A",
});

const claudeSteerSettings = (
  steerDelivery: "toolBoundary" | "upstream",
  otherInstanceId = instanceId,
) => {
  const claude = { driver: ProviderDriverKind.make("claudeAgent"), config: { steerDelivery } };
  return ServerSettings.layerTest({
    responseStreamingMode: "turn",
    providerInstances: { [instanceId]: claude, [otherInstanceId]: claude },
  }).pipe(Layer.orDie);
};

it.effect.each(["out of order", "first"] as const)(
  "preserves held report batching when starting the queue %s",
  (position) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, layer, startFirstTurn } =
          yield* nextTurnSelectionHarness("send-held-message");
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const pending =
            position === "first"
              ? ["selected", "queued-first", "queued-last"]
              : ["queued-first", "selected", "queued-last"];
          for (const text of pending) {
            const messageId = MessageId.make(`message:${text}`);
            if (text === "queued-first" || (text === "selected" && position === "first")) {
              yield* queueReportingNotice(threadId, messageId, text);
              continue;
            }
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(text),
              threadId,
              messageId,
              text,
              attachments: [],
              modelSelection: runSelection,
              dispatchMode: { type: "queue_after_active" },
              ...(text === "queued-last"
                ? { createdBy: "user", creationSource: "web" }
                : {
                    createdBy: "agent",
                    creationSource: "mcp",
                    senderThreadId: ThreadId.make("thread:selected"),
                  }),
            });
          }
          const before = yield* orchestrator.getThreadProjection(threadId);
          const selected = before.runs.find(
            (run) => run.userMessageId === MessageId.make("message:selected"),
          )!;
          const sink = yield* EventSink.EventSinkV2;
          const now = yield* DateTime.now;
          // Restart recovery cancels the active run and holds every queued message.
          yield* sink.write({
            events: [
              ...before.runs.map((run) => ({
                id: EventId.make(`restart:${run.id}`),
                type: "run.updated" as const,
                threadId,
                runId: run.id,
                occurredAt: now,
                payload:
                  run.status === "queued"
                    ? { ...run, queueHeld: true }
                    : { ...run, status: "cancelled" as const, completedAt: now },
              })),
              ...before.providerTurns.map((turn) => ({
                id: EventId.make(`restart:${turn.id}`),
                type: "provider-turn.updated" as const,
                threadId,
                occurredAt: now,
                payload: { ...turn, status: "cancelled" as const, completedAt: now },
              })),
            ],
          });
          const sendSelected = {
            type: "queued-run.start" as const,
            commandId: CommandId.make("send-selected"),
            threadId,
            runId: selected.id,
          };
          // Report cards are resumed in queue order. Only plain messages can be sent now.
          const command =
            position === "first"
              ? {
                  type: "queue.resume" as const,
                  commandId: CommandId.make("resume-reports"),
                  threadId,
                }
              : sendSelected;
          yield* orchestrator.dispatch(command);
          yield* worker.drain();
          yield* orchestrator.dispatch(command);
          yield* worker.drain();
          const after = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(after.runs.find((run) => run.id === selected.id)?.status, "running");
          assert.lengthOf(started, 2);
          const delivered = started[1]!;
          assert.include(delivered.message.text, "selected");
          if (position === "first") {
            assert.include(delivered.message.text, "queued-first");
            assert.deepEqual(
              after.runs.find((run) => run.id === selected.id)?.queuedReportMessageIds,
              [MessageId.make("message:queued-first")],
            );
          } else {
            assert.notInclude(delivered.message.text, "queued-first");
          }
          assert.equal(started[1]?.runId, selected.id);
          assert.equal(started[1]?.message.messageId, selected.userMessageId);
          assert.deepEqual(started[1]?.modelSelection, runSelection);
          assert.deepEqual(steered, []);
          assert.lengthOf(
            after.messages.filter((message) => message.id === selected.userMessageId),
            1,
          );
          assert.deepEqual(
            after.runs.filter((run) => run.status === "queued").map((run) => run.userMessageId),
            (position === "first" ? ["queued-last"] : ["queued-first", "queued-last"]).map((text) =>
              MessageId.make(`message:${text}`),
            ),
          );
          assert.isFalse(after.runs.some((run) => run.status === "queued" && run.queueHeld));
          if (position === "out of order") {
            const duplicate = yield* orchestrator
              .dispatch({
                ...sendSelected,
                commandId: CommandId.make("send-selected-again"),
              })
              .pipe(Effect.flip);
            assert.equal(duplicate._tag, "OrchestratorDispatchError");
          }
        }).pipe(Effect.provide(layer));
      }),
    ),
);

// regression: #26695 cancelling a Copilot prompt to steer it kills its background agents
it.effect("a steer that missed its turn stays pending and starts ahead of the queue", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "steering-follow-up-pending",
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        const send = (id: "steer" | "queued") =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(id),
            threadId,
            messageId: MessageId.make(`message:${id}`),
            text: id,
            attachments: [],
            dispatchMode:
              id === "steer"
                ? { type: "steer_active", targetRunId: first.runId }
                : { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
        yield* send("steer");
        yield* send("queued");
        const settled = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === first.runId &&
              event.payload.status === "completed",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
        });
        yield* Queue.offer(events, {
          type: "turn.terminal",
          driver,
          providerThreadId: turn.providerThreadId,
          providerTurnId: turn.id,
          runOrdinal: first.runOrdinal,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });
        yield* Fiber.join(settled);
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();

        const projection = yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(
          started.map((turn) => turn.message.text),
          ["first", "steer"],
        );
        assert.equal(
          projection.runs.find((run) => run.userMessageId === MessageId.make("message:queued"))
            ?.status,
          "queued",
        );
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect.each([
  { name: "another sender's queued message", sender: "thread:sender-c", inboxOnly: undefined },
  { name: "the same sender's FYI", sender: "thread:sender-a", inboxOnly: true },
] as const)("an agent's automatic send steers past $name", ({ sender, inboxOnly }) =>
  Effect.gen(function* () {
    const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
      "agent-steer-past-other-sender",
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      const active = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.status === "running",
      )!;
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("send-first"),
        threadId,
        messageId: MessageId.make("message:queued-first"),
        text: "queued first",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "mcp",
        senderThreadId: ThreadId.make("thread:sender-a"),
        inboxOnly,
      });
      yield* worker.drain();
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("send-urgent"),
        threadId,
        messageId: MessageId.make("message:urgent"),
        text: "urgent",
        attachments: [],
        dispatchMode: { type: "steer_active", targetRunId: active.id },
        deliveryIntent: "auto",
        createdBy: "agent",
        creationSource: "mcp",
        senderThreadId: ThreadId.make(sender),
      });
      yield* worker.drain();

      assert.lengthOf(started, 1);
      assert.deepEqual(
        steered.map((text) => text.split("\n").at(-1)),
        ["urgent"],
      );
    }).pipe(Effect.provide(layer));
  }),
);

const sendBatchFixture = Effect.fnUntraced(function* (
  threadId: ThreadId,
  text: string,
  kind: "agent" | "user" | "scheduled" | "command" | "answer",
  starts = false,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make(`send:${text}`),
    threadId,
    messageId: MessageId.make(`message:${text}`),
    text,
    attachments: [],
    dispatchMode: { type: starts ? "start_immediately" : "queue_after_active" },
    createdBy: kind === "user" || kind === "answer" ? "user" : "agent",
    creationSource: kind === "user" ? "web" : kind === "agent" ? "mcp" : "server",
    ...(!starts && (kind === "user" || kind === "scheduled")
      ? { queueIntent: "queue" as const }
      : {}),
    senderThreadId: kind === "agent" ? ThreadId.make("thread:sender") : undefined,
    scheduledTaskId: kind === "scheduled" ? ScheduledTaskId.make("task:barrier") : undefined,
    notification:
      kind === "command"
        ? { source: { kind: "command" }, outcome: "completed", summary: text }
        : undefined,
  });
});

const finishBatchFixtureTurn = Effect.fnUntraced(function* (
  harness: Effect.Success<ReturnType<typeof nextTurnSelectionHarness>>,
  threadId: ThreadId,
  index: number,
  resumeQueue = true,
  status: "completed" | "failed" | "interrupted" = "completed",
  answer?: string,
  failureClass: "provider_error" | "usage_limit" = "provider_error",
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
  const input = harness.started[index]!;
  const running = yield* orchestrator.streamDomainEvents.pipe(
    Stream.filter(
      (event) =>
        event.type === "provider-turn.updated" && event.payload.runAttemptId === input.attemptId,
    ),
    Stream.take(1),
    Stream.runCollect,
    Effect.forkScoped({ startImmediately: true }),
  );
  const settled = yield* orchestrator.streamDomainEvents.pipe(
    Stream.filter(
      (event) =>
        event.type === "run.updated" &&
        event.payload.id === input.runId &&
        event.payload.status === status,
    ),
    Stream.take(1),
    Stream.runDrain,
    Effect.forkScoped,
  );
  let turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns.find(
    (candidate) => candidate.runAttemptId === input.attemptId,
  );
  if (turn === undefined) {
    const [event] = yield* Fiber.join(running);
    turn = event?.type === "provider-turn.updated" ? event.payload : undefined;
  } else yield* Fiber.interrupt(running);
  if (turn === undefined) return yield* Effect.die("The test provider never opened its turn");
  const events = harness.eventsByInstance.get(input.providerThread.providerInstanceId)!;
  const now = yield* DateTime.now;
  if (answer !== undefined) {
    yield* Queue.offer(events, {
      type: "turn_item.updated",
      driver: input.providerThread.driver,
      turnItem: {
        id: TurnItemId.make(`answer:${input.runId}`),
        threadId,
        runId: input.runId,
        nodeId: input.rootNodeId,
        providerThreadId: turn.providerThreadId,
        providerTurnId: turn.id,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 0,
        status: "completed",
        title: null,
        startedAt: now,
        completedAt: now,
        updatedAt: now,
        type: "assistant_message",
        messageId: MessageId.make(`message:answer:${input.runId}`),
        text: answer,
        streaming: false,
      },
    });
  }
  yield* Queue.offer(events, {
    type: "provider_turn.updated",
    driver: input.providerThread.driver,
    providerTurn: { ...turn, status, completedAt: now },
  });
  yield* Queue.offer(events, {
    type: "turn.terminal",
    driver: input.providerThread.driver,
    providerThreadId: turn.providerThreadId,
    providerTurnId: turn.id,
    runOrdinal: input.runOrdinal,
    ...(status === "failed"
      ? {
          status,
          failure: makeProviderFailure({ message: "The provider failed", class: failureClass }),
          failureItemOrdinal: 1,
        }
      : { status, failure: null }),
    threadDisposition: "reusable",
  });
  yield* Fiber.join(settled);
  if (!resumeQueue) return;
  yield* worker.drain();
  yield* orchestrator.resumeQueuedRuns;
  yield* worker.drain();
});

it.effect.each(["queued", "usage limit", "interrupted", "uncaptured"] as const)(
  "transfers earlier work without an extra source turn (%s)",
  (scenario) =>
    Effect.scoped(
      Effect.gen(function* () {
        const uncaptured = scenario === "uncaptured";
        const target = {
          instanceId: ProviderInstanceId.make("receiver"),
          driver: ProviderDriverKind.make(uncaptured ? "codex" : "claudeAgent"),
        };
        const harness = yield* nextTurnSelectionHarness("prepared-switch", {
          providerDriver: ProviderDriverKind.make(uncaptured ? "claudeAgent" : "codex"),
          switchTargets: [target],
        });
        yield* Effect.gen(function* () {
          const engine = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* harness.startFirstTurn;
          const first = harness.started[0]!;
          const answer =
            (uncaptured ? "Earlier work" : "## Handoff\nKeep SQLite") + "x".repeat(35000);
          const commandId = CommandId.make("switch");
          const change = engine.dispatch({
            type: "provider.switch",
            threadId,
            commandId,
            modelSelection: { instanceId: target.instanceId, model: "test-model" },
          });
          if (uncaptured) {
            yield* Queue.offer(harness.events, {
              type: "turn_item.updated",
              driver: first.providerThread.driver,
              turnItem: makeTurnItem(threadId, TurnItemId.make("uncaptured"), yield* DateTime.now, {
                type: "compaction",
                driver: first.providerThread.driver,
                runId: first.runId,
                nodeId: first.rootNodeId,
                providerThreadId: first.providerThread.id,
                providerTurnId: ProviderTurnId.make(`provider-turn:${first.attemptId}`),
              }),
            });
          }
          if (scenario === "queued") {
            yield* change.pipe(Effect.provideService(selfSelection, { threadId, commandId }));
            yield* sendBatchFixture(threadId, "next request", "user");
          }
          yield* finishBatchFixtureTurn(harness, threadId, 0, true, "completed", answer);
          if (scenario !== "queued") {
            if (!uncaptured) {
              yield* sendBatchFixture(threadId, "second request", "user", true);
              yield* worker.drain();
              yield* finishBatchFixtureTurn(
                harness,
                threadId,
                1,
                true,
                scenario === "interrupted" ? "interrupted" : "failed",
                undefined,
                "usage_limit",
              );
            }
            yield* change;
            yield* sendBatchFixture(threadId, "next request", "user", true);
            yield* worker.drain();
          }
          assert.deepEqual(
            harness.started.map((t) => t.providerThread.providerInstanceId),
            [
              first.providerThread.providerInstanceId,
              ...(scenario === "queued" || uncaptured
                ? []
                : [first.providerThread.providerInstanceId]),
              target.instanceId,
            ],
          );
          const prompt = harness.started.at(-1)!.message.text;
          assert.equal(prompt.includes(answer), true);
          assert.equal(prompt.split("next request").length, 2);
          const projection = yield* engine.getThreadProjection(threadId);
          if (uncaptured) assert.isTrue(projection.turnItems.some((t) => t.type === "compaction"));
          const notices = projection.turnItems.filter(
            (t) =>
              t.type === "system_notice" &&
              t.message.includes("Large history transferred without a summary."),
          );
          assert.lengthOf(notices, uncaptured ? 1 : 0);
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect.each([
  { canSteer: true, terminalStatus: "interrupted", stopping: false },
  { canSteer: false, terminalStatus: "completed", stopping: false },
  { canSteer: true, terminalStatus: "completed", stopping: true },
  { canSteer: false, terminalStatus: "completed", stopping: true },
] as const)(
  "handles automatic compaction sends (native steering: $canSteer, stopping: $stopping)",
  ({ canSteer, terminalStatus, stopping }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* nextTurnSelectionHarness(`auto-compaction-send-${canSteer}`, {
          canSteer,
          activeSteeringDuringCompaction: false,
        });
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const sink = yield* EventSink.EventSinkV2;
          const threadId = yield* harness.startFirstTurn;
          const turn = harness.started[0]!;
          const now = yield* DateTime.now;
          const compaction = {
            id: TurnItemId.make("item:auto-compaction"),
            type: "compaction" as const,
            threadId,
            runId: turn.runId,
            nodeId: turn.rootNodeId,
            providerThreadId: turn.providerThread.id,
            providerTurnId: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            driver: turn.providerThread.driver,
            title: "Compaction",
            startedAt: now,
            updatedAt: now,
          };
          yield* sink.write({
            events: [
              {
                type: "turn-item.updated",
                id: EventId.make("event:auto-compaction-running"),
                threadId,
                runId: turn.runId,
                occurredAt: now,
                payload: { ...compaction, status: "running", completedAt: null },
              },
            ],
          });
          const send = (text: string, queue: boolean) =>
            orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`command:${text}`),
              threadId,
              messageId: MessageId.make(`message:${text}`),
              text,
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              ...(queue ? { explicitQueue: true as const } : { deliveryIntent: "auto" as const }),
              createdBy: "user",
              creationSource: "web",
            });
          yield* send("later", true);
          if (stopping) {
            yield* orchestrator.dispatch({
              type: "run.interrupt",
              commandId: CommandId.make("command:stop-compaction"),
              threadId,
              runId: turn.runId,
              holdQueue: true,
            });
            for (const { creationSource, targetRunId, id } of [
              { creationSource: "mcp", targetRunId: turn.runId, id: "current" },
              { creationSource: "mcp", targetRunId: RunId.make("run:stale-target"), id: "stale" },
              { creationSource: "web", targetRunId: turn.runId, id: "web" },
            ] as const) {
              const result = yield* orchestrator
                .dispatch({
                  type: "message.dispatch",
                  commandId: CommandId.make(`command:steer-after-stop:${id}`),
                  threadId,
                  messageId: MessageId.make(`message:steer-after-stop:${id}`),
                  text: "Explicit steer after Stop",
                  attachments: [],
                  deliveryIntent: "steer",
                  dispatchMode:
                    creationSource === "mcp"
                      ? { type: "steer_active", targetRunId }
                      : { type: "start_immediately" },
                  createdBy: creationSource === "web" ? "user" : "agent",
                  creationSource,
                })
                .pipe(Effect.result);
              assert.equal(result._tag, "Failure");
            }
            const held = yield* orchestrator.getThreadProjection(threadId);
            assert.equal(
              held.runs.find((run) => run.userMessageId === "message:later")?.queueHeld,
              true,
            );
            assert.equal(
              held.messages.some((message) => message.text === "Explicit steer after Stop"),
              false,
            );
            return;
          }
          yield* send("follow-up", false);
          yield* worker.drain();
          assert.deepEqual(harness.steered, []);
          const before = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(
            before.runs.find((run) => run.userMessageId === "message:follow-up")
              ?.steerAfterCompactionMessageId,
            turn.message.messageId,
          );
          const promoted = canSteer
            ? yield* orchestrator.streamDomainEvents.pipe(
                Stream.filter(
                  (event) =>
                    event.type === "run.updated" &&
                    event.payload.userMessageId === "message:follow-up" &&
                    event.payload.status === "cancelled",
                ),
                Stream.take(1),
                Stream.runDrain,
                Effect.forkScoped({ startImmediately: true }),
              )
            : null;
          yield* sink.write({
            events: [
              {
                type: "turn-item.updated",
                id: EventId.make("event:auto-compaction-completed"),
                threadId,
                runId: turn.runId,
                occurredAt: now,
                payload: { ...compaction, status: terminalStatus, completedAt: now },
              },
            ],
          });
          if (promoted !== null) {
            yield* Fiber.join(promoted);
            yield* worker.drain();
            assert.deepEqual(harness.steered, ["follow-up"]);
            assert.equal(harness.started.length, 1);
          } else {
            yield* finishBatchFixtureTurn(harness, threadId, 0);
            assert.deepEqual(harness.steered, []);
            assert.equal(harness.started[1]?.message.messageId, "message:follow-up");
          }
          const after = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(
            after.runs.find((run) => run.userMessageId === "message:later")?.status,
            "queued",
          );
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect.each([false, true])("steers after compaction (Cursor: %s)", (cursor) =>
  Effect.scoped(
    Effect.gen(function* () {
      const harness = yield* nextTurnSelectionHarness("steer-after-compaction", {
        ...(cursor ? { providerDriver: ProviderDriverKind.make("cursor") } : {}),
        canRestart: cursor,
        steeringAcceptsAttachments: !cursor,
      });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const sink = yield* EventSink.EventSinkV2;
        const threadId = yield* harness.startFirstTurn;
        const compactId = MessageId.make("message:compact");
        const resumeId = MessageId.make("message:resume");
        const send = (
          messageId: MessageId,
          text: string,
          options: Partial<
            Pick<
              Extract<OrchestrationV2Command, { type: "message.dispatch" }>,
              "afterCompactionMessageId" | "deliveryIntent" | "inboxOnly" | "attachments"
            >
          > = {},
        ) =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`send:${messageId}`),
            threadId,
            messageId,
            text,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: options.inboxOnly ? "agent" : "user",
            creationSource: options.inboxOnly ? "mcp" : "web",
            ...options,
          });
        yield* send(compactId, "/compact");
        yield* send(resumeId, "Resume", { afterCompactionMessageId: compactId });
        const unreadId = MessageId.make("message:unread-before-compact");
        yield* send(unreadId, "Unread steer", { deliveryIntent: "steer" });
        yield* worker.drain();
        assert.deepEqual(harness.steered, ["Unread steer"]);
        const first = yield* orchestrator.getThreadProjection(threadId);
        const unread = first.turnItems.find(
          (item) => item.type === "user_message" && item.messageId === unreadId,
        )!;
        // Simulate a provider that leaves the steer pending until it confirms reading it.
        yield* sink.write({
          events: [
            {
              id: EventId.make("event:steer-unread"),
              type: "turn-item.updated",
              threadId,
              runId: harness.started[0]!.runId,
              occurredAt: yield* DateTime.now,
              payload: { ...unread, status: "pending", completedAt: null },
            },
          ],
        });
        yield* finishBatchFixtureTurn(harness, threadId, 0);
        const compact = harness.started[1]!;
        assert.equal(compact.message.messageId, compactId);
        const attachedId = MessageId.make("message:attachment-during-compact");
        if (cursor) {
          yield* send(attachedId, "Attached update", {
            deliveryIntent: "steer",
            attachments: [imageAttachment],
          });
        }
        const autoId = MessageId.make("message:auto-during-compact");
        const steerId = MessageId.make("message:steer-during-compact");
        const fyiId = MessageId.make("message:fyi-during-compact");
        const editedId = MessageId.make("message:edit-during-compact");
        yield* send(editedId, "Edit this", { deliveryIntent: "auto" });
        yield* send(autoId, "Auto update", { deliveryIntent: "auto" });
        yield* send(steerId, "Explicit steer", { deliveryIntent: "steer" });
        yield* send(fyiId, "FYI update", { inboxOnly: true });
        const before = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(
          before.runs.find((run) => run.userMessageId === autoId)?.deliveryIntent,
          "auto",
        );
        assert.equal(
          before.runs.find((run) => run.userMessageId === steerId)?.deliveryIntent,
          "steer",
        );
        assert.equal(
          before.runs.find((run) => run.userMessageId === fyiId)?.deliveryIntent,
          undefined,
        );
        assert.equal(
          before.runs.find((run) => run.userMessageId === unreadId)?.steerAfterCompactionMessageId,
          compactId,
        );
        assert.deepEqual(harness.steered, ["Unread steer"]);
        const edited = before.runs.find((run) => run.userMessageId === editedId)!;
        yield* orchestrator.dispatch({
          type: "queued-run.edit",
          commandId: CommandId.make("edit:during-compaction"),
          threadId,
          runId: edited.id,
          text: "Edited update",
        });

        const now = yield* DateTime.now;
        yield* sink.write({
          events: [
            {
              id: EventId.make("event:compaction-completed"),
              type: "turn-item.updated",
              threadId,
              runId: compact.runId,
              occurredAt: now,
              payload: {
                id: TurnItemId.make("item:compaction-completed"),
                type: "compaction",
                threadId,
                runId: compact.runId,
                nodeId: compact.rootNodeId,
                providerThreadId: compact.providerThread.id,
                providerTurnId: ProviderTurnId.make(`provider-turn:${compact.attemptId}`),
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1,
                driver: compact.providerThread.driver,
                status: "completed",
                title: "Compaction completed",
                startedAt: now,
                completedAt: now,
                updatedAt: now,
              },
            },
          ],
        });
        const promoted = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              (event.payload.userMessageId === autoId ||
                event.payload.userMessageId === editedId ||
                event.payload.userMessageId === steerId ||
                event.payload.userMessageId === unreadId ||
                event.payload.userMessageId === attachedId) &&
              event.payload.status === "cancelled",
          ),
          Stream.takeUntil(
            (event) => event.type === "run.updated" && event.payload.userMessageId === attachedId,
          ),
          Stream.take(4),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* finishBatchFixtureTurn(harness, threadId, 1);
        yield* Fiber.join(promoted);
        yield* worker.drain();
        assert.deepEqual(
          harness.started.map((turn) => turn.message.messageId),
          [MessageId.make("message:first"), compactId, resumeId],
        );
        assert.deepEqual(harness.steered, [
          "Unread steer",
          "Unread steer",
          "Edited update",
          "Auto update",
          "Explicit steer",
        ]);
        const after = yield* orchestrator.getThreadProjection(threadId);
        if (cursor) {
          assert.equal(
            after.runs.find((run) => run.userMessageId === attachedId)?.status,
            "queued",
          );
          assert.deepEqual(harness.interrupted, []);
        }
      }).pipe(Effect.provide(harness.layer));
    }),
  ),
);

it.effect.each(["user", "scheduled"] as const)(
  "keeps an intervening %s prompt ahead of the later agent input",
  (kind) =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* nextTurnSelectionHarness("inbox-queue-barrier");
        yield* Effect.gen(function* () {
          const threadId = yield* harness.startFirstTurn;
          yield* sendBatchFixture(threadId, "alpha", "agent");
          yield* sendBatchFixture(threadId, "barrier", kind);
          yield* sendBatchFixture(threadId, "bravo", "agent");
          for (const index of [0, 1, 2]) yield* finishBatchFixtureTurn(harness, threadId, index);
          assert.deepEqual(
            harness.started.map(({ message }) => message.messageId),
            ["message:first", "message:alpha", "message:barrier", "message:bravo"],
          );
          assert.notInclude(harness.started[1]!.message.text, "bravo");
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect.each([
  { lead: "user", alreadyRunning: false, late: false },
  { lead: "user", alreadyRunning: false, late: false, text: QUOTED_REPLY },
  { lead: "user", alreadyRunning: false, late: false, text: "$deploy the fix" },
  { lead: "agent", alreadyRunning: false, late: false },
  { lead: "agent", alreadyRunning: false, late: true },
  { lead: "command", alreadyRunning: false, late: false },
  // The server stores an agent's answer to a question as the user's.
  { lead: "answer", alreadyRunning: false, late: false },
  { lead: "user", alreadyRunning: true, late: false },
  { lead: "user", alreadyRunning: false, late: true },
] as const)(
  "attaches an FYI to the next $lead prompt (busy: $alreadyRunning, preparing: $late, text: $text)",
  ({ lead, alreadyRunning, late, ...row }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const preparing = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const text = "text" in row ? row.text : "Next prompt";
        const harness = yield* nextTurnSelectionHarness("fyi-next-prompt", {
          beforePrompt: () =>
            late
              ? Deferred.succeed(preparing, undefined).pipe(Effect.andThen(Deferred.await(release)))
              : Effect.void,
        });
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const threadId = yield* alreadyRunning ? harness.startFirstTurn : harness.createThread;
          const inboxSend = {
            projectId: ProjectId.make("project:fyi-next-prompt"),
            commandId: CommandId.make("send:fyi"),
            messageId: MessageId.make("message:FYI details"),
            threadId,
            text: "FYI details",
            attachments: [],
            createdBy: "agent",
            creationSource: "mcp",
            senderThreadId: ThreadId.make("thread:sender"),
            mode: "auto",
            inboxOnly: true,
          } as const;
          const sendLead = sendBatchFixture(threadId, text, lead, lead !== "command");
          const submitting = late
            ? yield* sendLead.pipe(Effect.andThen(worker.drain()), Effect.forkScoped)
            : undefined;
          if (late) {
            yield* Deferred.await(preparing);
            yield* TestClock.adjust("1 second");
          }
          const sent = yield* threads.sendToThread(inboxSend);
          if (!late) {
            yield* worker.drain();
            if (alreadyRunning) yield* finishBatchFixtureTurn(harness, threadId, 0);
          }
          const previousTurns = alreadyRunning ? 1 : 0;
          assert.lengthOf(harness.started, previousTurns);
          const pendingShell = yield* orchestrator.getThreadShell(threadId);
          assert.equal(pendingShell?.agentInbox?.count, 1);
          if (submitting === undefined) {
            const pending = yield* orchestrator.getThreadProjection(threadId);
            assert.include(
              pending.runs.find((run) => run.id === sent.run.id),
              {
                status: "queued",
                startedAt: null,
                inboxOnly: true,
              },
            );
            assert.notEqual(pendingShell?.latestRunId, sent.run.id);
            yield* sendLead;
            yield* worker.drain();
          } else {
            yield* Deferred.succeed(release, undefined);
            yield* Fiber.join(submitting);
          }
          assert.lengthOf(harness.started, previousTurns + 1);
          const receiving = harness.started[previousTurns]!;
          assert.equal(receiving.message.messageId, `message:${text}`);
          // 2026-12-22: an agent took the user's unlabelled quoted reply for the FYI sender's words.
          const agentNote =
            '[T3 Code: the agent in T3 thread "thread:sender" sent this message, not the user.]';
          const leadNote = {
            user: text.startsWith("$") ? [] : ["[T3 Code: the user sent this message.]"],
            agent: [agentNote],
            command: ["[T3 Code: a notice from T3 Code, not a message from the user.]"],
            answer: [],
          }[lead];
          // The prompt comes last, even when the FYI arrived after it.
          assert.equal(
            receiving.message.text,
            [agentNote, "FYI details", ...leadNote, expandAssistantCitationsForProvider(text)].join(
              "\n\n",
            ),
          );
          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(
            projection.messages.find((message) => message.id === "message:FYI details")?.runId,
            receiving.runId,
          );
          assert.deepEqual(
            projection.turnItems
              .filter(
                (item) =>
                  item.runId === receiving.runId &&
                  (item.type === "notification" || item.type === "user_message"),
              )
              .map((item) => (item.type === "notification" ? item.source.kind : item.type)),
            ["agent_fyi", lead === "command" ? "command" : "user_message"],
          );
          assert.deepInclude(
            projection.turnItems
              .filter((item) => item.type === "notification")
              .map((item) => ({
                source: item.source,
                preview: item.preview,
                runId: item.runId,
              })),
            {
              source: { kind: "agent_fyi", threadId: inboxSend.senderThreadId },
              preview: "FYI details",
              runId: receiving.runId,
            },
          );
          assert.isUndefined((yield* orchestrator.getThreadShell(threadId))?.agentInbox);
          const messages = yield* orchestrator.getTimelinePage(threadId, {
            view: "messages",
            afterPosition: -1,
            limit: 10,
          });
          assert.include(
            messages.items.map(({ item }) => item.type === "notification" && item.source.kind),
            "agent_fyi",
          );
          const replay = yield* threads.sendToThread(inboxSend);
          assert.equal(replay.run.id, sent.run.id);
          assert.equal(replay.delivery, "queued");
          yield* finishBatchFixtureTurn(harness, threadId, previousTurns);
          assert.lengthOf(harness.started, previousTurns + 1);
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect(
  "a started thread's account steers its running caller only when it is the wrong one",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* nextTurnSelectionHarness("start-account-notice");
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* harness.startFirstTurn;
          const notice = (text: string, inboxOnly?: true) =>
            orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`command:${text}`),
              messageId: MessageId.make(startAccountNoticeId(text)),
              threadId,
              text,
              inboxOnly,
              notification: { source: { kind: "system" }, outcome: "updated", summary: text },
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "agent",
              creationSource: "server",
            });
          yield* notice("Runs on the account you asked for.", true);
          yield* notice("Runs on another account.");
          yield* worker.drain();
          assert.deepEqual(harness.steered, ["Runs on another account."]);

          yield* finishBatchFixtureTurn(harness, threadId, 0);
          assert.lengthOf(harness.started, 1);
          yield* sendBatchFixture(threadId, "Next prompt", "agent", true);
          yield* worker.drain();
          assert.include(harness.started[1]?.message.text, "Runs on the account you asked for.");
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect.each([true, false])(
  "keeps an FYI restored from a rejected prompt out of the messages view (confirmed: %s)",
  (rejectionConfirmed) =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* nextTurnSelectionHarness("fyi-rejected-prompt", {
          rejectPrompt: () => true,
          rejectionConfirmed,
        });
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const threadId = yield* harness.createThread;
          const sent = yield* threads.sendToThread({
            projectId: ProjectId.make("project:fyi-rejected-prompt"),
            commandId: CommandId.make("send:fyi"),
            messageId: MessageId.make("message:FYI details"),
            threadId,
            text: "FYI details",
            attachments: [],
            createdBy: "agent",
            creationSource: "mcp",
            senderThreadId: ThreadId.make("thread:sender"),
            mode: "auto",
            inboxOnly: true,
          });
          yield* sendBatchFixture(threadId, "Next prompt", "agent", true);
          yield* worker.drain();
          assert.lengthOf(harness.started, 1);
          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.include(
            projection.runs.find((run) => run.id === sent.run.id),
            { status: "queued", inboxOnly: true },
          );
          assert.equal((yield* orchestrator.getThreadShell(threadId))?.agentInbox?.count, 1);
          const page = (view: "messages" | "activity") =>
            orchestrator.getTimelinePage(threadId, { view, afterPosition: -1, limit: 20 });
          const fyiItems = (items: ReadonlyArray<{ item: OrchestrationV2TurnItem }>) =>
            items.flatMap(({ item }) =>
              item.type === "notification" && item.source.kind === "agent_fyi" ? [item.status] : [],
            );
          assert.deepEqual(fyiItems((yield* page("activity")).items), ["pending"]);
          assert.deepEqual(fyiItems((yield* page("messages")).items), []);
          if (!rejectionConfirmed) return;
          yield* sendBatchFixture(threadId, "Try again", "user", true);
          yield* worker.drain();
          const retried = harness.started[1]!.message.text;
          assert.notInclude(
            retried,
            "the user sent this message",
            "a label would cover the handoff",
          );
          assert.isTrue(retried.endsWith("\n\nUser message:\nTry again"));
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect("delivers two completions from one reporter as one inbox item and one prompt block", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const harness = yield* nextTurnSelectionHarness("report-completion-inbox");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* harness.createThread;
        const earlier = MessageId.make("message:report:old");
        const latest = MessageId.make("message:report:new");
        const reporterId = yield* queueReportingNotice(
          threadId,
          earlier,
          "Reporter finished",
          true,
        );
        yield* TestClock.adjust("1 millis");
        const other = MessageId.make("message:other-fyi");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("send:other-fyi"),
          threadId,
          messageId: other,
          text: "Message from another sender.",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "mcp",
          inboxOnly: true,
          senderThreadId: ThreadId.make("thread:another-sender"),
        });
        yield* TestClock.adjust("1 millis");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("send:report:new"),
          threadId,
          messageId: latest,
          text: "[T3 Code: Reporter finished.]\n\nIts final message:\nLatest completion details with $HOME in the body",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
          inboxOnly: true,
          notification: {
            source: { kind: "reporting_thread", childThreadId: reporterId },
            outcome: "completed",
            summary: "Reporter finished",
            preview: "Latest completion details",
          },
        });
        yield* sendBatchFixture(threadId, "Next prompt", "user", true);
        yield* worker.drain();
        const receiving = harness.started[0]!;
        assert.include(receiving.message.text, "finished 2 turns");
        assert.include(receiving.message.text, "Latest completion details");
        assert.include(receiving.message.text, "Full turns:");
        const projection = yield* orchestrator.getThreadProjection(threadId);
        const notices = projection.turnItems.filter(
          (item) => item.type === "notification" && item.runId === receiving.runId,
        );
        assert.lengthOf(notices, 2);
        assert.include(notices[0], { preview: "Message from another sender." });
        assert.include(notices[1], { completedTurns: 2, preview: "Latest completion details" });
        assert.isTrue(receiving.message.text.endsWith("Next prompt"));
        assert.isBelow(
          receiving.message.text.indexOf("Message from another sender."),
          receiving.message.text.indexOf("finished 2 turns"),
        );
        assert.deepEqual(
          projection.turnItems
            .filter(
              (item) =>
                item.runId === receiving.runId &&
                (item.type === "notification" || item.type === "user_message"),
            )
            .map((item) => item.type),
          ["notification", "notification", "user_message"],
        );
        assert.sameMembers(
          [
            ...(projection.runs.find((run) => run.id === receiving.runId)?.queuedReportMessageIds ??
              []),
          ],
          [earlier, other, latest],
        );
        assert.isUndefined((yield* orchestrator.getThreadShell(threadId))?.agentInbox);
      }).pipe(Effect.provide(harness.layer));
    }),
  ),
);

it.effect("removes a restored FYI from its rejected reporting receipt", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const harness = yield* nextTurnSelectionHarness("rejected-folded-fyi", {
        rejectPrompt: () => true,
        rejectWithCodexBusy: true,
      });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* harness.createThread;
        const reportId = MessageId.make("message:folded-report");
        const fyiId = MessageId.make("message:folded-fyi");
        const reporter = yield* queueReportingNotice(threadId, reportId, "Reporter finished", true);
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("send:folded-fyi"),
          threadId,
          messageId: fyiId,
          text: "This FYI must return to the inbox.",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "mcp",
          inboxOnly: true,
          senderThreadId: reporter,
        });
        yield* sendBatchFixture(threadId, "Next prompt", "user", true);
        yield* worker.drain();
        const receiving = harness.started[0]!;
        assert.include(receiving.message.text, "finished 1 turn and sent 1 FYI");
        const projection = yield* orchestrator.getThreadProjection(threadId);
        const fyiRun = projection.runs.find((run) => run.userMessageId === fyiId);
        assert.equal(fyiRun?.status, "queued");
        const report = projection.turnItems.find(
          (item) => item.type === "notification" && item.runId === receiving.runId,
        );
        assert.isDefined(report);
        assert.notProperty(report, "fyiCount");
        assert.notInclude(JSON.stringify(report), "This FYI must return to the inbox.");
      }).pipe(Effect.provide(harness.layer));
    }),
  ),
);

it.effect("clears a withdrawn reporting FYI when its owner sends the next prompt", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const harness = yield* nextTurnSelectionHarness("withdrawn-inbox-fyi");
      yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* harness.createThread;
        const messageId = MessageId.make("message:report-to:withdrawn-fyi");
        const reporterId = yield* queueReportingNotice(threadId, messageId, "Withdrawn FYI", true);
        assert.equal((yield* engine.getThreadShell(threadId))?.agentInbox?.count, 1);
        yield* engine.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("clear:withdrawn-inbox-fyi"),
          threadId: reporterId,
          reportTo: null,
        });
        yield* sendBatchFixture(threadId, "Next prompt", "user", true);
        yield* worker.drain();
        assert.lengthOf(harness.started, 1);
        assert.notInclude(harness.started[0]!.message.text, "Withdrawn FYI");
        assert.isUndefined((yield* engine.getThreadShell(threadId))?.agentInbox);
        const projection = yield* engine.getThreadProjection(threadId);
        assert.equal(
          projection.runs.find((run) => run.userMessageId === messageId)?.status,
          "cancelled",
        );
      }).pipe(Effect.provide(harness.layer));
    }),
  ),
);

it.effect.each([false, true])(
  "batches co-arriving command and agent notices on idle start (command first: %s)",
  (commandFirst) =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* nextTurnSelectionHarness("inbox-idle-start");
        yield* Effect.gen(function* () {
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* harness.createThread;
          yield* sendBatchFixture(threadId, "alpha", commandFirst ? "command" : "agent");
          yield* sendBatchFixture(threadId, "bravo", commandFirst ? "agent" : "command");
          yield* worker.drain();
          assert.lengthOf(harness.started, 1);
          assert.include(harness.started[0]!.message.text, "alpha");
          assert.include(harness.started[0]!.message.text, "bravo");
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect.each([true, false])(
  "restores rejected batch members and holds uncertain ones (refused before prompt: %s)",
  (rejectionConfirmed) =>
    Effect.scoped(
      Effect.gen(function* () {
        let rejectLead = true;
        const endsBeforeAcceptance = (turn: ProviderAdapter.ProviderAdapterTurnInput) => {
          if (!rejectLead || turn.message.messageId !== "message:alpha") return false;
          rejectLead = false;
          return true;
        };
        const harness = yield* nextTurnSelectionHarness("inbox-rejected-batch", {
          rejectPrompt: (turn) => rejectionConfirmed && endsBeforeAcceptance(turn),
          rejectionConfirmed: false,
          rejectWithCodexBusy: rejectionConfirmed,
          interruptBeforeAcceptance: (turn) => !rejectionConfirmed && endsBeforeAcceptance(turn),
        });
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* harness.startFirstTurn;
          yield* sendBatchFixture(threadId, "alpha", "agent");
          yield* sendBatchFixture(threadId, "bravo", "command");
          // A subscribed thread's report comes back like an FYI and is no issue of its source.
          const sourceId = ThreadId.make("thread:subscribed");
          const { thread } = yield* orchestrator.getThreadProjection(threadId);
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create:subscribed"),
            threadId: sourceId,
            projectId: thread.projectId,
            title: "Subscribed",
            modelSelection: thread.modelSelection,
            runtimeMode: "auto",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            createdBy: "user",
            creationSource: "web",
          });
          yield* orchestrator.dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make("subscribe"),
            threadId,
            subscribeTo: [{ threadId: sourceId }],
          });
          const reportId = subscriptionNoticeId(threadId, sourceId, RunId.make("run:reported"));
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("report:subscribed"),
            threadId,
            messageId: reportId,
            text: "[T3 Code: quiet report]",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: "server",
            inboxOnly: true,
            notification: {
              source: { kind: "reporting_thread", childThreadId: sourceId },
              outcome: "completed",
              summary: "Subscribed finished",
            },
          });
          const before = yield* orchestrator.getThreadProjection(threadId);
          const member = before.runs.find((run) => run.userMessageId === "message:bravo")!;
          const lead = before.runs.find((run) => run.userMessageId === "message:alpha")!;
          const ended = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === lead.id &&
                event.payload.status === (rejectionConfirmed ? "failed" : "interrupted"),
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
          yield* finishBatchFixtureTurn(harness, threadId, 0);
          yield* Fiber.join(ended);
          const after = yield* orchestrator.getThreadProjection(threadId);
          const restored = after.runs.find((run) => run.id === member.id);
          const failed = after.runs.find((run) => run.userMessageId === "message:alpha")!;
          assert.isDefined(restored);
          assert.notEqual(restored!.status, "cancelled");
          assert.include(
            after.runs.find((run) => run.userMessageId === reportId),
            { status: "queued", inboxOnly: true },
          );
          assert.lengthOf((yield* orchestrator.getThreadProjection(sourceId)).turnItems, 0);
          assert.isUndefined(failed.queuedReportMessageIds);
          assert.isUndefined(failed.queuedBatchMembers);
          if (!rejectionConfirmed) {
            assert.isTrue(restored!.queueHeld);
            assert.isTrue(restored!.deliveryUncertain);
            assert.isTrue(
              after.turnItems.some((item) => item.title === "Inbox delivery unconfirmed"),
            );
          }
          assert.equal(
            after.messages.find((message) => message.id === member.userMessageId)?.runId,
            member.id,
          );
          if (rejectionConfirmed) {
            assert.isUndefined(restored!.deliveryUncertain);
            return;
          }

          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("resume:failed-batch"),
            threadId,
            messageId: MessageId.make("message:resume-failed-batch"),
            manualContinuationOfRunId: failed.id,
            text: "Continue where you left off.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          assert.include(harness.started[2]!.message.text, "alpha");
          assert.notInclude(harness.started[2]!.message.text, "bravo");
          yield* finishBatchFixtureTurn(harness, threadId, 2);

          yield* orchestrator.dispatch({
            type: "queue.resume",
            commandId: CommandId.make("resume:queue-after-batch"),
            threadId,
          });
          yield* worker.drain();
          assert.lengthOf(harness.started, 3);
          assert.include(
            (yield* orchestrator.getThreadProjection(threadId)).runs.find(
              (run) => run.id === member.id,
            ),
            { status: "queued", queueHeld: true, deliveryUncertain: true },
          );
          yield* orchestrator.dispatch({
            type: "queued-run.start",
            commandId: CommandId.make("start:uncertain-member"),
            threadId,
            runId: member.id,
            requestedBy: "agent",
          });
          yield* worker.drain();
          assert.lengthOf(harness.started, 4);
          assert.include(harness.started[3]!.message.text, "bravo");
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect.each(["live", "restart", "accepted before restart", "rejected"] as const)(
  "settles a delegated completion that joined a report turn (%s)",
  (path) =>
    Effect.gen(function* () {
      const harness = yield* nextTurnSelectionHarness("joined-delegated-completion", {
        canSteer: false,
        runContinuationWorker: false,
        rejectPrompt: (turn) => path === "rejected" && turn.runOrdinal === 3,
      });
      const store = ProjectionStore.layer.pipe(
        Layer.provide(NodeCrypto.layerDigest),
        Layer.provide(harness.databaseLayer),
      );
      yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        const {
          threadId,
          origin,
          wake,
          firstTaskId,
          siblingTaskId,
          finishTurn,
          completeTask,
          firstDelivery,
          batchReporterId,
        } = yield* startCompletionWake(
          harness,
          true,
          MessageId.make("message:report-to:batch-lead"),
          path === "rejected",
        );
        const owner = yield* engine.getThreadProjection(threadId);
        const receiving = owner.runs.find((run) => run.id === wake.runId)!;
        assert.include(receiving.queuedReportMessageIds ?? [], firstDelivery.messageId);
        assert.equal(
          owner.runs.find((run) => run.userMessageId === firstDelivery.messageId)?.status,
          "cancelled",
        );
        if (path === "rejected") {
          assert.equal(receiving.status, "failed");
          yield* engine.recoverDelegatedTasks;
          const settled = yield* engine.getThreadProjection(threadId);
          assert.equal(
            settled.subagents.find((task) => task.id === firstTaskId)?.completionDelivery?.state,
            "disposed",
          );
          assert.isTrue(
            settled.turnItems.some(
              (item) =>
                item.type === "system_notice" &&
                item.message?.includes("could confirm the delegated result was delivered"),
            ),
          );
          return;
        }
        if (path === "accepted before restart") {
          const recovery = yield* ProviderRuntimeRecovery.make.pipe(
            Effect.provide(IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom))),
          );
          yield* recovery.reconcile("startup");
          yield* engine.recoverDelegatedTasks;
          yield* engine.resumeQueuedRuns;
          yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();

          const settled = yield* engine.getThreadProjection(threadId);
          assert.equal(settled.runs.find((run) => run.id === receiving.id)?.status, "cancelled");
          assert.equal(
            settled.subagents.find((task) => task.id === firstTaskId)?.completionDelivery?.state,
            "delivered",
          );
          assert.lengthOf(
            settled.messages.filter((message) =>
              message.delegatedCompletion?.taskIds.includes(firstTaskId),
            ),
            1,
          );
          assert.isNull(
            settled.runs.find((run) => run.id === origin.runId)?.delegatedCompletion?.delivery,
          );
          for (const projection of [settled, yield* engine.getThreadProjection(batchReporterId!)]) {
            assert.isFalse(
              projection.turnItems.some((item) => item.title === "Report delivery issue"),
            );
          }
          return;
        }
        yield* completeTask(siblingTaskId);
        if (path === "live") {
          const delivered = yield* engine.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "subagent.updated" &&
                event.payload.id === firstTaskId &&
                event.payload.completionDelivery?.state === "delivered",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );

          yield* finishTurn(wake);
          yield* Fiber.join(delivered);
        } else {
          const now = yield* DateTime.now;
          yield* (yield* ProjectionStore.ProjectionStoreV2).apply({
            type: "run.updated",
            id: EventId.make("event:receiving-run-completed-before-restart"),
            threadId,
            runId: receiving.id,
            occurredAt: now,
            payload: { ...receiving, status: "completed", completedAt: now },
          });
          const persisted = yield* engine.getThreadProjection(threadId);
          assert.equal(persisted.runs.find((run) => run.id === receiving.id)?.status, "completed");
          yield* engine.recoverDelegatedTasks;
        }
        const settled = yield* engine.getThreadProjection(threadId);
        assert.equal(
          settled.subagents.find((task) => task.id === firstTaskId)?.completionDelivery?.state,
          "delivered",
        );
        assert.deepEqual(
          settled.runs.find((run) => run.id === origin.runId)?.delegatedCompletion?.delivery
            ?.taskIds,
          [siblingTaskId],
        );
      }).pipe(Effect.provide(Layer.mergeAll(store, harness.layer, harness.databaseLayer)));
    }),
);

// The parent delegated on one provider instance and moved to another in place before its child
// finished (rules.md#completion-binding).
const switchedParentFixture = Effect.fn("switchedParentFixture")(function* (
  name: string,
  targetDriver: string,
  canRestart = false,
  firstTurnDelegates = true,
) {
  const third = {
    instanceId: ProviderInstanceId.make("third"),
    driver: ProviderDriverKind.make("grok"),
  };
  const target = {
    instanceId: ProviderInstanceId.make("switched"),
    driver: ProviderDriverKind.make(targetDriver),
  };
  const harness = yield* nextTurnSelectionHarness(
    `switched-parent-${name.replaceAll(/[^a-z]+/g, "-")}`,
    {
      switchTargets: [target, third],
      runContinuationWorker: false,
      canSteer: false,
      canRestart,
    },
  );
  const offers: ProviderContinuationRequests.ProviderContinuationRequest[] = [];
  const requests = Layer.succeed(ProviderContinuationRequests.ProviderContinuationRequests, {
    offer: (request) => Effect.sync(() => void offers.push(request)),
    take: Effect.never,
  });
  const setup = Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const threadId = yield* harness.startFirstTurn;
    const taskId = NodeId.make("task:switched-parent");
    if (firstTurnDelegates) yield* seedRemoteTasks(harness.started[0]!, [taskId]);
    const dispatch = (command: Parameters<typeof orchestrator.dispatch>[0]) =>
      orchestrator.dispatch(command).pipe(Effect.andThen(worker.drain()));
    const completeTask = (id: NodeId) =>
      dispatch({
        type: "delegated_task.remote.complete",
        commandId: CommandId.make(`complete:${id}`),
        parentThreadId: threadId,
        taskId: id,
        status: "completed",
        result: "the delegated result text",
        stoppedThere: "ran-out",
      });
    return {
      threadId,
      taskId,
      completeTask,
      select: (id: string, modelSelection: ModelSelection) =>
        dispatch({
          type: "thread.model-selection.set",
          commandId: CommandId.make(`select:${id}`),
          threadId,
          modelSelection,
        }),
      chat: (queuedFor?: ModelSelection, id = "chat", freshContext = false) =>
        dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(id),
          threadId,
          messageId: MessageId.make(`message:${id}`),
          text: "carry on here",
          attachments: [],
          ...(queuedFor === undefined ? {} : { modelSelection: queuedFor }),
          ...(freshContext ? { freshContext: true } : {}),
          dispatchMode: {
            type: queuedFor === undefined ? "start_immediately" : "queue_after_active",
          },
          createdBy: "user",
          creationSource: "web",
        }),
      complete: completeTask(taskId),
      /** Runs a fresh-session schedule as turn `index`, which can delegate `task`, and ends it. */
      runSchedule: Effect.fnUntraced(function* (index: number, task?: NodeId) {
        yield* dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`daily:${index}`),
          threadId,
          messageId: MessageId.make(`message:daily:${index}`),
          text: "daily check",
          attachments: [],
          freshContext: true,
          scheduledTaskId: ScheduledTaskId.make("task:daily"),
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "server",
        });
        if (task !== undefined) yield* seedRemoteTasks(harness.started[index]!, [task]);
        yield* finishBatchFixtureTurn(harness, threadId, index);
      }),
      // What the continuation worker sends for the one offer.
      wake: Effect.suspend(() => {
        assert.lengthOf(offers, 1);
        const completion = offers[0]!.delegatedCompletion!;
        return dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("wake"),
          threadId,
          messageId: completion.messageId,
          text: "Delegated task finished.",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          delegatedCompletion: {
            parentRunId: completion.parentRunId,
            generation: completion.generation,
            taskIds: [taskId],
          },
          createdBy: "agent",
          creationSource: "server",
        });
      }),
      heldItems: orchestrator
        .getThreadProjection(threadId)
        .pipe(
          Effect.map(({ turnItems }) =>
            turnItems.filter((item) => item.title === "Delegated completion held"),
          ),
        ),
      // The second turn is the clear's.
      assertAnnouncedOnce: Effect.fnUntraced(function* (wakesAt: number) {
        const [, cleared] = harness.started;
        const wake = harness.started[wakesAt]!;
        assert.equal(wake.providerThread.id, cleared!.providerThread.id);
        assert.include(wake.message.text, `task_status with taskId ${taskId}`);
        yield* finishBatchFixtureTurn(harness, threadId, wakesAt);
        yield* orchestrator.recoverDelegatedTasks;
        assert.lengthOf(offers, 1);
        assert.lengthOf(harness.started, wakesAt + 1);
        const { messages, turnItems, subagents } =
          yield* orchestrator.getThreadProjection(threadId);
        assert.notInclude(
          JSON.stringify([harness.started.map((turn) => turn.message), messages, turnItems]),
          "the delegated result text",
        );
        assert.equal(
          subagents.find((task) => task.id === taskId)?.completionDelivery?.state,
          "delivered",
        );
      }),
      assertDeliveredOnce: Effect.fnUntraced(function* (input: {
        readonly wakesAt: number;
        readonly on: ProviderInstanceId;
        readonly handoffs: number;
      }) {
        const wake = harness.started[input.wakesAt]!;
        assert.include(wake.message.text, "the delegated result text");
        assert.equal(wake.providerThread.providerInstanceId, input.on);
        yield* finishBatchFixtureTurn(harness, threadId, input.wakesAt);
        yield* orchestrator.recoverDelegatedTasks;
        assert.lengthOf(offers, 1);
        assert.lengthOf(harness.started, input.wakesAt + 1);
        const parent = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(
          parent.subagents.find((task) => task.id === taskId)?.completionDelivery?.state,
          "delivered",
        );
        assert.lengthOf(
          parent.messages.filter((message) => message.delegatedCompletion !== undefined),
          1,
        );
        // Each change to another provider hands the conversation over once.
        assert.lengthOf(
          parent.contextTransfers.filter((transfer) => transfer.type === "provider_handoff"),
          input.handoffs,
        );
      }),
    };
  });
  return {
    harness,
    offers,
    setup,
    target: { instanceId: target.instanceId, model: "test-model" },
    third: { instanceId: third.instanceId, model: "test-model" },
    layer: harness.layer.pipe(Layer.provide(requests)),
  };
});

it.effect.each([
  { name: "after the new provider took over", chat: "before", handoffs: 1 },
  { name: "when the new provider takes over", chat: "after", handoffs: 1 },
  { name: "when another account resumes it", driver: "codex", chat: "after", handoffs: 0 },
  { name: "after a queued send resumed it", driver: "codex", chat: "queued", handoffs: 0 },
  { name: "after a switch away and back", chat: "before", back: true, handoffs: 2 },
  { name: "once the thread switches back", chat: "none", back: true, handoffs: 0 },
] as const)("a delegated result reaches a switched parent $name", (testCase) =>
  Effect.scoped(
    Effect.gen(function* () {
      const { name, chat, handoffs } = testCase;
      const back = "back" in testCase;
      const fixture = yield* switchedParentFixture(
        name,
        "driver" in testCase ? testCase.driver : "claudeAgent",
      );
      const { harness, offers, target } = fixture;
      yield* Effect.gen(function* () {
        const parent = yield* fixture.setup;
        if (chat === "queued") yield* parent.chat(target);
        yield* finishBatchFixtureTurn(harness, parent.threadId, 0);
        if (chat !== "queued") yield* parent.select("away", target);
        if (chat === "before") yield* parent.chat();
        if (chat === "before" || chat === "queued") {
          yield* finishBatchFixtureTurn(harness, parent.threadId, 1);
          if (back) yield* parent.select("back", runSelection);
        }
        yield* parent.complete;
        if (chat === "after" || chat === "none") {
          // Until the switched conversation is proven to continue the parent's, the result waits.
          assert.isEmpty(offers);
          assert.lengthOf(yield* parent.heldItems, 1);
          yield* back ? parent.select("back", runSelection) : parent.chat();
        }
        yield* parent.wake;
        if (chat === "after") yield* finishBatchFixtureTurn(harness, parent.threadId, 1);
        yield* parent.assertDeliveredOnce({
          wakesAt: chat === "none" ? 1 : 2,
          on: back ? instanceId : target.instanceId,
          handoffs,
        });
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

it.effect.each(["failed", "for another conversation"] as const)(
  "a delegated result stays held for a switched parent whose handoff is %s",
  (handoff) =>
    Effect.scoped(
      Effect.gen(function* () {
        const fixture = yield* switchedParentFixture(`handoff ${handoff}`, "claudeAgent");
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const sink = yield* EventSink.EventSinkV2;
          const parent = yield* fixture.setup;
          yield* finishBatchFixtureTurn(fixture.harness, parent.threadId, 0);
          yield* parent.select("away", fixture.target);
          yield* parent.chat();
          yield* finishBatchFixtureTurn(fixture.harness, parent.threadId, 1);
          const { contextHandoffs } = yield* orchestrator.getThreadProjection(parent.threadId);
          assert.lengthOf(contextHandoffs, 1);
          const now = yield* DateTime.now;
          yield* sink.write({
            events: contextHandoffs.map((row) => ({
              id: EventId.make("event:handoff"),
              type: "context-handoff.updated" as const,
              threadId: parent.threadId,
              runId: row.targetRunId,
              occurredAt: now,
              payload:
                handoff === "failed"
                  ? { ...row, status: "failed" as const }
                  : { ...row, fromProviderThreadIds: [ProviderThreadId.make("other")] },
            })),
          });
          yield* parent.complete;
          yield* orchestrator.recoverDelegatedTasks;
          assert.isEmpty(fixture.offers);
          assert.lengthOf(yield* parent.heldItems, 1);
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
);

it.effect("a delegated result follows its parent to a third provider a steer moved it to", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fixture = yield* switchedParentFixture("steer to third", "claudeAgent", true);
      const { harness, target, third } = fixture;
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const parent = yield* fixture.setup;
        yield* finishBatchFixtureTurn(harness, parent.threadId, 0);
        yield* parent.select("away", target);
        const running = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* parent.chat();
        yield* Fiber.join(running);
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("steer"),
          threadId: parent.threadId,
          messageId: MessageId.make("message:steer"),
          text: "use this provider instead",
          attachments: [],
          modelSelection: third,
          dispatchMode: { type: "restart_active", targetRunId: harness.started[1]!.runId },
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();
        yield* finishBatchFixtureTurn(harness, parent.threadId, 2);
        yield* parent.complete;
        yield* parent.wake;
        yield* parent.assertDeliveredOnce({ wakesAt: 3, on: third.instanceId, handoffs: 2 });
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

it.effect("a schedule's delegated result returns to its own session, not the conversation", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fixture = yield* switchedParentFixture("schedule", "claudeAgent", false, false);
      const { harness } = fixture;
      yield* Effect.gen(function* () {
        const parent = yield* fixture.setup;
        yield* finishBatchFixtureTurn(harness, parent.threadId, 0);
        yield* parent.select("away", fixture.target);
        yield* parent.runSchedule(1, parent.taskId);
        // The conversation moves to the schedule's provider with a handoff that covers its run.
        yield* parent.chat();
        yield* finishBatchFixtureTurn(harness, parent.threadId, 2);
        yield* parent.complete;
        yield* parent.wake;
        const [schedule, conversation, wake] = harness.started
          .slice(1)
          .map((turn) => turn.providerThread.id);
        assert.notEqual(conversation, schedule);
        assert.equal(wake, schedule);
        yield* parent.assertDeliveredOnce({
          wakesAt: 3,
          on: fixture.target.instanceId,
          handoffs: 1,
        });
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

it.effect("a wake for a schedule's session is not handed what ran on another provider since", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fixture = yield* switchedParentFixture("two schedules", "claudeAgent", false, false);
      const { harness } = fixture;
      yield* Effect.gen(function* () {
        const parent = yield* fixture.setup;
        yield* finishBatchFixtureTurn(harness, parent.threadId, 0);
        yield* parent.runSchedule(1, parent.taskId);
        yield* parent.select("away", fixture.target);
        yield* parent.runSchedule(2);
        yield* parent.select("back", runSelection);
        yield* parent.complete;
        yield* parent.wake;
        assert.equal(harness.started[3]!.providerThread.id, harness.started[1]!.providerThread.id);
        yield* parent.assertDeliveredOnce({ wakesAt: 3, on: instanceId, handoffs: 0 });
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

it.effect("a schedule's result follows once a wake took the thread back to its conversation", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fixture = yield* switchedParentFixture("schedule then back", "claudeAgent");
      const { harness, offers } = fixture;
      yield* Effect.gen(function* () {
        const parent = yield* fixture.setup;
        yield* finishBatchFixtureTurn(harness, parent.threadId, 0);
        yield* parent.select("away", fixture.target);
        const scheduledTask = NodeId.make("task:from-the-schedule");
        yield* parent.runSchedule(1, scheduledTask);
        yield* parent.select("back", runSelection);
        yield* parent.complete;
        yield* parent.wake;
        assert.equal(harness.started[2]!.providerThread.id, harness.started[0]!.providerThread.id);
        // The handoff that covers the schedule's run is what lets its result go there too.
        yield* parent.assertDeliveredOnce({ wakesAt: 2, on: instanceId, handoffs: 1 });
        yield* parent.completeTask(scheduledTask);
        assert.lengthOf(offers, 2);
        assert.isEmpty(yield* parent.heldItems);
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

it.effect("a delegated result skips its parent's conversation once a compaction replaced it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fixture = yield* switchedParentFixture("replaced by compaction", "claudeAgent");
      const { harness } = fixture;
      yield* Effect.gen(function* () {
        const sink = yield* EventSink.EventSinkV2;
        const parent = yield* fixture.setup;
        yield* finishBatchFixtureTurn(harness, parent.threadId, 0);
        yield* parent.select("away", fixture.target);
        yield* parent.chat();
        yield* finishBatchFixtureTurn(harness, parent.threadId, 1);
        const compacted = harness.started[1]!;
        const now = yield* DateTime.now;
        yield* sink.write({
          events: [
            {
              id: EventId.make("event:compacted"),
              type: "turn-item.updated",
              threadId: parent.threadId,
              runId: compacted.runId,
              occurredAt: now,
              payload: {
                id: TurnItemId.make("item:compacted"),
                type: "compaction",
                driver: compacted.providerThread.driver,
                threadId: parent.threadId,
                runId: compacted.runId,
                nodeId: compacted.rootNodeId,
                providerThreadId: compacted.providerThread.id,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 50,
                status: "completed",
                title: null,
                startedAt: now,
                completedAt: now,
                updatedAt: now,
              },
            },
          ],
        });
        yield* parent.select("back", runSelection);
        yield* parent.chat(undefined, "chat-back");
        yield* finishBatchFixtureTurn(harness, parent.threadId, 2);
        const [abandoned, replacement] = [0, 2].map(
          (index) => harness.started[index]!.providerThread.id,
        );
        assert.notEqual(replacement, abandoned);
        yield* parent.complete;
        yield* parent.wake;
        assert.equal(harness.started[3]!.providerThread.id, replacement);
        yield* parent.assertDeliveredOnce({ wakesAt: 3, on: instanceId, handoffs: 2 });
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

it.effect("a server notice that resumes another account releases the held result", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fixture = yield* switchedParentFixture("notice on account", "codex");
      const { harness, offers, target } = fixture;
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const parent = yield* fixture.setup;
        yield* finishBatchFixtureTurn(harness, parent.threadId, 0);
        yield* parent.select("away", target);
        yield* parent.complete;
        assert.isEmpty(offers);
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("notice"),
          threadId: parent.threadId,
          messageId: MessageId.make("message:notice"),
          text: "A command finished.",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
          notification: {
            source: { kind: "background_task" },
            outcome: "completed",
            summary: "Command finished",
          },
        });
        yield* worker.drain();
        yield* parent.wake;
        yield* finishBatchFixtureTurn(harness, parent.threadId, 1);
        yield* parent.assertDeliveredOnce({ wakesAt: 2, on: target.instanceId, handoffs: 0 });
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

// rules.md#completion-binding: a cleared conversation learns that the work ended, not what it said.
it.effect.each([
  { name: "a cleared conversation", held: false },
  { name: "one cleared on another provider while it was held", held: true },
] as const)("a task's end reaches $name without its result", ({ name, held }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const fixture = yield* switchedParentFixture(name, "claudeAgent");
      const { harness, offers, target } = fixture;
      yield* Effect.gen(function* () {
        const parent = yield* fixture.setup;
        yield* finishBatchFixtureTurn(harness, parent.threadId, 0);
        if (held) {
          yield* parent.select("away", target);
          yield* parent.complete;
          assert.isEmpty(offers);
        }
        yield* parent.chat(undefined, "clear", true);
        yield* finishBatchFixtureTurn(harness, parent.threadId, 1);
        if (!held) yield* parent.complete;
        yield* parent.wake;
        assert.lengthOf(yield* parent.heldItems, held ? 1 : 0);
        yield* parent.assertAnnouncedOnce(2);
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

// The wake was stored with its results; a report ahead of it must not carry it into the new turn.
it.effect.each([
  { clear: "queued ahead of it", firstTurn: "completed", wakesAt: 3 },
  { clear: "sent past a held queue", firstTurn: "failed", wakesAt: 2 },
] as const)("a waiting wake loses its results to a clear $clear", ({ clear, firstTurn, wakesAt }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const fixture = yield* switchedParentFixture(`waiting wake ${clear}`, "claudeAgent");
      const { harness } = fixture;
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const parent = yield* fixture.setup;
        if (firstTurn === "completed") {
          yield* parent.chat(runSelection, "clear", true);
          yield* queueReportingNotice(
            parent.threadId,
            MessageId.make("message:report-ahead"),
            "A report ahead of the wake",
          );
        }
        yield* parent.complete;
        yield* parent.wake;
        const { messages } = yield* orchestrator.getThreadProjection(parent.threadId);
        assert.include(JSON.stringify(messages), "the delegated result text");
        yield* finishBatchFixtureTurn(harness, parent.threadId, 0, true, firstTurn);
        if (firstTurn === "failed") yield* parent.chat(undefined, "clear", true);
        // The end of a turn releases a held wake in the background.
        const wakeStarts = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) => event.type === "run.updated" && event.payload.status === "starting",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped({ startImmediately: true }),
        );
        for (let turn = 1; turn < wakesAt; turn++)
          yield* finishBatchFixtureTurn(harness, parent.threadId, turn);
        yield* Fiber.join(wakeStarts);
        yield* worker.drain();
        yield* parent.assertAnnouncedOnce(wakesAt);
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

// The running turn can take such a wake at a tool boundary, as it is stored.
it.effect(
  "a wake waiting in a cleared conversation stays without results as its tasks change",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fixture = yield* switchedParentFixture("wake after the clear", "claudeAgent");
        const { harness } = fixture;
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const parent = yield* fixture.setup;
          const siblingId = NodeId.make("task:sibling");
          yield* seedRemoteTasks(harness.started[0]!, [siblingId]);
          yield* finishBatchFixtureTurn(harness, parent.threadId, 0);
          yield* parent.chat(undefined, "clear", true);
          yield* parent.complete;
          yield* parent.wake;
          const wakeText = orchestrator
            .getThreadProjection(parent.threadId)
            .pipe(
              Effect.map(
                ({ messages }) =>
                  messages.find((message) => message.delegatedCompletion !== undefined)!.text,
              ),
            );
          yield* parent.completeTask(siblingId);
          const joined = yield* wakeText;
          assert.include(joined, siblingId);
          assert.notInclude(joined, "the delegated result text");
          yield* orchestrator.dispatch({
            type: "delegated_task.completion-delivery.acknowledge",
            commandId: CommandId.make("read-sibling"),
            parentThreadId: parent.threadId,
            taskId: siblingId,
            observedByRunId: harness.started[1]!.runId,
          });
          const remaining = yield* wakeText;
          assert.notInclude(remaining, siblingId);
          assert.notInclude(remaining, "the delegated result text");
          yield* finishBatchFixtureTurn(harness, parent.threadId, 1);
          yield* parent.assertAnnouncedOnce(2);
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
);

// A wake can join another message's turn, and only that turn's end settles it.
it.effect("a message sent as a joined wake's turn ends does not deliver the result again", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fixture = yield* switchedParentFixture("joined wake", "claudeAgent");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const parent = yield* fixture.setup;
        yield* parent.complete;
        yield* parent.wake;
        const projection = yield* orchestrator.getThreadProjection(parent.threadId);
        const wake = projection.messages.find((item) => item.delegatedCompletion !== undefined)!;
        const joined = projection.runs.find((run) => run.status === "running")!;
        const turn = projection.providerTurns[0]!;
        const now = yield* DateTime.now;
        yield* sink.write({
          events: [
            {
              id: EventId.make("event:joined"),
              type: "message.updated",
              threadId: parent.threadId,
              runId: joined.id,
              occurredAt: now,
              payload: { ...wake, runId: joined.id, updatedAt: now },
            },
            {
              id: EventId.make("event:turn-ended"),
              type: "provider-turn.updated",
              threadId: parent.threadId,
              runId: joined.id,
              driver,
              providerInstanceId: instanceId,
              occurredAt: now,
              payload: { ...turn, status: "completed", completedAt: now },
            },
          ],
        });
        yield* parent.chat(runSelection);
        assert.lengthOf(fixture.offers, 1);
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

// A failed turn holds the queue, so the picker can move before the user resumes it.
it.effect.each([
  { when: "was queued before it", next: "new", handoffs: 1 },
  { when: "finished after it", next: "first", handoffs: 0 },
] as const)(
  "a delegated result that $when follows a held queue to the $next provider",
  ({ when, next, handoffs }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const fixture = yield* switchedParentFixture(`held queue ${next}`, "claudeAgent");
        const { harness, offers, target } = fixture;
        const wakeQueued = when === "was queued before it";
        const destination = next === "new" ? target : runSelection;
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const parent = yield* fixture.setup;
          if (wakeQueued) {
            yield* parent.complete;
            yield* parent.wake;
          }
          yield* parent.chat(destination);
          yield* finishBatchFixtureTurn(harness, parent.threadId, 0, true, "failed");
          assert.lengthOf(harness.started, 1);
          yield* parent.select("away", target);
          if (!wakeQueued) {
            yield* parent.complete;
            assert.isEmpty(offers);
          }
          yield* orchestrator.dispatch({
            type: "queue.resume",
            commandId: CommandId.make("resume"),
            threadId: parent.threadId,
          });
          yield* worker.drain();
          assert.lengthOf(harness.started, 2);
          assert.include(harness.started[1]!.message.text, "carry on here");
          if (!wakeQueued) yield* parent.wake;
          // The end of a turn releases the wake in the background.
          const wakeStarts = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) => event.type === "run.updated" && event.payload.status === "starting",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
          yield* finishBatchFixtureTurn(harness, parent.threadId, 1);
          yield* Fiber.join(wakeStarts);
          yield* worker.drain();
          yield* parent.assertDeliveredOnce({
            wakesAt: 2,
            on: destination.instanceId,
            handoffs,
          });
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
);

it.effect("a wake queued behind its switched parent's next message runs on the new provider", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fixture = yield* switchedParentFixture("queued wake", "claudeAgent");
      yield* Effect.gen(function* () {
        const parent = yield* fixture.setup;
        yield* parent.chat(fixture.target);
        yield* parent.complete;
        yield* parent.wake;
        yield* finishBatchFixtureTurn(fixture.harness, parent.threadId, 0);
        yield* finishBatchFixtureTurn(fixture.harness, parent.threadId, 1);
        assert.isEmpty(yield* parent.heldItems);
        yield* parent.assertDeliveredOnce({
          wakesAt: 2,
          on: fixture.target.instanceId,
          handoffs: 1,
        });
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

it.effect.each([false, true])(
  "settles a steered completion wake whose parent run is before the last compaction (restart by intent: %s)",
  (intentNamesTarget) =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* nextTurnSelectionHarness(
          `steered-wake-after-compaction-${intentNamesTarget}`,
          { canRestart: true, canSteer: false, runContinuationWorker: false },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const { threadId, steered, firstTaskId, finishTurn } = yield* restartCompletionWake(
            harness,
            false,
            true,
            intentNamesTarget,
          );
          yield* finishTurn(steered);
          const tasks = (yield* orchestrator.getThreadProjection(threadId)).subagents;
          assert.equal(
            tasks.find((task) => task.id === firstTaskId)?.completionDelivery?.state,
            "delivered",
          );
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect(
  "offers the next completion wake when a steer restarts a wake a sibling finished behind",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* nextTurnSelectionHarness("steered-completion-wake-behind", {
          canRestart: true,
          canSteer: false,
          runContinuationWorker: false,
        });
        const offers: ProviderContinuationRequests.ProviderContinuationRequest[] = [];
        const requests = Layer.succeed(ProviderContinuationRequests.ProviderContinuationRequests, {
          offer: (request) => Effect.sync(() => void offers.push(request)),
          take: Effect.never,
        });
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const { threadId, origin, firstTaskId, siblingTaskId } = yield* restartCompletionWake(
            harness,
            true,
          );
          const projection = yield* orchestrator.getThreadProjection(threadId);
          const delivery = projection.runs.find((run) => run.id === origin.runId)
            ?.delegatedCompletion?.delivery;
          assert.deepInclude(delivery ?? {}, { generation: 2, taskIds: [siblingTaskId] });
          const tasks = new Map(
            projection.subagents.map((task) => [task.id, task.completionDelivery?.state]),
          );
          assert.equal(tasks.get(firstTaskId), "delivered");
          assert.equal(tasks.get(siblingTaskId), "claimed");
          assert.deepEqual(offers.at(-1)?.delegatedCompletion, {
            parentRunId: origin.runId,
            generation: 2,
            messageId: delivery!.messageId,
          });
        }).pipe(Effect.provide(harness.layer.pipe(Layer.provide(requests))));
      }),
    ),
);

// Codex flushes held drafts after the final answer; reserve their pre-steer position before turn end.
it.effect("keeps a held commentary draft before the steer when turn end flushes it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { events, started, layer, startFirstTurn } =
        yield* nextTurnSelectionHarness("steering-held-draft");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
        const now = yield* DateTime.now;
        const assistantItem = (id: string, text: string, streaming: boolean) =>
          ({
            type: "turn_item.updated",
            driver,
            turnItem: {
              id: TurnItemId.make(id),
              threadId,
              runId: first.runId,
              nodeId: first.rootNodeId,
              providerThreadId: turn.providerThreadId,
              providerTurnId: turn.id,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 0,
              status: streaming ? "running" : "completed",
              title: null,
              startedAt: now,
              completedAt: streaming ? null : now,
              updatedAt: now,
              type: "assistant_message",
              messageId: MessageId.make(`message:${id}`),
              text,
              streaming,
            },
          }) satisfies ProviderAdapter.ProviderAdapterEvent;
        const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
          orchestrator.streamDomainEvents.pipe(
            Stream.filter(predicate),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );

        yield* Queue.offer(events, assistantItem("draft", "Let me look at the", true));
        const commentaryWritten = yield* watch(
          (event) => event.type === "turn-item.updated" && event.payload.id === "commentary",
        );
        yield* Queue.offer(events, assistantItem("commentary", "Checking the popover.", false));
        yield* Fiber.join(commentaryWritten);

        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("steer"),
          threadId,
          messageId: MessageId.make("message:steer"),
          text: "fix the popover",
          attachments: [],
          dispatchMode: { type: "steer_active", targetRunId: first.runId },
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();

        const settled = yield* watch(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === first.runId &&
            event.payload.status === "completed",
        );
        yield* Queue.offer(events, assistantItem("answer", "All fixed.", false));
        yield* Queue.offer(events, assistantItem("draft", "Let me look at the", false));
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
        });
        yield* Queue.offer(events, {
          type: "turn.terminal",
          driver,
          providerThreadId: turn.providerThreadId,
          providerTurnId: turn.id,
          runOrdinal: first.runOrdinal,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });
        yield* Fiber.join(settled);
        yield* worker.drain();

        const items = (yield* orchestrator.getThreadProjection(threadId)).turnItems
          .toSorted((left, right) => left.ordinal - right.ordinal)
          .flatMap((item) =>
            item.type === "user_message"
              ? [String(item.messageId)]
              : item.type === "assistant_message"
                ? [String(item.id)]
                : [],
          );
        assert.deepEqual(items, [
          "message:first",
          "draft",
          "commentary",
          "message:steer",
          "answer",
        ]);
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("steers a promoted queued message with the selection it was queued with", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "promote-queued-selection",
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("queued"),
          threadId,
          messageId: MessageId.make("message:queued"),
          text: "queued",
          attachments: [],
          modelSelection: composerSelection,
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.status === "queued",
        )!;
        yield* orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("promote"),
          threadId,
          queuedRunId: queuedRun.id,
          targetRunId: started[0]!.runId,
        });
        yield* worker.drain();

        const projection = yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(steered, ["queued"]);
        assert.deepEqual(projection.thread.modelSelection, composerSelection);
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("restarts with the promoted message and marks its model switch", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "promote-restart-switch",
        { canRestart: true, canSteer: false },
      );
      const otherSelection = { ...runSelection, model: "other-model" };
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const active = yield* orchestrator.getThreadRecords(threadId, ["runs", "messages"]);
        const running = active.runs.find((run) => run.id === started[0]!.runId)!;
        const report = {
          ...active.messages.find((message) => message.id === running.userMessageId)!,
          id: MessageId.make("message:previous-report"),
          text: "Report already read.",
        };
        const now = yield* DateTime.now;
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              id: EventId.make("previous-queued-report"),
              type: "message.updated",
              threadId,
              runId: running.id,
              occurredAt: now,
              payload: report,
            },
            {
              id: EventId.make("previous-report-batch"),
              type: "run.updated",
              threadId,
              runId: running.id,
              occurredAt: now,
              payload: {
                ...running,
                queuedReportMessageIds: [report.id],
              },
            },
          ],
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("queued"),
          threadId,
          messageId: MessageId.make("message:queued"),
          text: "queued",
          attachments: [],
          modelSelection: otherSelection,
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.status === "queued",
        )!;
        yield* orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("promote"),
          threadId,
          queuedRunId: queuedRun.id,
          targetRunId: started[0]!.runId,
        });
        yield* worker.drain();

        assert.deepEqual(
          started.map((turn) => turn.message.text),
          ["first", "queued"],
        );
        const promoted = (yield* orchestrator.getThreadProjection(threadId)).turnItems.find(
          (item) => item.type === "user_message" && item.messageId === "message:queued",
        );
        assert.deepEqual(promoted?.type === "user_message" ? promoted.modelSwitch : undefined, {
          from: runSelection,
          to: otherSelection,
        });
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect.each(["user", "agent"] as const)(
  "keeps a queued message queued when the %s promotes it into a run that Stop reached",
  (requester) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `steering-after-stop-${requester}`,
          { activeSteeringInterruptsTools: true },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("queued"),
            threadId,
            messageId: MessageId.make("message:queued"),
            text: "queued",
            attachments: [],
            modelSelection: runSelection,
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
          const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (run) => run.status === "queued",
          )!;
          // The worker has not delivered the interrupt yet, so the run still reads as running.
          yield* orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("stop"),
            threadId,
            runId: first.runId,
            holdQueue: true,
          });

          const promoteError = yield* orchestrator
            .dispatch({
              type: "queued-message.promote-to-steer",
              commandId: CommandId.make("promote"),
              threadId,
              queuedRunId: queuedRun.id,
              targetRunId: first.runId,
              ...(requester === "agent" ? { requestedBy: "agent" as const } : {}),
            })
            .pipe(Effect.flip);
          yield* worker.drain();

          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(promoteError._tag, "OrchestratorDispatchError");
          assert.deepEqual(steered, []);
          const queued = projection.runs.find((run) => run.id === queuedRun.id);
          assert.equal(queued?.status, "queued");
          assert.isTrue(queued?.queueHeld);
          assert.deepEqual(yield* claimAtToolBoundary(threadId, first.runId), []);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

// regression: #32891 a restart into a failed provider turn is lost
it.effect("queues a restart sent into a provider turn that failed before its run settled", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { events, started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "restart-after-failed-unsettled",
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
        const turnFailed = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "provider-turn.updated" &&
              event.payload.id === turn.id &&
              event.payload.status === "failed",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...turn, status: "failed", completedAt: yield* DateTime.now },
        });
        yield* Fiber.join(turnFailed);

        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("restart"),
          threadId,
          messageId: MessageId.make("message:restart"),
          text: "restart",
          attachments: [],
          modelSelection: runSelection,
          dispatchMode: { type: "restart_active", targetRunId: first.runId },
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();

        assert.deepEqual(steered, []);
        const projection = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(
          projection.runs.find((run) => run.userMessageId === "message:restart")?.status,
          "queued",
        );
      }).pipe(Effect.provide(layer));
    }),
  ),
);

const offerAtToolBoundary = Effect.fn("offerAtToolBoundary")(function* (
  threadId: ThreadId,
  runId: RunId,
) {
  const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
  const projection = yield* (yield* Orchestrator.OrchestratorV2).getThreadProjection(threadId);
  const attemptId = projection.runs.find((run) => run.id === runId)?.activeAttemptId;
  // The hook's own turn: the run's latest provider turn.
  const providerTurnId = projection.providerTurns.findLast(
    (turn) => turn.runAttemptId === attemptId,
  )!.id;
  return yield* requests.claimAgentMessages!({ threadId, runId, providerTurnId });
});

const claimAtToolBoundary = (threadId: ThreadId, runId: RunId) =>
  offerAtToolBoundary(threadId, runId).pipe(
    Effect.map((offers) => offers.map((offer) => offer.text)),
  );

it.effect("abandons an open Claude report offer on startup without a delivery receipt", () =>
  Effect.gen(function* () {
    const { databaseLayer, started, steered, layer, startFirstTurn } =
      yield* nextTurnSelectionHarness("report-offer-recovery", {
        providerDriver: ProviderDriverKind.make("claudeAgent"),
        activeSteeringInterruptsTools: true,
        settingsLayer: claudeSteerSettings("toolBoundary"),
      });
    const recoveryLayer = Layer.mergeAll(
      ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
      TurnItemPositionStore.layer,
      IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
    ).pipe(Layer.provide(databaseLayer));
    yield* Effect.gen(function* () {
      const engine = yield* Orchestrator.OrchestratorV2;
      const ownerId = yield* startFirstTurn;
      const reporterId = ThreadId.make("thread:boundary-reporter");
      const messageId = MessageId.make("message:report-to:boundary-recovery");
      yield* engine.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-boundary-reporter"),
        threadId: reporterId,
        projectId: (yield* engine.getThreadProjection(ownerId)).thread.projectId,
        title: "Reporter",
        modelSelection: started[0]!.modelSelection,
        runtimeMode: "auto",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        reportTo: { threadId: ownerId },
        createdBy: "user",
        creationSource: "web",
      });
      yield* engine.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("send-boundary-report"),
        threadId: ownerId,
        messageId,
        text: "The report is ready.",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
        notification: {
          source: { kind: "reporting_thread", childThreadId: reporterId },
          outcome: "completed",
          summary: "Report ready",
        },
      });
      const offers = yield* offerAtToolBoundary(ownerId, started[0]!.runId);
      assert.lengthOf(offers, 1);
      const before = yield* engine.getThreadProjection(ownerId);
      const queued = before.runs.find((run) => run.userMessageId === messageId)!;
      assert.equal(queued.boundaryOffer?.id, offers[0]!.id);
      const recover = yield* makeClaudeBoundaryReceiptRecovery;
      yield* recover;
      yield* recover;
      const owner = yield* engine.getThreadProjection(ownerId);
      const abandoned = owner.runs.find((run) => run.id === queued.id)!;
      assert.equal(abandoned.status, "cancelled");
      assert.isUndefined(abandoned.boundaryOffer);
      assert.isFalse(
        owner.turnItems.some(
          (item) =>
            item.id === IdAllocator.derive.userTurnItem({ messageId }) &&
            item.runId === started[0]!.runId,
        ),
      );
      assert.deepEqual(steered, []);
      const reporter = yield* engine.getThreadProjection(reporterId);
      assert.lengthOf(
        reporter.turnItems.filter((item) => item.title === "Report delivery issue"),
        1,
      );
    }).pipe(Effect.provide(Layer.merge(recoveryLayer, layer)));
  }),
);

/** Claude saved the offers in its session history. */
const receiveAtToolBoundary = Effect.fn("receiveAtToolBoundary")(function* (
  threadId: ThreadId,
  runId: RunId,
  offers: ReadonlyArray<ProviderContinuationRequests.AgentMessageOffer>,
) {
  const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
  yield* requests.acknowledgeAgentMessages!({ threadId, runId, offers });
});

const sendUpdate = Effect.fn("sendUpdate")(function* (
  threadId: ThreadId,
  createdBy: "agent" | "user",
  mode: "auto" | "steer",
  attachments: ReadonlyArray<ChatAttachment> = [],
  text = "progress update",
  senderThreadId?: ThreadId,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const result = yield* threads.sendToThread({
    projectId: (yield* orchestrator.getThreadProjection(threadId)).thread.projectId,
    commandId: CommandId.make("update"),
    threadId,
    messageId: MessageId.make("message:update"),
    text,
    attachments,
    mode,
    createdBy,
    creationSource: createdBy === "agent" ? "mcp" : "web",
    ...(senderThreadId === undefined ? {} : { senderThreadId }),
  });
  yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
  return result;
});

it.effect.each([
  { mode: "auto", attachments: [] },
  { mode: "steer", attachments: [] },
  { mode: "auto", attachments: [imageAttachment] },
  { mode: "steer", attachments: [imageAttachment] },
] as const)(
  "queues an agent $mode update behind a turn whose steering cancels tools (attachments=$attachments.length)",
  ({ mode, attachments }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { events, started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `agent-update-queued-${mode}-${attachments.length}`,
          { activeSteeringInterruptsTools: true },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          const result = yield* sendUpdate(threadId, "agent", mode, attachments);
          assert.equal(result.delivery, "queued");
          assert.deepEqual(steered, []);
          const pending = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(pending.runs.find((run) => run.id === first.runId)?.status, "running");

          const completed = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === first.runId &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          const turn = pending.providerTurns[0]!;
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
          });
          yield* Queue.offer(events, {
            type: "turn.terminal",
            driver,
            providerThreadId: turn.providerThreadId,
            providerTurnId: turn.id,
            runOrdinal: first.runOrdinal,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
          yield* Fiber.join(completed);
          yield* worker.drain();
          yield* orchestrator.resumeQueuedRuns;
          yield* worker.drain();
          assert.deepEqual(
            started.map((input) => input.message.messageId),
            [MessageId.make("message:first"), MessageId.make("message:update")],
          );
          assert.deepEqual(started[1]?.message.attachments, attachments);
          assert.equal(started[1]?.message.createdBy, "agent");
          assert.deepEqual(steered, []);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect.each([
  { createdBy: "user", activeSteeringInterruptsTools: false },
  { createdBy: "agent", activeSteeringInterruptsTools: false },
] as const)(
  "steers an update from $createdBy when steering is allowed (interruptsTools=$activeSteeringInterruptsTools)",
  ({ createdBy, activeSteeringInterruptsTools }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `update-steered-${createdBy}-${activeSteeringInterruptsTools}`,
          { activeSteeringInterruptsTools },
        );
        yield* Effect.gen(function* () {
          const threadId = yield* startFirstTurn;
          const result = yield* sendUpdate(
            threadId,
            createdBy,
            createdBy === "agent" ? "auto" : "steer",
          );
          assert.equal(result.delivery, "steered");
          assert.deepEqual(steered, [
            createdBy === "agent"
              ? "[T3 Code: this message came through T3 Code's tools, not from the user typing in this chat.]\n\nprogress update"
              : "progress update",
          ]);
          assert.equal(started.length, 1);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect("switches Claude steering delivery while a turn is running", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const providerDriver = ProviderDriverKind.make("claudeAgent");
      const interrupts: Array<true | undefined> = [];
      const { layer, startFirstTurn, started, steered } = yield* nextTurnSelectionHarness(
        "claude-steer-delivery",
        {
          providerDriver,
          onSteer: (input) => Effect.sync(() => void interrupts.push(input.interrupt)),
        },
      );
      yield* Effect.gen(function* () {
        const threadId = yield* startFirstTurn;
        const runId = started[0]!.runId;
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const settings = yield* ServerSettings.ServerSettingsService;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;

        yield* sendUpdate(threadId, "user", "steer");
        assert.deepEqual(steered, ["progress update"]);
        assert.deepEqual(interrupts, [undefined]);

        yield* settings.updateProviderInstance({
          operation: "upsert",
          instanceId,
          instance: { driver: providerDriver, config: { steerDelivery: "toolBoundary" } },
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("boundary-steer"),
          threadId,
          messageId: MessageId.make("message:boundary-steer"),
          text: "Wait for the tools",
          attachments: [],
          dispatchMode: { type: "steer_active", targetRunId: runId },
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();
        assert.deepEqual(steered, ["progress update"]);
        assert.deepEqual(interrupts, [undefined]);

        yield* settings.updateProviderInstance({
          operation: "upsert",
          instanceId,
          instance: { driver: providerDriver, config: { steerDelivery: "upstream" } },
        });
        const offers = yield* offerAtToolBoundary(threadId, runId);
        assert.deepEqual(
          offers.map((offer) => offer.text),
          ["Wait for the tools"],
        );
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("native-steer"),
          threadId,
          messageId: MessageId.make("message:native-steer"),
          text: "Back to the native queue",
          attachments: [],
          dispatchMode: { type: "steer_active", targetRunId: runId },
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();
        assert.deepEqual(steered, ["progress update", "Back to the native queue"]);

        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("ordinary-queue"),
          threadId,
          messageId: MessageId.make("message:ordinary-queue"),
          text: "Send only when asked",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        assert.deepEqual(yield* offerAtToolBoundary(threadId, runId), []);
        const queued = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.userMessageId === "message:ordinary-queue",
        )!;
        yield* orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("send-now"),
          threadId,
          queuedRunId: queued.id,
          targetRunId: runId,
          interrupt: true,
        });
        yield* worker.drain();
        assert.deepEqual(steered, [
          "progress update",
          "Back to the native queue",
          "Send only when asked",
        ]);
        assert.deepEqual(interrupts, [undefined, undefined, true]);
        assert.lengthOf(started, 1);
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("keeps goal control commands queued instead of offering them as hook context", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "agent-goal-boundary",
        { activeSteeringInterruptsTools: true },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadId = yield* startFirstTurn;
        const sent = yield* sendUpdate(threadId, "agent", "auto", [], "/goal clear");
        assert.deepEqual(yield* offerAtToolBoundary(threadId, started[0]!.runId), []);
        const queued = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.id === sent.run.id,
        );
        assert.equal(queued?.status, "queued");
        assert.isUndefined(queued?.boundaryOffer);
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("keeping full history preserves Claude's requested delivery", () =>
  Effect.gen(function* () {
    const name = "claude-keep-history-delivery";
    const providerDriver = ProviderDriverKind.make("claudeAgent");
    const { layer, started, startFirstTurn } = yield* nextTurnSelectionHarness(name, {
      providerDriver,
      settingsLayer: claudeSteerSettings("toolBoundary"),
    });
    yield* Effect.gen(function* () {
      const manager = yield* ThreadManagement.ThreadManagementService;
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = yield* startFirstTurn;
      const firstRunId = started[0]!.runId;
      const send = (mode: "auto" | "steer" | "queue") =>
        manager.sendToThread({
          projectId: ProjectId.make(`project:${name}`),
          threadId,
          commandId: CommandId.make(`command:keep-history:${mode}`),
          messageId: MessageId.make(`message:keep-history:${mode}`),
          text: `Update sent with ${mode}`,
          attachments: [],
          mode,
          contextPolicy: "keep",
          createdBy: "agent",
          creationSource: "mcp",
          senderThreadId: ThreadId.make("thread:keep-history-sender"),
        });
      const auto = yield* send("auto");
      const steer = yield* send("steer");
      const queue = yield* send("queue");
      for (const result of [auto, steer, queue]) {
        assert.equal(result.delivery, "queued");
        assert.isTrue(result.run.keepFullHistory);
      }
      const offers = yield* offerAtToolBoundary(threadId, firstRunId);
      assert.deepEqual(
        offers.map((row) => row.messageId),
        [auto.message.id, steer.message.id],
      );
      yield* receiveAtToolBoundary(threadId, firstRunId, offers);
      const projection = yield* orchestrator.getThreadProjection(threadId);
      for (const result of [auto, steer]) {
        assert.equal(
          projection.messages.find((row) => row.id === result.message.id)?.runId,
          firstRunId,
        );
      }
      assert.deepEqual(
        projection.runs.filter((row) => row.status === "queued").map((row) => row.id),
        [queue.run.id],
      );
    }).pipe(Effect.provide(layer));
  }),
);

it.effect.each(["still held", "released"] as const)(
  "at Claude's next tool boundary, a delegated task notice whose task is %s keeps later steers moving",
  (state) =>
    Effect.gen(function* () {
      const name = `claude-held-notice-boundary-${state.replace(" ", "-")}`;
      const { layer, started, startFirstTurn } = yield* nextTurnSelectionHarness(name, {
        providerDriver: ProviderDriverKind.make("claudeAgent"),
        settingsLayer: claudeSteerSettings("toolBoundary"),
      });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadId = yield* startFirstTurn;
        const parent = yield* orchestrator.getThreadProjection(threadId);
        const parentRun = parent.runs.find((run) => run.id === started[0]!.runId)!;
        const taskId = NodeId.make("task:held-notice");
        const childThreadId = ThreadId.make("thread:held-notice-child");
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create-held-notice-child"),
          threadId: childThreadId,
          projectId: parent.thread.projectId,
          title: "Held child",
          modelSelection: parent.thread.modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "agent",
          creationSource: "mcp",
        });
        const now = yield* DateTime.now;
        // The task's message waits in its child thread's held queue, as DelegatedTaskHoldReactor sees it.
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              id: EventId.make("held-notice:task"),
              type: "subagent.updated",
              threadId,
              runId: parentRun.id,
              nodeId: taskId,
              occurredAt: now,
              payload: {
                id: taskId,
                threadId,
                runId: parentRun.id,
                parentNodeId: parentRun.rootNodeId!,
                origin: "app_owned",
                createdBy: "agent",
                driver: ProviderDriverKind.make("claudeAgent"),
                providerInstanceId: parentRun.providerInstanceId,
                providerThreadId: null,
                childThreadId,
                nativeTaskRef: null,
                prompt: "Do delegated work",
                title: "Held task",
                model: null,
                completionWake: "always",
                status: "idle",
                result: null,
                startedAt: now,
                completedAt: null,
                updatedAt: now,
              },
            },
            {
              id: EventId.make("held-notice:child-run"),
              type: "run.updated",
              threadId: childThreadId,
              runId: RunId.make("run:held-notice-child"),
              occurredAt: now,
              payload: {
                ...parentRun,
                id: RunId.make("run:held-notice-child"),
                threadId: childThreadId,
                status: "queued",
                queueHeld: true,
                delegatedTaskId: taskId,
              },
            },
          ],
        });
        const key = `${taskId}:run:held-notice-child:1`;
        const messageId = MessageId.make(`message:delegated-task-held:${key}`);
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`server:delegated-task-held:${key}`),
          threadId,
          messageId,
          text: `Delegated task ${taskId} has not run.`,
          notification: {
            source: { kind: "delegated_task", taskIds: [taskId], childThreadId },
            outcome: "updated",
            summary: "Delegated task is held",
          },
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
        });
        if (state === "released") {
          // The child ran its message after the notice was queued, so the notice is obsolete.
          const childRun = (yield* orchestrator.getThreadProjection(childThreadId)).runs[0]!;
          yield* (yield* EventSink.EventSinkV2).write({
            events: [
              {
                id: EventId.make("held-notice:child-released"),
                type: "run.updated",
                threadId: childThreadId,
                runId: childRun.id,
                occurredAt: yield* DateTime.now,
                payload: { ...childRun, queueHeld: false },
              },
            ],
          });
        }
        const update = yield* sendUpdate(threadId, "agent", "auto");
        const offers = yield* offerAtToolBoundary(threadId, parentRun.id);
        assert.deepEqual(
          offers.map((offer) => offer.messageId),
          state === "released" ? [update.message.id] : [messageId, update.message.id],
        );
        const notice = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.userMessageId === messageId,
        );
        assert.equal(notice?.status, state === "released" ? "cancelled" : "queued");
      }).pipe(Effect.provide(layer));
    }),
);

it.effect("an agent update joins the running turn at its next tool boundary, once", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { events, started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "agent-update-tool-boundary",
        { activeSteeringInterruptsTools: true },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        // The update arrives while a long tool call runs; nothing reaches the provider.
        const sent = yield* sendUpdate(threadId, "agent", "auto");
        assert.equal(sent.delivery, "queued");
        assert.deepEqual(steered, []);

        // A hook of a replaced turn cannot offer into the run's current turn.
        const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
        assert.deepEqual(
          yield* requests.claimAgentMessages!({
            threadId,
            runId: first.runId,
            providerTurnId: ProviderTurnId.make("provider-turn:replaced"),
          }),
          [],
        );
        const offers = yield* offerAtToolBoundary(threadId, first.runId);
        assert.deepEqual(
          offers.map((offer) => offer.text),
          ["progress update"],
        );
        assert.deepEqual(yield* claimAtToolBoundary(threadId, first.runId), []);
        // Until Claude saves the offer, the update stays queued and nothing else starts it.
        const offered = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(offered.runs.find((run) => run.id === sent.run.id)?.status, "queued");
        // A repeated receipt replays the first one.
        yield* receiveAtToolBoundary(threadId, first.runId, offers);
        yield* receiveAtToolBoundary(threadId, first.runId, offers);
        const joined = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(
          joined.messages.find((message) => message.id === MessageId.make("message:update"))?.runId,
          first.runId,
        );
        assert.isFalse(joined.runs.some((run) => run.status === "queued"));
        // The sender waits on the run it was given; the run that took the update answers.
        const waiting = yield* (yield* ThreadManagement.ThreadManagementService)
          .waitForThread({
            projectId: joined.thread.projectId,
            threadId,
            runId: sent.run.id,
            timeoutMs: 1,
          })
          .pipe(Effect.forkScoped);
        yield* TestClock.adjust("1 second");
        const waited = yield* Fiber.join(waiting);
        assert.equal(waited.run?.id, first.runId);
        assert.isTrue(waited.timedOut);

        // The turn ends; the update does not start another one.
        const completed = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === first.runId &&
              event.payload.status === "completed",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        const turn = joined.providerTurns[0]!;
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
        });
        yield* Queue.offer(events, {
          type: "turn.terminal",
          driver,
          providerThreadId: turn.providerThreadId,
          providerTurnId: turn.id,
          runOrdinal: first.runOrdinal,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });
        yield* Fiber.join(completed);
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();
        assert.equal(started.length, 1);
        assert.deepEqual(steered, []);
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect.each([
  "accepted",
  "rejected",
  "rejected with an unprefixed message id",
  "recovered ACP session",
] as const)("batches only agent notices for a text-only provider (%s)", (path) =>
  Effect.scoped(
    Effect.gen(function* () {
      const recovering = path === "recovered ACP session";
      const accepted = path === "accepted" || recovering;
      const textDriver = ProviderDriverKind.make(recovering ? "acpRegistry" : "opencode");
      const attempts: ProviderAdapter.ProviderAdapterTurnInput[] = [];
      const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "text-only-message-batch",
        {
          providerDriver: textDriver,
          rejectPrompt: (turn) => !accepted && turn.runOrdinal === 2,
          ...(recovering
            ? {
                replacementNativeThreadId: "recovered-native-thread",
                beforePrompt: (turn: ProviderAdapter.ProviderAdapterTurnInput) =>
                  Effect.gen(function* () {
                    if (turn.runOrdinal !== 2) return;
                    attempts.push(turn);
                    if (attempts.length !== 1) return;
                    return yield* new ProviderAdapter.ProviderAdapterTurnStartError({
                      driver: textDriver,
                      threadId: turn.threadId,
                      providerThreadId: turn.providerThread.id,
                      runId: turn.runId,
                      refusedBeforePrompt: true,
                      cause: new AcpRequestError({
                        code: -32602,
                        errorMessage: "The ACP session is gone",
                        method: "session/load",
                      }),
                    });
                  }),
              }
            : {}),
        },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        const owner = (yield* orchestrator.getThreadProjection(threadId)).thread;
        assert.equal(owner.runtimeMode, "full-access");
        const leadMessageId = MessageId.make("message:report-to:fixture:lead");
        const memberMessageId = MessageId.make(
          path === "rejected with an unprefixed message id"
            ? "message:fixture:member"
            : "message:report-to:fixture:member",
        );
        yield* queueReportingNotice(threadId, leadMessageId, "Lead report");
        const memberReporter = yield* queueReportingNotice(
          threadId,
          memberMessageId,
          "Agent follow-up",
        );
        const withdrawnId = yield* queueReportingNotice(
          threadId,
          MessageId.make("message:report-to:fixture:withdrawn"),
          "Withdrawn report",
        );
        const humanMessageId = MessageId.make("human-follow-up");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("human-follow-up"),
          threadId,
          messageId: humanMessageId,
          text: "Human follow-up",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* orchestrator.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("withdraw-report-to"),
          threadId: withdrawnId,
          reportTo: null,
        });
        const completed = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === first.runId &&
              event.payload.status === "completed",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver: textDriver,
          providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
        });
        yield* Queue.offer(events, {
          type: "turn.terminal",
          driver: textDriver,
          providerThreadId: turn.providerThreadId,
          providerTurnId: turn.id,
          runOrdinal: first.runOrdinal,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });
        yield* Fiber.join(completed);
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();

        assert.lengthOf(started, 2);
        if (recovering) {
          assert.deepEqual(
            attempts.map((turn) => turn.providerThread.nativeThreadRef?.nativeId),
            ["native-thread", "recovered-native-thread"],
          );
          assert.include(attempts[0]!.message.text, "Lead report");
          assert.include(attempts[0]!.message.text, "Agent follow-up");
        }
        assert.include(started[1]!.message.text, "Lead report");
        assert.notInclude(started[1]!.message.text, "Human follow-up");
        assert.include(started[1]!.message.text, "Agent follow-up");
        assert.notInclude(started[1]!.message.text, "Withdrawn report");
        const { turnItems } = yield* orchestrator.getThreadProjection(withdrawnId);
        assert.isTrue(turnItems.some((item) => item.title === "Report delivery issue"));
        const ownerProjection = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(
          ownerProjection.runs.find((run) => run.userMessageId === humanMessageId)?.status,
          "queued",
        );
        const receiving = ownerProjection.runs.find((run) => run.id === started[1]!.runId)!;
        assert.deepEqual(receiving.queuedReportMessageIds, [memberMessageId]);
        assert.equal(receiving.status, accepted ? "running" : "failed");
        const reporter = yield* orchestrator.getThreadProjection(memberReporter);
        assert.lengthOf(
          reporter.turnItems.filter((item) => item.title === "Report delivery issue"),
          accepted ? 0 : 1,
        );
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect.each(["delivered", "stopped"] as const)(
  "batches unread Claude reports only on submission (%s)",
  (outcome) =>
    Effect.scoped(
      Effect.gen(function* () {
        const preparing = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const { events, started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          "agent-update-late-withdraw",
          {
            activeSteeringInterruptsTools: true,
            beforePrompt: (turn) =>
              outcome === "stopped" && turn.runOrdinal > 1
                ? Deferred.succeed(preparing, undefined).pipe(
                    Effect.andThen(Deferred.await(release)),
                  )
                : Effect.void,
          },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          const firstSender = yield* queueReportingNotice(
            threadId,
            MessageId.make("message:report-to:first"),
            "First report",
          );
          const secondSender = yield* queueReportingNotice(
            threadId,
            MessageId.make("message:report-to:second"),
            "Second report",
          );
          const offers = yield* offerAtToolBoundary(threadId, first.runId);
          assert.lengthOf(offers, 2);
          const completed = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === first.runId &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
          });
          yield* Queue.offer(events, {
            type: "turn.terminal",
            driver,
            providerThreadId: turn.providerThreadId,
            providerTurnId: turn.id,
            runOrdinal: first.runOrdinal,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
          yield* Fiber.join(completed);
          yield* worker.drain();
          yield* orchestrator.resumeQueuedRuns;
          yield* worker.drain();
          // Still offered, so nothing starts it.
          assert.equal(started.length, 1);
          yield* requests.withdrawAgentMessages!({ threadId, runId: first.runId, offers });
          if (outcome === "stopped") {
            const sending = yield* worker.drain().pipe(Effect.forkScoped);
            yield* Deferred.await(preparing);
            yield* orchestrator.dispatch({
              type: "thread.stop",
              commandId: CommandId.make("stop-before-report-input"),
              threadId,
            });
            yield* Deferred.succeed(release, undefined);
            yield* Fiber.join(sending);
            const persisted = yield* orchestrator.getThreadProjection(threadId);
            assert.equal(started.length, 1);
            const follower = persisted.runs.find((run) => run.id === offers[1]?.queuedRunId);
            assert.equal(follower?.status, "queued");
            assert.isTrue(follower?.queueHeld);
            assert.equal(
              persisted.messages.find((message) => message.id === offers[1]?.messageId)?.runId,
              follower?.id,
            );
            return;
          }
          yield* worker.drain();
          assert.equal(started.length, 2);
          assert.include(started[1]!.message.text, "First report");
          assert.include(started[1]!.message.text, "Second report");
          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(
            projection.visibleTurnItems.flatMap(({ item }) =>
              item.type === "notification" &&
              item.source.kind === "reporting_thread" &&
              item.runId === started[1]!.runId
                ? [{ text: item.summary, sender: item.source.childThreadId }]
                : [],
            ),
            [
              { text: "First report", sender: firstSender },
              { text: "Second report", sender: secondSender },
            ],
          );
          assert.deepEqual(steered, []);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect.each([
  { offered: false, after: "nothing" },
  { offered: true, after: "nothing" },
  { offered: true, after: "a new user message" },
  { offered: true, after: "cancel" },
  { offered: true, after: "send again" },
] as const)(
  "Stop keeps an agent update recoverable (offered=$offered, then $after)",
  ({ offered, after }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `agent-update-boundary-after-stop-${offered}-${after.replaceAll(" ", "-")}`,
          { activeSteeringInterruptsTools: true },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          const sent = yield* sendUpdate(threadId, "agent", "auto");
          assert.equal(sent.delivery, "queued");
          const offers = offered ? yield* offerAtToolBoundary(threadId, first.runId) : [];
          assert.lengthOf(offers, offered ? 1 : 0);
          yield* orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("stop"),
            threadId,
            runId: first.runId,
            holdQueue: true,
          });
          assert.deepEqual(yield* claimAtToolBoundary(threadId, first.runId), []);

          // The stopped turn ends, so no live run keeps the queue behind it any more.
          const ended = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === first.runId &&
                event.payload.status === "interrupted",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          yield* worker.drain();
          const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
          yield* Fiber.join(ended);
          yield* worker.drain();

          const stopped = yield* orchestrator.getThreadProjection(threadId);
          const queued = stopped.runs.find((run) => run.id === sent.run.id);
          assert.equal(queued?.status, "queued");
          assert.equal(queued?.queueHeld, true);
          assert.equal(queued?.boundaryOffer?.id, offers[0]?.id);
          assert.equal(
            stopped.messages.find((message) => message.id === MessageId.make("message:update"))
              ?.text,
            "progress update",
          );
          if (after === "a new user message") {
            // A user message clears the hold and starts; the offered update still never resends.
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("next"),
              threadId,
              messageId: MessageId.make("message:next"),
              text: "next",
              attachments: [],
              modelSelection: runSelection,
              dispatchMode: { type: "start_immediately" },
              deliveryIntent: "auto",
              createdBy: "user",
              creationSource: "web",
            });
            yield* worker.drain();
            yield* orchestrator.resumeQueuedRuns;
            yield* worker.drain();
            const after = yield* orchestrator.getThreadProjection(threadId);
            const next = after.runs.find(
              (run) => run.userMessageId === MessageId.make("message:next"),
            );
            assert.notEqual(next?.status, "queued");
            assert.isFalse(after.runs.find((run) => run.id === sent.run.id)?.queueHeld === true);
            assert.equal(after.runs.find((run) => run.id === sent.run.id)?.status, "queued");
          } else if (after === "cancel") {
            yield* orchestrator.dispatch({
              type: "queued-run.cancel",
              commandId: CommandId.make("cancel-offered"),
              threadId,
              runId: sent.run.id,
            });
          } else if (after === "send again") {
            // The adapter settles an offer from Claude's report; nobody can send it twice.
            const refused = yield* orchestrator
              .dispatch({
                type: "queued-run.start",
                commandId: CommandId.make("send-offered"),
                threadId,
                runId: sent.run.id,
              })
              .pipe(Effect.flip);
            assert.equal(refused._tag, "OrchestratorDispatchError");
          }
          if (!offered) return;

          // Claude started the offer before stopping, so its late receipt joins the stopped turn,
          // unless the user already cancelled it.
          yield* receiveAtToolBoundary(threadId, first.runId, offers);
          const settled = yield* orchestrator.getThreadProjection(threadId);
          const message = settled.messages.find(
            (candidate) => candidate.id === MessageId.make("message:update"),
          );
          const item = settled.turnItems.find(
            (candidate) =>
              candidate.type === "user_message" &&
              candidate.messageId === MessageId.make("message:update"),
          );
          if (after === "cancel") {
            assert.notInclude(
              ["queued"],
              settled.runs.find((run) => run.id === sent.run.id)?.status,
            );
            assert.equal(message?.runId, sent.run.id);
            assert.notEqual(item?.providerTurnId, turn.id);
            return;
          }
          assert.equal(settled.runs.find((run) => run.id === sent.run.id)?.status, "cancelled");
          assert.equal(message?.runId, first.runId);
          assert.equal(message?.createdBy, "agent");
          assert.equal(message?.creationSource, "mcp");
          assert.equal(item?.providerTurnId, turn.id);
          assert.equal(item?.nodeId, turn.nodeId);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

// A held turn takes no provider input, yet its steer must not wait like a queued turn, nor make
// steers sent after the hold wait behind it (rules.md#steer-delivery).
it.effect.each([
  { mode: "steer", steerDelivery: "upstream", ending: "boundary" },
  { mode: "auto", steerDelivery: "upstream", ending: "boundary" },
  { mode: "steer", steerDelivery: "toolBoundary", ending: "boundary" },
  { mode: "steer", steerDelivery: "upstream", ending: "turn" },
] as const)(
  "an agent $mode under a router hold stays a steer until the next $ending ($steerDelivery)",
  ({ mode, steerDelivery, ending }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const name = `router-held-${mode}-${steerDelivery}-${ending}`;
        const harness = yield* nextTurnSelectionHarness(name, {
          providerDriver: ProviderDriverKind.make("claudeAgent"),
          settingsLayer: claudeSteerSettings(steerDelivery),
        });
        let held = false;
        const holds = Layer.succeed(ClaudeKeepWarm, {
          ...ClaudeKeepWarm.defaultValue(),
          find: (threadId) =>
            Effect.sync(() =>
              held
                ? {
                    session: {
                      turn: Effect.succeed(null),
                      show: () => Effect.void,
                      restore: () => Effect.void,
                      pause: () => Effect.void,
                    },
                    turn: {
                      threadId,
                      runId: harness.started[0]!.runId,
                      providerTurnId: ProviderTurnId.make("provider-turn:held"),
                      session: "native-claude",
                      hold: { resetAt: "2026-12-22T04:00:00Z", releaseAt: "2026-12-22T03:40:00Z" },
                    },
                  }
                : null,
            ),
        });
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const threadId = yield* harness.startFirstTurn;
          const first = harness.started[0]!;
          const send = (text: string, sendMode: "auto" | "steer" | "queue") =>
            threads
              .sendToThread({
                projectId: ProjectId.make(`project:${name}`),
                threadId,
                commandId: CommandId.make(text),
                messageId: MessageId.make(text),
                text,
                attachments: [],
                senderThreadId: ThreadId.make("thread:sender"),
                createdBy: "agent",
                creationSource: "mcp",
                mode: sendMode,
              })
              .pipe(Effect.tap(() => worker.drain()));
          held = true;
          yield* send("queued work", "queue");
          const sent = yield* send("held steer", mode);
          // The held request takes no provider input, and the receipt does not claim a read.
          assert.equal(sent.delivery, "queued");
          assert.isUndefined(sent.read);
          assert.isTrue(sent.message.atToolBoundary);
          held = false;
          yield* send("later steer", mode);
          assert.deepEqual(harness.steered, []);

          if (ending === "boundary") {
            const offers = yield* offerAtToolBoundary(threadId, first.runId);
            assert.deepEqual(
              offers.map((offer) => offer.text),
              ["held steer", "later steer"],
            );
            yield* receiveAtToolBoundary(threadId, first.runId, offers);
            assert.deepEqual(yield* claimAtToolBoundary(threadId, first.runId), []);
          }
          yield* finishBatchFixtureTurn(harness, threadId, 0);
          const next = harness.started[1]?.message.text ?? "";
          if (ending === "boundary") {
            assert.include(next, "queued work");
            assert.notInclude(next, "steer");
          } else {
            assert.include(next, "held steer");
          }
          assert.deepEqual(harness.steered, []);
          const { messages } = yield* orchestrator.getThreadProjection(threadId);
          assert.lengthOf(
            messages.filter((message) => message.text === "held steer"),
            1,
          );
        }).pipe(Effect.provide(harness.layer.pipe(Layer.provide(holds))));
      }),
    ),
);

it.effect.each(["auto", "steer"] as const)(
  "a user's %s send waits for the native tool boundary",
  (deliveryIntent) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `user-send-steers-${deliveryIntent}`,
          { activeSteeringInterruptsTools: true },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const threadId = yield* startFirstTurn;
          // The client's dispatch shape: the server resolves the intent.
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("user-send"),
            threadId,
            messageId: MessageId.make("message:user-send"),
            text: "user update",
            attachments: [],
            deliveryIntent,
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "mobile",
          });
          yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(steered, []);
          assert.equal(started.length, 1);
          assert.isTrue(projection.runs.some((run) => run.status === "queued"));
          const offers = yield* offerAtToolBoundary(threadId, started[0]!.runId);
          assert.deepEqual(
            offers.map((offer) => ({
              text: offer.text,
              createdBy: offer.createdBy,
              creationSource: offer.creationSource,
            })),
            [{ text: "user update", createdBy: "user", creationSource: "mobile" }],
          );
          yield* receiveAtToolBoundary(threadId, started[0]!.runId, offers);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect.each([
  { requester: "agent", attachments: [], providerDriver: "codex", author: "user" },
  { requester: "user", attachments: [], providerDriver: "codex", author: "user" },
  { requester: "agent", attachments: [imageAttachment], providerDriver: "codex", author: "user" },
  { requester: "user", attachments: [], providerDriver: "cursor", author: "user" },
  { requester: "agent", attachments: [], providerDriver: "cursor", author: "user" },
  { requester: "user", attachments: [], providerDriver: "cursor", author: "agent" },
  // Send now: a person's press interrupts Claude; an agent's request and other providers wait.
  { requester: "user", attachments: [], providerDriver: "claudeAgent", author: "agent", now: true },
  {
    requester: "user",
    attachments: [],
    providerDriver: "claudeAgent",
    author: "agent",
    now: true,
    compactFirst: true,
  },
  { requester: "agent", attachments: [], providerDriver: "claudeAgent", author: "user", now: true },
  { requester: "user", attachments: [], providerDriver: "cursor", author: "agent", now: true },
] as const)(
  "a queue promotion requested by the $requester for $author input on $providerDriver (attachments=$attachments.length)",
  (row) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { requester, attachments, providerDriver, author } = row;
        const interrupt = "now" in row;
        const compactFirst = "compactFirst" in row;
        const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `queue-promote-${providerDriver}-${requester}-${author}-${attachments.length}-${interrupt}`,
          {
            activeSteeringInterruptsTools: true,
            providerDriver: ProviderDriverKind.make(providerDriver),
            ...(providerDriver === "claudeAgent"
              ? { settingsLayer: claudeSteerSettings("toolBoundary") }
              : {}),
          },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          const messageId = MessageId.make("message:queued");
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("queued"),
            threadId,
            messageId,
            text: "queued",
            attachments,
            dispatchMode: { type: "queue_after_active" },
            createdBy: author,
            creationSource: author === "user" ? "web" : "mcp",
            ...(compactFirst ? { compactFirst: true } : {}),
          });
          const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (run) => run.userMessageId === messageId,
          )!;
          const promoted = yield* orchestrator
            .dispatch({
              type: "queued-message.promote-to-steer",
              commandId: CommandId.make("promote"),
              threadId,
              queuedRunId: queuedRun.id,
              targetRunId: first.runId,
              ...(requester === "agent" ? { requestedBy: "agent" as const } : {}),
              ...(interrupt ? { interrupt: true as const } : {}),
            })
            .pipe(Effect.result);
          yield* worker.drain();

          assert.equal(promoted._tag, "Success");
          if (
            (providerDriver === "cursor" && requester === "user" && author === "user") ||
            (providerDriver === "claudeAgent" && requester === "user" && interrupt)
          ) {
            const projection = yield* orchestrator.getThreadProjection(threadId);
            assert.deepEqual(steered, [
              author === "agent"
                ? "[T3 Code: this message came through T3 Code's tools, not from the user typing in this chat.]\n\nqueued"
                : "queued",
            ]);
            assert.equal(started.length, 1);
            assert.equal(
              projection.runs.find((run) => run.id === queuedRun.id)?.status,
              "cancelled",
            );
            assert.isNotTrue(
              projection.messages.find((message) => message.id === queuedRun.userMessageId)
                ?.atToolBoundary,
            );
            assert.deepEqual(yield* offerAtToolBoundary(threadId, first.runId), []);
            if (compactFirst) {
              assert.deepEqual(
                projection.runs
                  .filter((run) => run.status === "queued")
                  .map((run) => run.userMessageId),
                [MessageId.make(`${messageId}:compact`)],
              );
            }
            return;
          }
          // Automatic promotions stay protected even when Cursor accepts human steering natively.
          assert.deepEqual(steered, []);
          assert.equal(
            (yield* orchestrator.getThreadProjection(threadId)).runs.find(
              (run) => run.id === queuedRun.id,
            )?.status,
            "queued",
          );
          const offers = yield* offerAtToolBoundary(threadId, first.runId);
          assert.deepEqual(
            offers.map((offer) => ({
              text: offer.text,
              createdBy: offer.createdBy,
              attachments: offer.attachments,
            })),
            [{ text: "queued", createdBy: author, attachments }],
          );
          assert.deepEqual(yield* claimAtToolBoundary(threadId, first.runId), []);
          assert.deepEqual(steered, []);
          assert.equal(started.length, 1);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect.each(["no blocker", "foreground subagent", "live question"] as const)(
  "a boundary update signals Claude once per turn with %s",
  (blocker) =>
    Effect.scoped(
      Effect.gen(function* () {
        const claudeDriver = ProviderDriverKind.make("claudeAgent");
        const { events, started, steered, backgrounded, layer, startFirstTurn } =
          yield* nextTurnSelectionHarness(`background-subagents-${blocker}`, {
            providerDriver: claudeDriver,
            runContinuationWorker: false,
            settingsLayer: claudeSteerSettings("toolBoundary"),
          });
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const sink = yield* EventSink.EventSinkV2;
          const threadId = yield* startFirstTurn;
          const run = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
          const providerTurnId = ProviderTurnId.make(`provider-turn:${started[0]!.attemptId}`);
          if (blocker === "foreground subagent") {
            const now = yield* DateTime.now;
            const taskId = NodeId.make("node:native-subagent");
            yield* sink.write({
              events: [
                {
                  id: EventId.make("event:native-subagent"),
                  type: "subagent.updated",
                  threadId,
                  runId: run.id,
                  nodeId: taskId,
                  occurredAt: now,
                  payload: {
                    id: taskId,
                    threadId,
                    runId: run.id,
                    parentNodeId: run.rootNodeId!,
                    origin: "provider_native",
                    createdBy: "agent",
                    driver: claudeDriver,
                    providerInstanceId: run.providerInstanceId,
                    providerThreadId: run.providerThreadId,
                    childThreadId: null,
                    nativeTaskRef: null,
                    prompt: "Audit.",
                    title: "Audit",
                    model: null,
                    status: "running",
                    result: null,
                    startedAt: now,
                    completedAt: null,
                    updatedAt: now,
                  },
                },
              ],
            });
          }
          if (blocker === "live question") {
            const now = yield* DateTime.now;
            yield* sink.write({
              events: [
                {
                  id: EventId.make("event:live-question"),
                  type: "runtime-request.updated",
                  threadId,
                  runId: run.id,
                  occurredAt: now,
                  payload: {
                    id: RuntimeRequestId.make("live-question"),
                    nodeId: NodeId.make("live-question-node"),
                    providerTurnId,
                    nativeRequestRef: null,
                    kind: "user_input",
                    status: "pending",
                    responseCapability: {
                      type: "live",
                      providerSessionId: (yield* orchestrator.getThreadProjection(threadId))
                        .providerThreads[0]!.providerSessionId!,
                    },
                    createdAt: now,
                    resolvedAt: null,
                  },
                },
              ],
            });
          }
          const secondMessageId = MessageId.make("message:second");
          if (blocker === "no blocker") {
            // Auto messages keep their order if both miss the boundary.
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("second"),
              threadId,
              messageId: secondMessageId,
              text: "Try again.",
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              deliveryIntent: "auto",
              createdBy: "user",
              creationSource: "web",
            });
          }
          const senderThreadId = ThreadId.make("thread:boundary-sender");
          const sent = yield* sendUpdate(
            threadId,
            "agent",
            "auto",
            [],
            "progress update",
            senderThreadId,
          );
          assert.equal(sent.delivery, "queued");
          const promote = (command: string, targetRunId: RunId) =>
            orchestrator.dispatch({
              type: "queued-message.promote-to-steer",
              commandId: CommandId.make(command),
              threadId,
              queuedRunId: sent.run.id,
              targetRunId,
            });
          yield* promote("promote-again", run.id);
          yield* worker.drain();
          // The signal leaves the update queued for Claude's next boundary.
          const message = {
            messageId: sent.run.userMessageId,
            createdBy: "agent",
            senderThreadId,
          } as const;
          assert.deepEqual(steered, []);
          const firstTurnSignals: typeof backgrounded =
            blocker === "no blocker"
              ? [{ providerTurnId, message: { messageId: secondMessageId, createdBy: "user" } }]
              : [];
          firstTurnSignals.push({ providerTurnId, message });
          assert.deepEqual(backgrounded, firstTurnSignals);
          if (blocker !== "no blocker") return;

          const running = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "provider-turn.updated" &&
                event.payload.id !== providerTurnId &&
                event.payload.status === "running",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          const completed = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === run.id &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver: claudeDriver,
            providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
          });
          yield* Queue.offer(events, {
            type: "turn.terminal",
            driver: claudeDriver,
            providerThreadId: turn.providerThreadId,
            providerTurnId,
            runOrdinal: started[0]!.runOrdinal,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
          yield* Fiber.join(completed);
          yield* worker.drain();
          yield* orchestrator.resumeQueuedRuns;
          yield* worker.drain();
          yield* Fiber.join(running);
          const second = started[1]!;
          assert.equal(second.message.messageId, secondMessageId);
          yield* promote("promote-in-second-turn", second.runId);
          yield* promote("repromote-in-second-turn", second.runId);
          yield* worker.drain();
          assert.deepEqual(steered, []);
          assert.deepEqual(backgrounded, [
            ...firstTurnSignals,
            { providerTurnId: ProviderTurnId.make(`provider-turn:${second.attemptId}`), message },
          ]);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect("an agent message queued behind a Claude turn ends a waiting question's wait", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, steered, backgrounded, layer, startFirstTurn } =
        yield* nextTurnSelectionHarness("queued-agent-message-question-wait", {
          providerDriver: ProviderDriverKind.make("claudeAgent"),
          runContinuationWorker: false,
          settingsLayer: claudeSteerSettings("upstream"),
        });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadId = yield* startFirstTurn;
        const providerTurnId = ProviderTurnId.make(`provider-turn:${started[0]!.attemptId}`);
        const senderThreadId = ThreadId.make("thread:delegate");
        const dispatchQueued = (id: string, createdBy: "agent" | "user") =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(id),
            threadId,
            messageId: MessageId.make(`message:${id}`),
            text: "Report.",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy,
            creationSource: createdBy === "agent" ? "mcp" : "web",
            ...(createdBy === "agent" ? { senderThreadId } : {}),
          });
        yield* dispatchQueued("from-agent", "agent");
        // A person's queued message waits for their answer as before.
        yield* dispatchQueued("from-user", "user");
        yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        assert.deepEqual(steered, []);
        assert.deepEqual(backgrounded, [
          {
            providerTurnId,
            message: {
              messageId: MessageId.make("message:from-agent"),
              createdBy: "agent",
              senderThreadId,
            },
            questionsOnly: true,
          },
        ]);
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("a queued agent message promoted to a steer still signals its boundary", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, backgrounded, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "queued-agent-message-promoted",
        {
          providerDriver: ProviderDriverKind.make("claudeAgent"),
          runContinuationWorker: false,
          settingsLayer: claudeSteerSettings("toolBoundary"),
        },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const run = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
        const providerTurnId = ProviderTurnId.make(`provider-turn:${started[0]!.attemptId}`);
        const messageId = MessageId.make("message:queued-report");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("queued-report"),
          threadId,
          messageId,
          text: "Report.",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "mcp",
        });
        yield* worker.drain();
        const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (candidate) => candidate.userMessageId === messageId,
        )!;
        yield* orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("promote-report"),
          threadId,
          queuedRunId: queuedRun.id,
          targetRunId: run.id,
        });
        yield* worker.drain();
        const message = { messageId, createdBy: "agent" } as const;
        assert.deepEqual(backgrounded, [
          { providerTurnId, message, questionsOnly: true },
          { providerTurnId, message },
        ]);
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect.each([
  { steerDelivery: "toolBoundary", differentModel: false, compactFirst: false },
  { steerDelivery: "upstream", differentModel: false, compactFirst: false },
  { steerDelivery: "toolBoundary", differentModel: true, compactFirst: false },
  { steerDelivery: "toolBoundary", differentModel: false, compactFirst: true },
] as const)(
  "keeps Claude startup delivery in its chosen mode and model ($steerDelivery, differentModel=$differentModel, compactFirst=$compactFirst)",
  ({ steerDelivery, differentModel, compactFirst }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const queuedId = MessageId.make("message:queued");
        const startupMessages = [
          { id: queuedId, text: "queued" },
          ...(compactFirst
            ? [
                { id: MessageId.make("message:report-first"), text: "First report" },
                { id: MessageId.make("message:report-second"), text: "Second report" },
              ]
            : []),
        ];
        const providerDriver = ProviderDriverKind.make("claudeAgent");
        const nextMode = steerDelivery === "toolBoundary" ? "upstream" : "toolBoundary";
        const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `send-now-while-starting-${steerDelivery}-${differentModel}-${compactFirst}`,
          {
            providerDriver,
            settingsLayer: claudeSteerSettings(steerDelivery),
            beforeFirstTurnStarts: (threadId) =>
              Effect.gen(function* () {
                const orchestrator = yield* Orchestrator.OrchestratorV2;
                for (const { id, text } of startupMessages) {
                  yield* orchestrator.dispatch({
                    type: "message.dispatch",
                    commandId: CommandId.make(`queue:${id}`),
                    threadId,
                    messageId: id,
                    text,
                    attachments: [],
                    ...(differentModel
                      ? { modelSelection: { ...runSelection, model: "other" } }
                      : {}),
                    dispatchMode: { type: "queue_after_active" },
                    ...(compactFirst
                      ? {
                          createdBy: "agent",
                          creationSource: "mcp",
                          senderThreadId: ThreadId.make(`sender:${id}`),
                          ...(id === queuedId ? { compactFirst: true } : {}),
                        }
                      : { createdBy: "user", creationSource: "web" }),
                  });
                  const { runs } = yield* orchestrator.getThreadProjection(threadId);
                  yield* orchestrator.dispatch({
                    type: "queued-message.promote-to-steer",
                    commandId: CommandId.make(`promote:${id}`),
                    threadId,
                    queuedRunId: runs.find((run) => run.userMessageId === id)!.id,
                    targetRunId: runs.find((run) => run.status === "starting")!.id,
                    interrupt: true,
                  });
                }
                const settings = yield* ServerSettings.ServerSettingsService;
                yield* settings
                  .updateProviderInstance({
                    operation: "upsert",
                    instanceId,
                    instance: { driver: providerDriver, config: { steerDelivery: nextMode } },
                  })
                  .pipe(Effect.orDie);
              }),
          },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          if (differentModel) {
            const threadId = yield* startFirstTurn;
            assert.deepEqual(yield* offerAtToolBoundary(threadId, started[0]!.runId), []);
            assert.deepEqual(steered, []);
            const projection = yield* orchestrator.getThreadProjection(threadId);
            assert.isTrue(
              projection.runs.some(
                (run) => run.userMessageId === queuedId && run.status === "queued",
              ),
            );
            return;
          }
          // Either the startup promotion joins it to the turn, or it waits for a boundary.
          const settled = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                (event.type === "run.updated" &&
                  startupMessages.some(({ id }) => event.payload.userMessageId === id) &&
                  event.payload.status === "cancelled") ||
                (event.type === "message.updated" &&
                  startupMessages.some(({ id }) => event.payload.id === id) &&
                  event.payload.atToolBoundary === true),
            ),
            Stream.take(startupMessages.length),
            Stream.runDrain,
            Effect.forkScoped,
          );
          const threadId = yield* startFirstTurn;
          yield* Fiber.join(settled);
          yield* worker.drain();
          const projection = yield* orchestrator.getThreadProjection(threadId);
          const atToolBoundary = steerDelivery === "toolBoundary";
          assert.deepEqual(steered, []);
          assert.equal(started[0]!.message.text.includes("queued"), !atToolBoundary);
          assert.equal(
            projection.messages.find((message) => message.id === queuedId)?.atToolBoundary === true,
            atToolBoundary,
          );
          if (atToolBoundary) {
            const running = projection.runs.find((run) => run.id === started[0]!.runId)!;
            if (compactFirst) {
              const selected = projection.runs.find((run) => run.userMessageId === queuedId);
              assert.isTrue(selected?.keepFullHistory === true);
              assert.isUndefined(selected?.afterCompactionMessageId);
              const offers = yield* offerAtToolBoundary(threadId, running.id);
              assert.deepEqual(
                groupAgentReportOffers(offers).map(({ offers }) => offers.map(({ text }) => text)),
                [["queued"], ["First report", "Second report"]],
              );
              return;
            }
            const sink = yield* EventSink.EventSinkV2;
            yield* sink.write({
              events: [
                {
                  id: EventId.make("event:another-model-at-boundary"),
                  type: "run.updated",
                  threadId,
                  runId: running.id,
                  occurredAt: yield* DateTime.now,
                  payload: { ...running, modelSelection: { ...runSelection, model: "other" } },
                },
              ],
            });
            assert.deepEqual(yield* offerAtToolBoundary(threadId, running.id), []);
          }
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect.each([{ steerDelivery: "upstream", held: true }] as const)(
  "Claude refuses promotion of a protected queued run (mode=$steerDelivery, held=$held)",
  ({ steerDelivery, held }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const providerDriver = ProviderDriverKind.make("claudeAgent");
        const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `protect-claude-queue-${steerDelivery}-${held}`,
          {
            providerDriver,
            settingsLayer: claudeSteerSettings(steerDelivery),
          },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const sink = yield* EventSink.EventSinkV2;
          const threadId = yield* startFirstTurn;
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("queued"),
            threadId,
            messageId: MessageId.make("message:queued"),
            text: "queued",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
          const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (run) => run.status === "queued",
          )!;
          yield* sink.write({
            events: [
              {
                id: EventId.make("event:send-now-task"),
                type: "run.updated",
                threadId,
                runId: queuedRun.id,
                occurredAt: yield* DateTime.now,
                payload: { ...queuedRun, queueHeld: held },
              },
            ],
          });
          const promoted = yield* orchestrator
            .dispatch({
              type: "queued-message.promote-to-steer",
              commandId: CommandId.make("promote"),
              threadId,
              queuedRunId: queuedRun.id,
              targetRunId: started[0]!.runId,
              requestedBy: "agent",
            })
            .pipe(Effect.result);
          assert.equal(promoted._tag, "Failure");
          assert.deepEqual(steered, []);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect.each([{ canRestart: false }, { canRestart: true }])(
  "steers a changed turn-scoped selection into the running turn (canRestart=$canRestart)",
  ({ canRestart }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `steering-selection-change-${canRestart}`,
          { canRestart },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const steer = (id: string, selection: ModelSelection) =>
            orchestrator
              .dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(id),
                threadId,
                messageId: MessageId.make(`message:${id}`),
                text: id,
                attachments: [],
                modelSelection: selection,
                dispatchMode: { type: "steer_active", targetRunId: started[0]!.runId },
                createdBy: "user",
                creationSource: "web",
              })
              .pipe(Effect.andThen(worker.drain()));

          yield* steer("steer-changed", composerSelection);
          const changed = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(steered, ["steer-changed"]);
          assert.equal(started.length, 1);
          assert.lengthOf(changed.attempts, 1);
          assert.equal(changed.runs[0]?.status, "running");
          assert.deepEqual(changed.runs[0]?.modelSelection, runSelection);
          assert.deepEqual(changed.thread.modelSelection, composerSelection);

          yield* steer("steer-reverted", runSelection);
          const reverted = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(steered, ["steer-changed", "steer-reverted"]);
          assert.lengthOf(reverted.attempts, 1);
          assert.deepEqual(reverted.thread.modelSelection, runSelection);

          const otherSelection = {
            instanceId: ProviderInstanceId.make("codex-work"),
            model: "other",
          };
          const sink = yield* EventSink.EventSinkV2;
          yield* sink.write({
            events: [
              {
                id: EventId.make("switched-away"),
                type: "thread.provider-switched",
                threadId,
                providerInstanceId: otherSelection.instanceId,
                occurredAt: yield* DateTime.now,
                payload: {
                  ...reverted.thread,
                  providerInstanceId: otherSelection.instanceId,
                  modelSelection: otherSelection,
                },
              },
            ],
          });
          yield* steer("steer-back", runSelection);
          const back = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(steered, ["steer-changed", "steer-reverted", "steer-back"]);
          assert.equal(back.thread.providerInstanceId, instanceId);
          assert.deepEqual(back.thread.modelSelection, runSelection);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect("starts a goal that names no model on the thread's model ahead of a queued pick", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, layer, startFirstTurn, read } = yield* goalHarness("goal-ahead-of-pick");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        for (const [id, text, modelSelection] of [
          ["picked", "picked", composerSelection],
          ["goal", "/goal all tests pass", undefined],
        ] as const) {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(id),
            threadId,
            messageId: MessageId.make(`message:${id}`),
            text,
            attachments: [],
            ...(modelSelection === undefined ? {} : { modelSelection }),
            dispatchMode:
              id === "picked" ? { type: "queue_after_active" } : { type: "start_immediately" },
            ...(id === "picked" ? {} : { deliveryIntent: "auto" as const }),
            createdBy: "user",
            creationSource: "web",
          });
        }
        yield* worker.drain();

        assert.deepEqual(yield* read(threadId), {
          queue: ["picked"],
          started: ["first", "/goal all tests pass"],
          stopRequested: true,
        });
        assert.deepEqual(started[1]?.modelSelection, runSelection);
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect.each(["auto", "agent_auto", "agent_steer"] as const)(
  "queues a goal clear from %s without stopping work when no goal drives it",
  (delivery) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { steered, layer, startFirstTurn, send, read } = yield* goalHarness("goal-clear", {
          activeSteeringInterruptsTools: true,
        });
        yield* Effect.gen(function* () {
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          yield* send("queued", "queued", "queue");
          yield* send("clear", "/goal clear", delivery);
          yield* worker.drain();

          const projection = yield* (yield* Orchestrator.OrchestratorV2).getThreadProjection(
            threadId,
          );
          assert.isNotTrue(
            projection.messages.find((message) => message.id === MessageId.make("message:clear"))
              ?.atToolBoundary,
          );
          assert.deepEqual(steered, []);
          assert.deepEqual(yield* read(threadId), {
            queue: ["queued", "/goal clear"],
            started: ["first"],
            stopRequested: false,
          });
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect("starts a restart that stops the running turn ahead of an older held queue", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, layer, startFirstTurn, send, read } =
        yield* goalHarness("restart-past-held-queue");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        yield* send("queued", "queued", "queue");
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make("stop"),
          threadId,
        });
        yield* worker.drain();
        const secondRunning = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("second"),
          threadId,
          messageId: MessageId.make("message:second"),
          text: "second",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          // After Stop, only an agent's restart starts ahead of the held queue.
          deliveryIntent: "restart",
          createdBy: "agent",
          creationSource: "mcp",
        });
        yield* worker.drain();
        yield* Fiber.join(secondRunning);
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("restart"),
          threadId,
          messageId: MessageId.make("message:restart"),
          text: "do this instead",
          attachments: [],
          dispatchMode: { type: "restart_active", targetRunId: started[1]!.runId },
          createdBy: "agent",
          creationSource: "mcp",
        });
        yield* worker.drain();

        const { queue, started: startedTexts } = yield* read(threadId);
        assert.deepEqual(
          { queue, started: startedTexts },
          {
            queue: ["queued"],
            started: [
              "first",
              ...["second", "do this instead"].map(
                (text) =>
                  `[T3 Code: this message came through T3 Code's tools, not from the user typing in this chat.]\n\n${text}`,
              ),
            ],
          },
        );
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("reports a restart that stops the running turn as restarted", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, layer, startFirstTurn } = yield* goalHarness("restart-send-delivery");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadManagement = yield* ThreadManagementService.ThreadManagementService;
        const threadId = yield* startFirstTurn;
        const input = {
          projectId: ProjectId.make("project:restart-send-delivery"),
          commandId: CommandId.make("restart"),
          threadId,
          messageId: MessageId.make("message:restart"),
          text: "do this instead",
          attachments: [],
          mode: "restart",
          createdBy: "agent",
          creationSource: "mcp",
        } as const;
        const sent = yield* threadManagement.sendToThread(input);
        // Stop holds the replacement before it starts; a replay must still report the restart.
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make("stop-after-restart"),
          threadId,
        });
        const replayed = yield* threadManagement.sendToThread(input);

        assert.equal(started.length, 1);
        assert.deepEqual([sent.delivery, replayed.delivery], ["restarted", "restarted"]);
      }).pipe(
        Effect.provide(
          ThreadManagementService.layer.pipe(
            Layer.provideMerge(layer),
            Layer.provide(ServerSettings.layerTest()),
            Layer.provide(
              CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
            ),
          ),
        ),
      );
    }),
  ),
);

it.effect("queues a goal clear without stopping work when no goal drives it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { steered, layer, startFirstTurn, send, read } = yield* goalHarness("goal-clear");
      yield* Effect.gen(function* () {
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        yield* send("queued", "queued", "queue");
        yield* send("clear", "/goal clear", "auto");
        yield* worker.drain();

        assert.deepEqual(steered, []);
        assert.deepEqual(yield* read(threadId), {
          queue: ["queued", "/goal clear"],
          started: ["first"],
          stopRequested: false,
        });
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("restarts the turn for a slash command sent as an explicit restart", () =>
  Effect.gen(function* () {
    const { started, steered, interrupted, layer, startFirstTurn } =
      yield* nextTurnSelectionHarness("slash-restart", { canRestart: true });
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      const rootNodeId = started[0]!.rootNodeId;
      const restart = yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("restart-context"),
        threadId,
        messageId: MessageId.make("message:restart-context"),
        text: "/context",
        attachments: [],
        modelSelection: runSelection,
        dispatchMode: { type: "restart_active", targetRunId: started[0]!.runId },
        createdBy: "user",
        creationSource: "web",
      });
      assert.isTrue(
        restart.storedEvents.some(
          ({ event }) =>
            event.type === "node.updated" &&
            event.payload.id === rootNodeId &&
            event.payload.status === "interrupted",
        ),
      );
      yield* worker.drain();

      assert.deepEqual(steered, []);
      assert.lengthOf(interrupted, 1);
      assert.deepEqual(
        started.map((turn) => turn.message.text),
        ["first", "/context"],
      );
    }).pipe(Effect.provide(layer));
  }),
);

// regression: on 2026-12-22 a restart stopped a Claude turn and the oldest waiting message ran instead.
it.effect.each(["user", "agent"] as const)(
  "a %s's restart runs before agents' messages that were already waiting",
  (createdBy) =>
    Effect.gen(function* () {
      const harness = yield* nextTurnSelectionHarness(`restart-first-${createdBy}`, {
        providerDriver: ProviderDriverKind.make("claudeAgent"),
        settingsLayer: claudeSteerSettings("upstream"),
      });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadId = yield* harness.startFirstTurn;
        const message = (text: string) => ({
          type: "message.dispatch" as const,
          commandId: CommandId.make(`send:${text}`),
          threadId,
          messageId: MessageId.make(`message:${text}`),
          text,
          attachments: [],
        });
        for (const text of ["waiting first", "waiting second"])
          yield* orchestrator.dispatch({
            ...message(text),
            dispatchMode: { type: "queue_after_active" },
            nowDelivery: true,
            createdBy: "agent",
            creationSource: "mcp",
          });
        yield* orchestrator.dispatch({
          ...message("restart"),
          dispatchMode: { type: "restart_active", targetRunId: harness.started[0]!.runId },
          createdBy,
          creationSource: createdBy === "user" ? "web" : "mcp",
        });
        yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        assert.lengthOf(harness.interrupted, 1);
        assert.equal(harness.started[1]?.message.messageId, MessageId.make("message:restart"));
      }).pipe(Effect.provide(harness.layer));
    }),
);

it.effect("promotes a queued goal by stopping the running turn", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, steered, layer, startFirstTurn, send, read } =
        yield* goalHarness("goal-promote");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        yield* send("queued", "queued", "queue");
        yield* send("goal", "/goal ship it", "queue");
        const goalRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.userMessageId === MessageId.make("message:goal"),
        )!;
        yield* orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("promote"),
          threadId,
          queuedRunId: goalRun.id,
          targetRunId: started[0]!.runId,
        });
        yield* worker.drain();

        assert.deepEqual(steered, []);
        assert.deepEqual(yield* read(threadId), {
          queue: ["queued"],
          started: ["first", "/goal ship it"],
          stopRequested: true,
        });
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("stops a turn that is still starting when a goal is sent into it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { cwd, layer, send, started } = yield* goalHarness("goal-during-start");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = ThreadId.make("thread:goal-during-start");
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create"),
          threadId,
          projectId: ProjectId.make("project:goal-during-start"),
          title: "Goal during start",
          modelSelection: runSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
          createdBy: "user",
          creationSource: "web",
        });
        // The stopped run's end starts the queue, which then needs one more drain.
        const goalStarting = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) => event.type === "run.updated" && event.payload.status === "starting",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* send("first", "first", "auto");
        yield* send("goal", "/goal all tests pass", "auto");
        yield* worker.drain();
        yield* Fiber.join(goalStarting);
        yield* worker.drain();

        const projection = yield* orchestrator.getThreadProjection(threadId);
        const statusOf = (text: string) =>
          projection.runs.find(
            (run) =>
              projection.messages.find((message) => message.id === run.userMessageId)?.text ===
              text,
          )?.status;
        assert.equal(statusOf("first"), "interrupted");
        assert.deepEqual(
          started.map((turn) => turn.message.text),
          ["/goal all tests pass"],
        );
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect.each(
  (["auto", "agent_auto", "agent_steer"] as const).flatMap((delivery) =>
    ["/goal clear", "/goal ship the fix"].map((text) => ({ delivery, text })),
  ),
)("stops the running turn when $delivery sends $text to an active goal", ({ delivery, text }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const { events, layer, startFirstTurn, send, read, steered } = yield* goalHarness(
        "goal-clear-active",
        { activeSteeringInterruptsTools: true },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const providerThread = (yield* orchestrator.getThreadProjection(threadId))
          .providerThreads[0]!;
        const goalSeen = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "provider-thread.updated" && event.payload.goal?.status === "active",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* Queue.offer(events, {
          type: "provider_thread.updated",
          driver,
          providerThread: {
            ...providerThread,
            goal: { objective: "all tests pass", status: "active" },
          },
        });
        yield* Fiber.join(goalSeen);
        yield* send("clear", text, delivery);
        yield* worker.drain();

        assert.deepEqual(steered, []);
        assert.deepEqual(yield* read(threadId), {
          queue: [],
          started: ["first", text],
          stopRequested: true,
        });
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("a side chat that opens with /goal gets its context on the next question", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { events, layer, started, startFirstTurn } = yield* goalHarness("side-chat-goal");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const parentId = yield* startFirstTurn;
        const sideChatId = ThreadId.make("thread:side-chat-goal-child");
        yield* orchestrator.dispatch({
          type: "thread.fork",
          commandId: CommandId.make("side-chat"),
          sourceThreadId: parentId,
          targetThreadId: sideChatId,
          sourcePoint: { type: "latest_stable" },
          sideChat: true,
          createdBy: "user",
          creationSource: "web",
        });
        const ask = (id: string, text: string) =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(id),
            threadId: sideChatId,
            messageId: MessageId.make(`message:${id}`),
            text,
            attachments: [],
            modelSelection: runSelection,
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
        const sideChatEvent = (matches: (event: OrchestrationV2DomainEvent) => boolean) =>
          orchestrator.streamDomainEvents.pipe(
            Stream.filter((event) => event.threadId === sideChatId && matches(event)),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped({ startImmediately: true }),
          );
        const running = yield* sideChatEvent(
          (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
        );
        const settled = yield* sideChatEvent(
          (event) => event.type === "run.updated" && event.payload.status === "completed",
        );
        yield* ask("goal", "/goal clear");
        yield* worker.drain();
        yield* Fiber.join(running);
        const turn = (yield* orchestrator.getThreadProjection(sideChatId)).providerTurns[0]!;
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
        });
        yield* Queue.offer(events, {
          type: "turn.terminal",
          driver,
          providerThreadId: turn.providerThreadId,
          providerTurnId: turn.id,
          runOrdinal: started[1]!.runOrdinal,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });
        yield* Fiber.join(settled);
        yield* worker.drain();
        yield* ask("question", "What is the main thread doing?");
        yield* worker.drain();

        const [first, goal, question] = started.map((turn) => turn.message.text);
        assert.deepEqual([first, goal], ["first", "/goal clear"]);
        assert.include(question, "You are in a side chat beside the main thread.");
        assert.include(question, "- User: first");
        assert.isTrue(question?.endsWith("What is the main thread doing?"));
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect.each([
  { mode: "auto", turnStatus: "running" },
  { mode: "steer", turnStatus: "running" },
  { mode: "auto", turnStatus: "completed" },
  { mode: "steer", turnStatus: "completed" },
] as const)(
  "rejects an agent $mode update after Stop with a $turnStatus provider turn",
  ({ mode, turnStatus }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `agent-update-after-stop-${mode}`,
          { activeSteeringInterruptsTools: true },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          yield* orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("stop"),
            threadId,
            runId: started[0]!.runId,
            holdQueue: true,
          });
          if (turnStatus === "completed") {
            const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
            const now = yield* DateTime.now;
            yield* (yield* EventSink.EventSinkV2).write({
              events: [
                {
                  id: EventId.make("completed-after-stop"),
                  type: "provider-turn.updated",
                  threadId,
                  runId: started[0]!.runId,
                  occurredAt: now,
                  payload: { ...turn, status: "completed", completedAt: now },
                },
              ],
            });
          }
          // Nothing was queued before Stop, so a queued update would have no hold
          // and would start on its own once the provider stops.
          const error = yield* sendUpdate(threadId, "agent", mode).pipe(Effect.flip);
          yield* worker.drain();

          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(error._tag, "OrchestratorDispatchError");
          assert.include(String(error.cause), "stopping");
          assert.deepEqual(steered, []);
          assert.equal(started.length, 1);
          assert.isFalse(projection.runs.some((run) => run.status === "queued"));
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect.each(["receipt", "withdraw", "cancel", "retry", "resume"] as const)(
  "keeps native boundary ownership through Stop and %s",
  (settlement) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `native-boundary-${settlement}`,
          { activeSteeringInterruptsTools: true },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          const sent = yield* sendUpdate(threadId, "user", "auto", [imageAttachment]);
          const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
          assert.deepEqual(
            yield* requests.claimAgentMessages!({
              threadId,
              runId: first.runId,
              providerTurnId: ProviderTurnId.make("replaced-turn"),
            }),
            [],
          );
          const offers = yield* requests.claimAgentMessages!({
            threadId,
            runId: first.runId,
            providerTurnId: turn.id,
          });
          assert.lengthOf(offers, 1);
          assert.deepEqual(offers[0]?.attachments, [imageAttachment]);
          assert.equal(offers[0]?.messageId, "message:update");
          assert.equal(offers[0]?.createdBy, "user");
          assert.equal(offers[0]?.text, "progress update");
          assert.deepEqual(
            yield* requests.claimAgentMessages!({
              threadId,
              runId: first.runId,
              providerTurnId: turn.id,
            }),
            [],
          );
          assert.equal(
            (yield* orchestrator.getThreadProjection(threadId)).runs.find(
              (run) => run.id === sent.run.id,
            )?.status,
            "queued",
          );
          const edit = yield* orchestrator
            .dispatch({
              type: "queued-run.edit",
              commandId: CommandId.make("edit-offered"),
              threadId,
              runId: sent.run.id,
              text: "changed",
            })
            .pipe(Effect.flip);
          assert.equal(edit._tag, "OrchestratorCommandRejectedError");
          const reordered = yield* orchestrator
            .dispatch({
              type: "queued-run.reorder",
              commandId: CommandId.make("reorder-offered"),
              threadId,
              runId: sent.run.id,
              beforeRunId: null,
            })
            .pipe(Effect.flip);
          assert.equal(reordered._tag, "OrchestratorDispatchError");
          if (settlement === "receipt") {
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("late-queued"),
              threadId,
              messageId: MessageId.make("message:late-queued"),
              text: "later",
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "user",
              creationSource: "web",
            });
            const later = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
              (run) => run.userMessageId === "message:late-queued",
            )!;
            const crossed = yield* orchestrator
              .dispatch({
                type: "queued-run.reorder",
                commandId: CommandId.make("cross-offered"),
                threadId,
                runId: later.id,
                beforeRunId: sent.run.id,
              })
              .pipe(Effect.flip);
            assert.equal(crossed._tag, "OrchestratorDispatchError");
            for (const requestedBy of ["agent", undefined] as const) {
              const reoffer = yield* orchestrator
                .dispatch({
                  type: "queued-message.promote-to-steer",
                  commandId: CommandId.make(`reoffer-${requestedBy ?? "human"}`),
                  threadId,
                  queuedRunId: sent.run.id,
                  targetRunId: first.runId,
                  ...(requestedBy === undefined ? {} : { requestedBy }),
                })
                .pipe(Effect.flip);
              assert.equal(reoffer._tag, "OrchestratorDispatchError");
            }
            assert.equal(
              (yield* orchestrator.getThreadProjection(threadId)).runs.find(
                (run) => run.id === sent.run.id,
              )?.boundaryOffer?.id,
              offers[0]!.id,
            );
          }
          yield* orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("stop"),
            threadId,
            runId: first.runId,
            holdQueue: true,
          });
          const ended = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === first.runId &&
                event.payload.status === "interrupted",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          yield* worker.drain();
          yield* Fiber.join(ended);
          yield* worker.drain();
          if (settlement === "withdraw") {
            yield* requests.withdrawAgentMessages!({ threadId, runId: first.runId, offers });
          } else if (settlement === "cancel") {
            yield* orchestrator.dispatch({
              type: "queued-run.cancel",
              commandId: CommandId.make("cancel"),
              threadId,
              runId: sent.run.id,
            });
          } else if (settlement === "retry") {
            for (const requestedBy of ["agent", undefined] as const) {
              const refused = yield* orchestrator
                .dispatch({
                  type: "queued-run.start",
                  commandId: CommandId.make(`retry-${requestedBy ?? "human"}`),
                  threadId,
                  runId: sent.run.id,
                  ...(requestedBy === undefined ? {} : { requestedBy }),
                })
                .pipe(Effect.flip);
              assert.equal(refused._tag, "OrchestratorDispatchError");
            }
          } else if (settlement === "resume") {
            yield* orchestrator.dispatch({
              type: "queue.resume",
              commandId: CommandId.make("resume"),
              threadId,
            });
            yield* worker.drain();
            yield* orchestrator.resumeQueuedRuns;
            yield* worker.drain();
          }
          if (settlement !== "resume" && settlement !== "withdraw") {
            yield* requests.acknowledgeAgentMessages!({ threadId, runId: first.runId, offers });
            yield* requests.acknowledgeAgentMessages!({ threadId, runId: first.runId, offers });
          }
          const settled = yield* orchestrator.getThreadProjection(threadId);
          const run = settled.runs.find((run) => run.id === sent.run.id)!;
          const message = settled.messages.find((message) => message.id === "message:update")!;
          if (settlement === "receipt" || settlement === "retry") {
            assert.equal(message.runId, first.runId);
            const item = settled.turnItems.find(
              (item) => item.type === "user_message" && item.messageId === message.id,
            )!;
            assert.equal(item.providerTurnId, turn.id);
            assert.equal(item.nodeId, turn.nodeId);
            assert.equal(message.createdBy, "user");
            assert.deepEqual(message.attachments, [imageAttachment]);
          } else {
            assert.equal(message.runId, sent.run.id);
          }
          if (settlement === "resume" || settlement === "withdraw") {
            assert.equal(run.status, "queued");
            assert.equal(
              run.boundaryOffer?.id,
              settlement === "resume" ? offers[0]!.id : undefined,
            );
            assert.equal(run.queueHeld, settlement === "withdraw");
          }
          assert.deepEqual(steered, []);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect(
  "keeps forty simultaneous human and agent boundary updates in committed queue order",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { events, started, steered, layer, databaseLayer, startFirstTurn } =
          yield* nextTurnSelectionHarness("native-boundary-mixed-batch", {
            activeSteeringInterruptsTools: true,
          });
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
          const sink = yield* EventSink.EventSinkV2;
          const sql = yield* SqlClient.SqlClient;
          const positions = yield* TurnItemPositionStore.TurnItemPositionStoreV2;
          const commitStarted = yield* Deferred.make<void>();
          const releaseCommit = yield* Deferred.make<void>();
          let gate = false;
          let toolCommitted = false;
          // A settled tool item commits in stream order outside the shared provider batch,
          // so the gate holds the sink write that carries it.
          const gated =
            <I extends { readonly events: ReadonlyArray<OrchestrationV2DomainEvent> }, A, E, R>(
              write: (input: I) => Effect.Effect<A, E, R>,
            ) =>
            (input: I) =>
              Effect.gen(function* () {
                const tool =
                  gate &&
                  input.events.some(
                    (event) =>
                      event.type === "turn-item.updated" &&
                      event.payload.id === "native-batch-tool",
                  );
                if (tool) {
                  gate = false;
                  yield* Deferred.succeed(commitStarted, undefined);
                  yield* Deferred.await(releaseCommit);
                }
                const result = yield* write(input);
                if (tool) toolCommitted = true;
                return result;
              });
          const reserve = positions.reserveBoundary;
          const reservations: ProviderTurnId[] = [];
          Object.assign(positions, {
            reserveBoundary: (input: Parameters<typeof reserve>[0]) =>
              Effect.gen(function* () {
                assert.isTrue(toolCommitted);
                reservations.push(input.providerTurnId);
                yield* reserve(input);
              }),
          });
          Object.assign(sink, {
            write: gated(sink.write),
            writeIfRunCurrent: gated(sink.writeIfRunCurrent),
            writeIfProviderThreadOwner: gated(sink.writeIfProviderThreadOwner),
          });
          const threadId = yield* startFirstTurn;
          const projectId = (yield* orchestrator.getThreadProjection(threadId)).thread.projectId;
          const first = started[0]!;
          yield* Effect.forEach(
            Array.from({ length: 40 }, (_, index) => index),
            (index) =>
              threads.sendToThread({
                projectId,
                threadId,
                commandId: CommandId.make(`mixed:${index}`),
                messageId: MessageId.make(`message:mixed:${index}`),
                text: `mixed update ${index}`,
                attachments: index === 17 ? [imageAttachment] : [],
                mode: index % 3 === 0 ? "steer" : "auto",
                createdBy: index % 2 === 0 ? "user" : "agent",
                creationSource: index % 2 === 0 ? "web" : "mcp",
              }),
            { concurrency: "unbounded", discard: true },
          );
          const pending = yield* orchestrator.getThreadProjection(threadId);
          const expected = pending.runs
            .filter((run) => run.status === "queued")
            .toSorted((left, right) => left.queuePosition! - right.queuePosition!)
            .map((run) => pending.messages.find((message) => message.id === run.userMessageId)!);
          assert.lengthOf(expected, 40);
          const turn = pending.providerTurns[0]!;
          const offers = yield* requests.claimAgentMessages!({
            threadId,
            runId: first.runId,
            providerTurnId: turn.id,
          });
          assert.deepEqual(
            offers.map((offer) => offer.messageId),
            expected.map((message) => message.id),
          );
          assert.deepEqual(
            offers.map((offer) => offer.createdBy),
            expected.map((message) => message.createdBy),
          );
          assert.deepEqual(
            offers.map((offer) => offer.text),
            expected.map((message) => message.text),
          );
          assert.deepEqual(
            offers.map((offer) => offer.attachments),
            expected.map((message) => message.attachments),
          );
          assert.lengthOf(new Set(offers.map((offer) => offer.id)), 40);
          const now = yield* DateTime.now;
          const itemBase = {
            threadId,
            runId: first.runId,
            nodeId: first.rootNodeId,
            providerThreadId: turn.providerThreadId,
            providerTurnId: turn.id,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 0,
            status: "completed" as const,
            title: null,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
          };
          const replyId = TurnItemId.make("native-batch-reply");
          const replyCommitted = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) => event.type === "turn-item.updated" && event.payload.id === replyId,
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          const received = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "message.updated" &&
                event.payload.id === offers.at(-1)!.messageId &&
                event.payload.runId === first.runId,
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          gate = true;
          yield* Queue.offer(events, {
            type: "turn_item.updated",
            driver,
            turnItem: {
              ...itemBase,
              id: TurnItemId.make("native-batch-tool"),
              type: "command_execution",
              input: "synthetic noisy tool",
              exitCode: 0,
              output: Array.from({ length: 100 }, (_, index) => `noise ${index}`).join("\n"),
            },
          });
          yield* Queue.offer(events, {
            type: "boundary_messages.updated",
            driver,
            threadId,
            runId: first.runId,
            providerTurnId: turn.id,
            step: "reserve",
            offers,
          });
          yield* Queue.offer(events, {
            type: "turn_item.updated",
            driver,
            turnItem: {
              ...itemBase,
              id: replyId,
              type: "assistant_message",
              messageId: MessageId.make("message:native-batch-reply"),
              text: "Received all forty human and agent updates in order.",
              streaming: false,
            },
          });
          yield* Deferred.await(commitStarted);
          assert.isEmpty(reservations);
          yield* Deferred.succeed(releaseCommit, undefined);
          yield* Fiber.join(replyCommitted);
          assert.deepEqual(
            reservations,
            offers.map(() => turn.id),
          );
          // Inspect the durable slots before the delayed receipt can normalize any positions.
          const slots = yield* sql<{
            turn_item_id: string;
          }>`SELECT turn_item_id FROM orchestration_v2_turn_item_positions WHERE thread_id = ${threadId} ORDER BY ordinal`;
          const ordered = [
            TurnItemId.make("native-batch-tool"),
            ...offers.map(({ messageId }) => IdAllocator.derive.userTurnItem({ messageId })),
            replyId,
          ];
          assert.deepEqual(
            slots
              .map((row) => row.turn_item_id)
              .filter((id) => ordered.some((item) => item === id)),
            ordered,
          );

          yield* Queue.offer(events, {
            type: "boundary_messages.updated",
            driver,
            threadId,
            runId: first.runId,
            providerTurnId: turn.id,
            step: "receipt",
            offers,
          });
          yield* Fiber.join(received);
          yield* requests.acknowledgeAgentMessages!({ threadId, runId: first.runId, offers });
          const settled = yield* orchestrator.getThreadProjection(threadId);
          assert.isFalse(settled.runs.some((run) => run.status === "queued"));
          assert.deepEqual(
            settled.turnItems
              .filter((item) => item.runId === first.runId)
              .toSorted((left, right) => left.ordinal - right.ordinal)
              .map((item) => (item.type === "user_message" ? item.messageId : item.id)),
            [
              MessageId.make("message:first"),
              TurnItemId.make("native-batch-tool"),
              ...offers.map((offer) => offer.messageId),
              replyId,
            ],
          );
          assert.deepEqual(
            settled.turnItems
              .filter((item) => item.type === "user_message" && item.runId === first.runId)
              .toSorted((left, right) => left.ordinal - right.ordinal)
              .map((item) => (item.type === "user_message" ? item.messageId : null)),
            [MessageId.make("message:first"), ...offers.map((offer) => offer.messageId)],
          );
          for (const original of expected) {
            const delivered = settled.messages.find((message) => message.id === original.id)!;
            assert.equal(delivered.runId, first.runId);
            assert.equal(delivered.createdBy, original.createdBy);
            assert.equal(delivered.creationSource, original.creationSource);
            assert.equal(delivered.text, original.text);
            assert.deepEqual(delivered.attachments, original.attachments);
          }
          assert.deepEqual(steered, []);
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              layer,
              databaseLayer,
              TurnItemPositionStore.layer.pipe(Layer.provide(databaseLayer)),
            ),
          ),
        );
      }),
    ),
);

it.effect(
  "a late native receipt uses the saved attempt after the run changes provider and node",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          "native-boundary-restarted-identity",
          { activeSteeringInterruptsTools: true },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const sink = yield* EventSink.EventSinkV2;
          const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          const sent = yield* sendUpdate(threadId, "agent", "auto");
          const original = yield* orchestrator.getThreadProjection(threadId);
          const originalRun = original.runs.find((run) => run.id === first.runId)!;
          const originalTurn = original.providerTurns[0]!;
          const originalAttempt = original.attempts.find(
            (attempt) => attempt.id === originalRun.activeAttemptId,
          )!;
          const originalNode = original.nodes.find((node) => node.id === originalRun.rootNodeId)!;
          const originalThread = original.providerThreads.find(
            (thread) => thread.id === originalRun.providerThreadId,
          )!;
          const offers = yield* requests.claimAgentMessages!({
            threadId,
            runId: first.runId,
            providerTurnId: originalTurn.id,
          });
          assert.lengthOf(offers, 1);
          const providerInstanceId = ProviderInstanceId.make("replacement-provider");
          const providerThreadId = ProviderThreadId.make("replacement-thread");
          const providerTurnId = ProviderTurnId.make("replacement-turn");
          const rootNodeId = NodeId.make("replacement-root");
          const activeAttemptId = RunAttemptId.make("replacement-attempt");
          const now = yield* DateTime.now;
          yield* sink.write({
            events: [
              {
                id: EventId.make("replacement-thread"),
                type: "provider-thread.updated",
                threadId,
                providerInstanceId,
                occurredAt: now,
                payload: {
                  ...originalThread,
                  id: providerThreadId,
                  providerInstanceId,
                  providerSessionId: null,
                  nativeThreadRef: { driver, nativeId: "replacement-native", strength: "strong" },
                },
              },
              {
                id: EventId.make("replacement-node"),
                type: "node.updated",
                threadId,
                runId: first.runId,
                nodeId: rootNodeId,
                providerInstanceId,
                occurredAt: now,
                payload: {
                  ...originalNode,
                  id: rootNodeId,
                  rootNodeId,
                  providerThreadId,
                  providerTurnId,
                },
              },
              {
                id: EventId.make("replacement-attempt"),
                type: "run-attempt.updated",
                threadId,
                runId: first.runId,
                nodeId: rootNodeId,
                providerInstanceId,
                occurredAt: now,
                payload: {
                  ...originalAttempt,
                  id: activeAttemptId,
                  attemptOrdinal: originalAttempt.attemptOrdinal + 1,
                  rootNodeId,
                  providerThreadId,
                  providerTurnId,
                  providerInstanceId,
                },
              },
              {
                id: EventId.make("replacement-turn"),
                type: "provider-turn.updated",
                threadId,
                runId: first.runId,
                nodeId: rootNodeId,
                providerInstanceId,
                occurredAt: now,
                payload: {
                  ...originalTurn,
                  id: providerTurnId,
                  nodeId: rootNodeId,
                  providerThreadId,
                  runAttemptId: activeAttemptId,
                },
              },
              {
                id: EventId.make("replacement-run"),
                type: "run.updated",
                threadId,
                runId: first.runId,
                nodeId: rootNodeId,
                providerInstanceId,
                occurredAt: now,
                payload: {
                  ...originalRun,
                  rootNodeId,
                  activeAttemptId,
                  providerThreadId,
                  providerInstanceId,
                  modelSelection: { ...originalRun.modelSelection, instanceId: providerInstanceId },
                },
              },
            ],
          });
          const receipt = yield* orchestrator.dispatch({
            type: "queued-message.promote-to-steer",
            commandId: CommandId.make("late-native-receipt"),
            threadId,
            queuedRunId: sent.run.id,
            targetRunId: first.runId,
            boundaryOffer: { id: offers[0]!.id, step: "receipt" },
          });
          const settled = yield* orchestrator.getThreadProjection(threadId);
          const message = settled.messages.find((message) => message.id === "message:update")!;
          const item = settled.turnItems.find(
            (item) => item.type === "user_message" && item.messageId === message.id,
          )!;
          assert.equal(message.nodeId, originalNode.id);
          assert.equal(item.nodeId, originalNode.id);
          assert.equal(item.providerTurnId, originalTurn.id);
          assert.equal(item.providerThreadId, originalThread.id);
          const savedMessage = receipt.storedEvents.find(
            (event) => event.event.type === "message.updated",
          );
          assert.equal(savedMessage?.event.providerInstanceId, originalAttempt.providerInstanceId);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect(
  "queues a user send as a new turn while the completed turn's checkpoint is captured",
  () =>
    Effect.gen(function* () {
      const { layer, startFirstTurn } = yield* nextTurnSelectionHarness("send-during-capture");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const threadId = yield* startFirstTurn;
        const projection = yield* orchestrator.getThreadProjection(threadId);
        const run = projection.runs[0]!;
        const turn = projection.providerTurns.find(
          (row) => row.runAttemptId === run.activeAttemptId,
        )!;
        const now = yield* DateTime.now;
        yield* sink.writeWithEffects({
          events: [
            {
              id: EventId.make("event:send-during-capture:provider-completed"),
              type: "provider-turn.updated",
              threadId,
              runId: run.id,
              occurredAt: now,
              payload: { ...turn, status: "completed", completedAt: now },
            },
            {
              id: EventId.make("event:send-during-capture:run-completed"),
              type: "run.updated",
              threadId,
              runId: run.id,
              occurredAt: now,
              payload: { ...run, status: "completed", completedAt: now, checkpointId: null },
            },
          ],
          effects: [
            {
              id: `effect:checkpoint.capture:${run.id}`,
              commandId: CommandId.make("command:send-during-capture:capture"),
              threadId,
              request: {
                type: "checkpoint.capture",
                runId: run.id,
                scopeId: CheckpointScopeId.make("scope:send-during-capture"),
              },
            },
          ],
        });

        const messageId = MessageId.make("message:send-during-capture:next");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("command:send-during-capture:next"),
          threadId,
          messageId,
          text: "Use the latest measurements.",
          attachments: [],
          createdBy: "user",
          creationSource: "web",
          dispatchMode: { type: "start_immediately" },
          deliveryIntent: "auto",
        });
        const after = yield* orchestrator.getThreadProjection(threadId);
        const queued = after.runs.find((row) => row.userMessageId === messageId)!;
        assert.equal(queued.status, "queued");
        assert.isUndefined(queued.deliveryIntent);
        assert.notEqual(after.messages.find((row) => row.id === messageId)?.atToolBoundary, true);
        assert.equal(after.runs.find((row) => row.id === run.id)?.status, "completed");
      }).pipe(Effect.provide(layer));
    }),
);

it.effect.each(["codex", "claudeAgent"] as const)(
  "an agent Auto send uses $provider's live steer even with an older ordinary queued message",
  (provider) =>
    Effect.scoped(
      Effect.gen(function* () {
        const name = `mcp-auto-live-${provider}`;
        const harness = yield* nextTurnSelectionHarness(name, {
          providerDriver: ProviderDriverKind.make(provider),
          ...(provider === "claudeAgent" ? { settingsLayer: claudeSteerSettings("upstream") } : {}),
        });
        yield* Effect.gen(function* () {
          const engine = yield* Orchestrator.OrchestratorV2;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* harness.startFirstTurn;
          const senderThreadId = ThreadId.make("thread:sender");
          yield* engine.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("old-queue"),
            threadId,
            messageId: MessageId.make("old-queue"),
            text: "An older parked message.",
            attachments: [],
            senderThreadId,
            createdBy: "agent",
            creationSource: "mcp",
            dispatchMode: { type: "queue_after_active" },
          });
          const received = yield* threads.sendToThread({
            projectId: ProjectId.make(`project:${name}`),
            commandId: CommandId.make("send-live"),
            threadId,
            messageId: MessageId.make("send-live"),
            text: "Update the current work.",
            attachments: [],
            senderThreadId,
            createdBy: "agent",
            creationSource: "mcp",
            mode: "auto",
          });
          yield* worker.drain();
          assert.equal(received.delivery, "steered");
          assert.equal(received.run.id, harness.started[0]!.runId);
          assert.deepEqual(
            harness.steered.map((text) => text.split("\n").at(-1)),
            ["Update the current work."],
          );
          assert.lengthOf(harness.started, 1);
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect("a waiting agent Auto send starts ahead of an older explicit Queue message", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const name = "mcp-auto-waits-with-priority";
      const harness = yield* nextTurnSelectionHarness(name, { canSteer: false, canRestart: false });
      yield* Effect.gen(function* () {
        const threads = yield* ThreadManagement.ThreadManagementService;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* harness.startFirstTurn;
        const send = (text: string, mode: "auto" | "queue") =>
          threads.sendToThread({
            projectId: ProjectId.make(`project:${name}`),
            commandId: CommandId.make(text),
            threadId,
            messageId: MessageId.make(text),
            text,
            attachments: [],
            senderThreadId: ThreadId.make("thread:sender"),
            createdBy: "agent",
            creationSource: "mcp",
            mode,
          });
        yield* send("The queued task.", "queue");
        const now = yield* send("The waiting update.", "auto");
        yield* worker.drain();
        assert.equal(now.delivery, "queued");
        assert.isTrue(now.run.nowDelivery);
        assert.deepEqual(harness.steered, []);
        yield* finishBatchFixtureTurn(harness, threadId, 0);
        assert.isTrue(harness.started[1]!.message.text.endsWith("The waiting update."));
        assert.notInclude(harness.started[1]!.message.text, "The queued task.");
        yield* finishBatchFixtureTurn(harness, threadId, 1);
        assert.isTrue(harness.started[2]!.message.text.endsWith("The queued task."));
        yield* finishBatchFixtureTurn(harness, threadId, 2);
      }).pipe(Effect.provide(harness.layer));
    }),
  ),
);

it.effect.each(["whole-turn", "earlier-now", "detached", "missing"] as const)(
  "an agent send preserves Now priority when steering waits on %s",
  (barrier) =>
    Effect.scoped(
      Effect.gen(function* () {
        const name = `mcp-now-wait-${barrier}`;
        const harness = yield* nextTurnSelectionHarness(
          name,
          barrier === "whole-turn"
            ? {
                providerDriver: ProviderDriverKind.make("claudeAgent"),
                settingsLayer: claudeSteerSettings("toolBoundary"),
              }
            : {},
        );
        yield* Effect.gen(function* () {
          const engine = yield* Orchestrator.OrchestratorV2;
          const sink = yield* EventSink.EventSinkV2;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const threadId = yield* harness.startFirstTurn;
          const first = harness.started[0]!;
          const lostSession = barrier === "detached" || barrier === "missing";
          const send = (text: string, schema?: true) =>
            threads.sendToThread({
              projectId: ProjectId.make(`project:${name}`),
              threadId,
              commandId: CommandId.make(text),
              messageId: MessageId.make(text),
              text,
              attachments: [],
              senderThreadId: ThreadId.make("thread:sender"),
              createdBy: "agent",
              creationSource: "mcp",
              mode: lostSession ? "steer" : "auto",
              ...(schema
                ? { outputSchema: { type: "object", properties: {}, additionalProperties: false } }
                : {}),
            });
          if (!lostSession) {
            const structured = yield* send("Give a structured result.", true);
            assert.isTrue(structured.run.nowDelivery);
          } else {
            const projection = yield* engine.getThreadProjection(threadId);
            const provider = projection.providerThreads.find(
              ({ id }) => id === first.providerThread.id,
            )!;
            const session = projection.providerSessions.find(
              ({ id }) => id === provider.providerSessionId,
            )!;
            const absentId = ProviderSessionId.make("session:no-live-runtime");
            const now = yield* DateTime.now;
            yield* sink.write({
              events: [
                ...(barrier === "detached"
                  ? [
                      {
                        type: "provider-session.updated",
                        id: EventId.make("event:stale-session"),
                        threadId,
                        occurredAt: now,
                        payload: { ...session, id: absentId },
                      } as const,
                    ]
                  : []),
                {
                  type: "provider-thread.updated",
                  id: EventId.make("event:provider-detached"),
                  threadId,
                  occurredAt: now,
                  payload: {
                    ...provider,
                    providerSessionId: barrier === "detached" ? absentId : null,
                    updatedAt: now,
                  },
                },
              ],
            });
          }
          const sent = yield* send("Apply this update.");
          assert.equal(sent.delivery, "queued");
          assert.isTrue(sent.run.nowDelivery);
          assert.isUndefined(sent.run.explicitQueue);
          if (barrier === "whole-turn") {
            assert.deepEqual(yield* offerAtToolBoundary(threadId, first.runId), []);
          }
          assert.deepEqual(harness.steered, []);
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect.each(["steer", "queue", "stale-steer", "starting"] as const)(
  "preserves priority over earlier %s before the idle queue drains",
  (mode) =>
    Effect.scoped(
      Effect.gen(function* () {
        const name = "mcp-now-before-drain";
        const steerObserved = yield* Deferred.make<void>();
        const harness = yield* nextTurnSelectionHarness(name, {
          onSteer: () => Deferred.succeed(steerObserved, undefined).pipe(Effect.asVoid),
        });
        yield* Effect.gen(function* () {
          const engine = yield* Orchestrator.OrchestratorV2;
          const sink = yield* EventSink.EventSinkV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const threadId = yield* harness.startFirstTurn;
          const messageId = MessageId.make("old-steer");
          yield* engine.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("old-steer"),
            threadId,
            messageId,
            text: "Older steer.",
            attachments: [],
            createdBy: "user",
            creationSource: "web",
            ...(mode === "queue" || mode === "starting" ? { explicitQueue: true as const } : {}),
            dispatchMode: { type: "queue_after_active" },
          });
          const snapshot = yield* engine.getThreadProjection(threadId);
          const older = snapshot.runs.find((run) => run.userMessageId === messageId)!;
          const active = snapshot.runs.find((run) => run.id === harness.started[0]!.runId)!;
          const turn = snapshot.providerTurns.find(
            (turn) => turn.runAttemptId === active.activeAttemptId,
          )!;
          assert.equal(older.status, "queued");
          const now = yield* DateTime.now;
          // Reconciliation leaves an idle snapshot before its separate queue drain.
          yield* sink.write({
            commandId: CommandId.make("command:runtime-reconcile:before-queue-drain"),
            events: [
              {
                id: EventId.make("event:previous-turn-ended"),
                type: "provider-turn.updated",
                threadId,
                runId: active.id,
                occurredAt: now,
                payload: { ...turn, status: "interrupted", completedAt: now },
              },
              {
                id: EventId.make("event:previous-run-ended"),
                type: "run.updated",
                threadId,
                runId: active.id,
                occurredAt: now,
                payload: { ...active, status: "interrupted", completedAt: now },
              },
              {
                id: EventId.make("event:older-steer-ready"),
                type: "run.updated",
                threadId,
                runId: older.id,
                occurredAt: now,
                payload: {
                  ...older,
                  deliveryIntent: mode === "steer" || mode === "stale-steer" ? "steer" : undefined,
                  queueHeld: false,
                },
              },
            ],
          });
          if (mode === "starting") {
            yield* engine.resumeQueue(threadId);
            const beforeSend = yield* engine.getThreadProjection(threadId);
            assert.equal(beforeSend.runs.find((run) => run.id === older.id)?.status, "starting");
          }
          const send = {
            commandId: CommandId.make("new-now"),
            threadId,
            messageId: MessageId.make("new-now"),
            text: "Newer Auto.",
            attachments: [],
            createdBy: "agent",
            creationSource: "mcp",
          } as const;
          if (mode === "stale-steer") {
            yield* engine.dispatch({
              ...send,
              type: "message.dispatch",
              dispatchMode: { type: "steer_active", targetRunId: active.id },
              deliveryIntent: "steer",
              nowDelivery: true,
            });
            yield* worker.drain();
            assert.equal(harness.started[1]?.runId, older.id);
            return;
          }
          const newer = yield* threads.sendToThread({
            ...send,
            projectId: ProjectId.make(`project:${name}`),
            mode: "auto",
          });
          yield* worker.drain();
          assert.equal(harness.started[1]?.runId, mode === "queue" ? newer.run.id : older.id);
          assert.equal(newer.delivery, mode === "queue" ? "started" : "queued");
          assert.isTrue(newer.run.nowDelivery);
          if (mode === "starting") {
            yield* Deferred.await(steerObserved).pipe(
              Effect.raceFirst(
                Effect.forever(
                  Effect.raceAll(
                    EffectOutbox.EFFECT_LANES.map((lane) => worker.awaitWork(lane)),
                  ).pipe(Effect.andThen(worker.drain())),
                ),
              ),
            );
            assert.deepEqual(
              harness.steered.map((text) => text.split("\n").at(-1)),
              [send.text],
            );
          }
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect.each(["auto", "steer"] as const)(
  "an agent %s selects the correct path on a restart-only provider",
  (mode) =>
    Effect.scoped(
      Effect.gen(function* () {
        const name = `mcp-now-restart-only-${mode}`;
        const harness = yield* nextTurnSelectionHarness(name, {
          canSteer: false,
          canRestart: true,
        });
        yield* Effect.gen(function* () {
          const threads = yield* ThreadManagement.ThreadManagementService;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* harness.startFirstTurn;
          const sent = yield* threads.sendToThread({
            projectId: ProjectId.make(`project:${name}`),
            commandId: CommandId.make("restart-capable-now"),
            threadId,
            messageId: MessageId.make("restart-capable-now"),
            text: "Update the current work.",
            attachments: [],
            createdBy: "agent",
            creationSource: "mcp",
            mode,
          });
          yield* worker.drain();
          assert.equal(sent.delivery, mode === "auto" ? "queued" : "steered");
          if (mode === "auto") {
            assert.isTrue(sent.run.nowDelivery);
            assert.lengthOf(harness.started, 1);
            assert.deepEqual(harness.interrupted, []);
          } else {
            assert.equal(sent.run.id, harness.started[0]?.runId);
            assert.lengthOf(harness.interrupted, 1);
          }
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect.each([
  { label: "steering", timing: "during delivery" },
  { label: "mailbox notification", timing: "with native Claude steering" },
  { label: "mailbox notification", timing: "at the next tool boundary" },
  { label: "mailbox notification", timing: "settled only" },
] as const)("delivers $label when completion wins $timing (claudeAgent)", ({ label, timing }) =>
  Effect.gen(function* () {
    const mailbox = label === "mailbox notification";
    const driver = ProviderDriverKind.make("claudeAgent");
    const steerEntered = yield* Deferred.make<void>();
    const rejectSteer = yield* Deferred.make<void>();
    const harness = yield* nextTurnSelectionHarness("claude-" + timing.replaceAll(" ", "-"), {
      providerDriver: driver,
      onSteer: (turn) =>
        Effect.gen(function* () {
          yield* Deferred.succeed(steerEntered, undefined);
          yield* Deferred.await(rejectSteer);
          return yield* new ProviderAdapter.ProviderAdapterSteerRunError({
            driver,
            providerThreadId: turn.providerThread.id,
            providerTurnId: turn.providerTurnId,
            cause: "turn already completed",
          });
        }),
    });
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* harness.startFirstTurn;
      const { started, steered } = harness;
      const first = started[0]!;
      const messageId = MessageId.make("message:steering");
      const taskId = NodeId.make("task:mailbox");
      if (mailbox)
        yield* seedClaimedMailbox(threadId, first, messageId, taskId, timing === "settled only");
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("steer"),
        threadId,
        messageId,
        text: "fix the popover",
        attachments: [imageAttachment],
        dispatchMode: mailbox
          ? { type: "queue_after_active" }
          : { type: "steer_active", targetRunId: first.runId },
        createdBy: mailbox ? "agent" : "user",
        creationSource: mailbox ? "server" : "web",
        ...(mailbox
          ? {
              delegatedCompletion: {
                parentRunId: first.runId,
                generation: 1,
                taskIds: [taskId],
              },
            }
          : {}),
      });
      if (mailbox) {
        const projection = yield* orchestrator.getThreadProjection(threadId);
        assert.isTrue(
          projection.messages.find((message) => message.id === messageId)?.atToolBoundary,
        );
        assert.isTrue(
          projection.runs.some((run) => run.userMessageId === messageId && run.status === "queued"),
        );
        if (timing === "at the next tool boundary") {
          const queued = projection.runs.find((run) => run.userMessageId === messageId)!;
          const providerTurnId = projection.providerTurns.find(
            (turn) => turn.runAttemptId === projection.runs[0]?.activeAttemptId,
          )!.id;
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
          const offerId = "delegated-completion-offer";
          yield* orchestrator
            .dispatch({
              type: "queued-message.promote-to-steer",
              commandId: CommandId.make("offer-completion"),
              threadId,
              queuedRunId: queued.id,
              targetRunId: first.runId,
              boundaryOffer: { id: offerId, step: "offer", providerTurnId },
            })
            .pipe(Effect.withTracer(tracer));
          const historyReads = statements.filter((query) =>
            query.includes("FROM orchestration_v2_projection_messages"),
          );
          assert.isNotEmpty(historyReads);
          assert.isTrue(historyReads.every((query) => query.includes("message_id IN")));
          yield* orchestrator.dispatch({
            type: "queued-message.promote-to-steer",
            commandId: CommandId.make("receive-completion"),
            threadId,
            queuedRunId: queued.id,
            targetRunId: first.runId,
            boundaryOffer: { id: offerId, step: "receipt" },
          });
          const delivered = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(delivered.messages.find((row) => row.id === messageId)?.runId, first.runId);
          assert.equal(delivered.subagents[0]?.completionDelivery?.state, "delivered");
          return;
        }
      }
      const delivery =
        timing === "during delivery" ? yield* worker.runOnce().pipe(Effect.forkScoped) : null;
      if (delivery !== null) yield* Deferred.await(steerEntered);
      yield* finishBatchFixtureTurn(harness, threadId, 0, false);
      if (delivery !== null) {
        yield* Deferred.succeed(rejectSteer, undefined);
        yield* Fiber.join(delivery);
      }
      if (delivery !== null) {
        const requeued = yield* orchestrator.getThreadProjection(threadId);
        assert.isTrue(requeued.runs.some((run) => run.status === "queued"));
        assert.isFalse(
          requeued.visibleTurnItems.some(
            ({ item }) => item.type === "user_message" && item.messageId === messageId,
          ),
          "a steer that fell back to the queue must not appear delivered",
        );
        const item = requeued.turnItems.find(
          (item) => item.type === "user_message" && item.messageId === messageId,
        );
        assert.equal(item?.status, "pending");
        assert.isNull(item?.startedAt);
        assert.isNull(item?.completedAt);
      }
      yield* worker.drain();
      yield* orchestrator.resumeQueuedRuns;
      yield* worker.drain();
      assert.equal(started.length, 2);
      assert.equal(started[1]?.message.messageId, messageId);
      if (mailbox) assert.include(started[1]?.message.text ?? "", `(…${taskId.slice(-4)})`);
      else assert.equal(started[1]?.message.text, "fix the popover");
      assert.deepEqual(started[1]?.message.attachments, [imageAttachment]);
      assert.equal(steered.length, mailbox ? 0 : 1);
      const final = yield* orchestrator.getThreadProjection(threadId);
      if (!mailbox) {
        assert.equal(
          final.turnItems.find(
            (item) => item.type === "user_message" && item.messageId === messageId,
          )?.status,
          "completed",
        );
      }
      assert.equal(final.messages.filter((message) => message.id === messageId).length, 1);
      assert.equal(
        final.messages.find((message) => message.id === messageId)?.runId,
        started[1]?.runId,
      );
      assert.equal(
        final.turnItems.filter((item) =>
          mailbox
            ? item.type === "notification"
            : item.type === "user_message" && item.messageId === messageId,
        ).length,
        1,
      );
      if (!mailbox) {
        assert.equal(
          final.visibleTurnItems.filter(
            ({ item }) => item.type === "user_message" && item.messageId === messageId,
          ).length,
          1,
        );
      }
      yield* worker.drain();
      assert.equal(started.length, 2);
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect.each([
  {
    notice: "delegated task question",
    goal: null,
    steers: true,
    activeSteeringInterruptsTools: false,
  },
  {
    notice: "delegated task question",
    goal: null,
    steers: false,
    activeSteeringInterruptsTools: false,
    summary: "/review is ready",
  },
  {
    notice: "background command",
    goal: "active",
    steers: true,
    activeSteeringInterruptsTools: false,
  },
  { notice: "background command", goal: null, steers: false, activeSteeringInterruptsTools: false },
  { notice: "background command", goal: null, steers: false, activeSteeringInterruptsTools: true },
  {
    notice: "pull request watch",
    goal: "active",
    steers: true,
    activeSteeringInterruptsTools: false,
  },
  { notice: "pull request watch", goal: null, steers: false, activeSteeringInterruptsTools: false },
] as const)(
  "a $notice notice steers into the running turn: $steers (goal $goal)",
  ({ notice, goal, steers, activeSteeringInterruptsTools, ...row }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `notice-steer-${notice.replaceAll(" ", "-")}-${goal ?? "none"}-${steers}-${activeSteeringInterruptsTools}`,
          { activeSteeringInterruptsTools },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const { thread } = yield* orchestrator.getThreadProjection(threadId);
          yield* (yield* EventSink.EventSinkV2).write({
            events: [
              {
                id: EventId.make("event:composer-selection"),
                type: "thread.model-selection-updated",
                threadId,
                providerInstanceId: instanceId,
                occurredAt: yield* DateTime.now,
                payload: { ...thread, modelSelection: composerSelection },
              },
            ],
          });
          if (goal !== null) {
            const providerThread = (yield* orchestrator.getThreadProjection(threadId))
              .providerThreads[0]!;
            yield* (yield* EventSink.EventSinkV2).write({
              events: [
                {
                  id: EventId.make("event:goal-active"),
                  type: "provider-thread.updated",
                  threadId,
                  occurredAt: yield* DateTime.now,
                  payload: { ...providerThread, goal: { objective: "Ship it", status: goal } },
                },
              ],
            });
          }
          const messageId = MessageId.make(
            notice === "delegated task question"
              ? `message:delegated-task-question:${threadId}:child-question`
              : "message:notice",
          );
          const summary =
            notice === "pull request watch"
              ? "Pull request checks passed"
              : notice === "delegated task question"
                ? "summary" in row
                  ? row.summary
                  : "Delegated task has a question"
                : "Background command finished";
          const text =
            notice === "pull request watch" ? summary : `${summary}\nexit 0: built 12 files`;
          let notification: NonNullable<OrchestrationV2ConversationMessage["notification"]>;
          if (notice === "pull request watch") {
            const key = { host: "github.com", repository: "example/repo", number: 1 };
            yield* orchestrator.dispatch({
              type: "thread.pull-request.watch",
              commandId: CommandId.make("notice-watch"),
              threadId,
              ...key,
              watching: true,
              link: { url: "https://github.com/example/repo/pull/1", source: "agent" },
            });
            const watch = (yield* orchestrator.getThreadShell(threadId))?.pullRequests?.[0]?.watch;
            assert.isDefined(watch);
            yield* orchestrator.dispatch({
              type: "thread.pull-request-watch.sync",
              commandId: CommandId.make("notice-watch-sync"),
              threadId,
              ...key,
              startedAt: watch.startedAt,
              watch,
              wake: {
                messageId,
                text,
                notification: { source: { kind: "monitor" }, outcome: "updated", summary },
              },
            });
            notification = {
              source: {
                kind: "monitor",
                pullRequest: { ...key, watchStartedAt: watch.startedAt, headSha: watch.headSha },
              },
              outcome: "updated",
              summary,
            };
          } else {
            notification =
              notice === "delegated task question"
                ? {
                    source: {
                      kind: "delegated_task" as const,
                      taskIds: [NodeId.make("task:question")],
                      childThreadId: ThreadId.make("thread:question-child"),
                    },
                    outcome: "updated" as const,
                    summary: "summary" in row ? row.summary : "Delegated task has a question",
                  }
                : {
                    source: { kind: "command" as const },
                    outcome: "completed" as const,
                    summary: "Background command finished",
                  };
            if (notification.source.kind === "delegated_task") {
              const childThreadId = notification.source.childThreadId;
              assert.isDefined(childThreadId);
              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make("create-question-child"),
                threadId: childThreadId,
                projectId: thread.projectId,
                title: "Question child",
                modelSelection: runSelection,
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: null,
                createdBy: "agent",
                creationSource: "mcp",
              });
              const now = yield* DateTime.now;
              yield* (yield* EventSink.EventSinkV2).write({
                events: [
                  {
                    id: EventId.make("event:child-pending-question"),
                    type: "runtime-request.updated",
                    threadId: childThreadId,
                    occurredAt: now,
                    payload: {
                      id: RuntimeRequestId.make("child-question"),
                      nodeId: NodeId.make("child-question-node"),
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
              const first = started[0]!;
              yield* (yield* EventSink.EventSinkV2).write({
                events: [
                  {
                    id: EventId.make("event:question-task"),
                    type: "subagent.updated",
                    threadId,
                    runId: first.runId,
                    nodeId: notification.source.taskIds[0]!,
                    occurredAt: now,
                    payload: {
                      id: notification.source.taskIds[0]!,
                      threadId,
                      runId: first.runId,
                      parentNodeId: first.rootNodeId,
                      origin: "app_owned",
                      createdBy: "agent",
                      driver,
                      providerInstanceId: instanceId,
                      providerThreadId: null,
                      childThreadId: childThreadId,
                      nativeTaskRef: null,
                      prompt: "Do background work",
                      title: null,
                      model: null,
                      completionWake: "always",
                      status: "running",
                      result: null,
                      startedAt: now,
                      completedAt: null,
                      updatedAt: now,
                    },
                  },
                ],
              });
            }
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("notice-wake"),
              threadId,
              messageId,
              text,
              notification,
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "agent",
              creationSource: "server",
            });
          }
          yield* worker.drain();
          const after = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(steered, steers ? [text] : []);
          assert.lengthOf(started, 1);
          assert.equal(
            after.runs.some((run) => run.status === "queued"),
            !steers,
          );
          const message = after.messages.find((candidate) => candidate.id === messageId);
          assert.deepEqual(message?.notification, notification);
          if (notice === "background command" && goal === null) {
            assert.isNotTrue(message?.atToolBoundary);
          }
          if (steers) assert.equal(message?.runId, started[0]?.runId);
          assert.deepEqual(after.thread.modelSelection, composerSelection);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect.each(
  (["preparing", "starting", "running"] as const).flatMap((status) =>
    [false, true].map((direct) => ({ status, direct })),
  ),
)("delivers a deferred steer for a $status run (direct: $direct)", ({ status, direct }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const restarting = status === "starting" && !direct;
      const { started, steered, layer, startFirstTurn, events } = yield* nextTurnSelectionHarness(
        `deferred-steer-${status}-${direct}`,
        { canRestart: restarting, canSteer: !restarting },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const before = yield* orchestrator.getThreadProjection(threadId);
        const run = before.runs[0]!;
        const turn = before.providerTurns[0]!;
        const now = yield* DateTime.now;
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              id: EventId.make("setup-run"),
              type: "run.updated",
              threadId,
              occurredAt: now,
              payload: { ...run, status },
            },
            {
              id: EventId.make("setup-turn"),
              type: "provider-turn.updated",
              threadId,
              occurredAt: now,
              payload: { ...turn, status: "pending" },
            },
          ],
        });
        if (status === "preparing" && !direct) {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("edited-steer"),
            threadId,
            messageId: MessageId.make("message:edited-steer"),
            text: "edit this steer",
            attachments: [],
            dispatchMode: { type: "steer_active", targetRunId: run.id },
            createdBy: "user",
            creationSource: "web",
          });
          const edited = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (candidate) => candidate.userMessageId === MessageId.make("message:edited-steer"),
          )!;
          assert.equal(edited.steerWhenReadyRunId, run.id);
          yield* orchestrator.dispatch({
            type: "queued-run.edit",
            commandId: CommandId.make("edit-steer-to-compact"),
            modelSelection: composerSelection,
            threadId,
            runId: edited.id,
            text: "/compact",
          });
          const compact = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (candidate) => candidate.id === edited.id,
          )!;
          assert.isUndefined(compact.steerWhenReadyRunId);
          assert.deepEqual(compact.modelSelection, composerSelection);
          assert.equal(compact.queuePosition, edited.queuePosition);
        }
        if (direct) {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("earlier-queue"),
            threadId,
            messageId: MessageId.make("message:earlier-queue"),
            text: "earlier queued selection",
            modelSelection: composerSelection,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
        }
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("queue"),
          threadId,
          messageId: MessageId.make("message:steer-after-setup"),
          text: "steer after setup",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          ...(direct ? { deliveryIntent: "steer" as const } : {}),
          createdBy: "user",
          creationSource: "web",
        });
        const queued = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (candidate) => candidate.userMessageId === MessageId.make("message:steer-after-setup"),
        )!;
        assert.deepEqual(
          queued.modelSelection,
          status === "preparing" && !direct ? composerSelection : runSelection,
        );
        for (const text of ["/compact", "/logout"]) {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`queue-${text}`),
            threadId,
            messageId: MessageId.make(`message:${text}`),
            text,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
          const maintenance = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (candidate) => candidate.userMessageId === MessageId.make(`message:${text}`),
          )!;
          yield* orchestrator.dispatch({
            type: "queued-message.promote-to-steer",
            commandId: CommandId.make(`promote-${text}`),
            threadId,
            queuedRunId: maintenance.id,
            targetRunId: run.id,
          });
          const promoted = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (candidate) => candidate.id === maintenance.id,
          )!;
          assert.equal(promoted.status, "queued");
          assert.equal(promoted.queuePosition, 1);
        }
        const command = {
          type: "queued-message.promote-to-steer" as const,
          commandId: CommandId.make("promote"),
          threadId,
          queuedRunId: queued.id,
          targetRunId: run.id,
        };
        if (!direct) {
          yield* orchestrator.dispatch(command);
          yield* orchestrator.dispatch(command);
        }
        let secondQueuedId: typeof queued.id | undefined;
        if (restarting) {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("second"),
            threadId,
            messageId: MessageId.make("message:second"),
            text: "second steer",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
          secondQueuedId = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (candidate) => candidate.userMessageId === MessageId.make("message:second"),
          )!.id;
          yield* orchestrator.dispatch({
            ...command,
            commandId: CommandId.make("promote-second"),
            queuedRunId: secondQueuedId,
          });
        }
        const secondPromoted = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === secondQueuedId &&
              event.payload.status === "cancelled",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* worker.drain();
        assert.deepEqual(steered, []);
        const promoted = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === queued.id &&
              event.payload.status === "cancelled",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              id: EventId.make("ready-run"),
              type: "run.updated",
              threadId,
              occurredAt: now,
              payload: run,
            },
          ],
        });
        yield* Queue.offer(events, { type: "provider_turn.updated", driver, providerTurn: turn });
        yield* Fiber.join(promoted);
        if (restarting) {
          const deferred = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (candidate) => candidate.id === secondQueuedId,
          );
          assert.equal(deferred?.status, "queued");
          assert.equal(deferred?.deliveryIntent, "steer");
        }
        yield* worker.drain();
        if (restarting) {
          yield* Fiber.join(secondPromoted);
          yield* worker.drain();
          assert.deepEqual(
            started.map((turn) => turn.message.text),
            ["first", "steer after setup", "second steer"],
          );
        } else {
          assert.deepEqual(steered, ["steer after setup"]);
          assert.lengthOf(started, 1);
        }
        const after = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(
          after.messages.find((message) => message.id === queued.userMessageId)?.runId,
          run.id,
        );
        assert.equal(after.runs.find((candidate) => candidate.id === run.id)?.status, "running");
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("queues a limited caller's steer into a turn that is not running yet", () =>
  Effect.gen(function* () {
    const { events, started, steered, layer, startFirstTurn } =
      yield* nextTurnSelectionHarness("steer-not-ready");
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = yield* startFirstTurn;
      const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          {
            id: EventId.make("turn-not-ready"),
            type: "provider-turn.updated",
            threadId,
            occurredAt: yield* DateTime.now,
            payload: { ...turn, status: "pending" },
          },
        ],
      });
      const steer = (name: string) =>
        ({
          type: "message.dispatch",
          commandId: CommandId.make(name),
          threadId,
          messageId: MessageId.make(`message:${name}`),
          text: name,
          attachments: [],
          dispatchMode: { type: "steer_active", targetRunId: started[0]!.runId },
          createdBy: "agent",
          creationSource: "mcp",
        }) as const;
      const queuedBy = Effect.fn("queuedBy")(function* (name: string) {
        return (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.userMessageId === MessageId.make(`message:${name}`),
        )!;
      });
      // Every MCP caller carries a limit; one at full access parks its steer like the owner.
      yield* orchestrator.dispatch(steer("parked")).pipe(
        Effect.provideService(DispatchModeLimit, {
          runtimeMode: "full-access",
          interactionMode: "default",
        }),
      );
      const parked = yield* queuedBy("parked");
      assert.equal(parked.steerWhenReadyRunId, started[0]!.runId);

      yield* orchestrator.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("lower"),
        threadId,
        runtimeMode: "approval-required",
      });
      // A parked steer is delivered by the server itself, which carries no caller limit.
      yield* orchestrator
        .dispatch({
          type: "queued-run.edit",
          commandId: CommandId.make("edit-parked"),
          threadId,
          runId: parked.id,
          text: "rewritten",
        })
        .pipe(Effect.provideService(DispatchModeLimit, supervised));
      const edited = yield* queuedBy("parked");
      assert.isUndefined(edited.steerWhenReadyRunId);
      assert.isUndefined(edited.deliveryIntent);

      yield* orchestrator
        .dispatch({ ...steer("steer"), deliveryIntent: "auto", nowDelivery: true })
        .pipe(Effect.provideService(DispatchModeLimit, supervised));
      const queued = yield* queuedBy("steer");
      assert.isUndefined(queued.steerWhenReadyRunId);

      yield* orchestrator
        .dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("promote"),
          threadId,
          queuedRunId: queued.id,
          targetRunId: started[0]!.runId,
        })
        .pipe(Effect.provideService(DispatchModeLimit, supervised), Effect.flip);
      const kept = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.id === queued.id,
      )!;
      assert.equal(kept.status, "queued");
      assert.isUndefined(kept.steerWhenReadyRunId);
      assert.isUndefined(kept.deliveryIntent);

      yield* orchestrator.dispatch(steer("control")).pipe(
        Effect.provideService(DispatchModeLimit, {
          runtimeMode: "full-access",
          interactionMode: "default",
        }),
      );
      const control = yield* queuedBy("control");
      assert.equal(control.steerWhenReadyRunId, started[0]!.runId);
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const promoted = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === control.id &&
            event.payload.status === "cancelled",
        ),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped,
      );
      yield* Queue.offer(events, { type: "provider_turn.updated", driver, providerTurn: turn });
      yield* Fiber.join(promoted);
      yield* worker.drain();
      assert.lengthOf(steered, 1);
      assert.match(steered[0]!, /\bcontrol$/u);
      assert.equal((yield* queuedBy("parked")).status, "queued");
      assert.equal((yield* queuedBy("steer")).status, "queued");
    }).pipe(Effect.provide(layer));
  }),
);

// regression: #39404 a later agent message steers ahead of one queued behind /compact
it.effect("delivers agent messages queued behind /compact before a later one steers", () =>
  Effect.gen(function* () {
    const { events, started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
      "agent-order-after-compact",
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      const nextRunning = Effect.fn("nextRunning")(function* () {
        return yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
      });
      const lock = (yield* ThreadCommandExecutor.ThreadCommandExecutor).withLock(
        threadId,
        Effect.void,
      );
      const finishTurn = Effect.fn("finishTurn")(function* (index: number) {
        const turnInput = started[index]!;
        const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns.find(
          (candidate) => candidate.runAttemptId === turnInput.attemptId,
        )!;
        const settled = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === turnInput.runId &&
              event.payload.status === "completed",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* Queue.offer(events, {
          type: "provider_turn.updated",
          driver,
          providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
        });
        yield* Queue.offer(events, {
          type: "turn.terminal",
          driver,
          providerThreadId: turn.providerThreadId,
          providerTurnId: turn.id,
          runOrdinal: turnInput.runOrdinal,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        });
        yield* Fiber.join(settled);
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();
      });
      yield* finishTurn(0);
      const compactRunning = yield* nextRunning();
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("compact"),
        threadId,
        messageId: MessageId.make("message:compact"),
        text: "/compact",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      yield* worker.drain();
      yield* Fiber.join(compactRunning);
      yield* lock;
      const sendFromAgent = (codeword: string) =>
        Effect.gen(function* () {
          const active = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (run) => run.status === "running",
          )!;
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`send-${codeword}`),
            threadId,
            messageId: MessageId.make(`message:${codeword}`),
            text: codeword,
            attachments: [],
            dispatchMode: { type: "steer_active", targetRunId: active.id },
            deliveryIntent: "auto",
            createdBy: "agent",
            creationSource: "mcp",
            senderThreadId: ThreadId.make("thread:orchestrator"),
          });
          yield* worker.drain();
        });
      yield* sendFromAgent("ALPHA");
      yield* sendFromAgent("BRAVO");
      const queued = (yield* orchestrator.getThreadProjection(threadId)).runs.filter(
        (run) => run.status === "queued",
      );
      assert.lengthOf(queued, 2);
      assert.deepEqual(steered, []);

      const alphaRunning = yield* nextRunning();
      yield* finishTurn(1);
      yield* Fiber.join(alphaRunning);
      yield* lock;
      assert.deepEqual(
        started.slice(0, 2).map((turn) => turn.message.text),
        ["first", "/compact"],
      );
      assert.lengthOf(started, 3);
      assert.deepEqual(
        started[2]!.message.text.split("\n").filter((line) => line === "ALPHA" || line === "BRAVO"),
        ["ALPHA", "BRAVO"],
      );
      assert.deepEqual(steered, []);

      yield* sendFromAgent("CHARLIE");
      assert.lengthOf(started, 3);
      assert.deepEqual(
        steered.map((text) => text.split("\n").at(-1)),
        ["CHARLIE"],
      );
    }).pipe(Effect.provide(layer));
  }),
);

// regression: #32891 a restart that Stop already reached is lost
it.effect.each([false, true])(
  "refuses a steer after Stop (provider turn ready: %s)",
  (providerTurnReady) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, layer, startFirstTurn } =
          yield* nextTurnSelectionHarness("restart-after-stop");
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          // The worker has not delivered the interrupt yet, so the run still reads as running.
          yield* orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("stop"),
            threadId,
            runId: first.runId,
          });
          const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
          if (!providerTurnReady) {
            yield* (yield* EventSink.EventSinkV2).write({
              events: [
                {
                  id: EventId.make("turn-not-ready"),
                  type: "provider-turn.updated",
                  threadId,
                  occurredAt: yield* DateTime.now,
                  payload: { ...turn, status: "pending" },
                },
              ],
            });
          }
          const steerError = yield* orchestrator
            .dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("steer"),
              threadId,
              messageId: MessageId.make("message:steer"),
              text: "steer",
              attachments: [],
              modelSelection: runSelection,
              dispatchMode: { type: "steer_active", targetRunId: first.runId },
              createdBy: "user",
              creationSource: "web",
            })
            .pipe(Effect.flip);
          assert.equal(steerError._tag, "OrchestratorDispatchError");
          assert.include(String(steerError.cause), "is stopping and cannot be steered");
          if (!providerTurnReady) {
            yield* (yield* EventSink.EventSinkV2).write({
              events: [
                {
                  id: EventId.make("restore-ready-turn"),
                  type: "provider-turn.updated",
                  threadId,
                  occurredAt: yield* DateTime.now,
                  payload: turn,
                },
              ],
            });
          }
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("restart"),
            threadId,
            messageId: MessageId.make("message:restart"),
            text: "restart",
            attachments: [],
            modelSelection: runSelection,
            dispatchMode: { type: "restart_active", targetRunId: first.runId },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();

          assert.deepEqual(steered, []);
          assert.deepEqual(
            started.map((turn) => turn.message.text),
            ["first", "restart"],
          );
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect.each(["steer", "queue"] as const)("follows a %s send to completion", (mode) =>
  Effect.gen(function* () {
    const name = "steer-retry-after-completion";
    const { events, started, steered, layer, startFirstTurn } =
      yield* nextTurnSelectionHarness(name);
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadManagement = yield* ThreadManagementService.ThreadManagementService;
      const threadId = yield* startFirstTurn;
      const input = {
        projectId: ProjectId.make(`project:${name}`),
        commandId: CommandId.make("steer"),
        threadId,
        messageId: MessageId.make("message:steer"),
        text: "Please report the test result",
        attachments: [],
        mode,
        createdBy: "agent",
        creationSource: "mcp",
      } as const;
      const accepted = yield* threadManagement.sendToThread(input);
      assert.equal(accepted.delivery, mode === "queue" ? "queued" : "steered");
      const active = started[0]!;
      if (mode === "queue") {
        yield* orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("promote"),
          threadId,
          queuedRunId: accepted.run.id,
          targetRunId: active.runId,
        });
      }
      yield* worker.drain();

      const waiting = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === active.runId &&
            event.payload.status === "completed",
        ),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped({ startImmediately: true }),
      );
      const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
      yield* Queue.offer(events, {
        type: "provider_turn.updated",
        driver,
        providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
      });
      yield* Queue.offer(events, {
        type: "turn.terminal",
        driver,
        providerThreadId: turn.providerThreadId,
        providerTurnId: turn.id,
        runOrdinal: active.runOrdinal,
        status: "completed",
        failure: null,
        threadDisposition: "reusable",
      });
      yield* Fiber.join(waiting);
      yield* worker.drain();

      if (mode === "queue") {
        assert.lengthOf(started, 1);
        assert.lengthOf(steered, 1);
        const waited = yield* threadManagement.waitForThread({
          projectId: input.projectId,
          threadId,
          runId: accepted.run.id,
          timeoutMs: 1_000,
          untilDelegatedWorkSettled: true,
        });
        assert.equal(waited.run?.id, active.runId);
        assert.equal(waited.resultRun?.id, active.runId);
        return;
      }

      const replayed = yield* threadManagement.sendToThread(input);
      assert.equal(replayed.dispatch.replayed, true);
      assert.equal(replayed.delivery, accepted.delivery);
      assert.equal(replayed.message.id, accepted.message.id);
      assert.equal(replayed.run.id, accepted.run.id);
      assert.equal(replayed.run.status, "completed");

      const fresh = yield* threadManagement.sendToThread({
        ...input,
        commandId: CommandId.make("fresh-steer"),
        messageId: MessageId.make("message:fresh-steer"),
      });
      assert.equal(fresh.delivery, "started");
      yield* worker.drain();
      assert.deepEqual(steered, [
        `[T3 Code: this message came through T3 Code's tools, not from the user typing in this chat.]\n\n${input.text}`,
      ]);
      assert.lengthOf(started, 2);
    }).pipe(
      Effect.provide(
        ThreadManagementService.layer.pipe(
          Layer.provideMerge(layer),
          Layer.provide(ServerSettings.layerTest()),
          Layer.provide(
            CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
          ),
        ),
      ),
    );
  }),
);

// A fresh message skips compaction as its own turn, which steering a running turn would not.
it.effect.each(["next", "/goal ship it", "fresh next", "compaction follow-up"])(
  "promoting %s into a compaction stops it and sends it next",
  (promoted) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { events, layer, send, read, started, steered, startFirstTurn } = yield* goalHarness(
          `compaction-promote-${promoted.length}`,
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          yield* send("compact", "/compact", "queue");
          yield* send("queued", "queued", "queue");
          // A long thread leaves many of these between the messages that still wait.
          for (const id of ["dropped-1", "dropped-2", "dropped-3"]) {
            yield* send(id, id, "queue");
            const { runs } = yield* orchestrator.getThreadProjection(threadId);
            yield* orchestrator.dispatch({
              type: "queued-run.cancel",
              commandId: CommandId.make(`cancel:${id}`),
              threadId,
              runId: runs.find((run) => run.userMessageId === `message:${id}`)!.id,
            });
          }
          const dependent = promoted === "compaction follow-up";
          const senderThreadId = ThreadId.make("thread:report-sender");
          if (dependent) {
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("next"),
              threadId,
              messageId: MessageId.make("message:next"),
              text: promoted,
              attachments: [imageAttachment],
              modelSelection: runSelection,
              afterCompactionMessageId: MessageId.make("message:compact"),
              dispatchMode: { type: "queue_after_active" },
              createdBy: "agent",
              creationSource: "mcp",
              senderThreadId,
            });
          } else {
            yield* send("next", promoted, "queue", promoted.startsWith("fresh"));
          }
          yield* send("later", "later", "queue");
          const settled = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === started[0]!.runId &&
                event.payload.status === "completed",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          const compacting = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "provider-turn.updated" &&
                event.payload.status === "running" &&
                event.payload.runAttemptId !== started[0]!.attemptId,
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
          });
          yield* Queue.offer(events, {
            type: "turn.terminal",
            driver,
            providerThreadId: turn.providerThreadId,
            providerTurnId: turn.id,
            runOrdinal: started[0]!.runOrdinal,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
          yield* Fiber.join(settled);
          yield* worker.drain();
          yield* orchestrator.resumeQueuedRuns;
          yield* worker.drain();
          yield* Fiber.join(compacting);
          const compactRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (run) => run.userMessageId === MessageId.make("message:compact"),
          )!;
          const nextRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (run) => run.userMessageId === MessageId.make("message:next"),
          )!;
          const promotion = {
            type: "queued-message.promote-to-steer",
            commandId: CommandId.make("promote"),
            threadId,
            queuedRunId: nextRun.id,
            targetRunId: compactRun.id,
            ...(dependent ? { interrupt: true as const } : {}),
          } as const;
          yield* orchestrator.dispatch(promotion);
          yield* worker.drain();

          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(steered, []);
          assert.isTrue(
            projection.turnItems.some(
              (item) => item.type === "run_interrupt_request" && item.runId === compactRun.id,
            ),
          );
          assert.deepEqual((yield* read(threadId)).queue, ["queued", "later"]);
          assert.lengthOf(started, 3);
          assert.deepEqual(
            started.slice(0, 2).map((turn) => turn.message.text),
            ["first", "/compact"],
          );
          if (dependent) {
            yield* orchestrator.dispatch(promotion);
            yield* worker.drain();
            assert.lengthOf(started, 3);
            const delivered = started[2]!;
            assert.include(delivered.message.text, promoted);
            assert.equal(delivered.runId, nextRun.id);
            assert.equal(delivered.message.messageId, nextRun.userMessageId);
            assert.deepEqual(delivered.message.attachments, [imageAttachment]);
            const messages = projection.messages.filter(
              (message) => message.id === nextRun.userMessageId,
            );
            assert.lengthOf(messages, 1);
            assert.equal(messages[0]?.senderThreadId, senderThreadId);
          } else {
            assert.equal(started[2]?.message.text, promoted);
          }
        }).pipe(Effect.provide(layer));
      }),
    ),
);

// A delegated child whose original task already reported, working on its parent's follow-up. Every
// later message to it, whoever sends it, gets a task of its own.
const delegatedChildFixture = Effect.fn("delegatedChildFixture")(function* (
  name: string,
  options?: {
    readonly steerDelivery?: "toolBoundary" | "upstream";
    readonly rejectPrompt?: (turn: ProviderAdapter.ProviderAdapterTurnInput) => boolean;
    /** Threads on one instance share its event queue, so a parent that runs too needs its own. */
    readonly parentInstanceId?: ProviderInstanceId;
  },
) {
  const providerDriver = ProviderDriverKind.make("claudeAgent");
  const harness = yield* nextTurnSelectionHarness(`delegated-child-${name}`, {
    providerDriver,
    settingsLayer: claudeSteerSettings(
      options?.steerDelivery ?? "toolBoundary",
      options?.parentInstanceId,
    ),
    ...(options?.rejectPrompt === undefined ? {} : { rejectPrompt: options.rejectPrompt }),
    ...(options?.parentInstanceId === undefined
      ? {}
      : { switchTargets: [{ instanceId: options.parentInstanceId, driver: providerDriver }] }),
  });
  const parentThreadId = ThreadId.make("thread:delegating-parent");
  const start = Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const threadId = yield* harness.createThread;
    const { thread } = yield* orchestrator.getThreadProjection(threadId);
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-delegating-parent"),
      threadId: parentThreadId,
      projectId: thread.projectId,
      title: "Delegating parent",
      modelSelection: runSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const now = yield* DateTime.now;
    const parentRunId = RunId.make("run:delegating-parent");
    const parentNodeId = NodeId.make("node:delegating-parent");
    const taskId = NodeId.make("task:original");
    yield* (yield* EventSink.EventSinkV2).write({
      events: [
        {
          id: EventId.make("delegating-parent:run"),
          type: "run.updated",
          threadId: parentThreadId,
          runId: parentRunId,
          occurredAt: now,
          payload: {
            id: parentRunId,
            threadId: parentThreadId,
            ordinal: 1,
            providerInstanceId: instanceId,
            modelSelection: runSelection,
            providerThreadId: null,
            userMessageId: MessageId.make("message:delegating-parent"),
            rootNodeId: parentNodeId,
            activeAttemptId: null,
            status: "running",
            requestedAt: now,
            startedAt: now,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        },
        {
          id: EventId.make("delegating-parent:task"),
          type: "subagent.updated",
          threadId: parentThreadId,
          runId: parentRunId,
          nodeId: taskId,
          occurredAt: now,
          payload: {
            id: taskId,
            threadId: parentThreadId,
            runId: parentRunId,
            parentNodeId,
            origin: "app_owned",
            createdBy: "agent",
            driver: providerDriver,
            providerInstanceId: instanceId,
            providerThreadId: null,
            childThreadId: threadId,
            nativeTaskRef: null,
            prompt: "Do delegated work",
            title: "Delegated work",
            model: null,
            completionWake: "always",
            completionDelivery: { state: "acknowledged", observedByRunId: parentRunId },
            status: "completed",
            result: "The original task is done.",
            startedAt: now,
            completedAt: now,
            updatedAt: now,
          },
        },
        {
          id: EventId.make("delegating-parent:result"),
          type: "context-transfer.created",
          threadId: parentThreadId,
          occurredAt: now,
          payload: {
            id: ContextTransferId.make("transfer:original"),
            type: "subagent_result",
            sourceThreadId: threadId,
            targetThreadId: parentThreadId,
            sourcePoint: { threadId },
            basePoint: null,
            sourceProviderInstanceId: instanceId,
            targetProviderInstanceId: instanceId,
            targetRunId: parentRunId,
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
          id: EventId.make("delegating-parent:child"),
          type: "thread.metadata-updated",
          threadId,
          occurredAt: now,
          payload: {
            ...thread,
            lineage: {
              parentThreadId,
              relationshipToParent: "subagent",
              rootThreadId: parentThreadId,
            },
            forkedFrom: { type: "node", nodeId: taskId },
          },
        },
      ],
    });
    const running = yield* orchestrator.streamDomainEvents.pipe(
      Stream.filter(
        (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
      ),
      Stream.take(1),
      Stream.runDrain,
      Effect.forkScoped,
    );
    yield* send(threadId, "first", { type: "start_immediately" });
    yield* worker.drain();
    yield* Fiber.join(running);
    yield* (yield* ThreadCommandExecutor.ThreadCommandExecutor).withLock(threadId, Effect.void);
    return threadId;
  });
  const send = Effect.fnUntraced(function* (
    threadId: ThreadId,
    text: string,
    dispatchMode: Extract<
      OrchestrationV2Command,
      { readonly type: "message.dispatch" }
    >["dispatchMode"] = { type: "queue_after_active" },
    sender: "agent" | "user" = "agent",
    options: Pick<
      Extract<OrchestrationV2Command, { readonly type: "message.dispatch" }>,
      "nowDelivery" | "outputSchema"
    > = {},
  ) {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`send:${text}`),
      threadId,
      messageId: MessageId.make(`message:${text}`),
      text,
      attachments: [],
      dispatchMode,
      ...options,
      ...(sender === "user"
        ? { createdBy: "user", creationSource: "web" }
        : { createdBy: "agent", creationSource: "mcp", senderThreadId: parentThreadId }),
    });
    const run = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
      (candidate) => candidate.userMessageId === `message:${text}`,
    )!;
    assert.isDefined(run.delegatedTaskId);
    return run;
  });
  /** What the parent was told about each follow-up, and how many results it was sent. */
  const results = Effect.fnUntraced(function* (runs: ReadonlyArray<OrchestrationV2Run>) {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* orchestrator.recoverDelegatedTasks;
    const parent = yield* orchestrator.getThreadProjection(parentThreadId);
    return {
      tasks: runs.map((run) => {
        const task = parent.subagents.find((candidate) => candidate.id === run.delegatedTaskId)!;
        return [task.status, task.result] as const;
      }),
      sent: parent.contextTransfers.filter(
        (transfer) => transfer.type === "subagent_result" && transfer.id !== "transfer:original",
      ).length,
      wakes: parent.runs[0]!.delegatedCompletion?.delivery?.taskIds ?? [],
    };
  });
  return { ...harness, harness, start, send, results };
});

it.effect(
  "an agent's steer joins a delegated thread's running turn at its next tool boundary",
  () =>
    Effect.gen(function* () {
      const { harness, start, results } = yield* delegatedChildFixture("steer");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadId = yield* start;
        const first = harness.started[0]!;
        const sent = yield* sendUpdate(
          threadId,
          "agent",
          "steer",
          [],
          "Also check the logs.",
          ThreadId.make("thread:another-agent"),
        );
        assert.isDefined(sent.run.delegatedTaskId);
        const offers = yield* offerAtToolBoundary(threadId, first.runId);
        assert.deepEqual(
          offers.map((offer) => offer.text),
          ["Also check the logs."],
        );
        yield* receiveAtToolBoundary(threadId, first.runId, offers);
        const firstRun = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
        const working = yield* results([firstRun, sent.run]);
        assert.deepEqual(working, {
          tasks: [
            ["running", null],
            ["running", null],
          ],
          sent: 0,
          wakes: [],
        });
        yield* finishBatchFixtureTurn(
          harness,
          threadId,
          0,
          true,
          "completed",
          "The logs are fine.",
        );
        assert.lengthOf(harness.started, 1);
        const settled = yield* results([firstRun, sent.run]);
        assert.deepEqual(settled.tasks, [
          ["completed", "The logs are fine."],
          ["completed", "The logs are fine."],
        ]);
        assert.equal(settled.sent, 2);
        assert.sameMembers(
          [...settled.wakes],
          [firstRun.delegatedTaskId!, sent.run.delegatedTaskId!],
        );
        assert.deepEqual(yield* results([firstRun, sent.run]), settled);
      }).pipe(Effect.provide(harness.layer));
    }),
);

/** Records the background work the child's session has running, as the provider reports it. */
const setAwaitedWork = Effect.fn("setAwaitedWork")(function* (
  harness: Effect.Success<ReturnType<typeof nextTurnSelectionHarness>>,
  threadId: ThreadId,
  runId: RunId | null,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const { providerThreads, thread } = yield* orchestrator.getThreadProjection(threadId);
  const providerThread = providerThreads.find((row) => row.id === thread.activeProviderThreadId)!;
  const pendingBackgroundTasks =
    runId === null
      ? []
      : [{ taskId: "build", kind: "command" as const, runId, awaited: true as const }];
  const seen = yield* orchestrator.streamDomainEvents.pipe(
    Stream.filter(
      (event) =>
        event.type === "provider-thread.updated" &&
        (event.payload.pendingBackgroundTasks ?? []).length === pendingBackgroundTasks.length,
    ),
    Stream.take(1),
    Stream.runDrain,
    Effect.forkScoped({ startImmediately: true }),
  );
  yield* Queue.offer(harness.eventsByInstance.get(providerThread.providerInstanceId)!, {
    type: "provider_thread.updated",
    driver: providerThread.driver,
    providerThread: { ...providerThread, pendingBackgroundTasks },
  });
  yield* Fiber.join(seen);
});

const awaitRunningTurn = Effect.fn("awaitRunningTurn")(function* (
  threadId: ThreadId,
  attemptId: ProviderAdapter.ProviderAdapterTurnInput["attemptId"],
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const isRunning = (turn: OrchestrationV2ProviderTurn) =>
    turn.runAttemptId === attemptId && turn.status === "running";
  const running = yield* orchestrator.streamDomainEvents.pipe(
    Stream.filter((event) => event.type === "provider-turn.updated" && isRunning(event.payload)),
    Stream.take(1),
    Stream.runDrain,
    Effect.forkScoped({ startImmediately: true }),
  );
  const { providerTurns } = yield* orchestrator.getThreadProjection(threadId);
  if (providerTurns.some(isRunning)) yield* Fiber.interrupt(running);
  else yield* Fiber.join(running);
});

it.effect.each(["The build failed.", undefined])(
  "a follow-up reports what its joined turn and the work after it said (wake: %s)",
  (wakeAnswer) =>
    Effect.gen(function* () {
      const { harness, start, send, results } = yield* delegatedChildFixture("joined-work");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadId = yield* start;
        const first = harness.started[0]!;
        const steer = Effect.fnUntraced(function* (text: string, runId: RunId) {
          const run = yield* send(threadId, text, { type: "steer_active", targetRunId: runId });
          const offers = yield* offerAtToolBoundary(threadId, runId);
          assert.lengthOf(offers, 1);
          yield* receiveAtToolBoundary(threadId, runId, offers);
          return run;
        });
        const build = yield* steer("Run the build.", first.runId);
        yield* setAwaitedWork(harness, threadId, first.runId);
        yield* finishBatchFixtureTurn(
          harness,
          threadId,
          0,
          true,
          "completed",
          "Started the build.",
        );
        assert.deepEqual((yield* results([build])).tasks, [["running", null]]);

        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("build-ended"),
          threadId,
          messageId: MessageId.make("message:build-ended"),
          text: "Background task completed.",
          notification: {
            source: { kind: "background_task" },
            outcome: "completed",
            summary: "Build ended",
          },
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
        });
        yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        yield* setAwaitedWork(harness, threadId, null);
        const wake = harness.started[1]!;
        yield* awaitRunningTurn(threadId, wake.attemptId);
        const logs = yield* steer("Also check the logs.", wake.runId);
        assert.deepEqual(
          (yield* results([build, logs])).tasks.map(([, result]) => result),
          [null, null],
        );

        yield* finishBatchFixtureTurn(harness, threadId, 1, true, "completed", wakeAnswer);
        const settled = yield* results([build, logs]);
        // A wake that says nothing leaves the earlier report, which was not about the logs.
        assert.deepEqual(settled.tasks, [
          ["completed", wakeAnswer ?? "Started the build."],
          ["completed", wakeAnswer ?? "Child task completed without an assistant result."],
        ]);
        assert.equal(settled.sent, 3);
      }).pipe(Effect.provide(harness.layer));
    }),
);

it.effect("a follow-up waits for the work of a turn whose own task already reported", () =>
  Effect.gen(function* () {
    const { harness, start, send, results } = yield* delegatedChildFixture("reported-turn");
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* start;
      const first = harness.started[0]!;
      const notify = Effect.fnUntraced(function* (
        messageId: MessageId,
        source: Pick<
          Extract<OrchestrationV2Command, { type: "message.dispatch" }>,
          "delegatedCompletion" | "notification"
        >,
      ) {
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`send:${messageId}`),
          threadId,
          messageId,
          text: "Background work ended.",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
          ...source,
        });
        yield* worker.drain();
        const turn = harness.started.at(-1)!;
        assert.equal(turn.message.messageId, messageId);
        yield* awaitRunningTurn(threadId, turn.attemptId);
        return turn;
      });
      const subagentDone = MessageId.make("message:subagent-done");
      const subagentId = NodeId.make("task:subagent");
      yield* seedClaimedMailbox(threadId, first, subagentDone, subagentId, false);
      yield* finishBatchFixtureTurn(harness, threadId, 0, true, "completed", "First answer.");
      const wake = yield* notify(subagentDone, {
        delegatedCompletion: { parentRunId: first.runId, generation: 1, taskIds: [subagentId] },
      });

      const build = yield* send(threadId, "Run the build.", {
        type: "steer_active",
        targetRunId: wake.runId,
      });
      const offers = yield* offerAtToolBoundary(threadId, wake.runId);
      assert.lengthOf(offers, 1);
      yield* receiveAtToolBoundary(threadId, wake.runId, offers);
      yield* setAwaitedWork(harness, threadId, wake.runId);
      yield* finishBatchFixtureTurn(harness, threadId, 1, true, "completed", "Started the build.");
      const firstRun = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
      assert.deepEqual((yield* results([firstRun, build])).tasks, [
        ["completed", "First answer."],
        ["running", null],
      ]);

      yield* notify(MessageId.make("message:build-ended"), {
        notification: {
          source: { kind: "background_task" },
          outcome: "completed",
          summary: "Build ended",
        },
      });
      yield* setAwaitedWork(harness, threadId, null);
      yield* finishBatchFixtureTurn(harness, threadId, 2, true, "completed", "The build failed.");
      const settled = yield* results([firstRun, build]);
      assert.deepEqual(settled.tasks, [
        ["completed", "First answer."],
        ["completed", "The build failed."],
      ]);
      assert.equal(settled.sent, 2);
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("a follow-up sent during a delegated thread's scheduled prompt gets its own turn", () =>
  Effect.gen(function* () {
    const { harness, start, send, results } = yield* delegatedChildFixture("scheduled");
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = yield* start;
      yield* finishBatchFixtureTurn(harness, threadId, 0);
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("scheduled"),
        threadId,
        messageId: MessageId.make("message:scheduled"),
        text: "Scheduled check",
        scheduledTaskId: ScheduledTaskId.make("scheduled:check"),
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      });
      yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
      const scheduled = harness.started[1]!;
      yield* awaitRunningTurn(threadId, scheduled.attemptId);
      const build = yield* send(threadId, "Run the build.", {
        type: "steer_active",
        targetRunId: scheduled.runId,
      });
      assert.deepEqual(yield* claimAtToolBoundary(threadId, scheduled.runId), []);
      yield* finishBatchFixtureTurn(harness, threadId, 1, true, "completed", "Nothing to do.");
      assert.equal(harness.started[2]!.runId, build.id);
      assert.isNull((yield* results([build])).tasks[0]![1]);
      yield* finishBatchFixtureTurn(harness, threadId, 2, true, "completed", "The build passed.");
      assert.deepEqual((yield* results([build])).tasks, [["completed", "The build passed."]]);
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect.each([
  { turn: "a follow-up", joins: true },
  { turn: "a scheduled prompt", joins: false },
])("a person's steer to a delegated thread as $turn starts (joins: $joins)", ({ joins }) =>
  Effect.gen(function* () {
    const { harness, start, send, results } = yield* delegatedChildFixture(`startup-${joins}`, {
      steerDelivery: "upstream",
    });
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = yield* start;
      yield* finishBatchFixtureTurn(harness, threadId, 0);
      if (joins) yield* send(threadId, "Run the build.", { type: "start_immediately" });
      else
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("scheduled"),
          threadId,
          messageId: MessageId.make("message:scheduled"),
          text: "Scheduled check",
          scheduledTaskId: ScheduledTaskId.make("scheduled:check"),
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "agent",
          creationSource: "server",
        });
      const starting = (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)!;
      const steer = yield* send(
        threadId,
        "Check the logs.",
        { type: "steer_active", targetRunId: starting.id },
        "user",
      );
      assert.equal(steer.steerWhenReadyRunId, starting.id);
      const joined = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === steer.id &&
            event.payload.joinedRunId === starting.id,
        ),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped({ startImmediately: true }),
      );
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      yield* worker.drain();
      yield* awaitRunningTurn(threadId, starting.activeAttemptId!);
      if (joins) yield* Fiber.join(joined);
      yield* worker.drain();
      yield* finishBatchFixtureTurn(harness, threadId, 1, true, "completed", "First result.");
      assert.deepEqual(harness.steered, []);
      assert.equal(harness.started[1]!.message.text.includes("Check the logs."), joins);
      assert.deepEqual((yield* results([steer])).tasks, [
        joins ? ["completed", "First result."] : ["running", null],
      ]);
      if (joins) return;
      assert.equal(harness.started[2]!.runId, steer.id);
      yield* finishBatchFixtureTurn(harness, threadId, 2, true, "completed", "The logs are fine.");
      assert.deepEqual((yield* results([steer])).tasks, [["completed", "The logs are fine."]]);
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect(
  "Send now on a steer waiting in a delegated thread settles it with the turn it joins",
  () =>
    Effect.gen(function* () {
      const { harness, start, send, results } = yield* delegatedChildFixture("send-now");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadId = yield* start;
        const first = harness.started[0]!;
        const waiting = yield* send(threadId, "Check the logs.", {
          type: "steer_active",
          targetRunId: first.runId,
        });
        assert.equal(waiting.status, "queued");
        yield* orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("send-now"),
          threadId,
          queuedRunId: waiting.id,
          targetRunId: first.runId,
          interrupt: true,
        });
        yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        assert.deepEqual((yield* results([waiting])).tasks, [["running", null]]);
      }).pipe(Effect.provide(harness.layer));
    }),
);

it.effect.each(["toolBoundary", "upstream"] as const)(
  "an agent can promote a delegated thread's queued message into its running turn (%s)",
  (steerDelivery) =>
    Effect.gen(function* () {
      const { harness, start, send, results } = yield* delegatedChildFixture(
        `promote-${steerDelivery}`,
        { steerDelivery },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadId = yield* start;
        const first = harness.started[0]!;
        const queued = yield* send(threadId, "Check the logs.");
        yield* orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("promote"),
          threadId,
          queuedRunId: queued.id,
          targetRunId: first.runId,
          requestedBy: "agent",
        });
        yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        if (steerDelivery === "toolBoundary") {
          assert.deepEqual(harness.steered, []);
          const offers = yield* offerAtToolBoundary(threadId, first.runId);
          assert.lengthOf(offers, 1);
          yield* receiveAtToolBoundary(threadId, first.runId, offers);
          assert.deepEqual((yield* results([queued])).tasks, [["running", null]]);
        } else {
          assert.lengthOf(harness.steered, 1);
          // Claude's own queue does not say what it read, so the task reports the move.
          const [[status, result]] = (yield* results([queued])).tasks as [
            readonly [string, string | null],
          ];
          assert.equal(status, "completed");
          assert.include(result ?? "", `The message moved to run ${first.runId} as a steer.`);
        }
        yield* finishBatchFixtureTurn(
          harness,
          threadId,
          0,
          true,
          "completed",
          "The logs are fine.",
        );
        assert.lengthOf(harness.started, 1);
        const settled = yield* results([queued]);
        assert.equal(settled.sent, 2);
        if (steerDelivery === "toolBoundary")
          assert.deepEqual(settled.tasks, [["completed", "The logs are fine."]]);
      }).pipe(Effect.provide(harness.layer));
    }),
);

it.effect(
  "agent messages keep their own results when a delegated thread's shared turn is refused",
  () =>
    Effect.gen(function* () {
      const { harness, start, send, results } = yield* delegatedChildFixture(
        "shared-turn-refused",
        {
          rejectPrompt: (turn) => turn.runOrdinal === 2,
        },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadId = yield* start;
        const lead = yield* send(threadId, "Check the logs.");
        const member = yield* send(threadId, "Check the tests.");
        yield* finishBatchFixtureTurn(harness, threadId, 0);
        assert.include(harness.started[1]!.message.text, "Check the tests.");
        const refused = yield* results([lead, member]);
        assert.equal(refused.tasks[0]![0], "failed");
        assert.isNull(refused.tasks[1]![1]);
        assert.equal(refused.sent, 2);
        yield* orchestrator.dispatch({
          type: "queue.resume",
          commandId: CommandId.make("resume"),
          threadId,
        });
        yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        assert.equal(harness.started[2]!.runId, member.id);
        yield* finishBatchFixtureTurn(harness, threadId, 2, true, "completed", "The tests pass.");
        const settled = yield* results([lead, member]);
        assert.deepEqual(settled.tasks[1], ["completed", "The tests pass."]);
        assert.equal(settled.sent, 3);
      }).pipe(Effect.provide(harness.layer));
    }),
);

it.effect("agent messages queued in a delegated thread share a turn and each get its result", () =>
  Effect.gen(function* () {
    const { harness, start, send, results } = yield* delegatedChildFixture("shared-turn");
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = yield* start;
      const agents = yield* Effect.forEach(
        ["Check the logs.", "Check the tests.", "Check the docs."],
        (text) => send(threadId, text),
      );
      const person = yield* send(threadId, "A person's question", undefined, "user");
      yield* finishBatchFixtureTurn(harness, threadId, 0);
      assert.lengthOf(harness.started, 2);
      for (const text of ["Check the logs.", "Check the tests.", "Check the docs."])
        assert.include(harness.started[1]!.message.text, text);
      assert.notInclude(harness.started[1]!.message.text, "A person's question");
      const waiting = yield* results([...agents, person]);
      assert.deepEqual(
        waiting.tasks.map(([, result]) => result),
        [null, null, null, null],
      );
      assert.equal(waiting.sent, 1);

      yield* finishBatchFixtureTurn(harness, threadId, 1, true, "completed", "All three are fine.");
      // The person's message was next, after one agent turn instead of three.
      assert.lengthOf(harness.started, 3);
      assert.equal(harness.started[2]!.runId, person.id);
      const settled = yield* results([...agents, person]);
      assert.deepEqual(settled.tasks.slice(0, 3), [
        ["completed", "All three are fine."],
        ["completed", "All three are fine."],
        ["completed", "All three are fine."],
      ]);
      assert.equal(settled.sent, 4);
      assert.isNull(settled.tasks[3]![1]);
      yield* finishBatchFixtureTurn(harness, threadId, 2, true, "completed", "The answer.");
      const answered = yield* results([...agents, person]);
      assert.deepEqual(answered.tasks[3], ["completed", "The answer."]);
      assert.equal(answered.sent, 5);
      assert.isFalse(
        (yield* orchestrator.getThreadProjection(threadId)).runs.some(
          (run) => run.status === "queued",
        ),
      );
    }).pipe(Effect.provide(harness.layer));
  }),
);

// regression: on 2026-12-22 eight follow-ups joined one turn, and its report reached the parent in
// seven messages because they were sent in different turns of the parent.
it.effect.each(["ended", "stopped"] as const)(
  "a turn reports once for follow-ups from several parent turns, the newest %s",
  (newest) =>
    Effect.gen(function* () {
      const { harness, start, results } = yield* delegatedChildFixture(`one-report-${newest}`);
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const sink = yield* EventSink.EventSinkV2;
        const threadId = yield* start;
        const child = harness.started[0]!;
        const parentThreadId = ThreadId.make("thread:delegating-parent");
        const parent = orchestrator.getThreadProjection(parentThreadId);
        const wakes = Effect.map(parent, ({ messages }) =>
          messages.filter((message) => message.delegatedCompletion !== undefined),
        );
        const delegating = (yield* parent).runs[0]!;
        const updateDelegating = (id: string, update: Partial<OrchestrationV2Run>) =>
          sink.write({
            events: [
              {
                id: EventId.make(id),
                type: "run.updated",
                threadId: parentThreadId,
                runId: delegating.id,
                occurredAt: delegating.requestedAt,
                payload: { ...delegating, status: "completed", ...update },
              },
            ],
          });
        yield* updateDelegating("delegating-parent:ended", {});
        for (const [index, text] of ["Check the logs.", "Check the tests."].entries()) {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`parent:${index}`),
            threadId: parentThreadId,
            messageId: MessageId.make(`message:parent:${index}`),
            text: `Parent turn ${index}`,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          const turn = harness.started[index + 1]!;
          yield* awaitRunningTurn(parentThreadId, turn.attemptId);
          // The first turn that delegated ran in the same conversation.
          if (index === 0)
            yield* updateDelegating("delegating-parent:conversation", {
              providerThreadId: turn.providerThread.id,
            });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`follow-up:${index}`),
            threadId,
            messageId: MessageId.make(`message:follow-up:${index}`),
            text,
            attachments: [],
            dispatchMode: { type: "steer_active", targetRunId: child.runId },
            deliveryIntent: "auto",
            createdBy: "agent",
            creationSource: "mcp",
            senderThreadId: parentThreadId,
          });
          yield* worker.drain();
          yield* receiveAtToolBoundary(
            threadId,
            child.runId,
            yield* offerAtToolBoundary(threadId, child.runId),
          );
          if (index === 0 || newest === "ended")
            yield* finishBatchFixtureTurn(harness, parentThreadId, index + 1);
        }
        const tasks = (yield* orchestrator.getThreadProjection(threadId)).runs;
        assert.lengthOf(new Set((yield* parent).subagents.map((task) => task.runId)), 3);
        const woken = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "message.updated" && event.payload.delegatedCompletion !== undefined,
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* finishBatchFixtureTurn(harness, threadId, 0, true, "completed", "All is well.");
        yield* Fiber.join(woken);
        if (newest === "stopped") {
          yield* orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("stop-newest"),
            threadId: parentThreadId,
            runId: harness.started[2]!.runId,
          });
        }
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();
        assert.deepEqual(
          (yield* results(tasks)).tasks,
          tasks.map(() => ["completed", "All is well."]),
        );
        const [wake, ...others] = yield* wakes;
        assert.isEmpty(others);
        assert.sameMembers(
          [...wake!.delegatedCompletion!.taskIds],
          tasks.map((run) => run.delegatedTaskId!),
        );
        assert.lengthOf(wake!.text.split("All is well."), 2);
        for (const run of tasks) assert.include(wake!.text, `…${run.delegatedTaskId!.slice(-4)}`);
        assert.include(harness.started[3]!.message.text, "All is well.");
        yield* finishBatchFixtureTurn(harness, parentThreadId, 3);
        yield* orchestrator.recoverDelegatedTasks;
        yield* worker.drain();
        assert.lengthOf(harness.started, 4);
        assert.lengthOf(yield* wakes, 1);
        assert.deepEqual(
          (yield* parent).subagents
            .filter((task) => tasks.some((run) => run.delegatedTaskId === task.id))
            .map((task) => task.completionDelivery?.state),
          tasks.map(() => "delivered" as const),
        );
      }).pipe(Effect.provide(harness.layer));
    }),
);

it.effect.each(["interrupted", "recovered twice"] as const)(
  "held results reach a parent once, in one notice (%s before it goes out)",
  (before) =>
    Effect.gen(function* () {
      const parentInstanceId = ProviderInstanceId.make("claude-parent");
      const { harness, start, send, results } = yield* delegatedChildFixture(`held-${before}`, {
        parentInstanceId,
      });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const sink = yield* EventSink.EventSinkV2;
        const threadId = yield* start;
        const parentThreadId = ThreadId.make("thread:delegating-parent");
        const parent = orchestrator.getThreadProjection(parentThreadId);
        const wakes = Effect.map(parent, ({ messages }) =>
          messages.filter((message) => message.delegatedCompletion !== undefined),
        );
        const delegating = (yield* parent).runs[0]!;
        const updateDelegating = (id: string, update: Partial<OrchestrationV2Run>) =>
          sink.write({
            events: [
              {
                id: EventId.make(id),
                type: "run.updated",
                threadId: parentThreadId,
                runId: delegating.id,
                occurredAt: delegating.requestedAt,
                payload: { ...delegating, status: "completed", ...update },
              },
            ],
          });
        // The tasks of the fixture count as read, so only the follow-ups below are held.
        yield* sink.write({
          events: (yield* parent).subagents.map((task) => ({
            id: EventId.make(`${task.id}:held`),
            type: "subagent.updated" as const,
            threadId: parentThreadId,
            runId: delegating.id,
            nodeId: task.id,
            occurredAt: task.updatedAt,
            payload: {
              ...task,
              notifyParent: "settled" as const,
              completionDelivery: {
                state: "acknowledged" as const,
                observedByRunId: delegating.id,
              },
            },
          })),
        });
        yield* updateDelegating("delegating-parent:ended", {});
        yield* finishBatchFixtureTurn(harness, threadId, 0);
        yield* results([]);
        yield* worker.drain();

        const answers = ["The logs are fine.", "The tests are fine."];
        const followUps: Array<OrchestrationV2Run> = [];
        const parentTurns: Array<number> = [];
        for (const [index, answer] of answers.entries()) {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`parent:${index}`),
            threadId: parentThreadId,
            messageId: MessageId.make(`message:parent:${index}`),
            text: `Parent turn ${index}`,
            attachments: [],
            modelSelection: { ...runSelection, instanceId: parentInstanceId },
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          parentTurns.push(harness.started.length - 1);
          const turn = harness.started.at(-1)!;
          yield* awaitRunningTurn(parentThreadId, turn.attemptId);
          // The first turn that delegated ran in the same conversation.
          if (index === 0)
            yield* updateDelegating("delegating-parent:conversation", {
              providerThreadId: turn.providerThread.id,
            });
          const followUp = yield* send(threadId, `Follow-up ${index}`);
          followUps.push(followUp);
          yield* worker.drain();
          const childTurn = harness.started.at(-1)!;
          assert.equal(childTurn.runId, followUp.id);
          yield* awaitRunningTurn(threadId, childTurn.attemptId);
          // The first follow-up's build runs on until both have answered.
          if (index === 0) yield* setAwaitedWork(harness, threadId, followUp.id);
          yield* finishBatchFixtureTurn(
            harness,
            threadId,
            harness.started.length - 1,
            true,
            "completed",
            answer,
          );
          if (index === 0)
            yield* finishBatchFixtureTurn(harness, parentThreadId, parentTurns[index]!);
        }
        assert.isEmpty(yield* wakes);

        if (before === "recovered twice")
          yield* finishBatchFixtureTurn(harness, parentThreadId, parentTurns[1]!);
        const woken = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "message.updated" && event.payload.delegatedCompletion !== undefined,
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped({ startImmediately: true }),
        );
        // The idle session reads no more events, so the end of the work is written directly.
        yield* sink.write({
          events: (yield* orchestrator.getThreadProjection(threadId)).providerThreads.map(
            (providerThread) => ({
              id: EventId.make("build:ended"),
              type: "provider-thread.updated" as const,
              threadId,
              driver: providerThread.driver,
              providerInstanceId: providerThread.providerInstanceId,
              occurredAt: providerThread.updatedAt,
              payload: { ...providerThread, pendingBackgroundTasks: [] },
            }),
          ),
        });
        // Startup runs this too. A second pass must not send the notice again.
        yield* orchestrator.recoverDelegatedTasks;
        yield* orchestrator.recoverDelegatedTasks;
        yield* Fiber.join(woken);
        if (before === "interrupted")
          yield* orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("stop-newest"),
            threadId: parentThreadId,
            runId: harness.started[parentTurns[1]!]!.runId,
          });
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();
        const [wake, ...others] = yield* wakes;
        assert.isEmpty(others);
        assert.deepEqual(
          wake!.delegatedCompletion!.taskIds,
          followUps.map((run) => run.delegatedTaskId!),
        );
        for (const answer of answers) assert.lengthOf(wake!.text.split(answer), 2);

        yield* orchestrator.recoverDelegatedTasks;
        yield* worker.drain();
        assert.lengthOf(yield* wakes, 1);
        // Every notice a run books raises its counter, sent or not.
        const notices = (yield* parent).runs.map(
          (run) => (run.delegatedCompletion?.nextGeneration ?? 1) - 1,
        );
        assert.equal(
          notices.reduce((sum, count) => sum + count),
          1,
        );
        assert.deepEqual(
          (yield* results(followUps)).tasks,
          answers.map((answer) => ["completed", answer]),
        );
      }).pipe(Effect.provide(harness.layer));
    }),
);

it.effect("messages waiting in a delegated thread continue by themselves after a restart", () =>
  Effect.gen(function* () {
    const { harness, start, send } = yield* delegatedChildFixture("restart");
    const store = ProjectionStore.layer.pipe(
      Layer.provide(NodeCrypto.layerDigest),
      Layer.provide(harness.databaseLayer),
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = yield* start;
      const person = yield* send(threadId, "A person's question", undefined, "user");
      const agent = yield* send(threadId, "Check the logs.");
      const recovery = yield* ProviderRuntimeRecovery.make.pipe(
        Effect.provide(IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom))),
      );
      yield* recovery.reconcile("startup");
      const held = (yield* orchestrator.getThreadProjection(threadId)).runs.filter(
        (run) => run.queueHeld === true,
      );
      assert.deepEqual(held, []);
      yield* orchestrator.resumeQueue(threadId, { continuationSettled: true });
      yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
      assert.deepEqual(
        harness.started.slice(1).map((turn) => turn.runId),
        [person.id],
      );
      yield* finishBatchFixtureTurn(harness, threadId, 1);
      assert.deepEqual(
        harness.started.slice(1).map((turn) => turn.runId),
        [person.id, agent.id],
      );
    }).pipe(Effect.provide(Layer.mergeAll(store, harness.layer, harness.databaseLayer)));
  }),
);

// regression: on 2026-12-22 a restart continued a turn ahead of messages that had waited for
// it, and every steer sent during the next two hours queued behind them.
it.effect.each(["upstream", "toolBoundary"] as const)(
  "steers left waiting by a restart join the continued turn, and later ones follow (%s)",
  (steerDelivery) =>
    Effect.gen(function* () {
      const { harness, start, send, results } = yield* delegatedChildFixture(
        `continued-${steerDelivery}`,
        { steerDelivery },
      );
      const store = ProjectionStore.layer.pipe(
        Layer.provide(NodeCrypto.layerDigest),
        Layer.provide(harness.databaseLayer),
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* start;
        const first = harness.started[0]!;
        const queued = { type: "queue_after_active" } as const;
        const logs = yield* send(threadId, "Check the logs.", queued, "agent", {
          nowDelivery: true,
        });
        const docs = yield* send(threadId, "Check the docs.", queued, "agent", {
          nowDelivery: true,
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("send:fyi"),
          threadId,
          messageId: MessageId.make("message:fyi"),
          text: "The build is green.",
          attachments: [],
          dispatchMode: queued,
          inboxOnly: true,
          createdBy: "agent",
          creationSource: "mcp",
          senderThreadId: ThreadId.make("thread:another-agent"),
        });
        const recovery = yield* ProviderRuntimeRecovery.make.pipe(
          Effect.provide(IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom))),
        );
        yield* recovery.reconcile("startup");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("continue-after-restart"),
          threadId,
          messageId: MessageId.make("message:continue-after-restart"),
          text: "Continue where you left off.",
          notification: {
            source: { kind: "system" },
            outcome: "updated",
            summary: "T3 Code restarted and resumed this turn",
          },
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "agent",
          creationSource: "server",
          restartContinuationOfRunId: first.runId,
        });
        yield* worker.drain();
        const continued = harness.started[1]!;
        assert.include(continued.message.text, "The build is green.");
        yield* awaitRunningTurn(threadId, continued.attemptId);
        yield* (yield* ThreadCommandExecutor.ThreadCommandExecutor).withLock(threadId, Effect.void);
        yield* worker.drain();
        yield* sendUpdate(threadId, "agent", "auto", [], "Run the tests.");
        yield* worker.drain();
        const texts = ["Check the logs.", "Check the docs.", "Run the tests."];
        if (steerDelivery === "upstream") {
          assert.deepEqual(
            harness.steered.map((text) => text.split("\n").at(-1)),
            texts,
          );
        } else {
          const offers = yield* offerAtToolBoundary(threadId, continued.runId);
          assert.deepEqual(
            offers.map((offer) => offer.text),
            texts,
          );
          yield* receiveAtToolBoundary(threadId, continued.runId, offers);
        }
        yield* finishBatchFixtureTurn(harness, threadId, 1, true, "completed", "All is well.");
        assert.lengthOf(harness.started, 2);
        assert.deepEqual((yield* results([logs, docs])).tasks, [
          ["completed", "All is well."],
          ["completed", "All is well."],
        ]);
      }).pipe(Effect.provide(Layer.mergeAll(store, harness.layer, harness.databaseLayer)));
    }),
);

/** A running turn reports its token use, which also lets waiting messages join it. */
const reportUsage = Effect.fn("reportUsage")(function* (
  harness: Effect.Success<ReturnType<typeof nextTurnSelectionHarness>>,
  threadId: ThreadId,
  usedTokens: number,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns.find(
    (row) => row.runAttemptId === harness.started[0]!.attemptId,
  )!;
  yield* (yield* EventSink.EventSinkV2).write({
    events: [
      {
        id: EventId.make(`usage:${usedTokens}`),
        type: "provider-turn.updated",
        threadId,
        occurredAt: yield* DateTime.now,
        payload: {
          ...turn,
          status: "running",
          tokenUsage: { usedTokens, updatedAt: DateTime.formatIso(yield* DateTime.now) },
        },
      },
    ],
  });
  yield* TestClock.adjust("1 millis");
  yield* (yield* ThreadCommandExecutor.ThreadCommandExecutor).withLock(threadId, Effect.void);
  yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
});

it.effect("steers sent before and during a Codex pause wait until it ends", () =>
  Effect.gen(function* () {
    const harness = yield* nextTurnSelectionHarness("steer-paused");
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const settings = yield* ServerSettings.ServerSettingsService;
      const threadId = yield* harness.startFirstTurn;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const { projectId } = (yield* orchestrator.getThreadProjection(threadId)).thread;
      const send = (name: string) =>
        threads.sendToThread({
          projectId,
          commandId: CommandId.make(name),
          threadId,
          messageId: MessageId.make(`message:${name}`),
          text: name,
          attachments: [],
          mode: "auto",
          createdBy: "agent",
          creationSource: "mcp",
        });
      yield* send("before");
      yield* settings.updateSettings({ codexPaused: true });
      yield* send("during");
      yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
      const runs = Effect.map(orchestrator.getThreadProjection(threadId), (projection) =>
        projection.runs.map((run) => [run.id, run.status]),
      );
      const paused = yield* runs;
      assert.lengthOf(
        paused.filter(([, status]) => status === "queued"),
        2,
      );
      yield* reportUsage(harness, threadId, 1);
      yield* reportUsage(harness, threadId, 2);
      assert.deepEqual(yield* runs, paused);
      assert.isEmpty(harness.steered);

      yield* settings.updateSettings({ codexPaused: false });
      yield* reportUsage(harness, threadId, 3);
      assert.sameMembers(
        harness.steered.map((text) => text.split("\n").at(-1)),
        ["before", "during"],
      );
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect.each(["running", "starting"] as const)(
  "steers waiting behind a Claude skill message wait with it (sent to a %s turn)",
  (turnStatus) =>
    Effect.gen(function* () {
      const harness = yield* nextTurnSelectionHarness(`steer-behind-skill-${turnStatus}`, {
        providerDriver: ProviderDriverKind.make("claudeAgent"),
        settingsLayer: claudeSteerSettings("upstream"),
        needsOwnTurn: ({ text }) => Effect.succeed(text.includes("/deploy")),
      });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadId = yield* harness.startFirstTurn;
        const send = (text: string, deliveryIntent?: "auto") =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`send:${text}`),
            threadId,
            messageId: MessageId.make(`message:${text}`),
            text,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            nowDelivery: true,
            ...(deliveryIntent === undefined ? {} : { deliveryIntent }),
            createdBy: "agent",
            creationSource: "mcp",
          });
        yield* send("first");
        if (turnStatus === "starting") {
          const [turn] = (yield* orchestrator.getThreadProjection(threadId)).providerTurns;
          yield* (yield* EventSink.EventSinkV2).write({
            events: [
              {
                id: EventId.make("turn-starting"),
                type: "provider-turn.updated",
                threadId,
                occurredAt: yield* DateTime.now,
                payload: { ...turn!, status: "pending" },
              },
            ],
          });
        }
        yield* send("use /deploy now", turnStatus === "starting" ? "auto" : undefined);
        const { runs } = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(runs.at(-1)?.deliveryIntent, turnStatus === "starting" ? "auto" : undefined);
        yield* send("last");
        yield* reportUsage(harness, threadId, 4);
        yield* reportUsage(harness, threadId, 5);
        assert.lengthOf(harness.steered, 1);
        assert.match(harness.steered[0]!, /\bfirst$/u);
      }).pipe(Effect.provide(harness.layer));
    }),
);

/** A Claude thread whose first turn left a build running, and whose account then moved. */
const movedWithBackgroundWork = Effect.fn("movedWithBackgroundWork")(function* (
  name: string,
  {
    continueOn,
    failure = continueOn === undefined ? undefined : "usage_limit",
    superseded,
  }: {
    readonly continueOn?: ProviderInstanceId;
    readonly failure?: "provider_error" | "usage_limit";
    readonly superseded?: Effect.Effect<void>;
  } = {},
) {
  // What the adapter reports, which the thread's stored list of tasks can differ from.
  let work: ReadonlyArray<string> = ["build"];
  const harness = yield* nextTurnSelectionHarness(name, {
    switchTargets:
      continueOn === undefined
        ? []
        : [{ instanceId: continueOn, driver: ProviderDriverKind.make("codex") }],
    providerDriver: ProviderDriverKind.make("claudeAgent"),
    settingsLayer: claudeSteerSettings("upstream"),
    sessionOverrides: () => ({
      workHoldingAccountMove: () => Effect.sync(() => work),
      owesAnyBackgroundWake: Effect.sync(() => work.length > 0),
    }),
    ...(superseded === undefined ? {} : { superseded }),
  });
  const move = Effect.fnUntraced(function* (threadId: ThreadId, movedAt: string | null) {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* orchestrator.dispatch({
      type: "thread.account-choice.set",
      commandId: CommandId.make(`move:${movedAt}`),
      threadId,
      accountChoice: null,
      accountMove: {
        providerThreadId: (yield* orchestrator.getThreadProjection(threadId)).providerThreads[0]!
          .id,
        nativeThreadId: "native-thread",
        movedAt,
      },
    });
  });
  const send = Effect.fnUntraced(function* (
    threadId: ThreadId,
    text: string,
    options: Partial<Extract<OrchestrationV2Command, { readonly type: "message.dispatch" }>> = {},
  ) {
    yield* (yield* Orchestrator.OrchestratorV2).dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`send:${text}`),
      threadId,
      messageId: MessageId.make(`message:${text}`),
      text,
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
      ...options,
    });
    yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
  });
  const wake = (threadId: ThreadId, text: string) =>
    send(threadId, text, {
      createdBy: "agent",
      creationSource: "provider",
      dispatchMode: { type: "queue_after_active" },
      notification: {
        source: { kind: "background_task" },
        outcome: "completed",
        summary: text,
      },
    });
  const startWith = Effect.fnUntraced(function* (queuedText?: string) {
    const threadId = yield* harness.startFirstTurn;
    yield* setAwaitedWork(harness, threadId, harness.started[0]!.runId);
    if (queuedText !== undefined)
      yield* send(threadId, queuedText, { dispatchMode: { type: "queue_after_active" } });
    yield* TestClock.adjust("1 millis");
    if (failure === undefined) yield* finishBatchFixtureTurn(harness, threadId, 0);
    else yield* finishBatchFixtureTurn(harness, threadId, 0, true, "failed", undefined, failure);
    yield* TestClock.adjust("1 millis");
    yield* move(threadId, "2026-12-22T14:00:00.000Z");
    return threadId;
  });
  /** Work can end without a turn: a command leaves the stored list, a native subagent was never on it. */
  const endWork = Effect.fnUntraced(function* (
    threadId: ThreadId,
    kind: "command" | "subagent" = "command",
  ) {
    work = [];
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const { providerThreads } = yield* orchestrator.getThreadProjection(threadId);
    const nextStart = yield* orchestrator.streamDomainEvents.pipe(
      Stream.filter((event) => event.type === "run.updated" && event.payload.status === "starting"),
      Stream.take(1),
      Stream.runDrain,
      Effect.forkScoped({ startImmediately: true }),
    );
    const now = yield* DateTime.now;
    const id = NodeId.make("native-subagent");
    yield* (yield* EventSink.EventSinkV2).write({
      events: [
        kind === "command"
          ? {
              id: EventId.make("work-ended"),
              type: "provider-thread.updated",
              threadId,
              occurredAt: now,
              // A cron job stays on the list.
              payload: {
                ...providerThreads[0]!,
                pendingBackgroundTasks: [{ taskId: "cron", kind: "background_task" }],
              },
            }
          : {
              id: EventId.make("subagent-ended"),
              type: "subagent.updated",
              threadId,
              nodeId: id,
              occurredAt: now,
              payload: {
                id,
                threadId,
                runId: harness.started[0]!.runId,
                parentNodeId: harness.started[0]!.rootNodeId,
                origin: "provider_native",
                createdBy: "agent",
                driver: ProviderDriverKind.make("claudeAgent"),
                providerInstanceId: harness.started[0]!.providerThread.providerInstanceId,
                providerThreadId: null,
                childThreadId: null,
                nativeTaskRef: null,
                prompt: "Audit",
                title: "Audit",
                model: null,
                status: "completed",
                result: null,
                startedAt: now,
                completedAt: now,
                updatedAt: now,
              },
            },
      ],
    });
    yield* Fiber.join(nextStart);
    yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
  });
  const sent = () =>
    harness.started.slice(1).map((turn) => turn.message.messageId.replace("message:", ""));
  const queue = (threadId: ThreadId) =>
    Effect.gen(function* () {
      const { runs } = yield* (yield* Orchestrator.OrchestratorV2).getThreadProjection(threadId);
      return runs
        .filter((run) => run.status === "queued")
        .map((run) => [
          run.userMessageId.replace("message:", ""),
          run.waitsForBackgroundWork?.work,
        ]);
    });
  return {
    harness,
    layer: harness.layer,
    start: startWith(),
    startWith,
    send,
    wake,
    move,
    endWork,
    setWork: (next: ReadonlyArray<string>) => {
      work = next;
    },
    sent,
    queue,
  };
});

it.effect.each(["command ended", "subagent ended", "account changed back"] as const)(
  "messages sent after an account move wait for Claude's background work (%s)",
  (release) =>
    Effect.gen(function* () {
      const f = yield* movedWithBackgroundWork(`account-move-${release.replaceAll(" ", "-")}`);
      const { harness, sent } = f;
      yield* Effect.gen(function* () {
        const threadId = yield* f.start;
        yield* f.send(threadId, "next");
        yield* f.send(threadId, "later");
        assert.deepEqual(yield* f.queue(threadId), [
          ["next", ["build"]],
          ["later", ["build"]],
        ]);
        assert.isEmpty(sent());

        // The work's own wakes run in the process that has their output, even one that queues
        // behind the waiting messages.
        yield* f.wake(threadId, "Step 1 done");
        yield* f.wake(threadId, "Step 2 done");
        assert.deepEqual(sent(), ["Step 1 done"]);
        f.setWork(["lint"]);
        yield* finishBatchFixtureTurn(harness, threadId, 1);
        assert.deepEqual(sent(), ["Step 1 done", "Step 2 done"]);
        assert.deepEqual((yield* f.queue(threadId))[0], ["next", ["lint"]]);
        yield* finishBatchFixtureTurn(harness, threadId, 2);
        assert.lengthOf(sent(), 2);

        if (release === "command ended") yield* f.endWork(threadId);
        else if (release === "subagent ended") yield* f.endWork(threadId, "subagent");
        else {
          yield* f.move(threadId, null);
          yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        }
        assert.deepEqual(sent().slice(2), ["next"]);
        assert.deepEqual(yield* f.queue(threadId), [["later", undefined]]);
        yield* finishBatchFixtureTurn(harness, threadId, 3);
        assert.deepEqual(sent().slice(2), ["next", "later"]);
      }).pipe(Effect.provide(f.layer));
    }),
);

// The task has ended, but Claude never takes its result. A model-list edit skips the idle timer.
it.effect.each([false, true])(
  "a result that never comes holds a message only until the idle session closes (list edited: %s)",
  (edited) =>
    Effect.gen(function* () {
      const superseded = yield* Deferred.make<void>();
      const f = yield* movedWithBackgroundWork(`account-move-lost-wake-${edited}`, {
        superseded: Deferred.await(superseded),
      });
      yield* Effect.gen(function* () {
        const threadId = yield* f.start;
        yield* f.send(threadId, "next");
        if (edited) yield* Deferred.succeed(superseded, undefined);
        yield* TestClock.adjust("59 minutes");
        assert.deepEqual(yield* f.queue(threadId), [["next", ["build"]]]);
        yield* TestClock.adjust("3 minutes");
        yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        assert.deepEqual(f.sent(), ["next"]);
      }).pipe(Effect.provide(f.layer));
    }),
);

it.effect("a restart and Send now keep their places while Claude's background work runs", () =>
  Effect.gen(function* () {
    const f = yield* movedWithBackgroundWork("account-move-order");
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = yield* f.start;
      for (const text of ["next", "later", "last"]) yield* f.send(threadId, text);
      yield* orchestrator.dispatch({
        type: "queued-run.start",
        commandId: CommandId.make("send-last-now"),
        threadId,
        runId: (yield* orchestrator.getThreadProjection(threadId)).runs[3]!.id,
      });
      yield* f.send(threadId, "restart", {
        deliveryIntent: "restart",
        createdBy: "agent",
        creationSource: "mcp",
      });
      assert.isEmpty(f.sent());
      yield* f.endWork(threadId);
      for (const turn of [1, 2, 3]) yield* finishBatchFixtureTurn(f.harness, threadId, turn);
      assert.deepEqual(f.sent(), ["restart", "last", "next", "later"]);
    }).pipe(Effect.provide(f.layer));
  }),
);

it.effect("the next message takes the place of a waiting one that was removed", () =>
  Effect.gen(function* () {
    const { layer, start, send, queue, endWork, sent } =
      yield* movedWithBackgroundWork("move-cancel");
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = yield* start;
      yield* send(threadId, "next");
      yield* send(threadId, "later");
      yield* orchestrator.dispatch({
        type: "queued-run.cancel",
        commandId: CommandId.make("remove-next"),
        threadId,
        runId: (yield* orchestrator.getThreadProjection(threadId)).runs[1]!.id,
      });
      assert.deepEqual(yield* queue(threadId), [["later", ["build"]]]);
      yield* endWork(threadId);
      assert.deepEqual(sent(), ["later"]);
    }).pipe(Effect.provide(layer));
  }),
);

it.effect(
  "a message waiting for Claude's background work follows a limited thread off Claude",
  () =>
    Effect.gen(function* () {
      const codex = ProviderInstanceId.make("codex-instead");
      const { harness, layer, start, send, sent } = yield* movedWithBackgroundWork(
        "move-continue-elsewhere",
        { continueOn: codex },
      );
      yield* Effect.gen(function* () {
        const threadId = yield* start;
        yield* send(threadId, "next");
        yield* send(threadId, "later");
        assert.isEmpty(sent());
        yield* send(threadId, "Continue where you left off.", {
          manualContinuationOfRunId: harness.started[0]!.runId,
          modelSelection: { instanceId: codex, model: "gpt-5.4" },
        });
        assert.lengthOf(sent(), 1);
        yield* finishBatchFixtureTurn(harness, threadId, 1);
        yield* finishBatchFixtureTurn(harness, threadId, 2);
        assert.deepEqual(
          harness.started
            .slice(1)
            .map((turn) => [turn.providerThread.providerInstanceId, turn.message.messageId]),
          ["Continue where you left off.", "next", "later"].map((text) => [
            codex,
            MessageId.make(`message:${text}`),
          ]),
        );
      }).pipe(Effect.provide(layer));
    }),
);

it.effect(
  "a compaction and its message wait for Claude's background work after an account move",
  () =>
    Effect.gen(function* () {
      const { harness, layer, start, send, endWork, sent } =
        yield* movedWithBackgroundWork("move-compact");
      yield* Effect.gen(function* () {
        const threadId = yield* start;
        yield* send(threadId, "Continue", { compactFirst: true });
        assert.isEmpty(sent());
        yield* endWork(threadId);
        assert.deepEqual(
          harness.started.slice(1).map((turn) => turn.message.text),
          ["/compact"],
        );
        const { runs } = yield* (yield* Orchestrator.OrchestratorV2).getThreadProjection(threadId);
        assert.deepEqual(
          runs.slice(1).map((run) => [run.status, run.queueHeld === true]),
          [
            ["running", false],
            ["queued", false],
          ],
        );
      }).pipe(Effect.provide(layer));
    }),
);

it.effect.each([
  { failure: "usage_limit", action: "a message" },
  { failure: "provider_error", action: "a message" },
  { failure: "provider_error", action: "Resume" },
] as const)(
  "$action after a failed turn ($failure) waits only for the background work",
  ({ failure, action }) =>
    Effect.gen(function* () {
      const f = yield* movedWithBackgroundWork(`account-move-${failure}-${action}`, { failure });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadId = yield* f.startWith("earlier");
        if (action === "a message") yield* f.send(threadId, "next");
        else
          yield* orchestrator.dispatch({
            type: "queue.resume",
            commandId: CommandId.make("resume"),
            threadId,
          });
        // An agent's message starts the queue before it joins, with the failed turn in mind.
        yield* f.send(threadId, "later", { createdBy: "agent", creationSource: "mcp" });
        assert.deepEqual(
          yield* f.queue(threadId),
          ["earlier", ...(action === "Resume" ? [] : ["next"]), "later"].map((text) => [
            text,
            ["build"],
          ]),
        );
        if (action === "a message")
          yield* orchestrator.dispatch({
            type: "queued-run.start",
            commandId: CommandId.make("send-later-now"),
            threadId,
            runId: (yield* orchestrator.getThreadProjection(threadId)).runs[3]!.id,
          });
        assert.isEmpty(f.sent());
        yield* f.endWork(threadId);
        yield* finishBatchFixtureTurn(f.harness, threadId, 1);
        if (action === "a message") yield* finishBatchFixtureTurn(f.harness, threadId, 2);
        assert.deepEqual(
          f.sent(),
          action === "Resume" ? ["earlier", "later"] : ["later", "earlier", "next"],
        );
      }).pipe(Effect.provide(f.layer));
    }),
);

it.effect("a failed wake holds the message that waited for background work", () =>
  Effect.gen(function* () {
    const f = yield* movedWithBackgroundWork("account-move-wake-fails");
    yield* Effect.gen(function* () {
      const threadId = yield* f.start;
      yield* f.send(threadId, "next");
      yield* f.wake(threadId, "Build done");
      f.setWork([]);
      yield* TestClock.adjust("1 millis");
      yield* finishBatchFixtureTurn(f.harness, threadId, 1, false, "failed");
      // The retry this command makes can come before the reaction to the failed turn.
      yield* f.move(threadId, null);
      const { runs } = yield* (yield* Orchestrator.OrchestratorV2).getThreadProjection(threadId);
      assert.deepInclude(runs[1], { status: "queued", queueHeld: true });
      assert.deepEqual(f.sent(), ["Build done"]);
    }).pipe(Effect.provide(f.layer));
  }),
);

it.effect.each([true, false])(
  "a move applied after its compaction waits only if it drops thinking (%s)",
  (dropsThinking) =>
    Effect.gen(function* () {
      const f = yield* movedWithBackgroundWork(`account-move-compacted-${dropsThinking}`);
      const routing = yield* ThreadAccountRouting;
      const compactedMove = Layer.succeed(ThreadAccountRouting, {
        ...routing,
        pendingMove: (threadId) =>
          Effect.succeed({
            threadId,
            providerThreadId: f.harness.started[0]!.providerThread.id,
            session: "native-thread",
            compactionMessageId: MessageId.make("message:move-compaction"),
            dispatched: true,
            dropsThinking,
            account: "spare",
            waitWhenOut: false,
            compaction: Effect.succeed("compacted"),
            apply: Effect.succeed(dropsThinking),
          }),
      });
      yield* Effect.gen(function* () {
        const threadId = yield* f.start;
        yield* f.move(threadId, null);
        yield* f.send(threadId, "next");
        assert.deepEqual(f.sent(), dropsThinking ? [] : ["next"]);
      }).pipe(Effect.provide(f.layer.pipe(Layer.provide(compactedMove))));
    }),
);

/** Makes a fixture's first turn a schedule's: a fresh-session run, or the run that launched it. */
const makeFirstRunScheduled = Effect.fnUntraced(function* (threadId: ThreadId, fresh = true) {
  const store = yield* ProjectionStore.ProjectionStoreV2;
  const { runs, turnItems } = yield* store.getThreadRecords(threadId, ["runs", "turnItems"]);
  const first = runs[0]!;
  const prompt = turnItems.find((item) => item.type === "user_message")!;
  const base = { threadId, runId: first.id, occurredAt: yield* DateTime.now };
  yield* store.apply({
    ...base,
    type: "run.updated",
    id: EventId.make("event:first-run-is-scheduled"),
    payload: { ...first, ...(fresh ? { freshContext: true } : {}) },
  });
  yield* store.apply({
    ...base,
    type: "turn-item.updated",
    id: EventId.make("event:first-prompt-is-scheduled"),
    payload: { ...prompt, scheduledTaskId: ScheduledTaskId.make("task:daily") },
  });
});

it.effect.each(["a conversation of its own", "only scheduled sessions"] as const)(
  "a message behind a fresh scheduled run waits only for its destination's work (%s)",
  (kind) =>
    Effect.gen(function* () {
      const f = yield* movedWithBackgroundWork(`account-move-${kind.replaceAll(" ", "-")}`);
      const { harness, sent } = f;
      yield* Effect.gen(function* () {
        const threadId = yield* f.start;
        if (kind === "only scheduled sessions") yield* makeFirstRunScheduled(threadId);
        f.setWork([]);
        yield* f.send(threadId, "chat");
        yield* finishBatchFixtureTurn(harness, threadId, 1);
        f.setWork(["build"]);

        yield* f.send(threadId, "daily check", {
          freshContext: true,
          scheduledTaskId: ScheduledTaskId.make("task:daily"),
          creationSource: "server",
        });
        yield* f.send(threadId, "next");
        yield* finishBatchFixtureTurn(harness, threadId, 2);
        if (kind === "a conversation of its own") {
          assert.deepEqual(sent(), ["chat", "daily check"]);
          assert.deepEqual(yield* f.queue(threadId), [["next", ["build"]]]);
          yield* f.endWork(threadId);
        } else {
          assert.deepEqual(yield* f.queue(threadId), []);
        }
        assert.deepEqual(sent(), ["chat", "daily check", "next"]);
        const [first, chat, daily, next] = harness.started.map((turn) => turn.providerThread.id);
        assert.equal(chat, first);
        assert.equal(next, kind === "only scheduled sessions" ? daily : first);
        assert.notEqual(daily, first);
      }).pipe(Effect.provide(f.layer));
    }),
);

it.effect.each([
  { launch: "a fresh-session run", launched: false },
  { launch: "the run that launched the thread", launched: true },
])("a schedule's result follows to the chat that came after $launch", ({ launched }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const fixture = yield* switchedParentFixture("only schedules", "claudeAgent", false, false);
      const { harness, offers } = fixture;
      yield* Effect.gen(function* () {
        const parent = yield* fixture.setup;
        const { threadId } = parent;
        yield* finishBatchFixtureTurn(harness, threadId, 0);
        yield* makeFirstRunScheduled(threadId, !launched);
        // A wake or message would make the launching run's own session the conversation.
        if (launched) yield* parent.runSchedule(1);
        const next = launched ? 2 : 1;
        yield* parent.chat();
        yield* finishBatchFixtureTurn(harness, threadId, next);
        yield* parent.select("away", fixture.target);
        yield* parent.runSchedule(next + 1, parent.taskId);
        yield* parent.select("back", runSelection);
        // This message returns to the chat and is handed the schedule's run.
        yield* parent.chat(undefined, "back in the chat");
        yield* finishBatchFixtureTurn(harness, threadId, next + 2);
        yield* parent.runSchedule(next + 3);
        yield* parent.complete;
        const chat = harness.started[next]!.providerThread.id;
        assert.equal(harness.started[next + 2]!.providerThread.id, chat);
        assert.isEmpty(yield* parent.heldItems);
        assert.deepEqual(
          offers.map((offer) => offer.providerThreadId),
          [chat],
        );
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

it.effect.each(["schedule", "main"] as const)(
  "isolates a scheduled question during failed native resume (%s)",
  (destination) =>
    Effect.gen(function* () {
      const resumed: ProviderThreadId[] = [];
      const h = yield* nextTurnSelectionHarness("resume-question-" + destination, {
        providerDriver: ProviderDriverKind.make("claudeAgent"),
        replacementNativeThreadId: "replacement",
        sessionOverrides: () => ({
          resumeThread: ({ providerThread }) => {
            resumed.push(providerThread.id);
            return Effect.fail(
              new ProviderAdapter.ProviderAdapterResumeThreadError({
                driver: providerThread.driver,
                providerSessionId: providerThread.providerSessionId!,
                providerThreadId: providerThread.id,
              }),
            );
          },
        }),
      });
      yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const sink = yield* EventSink.EventSinkV2;
        const threadId = yield* h.startFirstTurn;
        yield* finishBatchFixtureTurn(h, threadId, 0);
        const main = h.started[0]!;
        const now = yield* DateTime.now;
        const { thread } = yield* engine.getThreadProjection(threadId);
        const parentThreadId = ThreadId.make("parent");
        yield* sink.write({
          events: [
            {
              id: EventId.make("side-chat"),
              type: "thread.metadata-updated",
              threadId,
              occurredAt: now,
              payload: {
                ...thread,
                lineage: {
                  parentThreadId,
                  rootThreadId: parentThreadId,
                  relationshipToParent: "fork",
                  sideChat: true,
                },
              },
            },
            {
              id: EventId.make("digest"),
              type: "context-handoff.updated",
              threadId,
              runId: main.runId,
              occurredAt: now,
              payload: {
                id: ContextHandoffId.make("digest"),
                transferId: ContextTransferId.make("parent-transfer"),
                threadId,
                targetRunId: main.runId,
                fromProviderThreadIds: [],
                toProviderThreadId: main.providerThread.id,
                coveredRunOrdinals: { from: 1, to: 1 },
                strategy: "manual_context",
                status: "ready",
                summaryMessageId: null,
                summaryText: "PARENT-DIGEST-SENTINEL",
                delivery: { nativeThreadId: "original", status: "injected", itemIds: [] },
                createdByProviderInstanceId: null,
                createdAt: now,
                updatedAt: now,
              },
            },
            turnItemUpdatedEvent(
              "summary",
              withSummary(
                makeTurnItem(threadId, TurnItemId.make("private"), now, {
                  type: "compaction",
                  driver: main.providerThread.driver,
                  nodeId: main.rootNodeId,
                  runId: main.runId,
                  providerThreadId: main.providerThread.id,
                  ordinal: 2,
                }),
                "MAIN-SUMMARY-SENTINEL",
              ),
            ),
          ],
        });
        yield* engine.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("daily"),
          threadId,
          messageId: MessageId.make("daily"),
          text: "SIDE-CONTEXT",
          attachments: [],
          freshContext: true,
          scheduledTaskId: ScheduledTaskId.make("daily"),
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "server",
        });
        yield* worker.drain();
        yield* finishBatchFixtureTurn(h, threadId, 1);
        const side = h.started[1]!;
        const providerThreadId = side.providerThread.id;
        assert.notEqual(providerThreadId, main.providerThread.id);
        const nodeId = NodeId.make("question");
        const requestId = RuntimeRequestId.make("question");
        const base = { threadId, nodeId, occurredAt: now };
        yield* sink.write({
          events: [
            {
              ...base,
              id: EventId.make("question-node"),
              type: "node.updated",
              payload: makeNode(threadId, nodeId, now, {
                kind: "user_input_request",
                status: "waiting",
                runId: side.runId,
                providerThreadId,
                runtimeRequestId: requestId,
                completedAt: null,
              }),
            },
            {
              ...base,
              id: EventId.make("question-request"),
              type: "runtime-request.updated",
              payload: {
                id: requestId,
                nodeId,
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
              ...base,
              id: EventId.make("question-item"),
              type: "turn-item.updated",
              payload: {
                id: TurnItemId.make("question"),
                type: "user_input_request",
                threadId,
                runId: side.runId,
                nodeId,
                providerThreadId,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 3,
                status: "waiting",
                title: null,
                startedAt: now,
                completedAt: null,
                updatedAt: now,
                requestId,
                questions: [
                  { id: "color", header: "Color", question: "Which color?", options: [] },
                ],
              },
            },
          ],
        });
        yield* (yield* ProviderSessionManagerV2).closeInstance(instanceId);
        if (destination === "schedule") {
          yield* engine.dispatch({
            type: "runtime-request.respond",
            threadId,
            commandId: CommandId.make("answer"),
            requestId,
            answers: { color: "BLUE-ANSWER" },
          });
        } else {
          yield* engine.dispatch({
            type: "message.dispatch",
            threadId,
            commandId: CommandId.make("continue"),
            messageId: MessageId.make("continue"),
            text: "continue",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
        }
        yield* worker.drain();
        const target = destination === "schedule" ? providerThreadId : main.providerThread.id;
        assert.equal(resumed.at(-1), target);
        const recovered = h.started[2]!;
        assert.equal(recovered.providerThread.id, target);
        const prompt = recovered.message.text;
        if (destination === "schedule") {
          assert.include(prompt, "BLUE-ANSWER");
          assert.include(prompt, "SIDE-CONTEXT");
          assert.notInclude(prompt, "MAIN-SUMMARY-SENTINEL");
          assert.notInclude(prompt, "PARENT-DIGEST-SENTINEL");
        } else {
          assert.include(prompt, "MAIN-SUMMARY-SENTINEL");
          assert.include(prompt, "PARENT-DIGEST-SENTINEL");
        }
      }).pipe(Effect.provide(h.layer));
    }),
);
