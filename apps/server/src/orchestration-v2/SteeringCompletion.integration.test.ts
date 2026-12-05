import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { AcpRequestError } from "effect-acp/errors";
import {
  type ChatAttachment,
  type ModelSelection,
  type OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";

import * as Layer from "effect/Layer";
import * as ThreadManagement from "./ThreadManagementService.ts";
import { assert, it } from "@effect/vitest";
import * as TestClock from "effect/testing/TestClock";
import {
  ChatAttachmentId,
  CheckpointScopeId,
  COMPOSER_CONTEXT_TERMINAL_TEXT_MAX_CHARS,
  ComposerContextId,
  CommandId,
  EnvironmentId,
  MessageId,
  RunId,
  EventId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  RunAttemptId,
  RuntimeRequestId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import {
  expandAssistantCitationsForProvider,
  serializeAssistantCitation,
} from "@t3tools/shared/assistantCitations";
import { projectComposerContextForProvider } from "@t3tools/shared/composerContextReferences";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import { makeClaudeBoundaryReceiptRecovery } from "./ClaudeBoundaryReceipts.fork.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import * as TurnItemPositionStore from "./TurnItemPositionStore.ts";
import { groupAgentReportOffers } from "./AgentMessageBatch.fork.ts";
import { DispatchModeLimit } from "./DispatchModeLimit.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import { userFacingDispatchErrorMessage } from "./UserFacingErrors.ts";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";

const driver = ProviderDriverKind.make("codex");

const instanceId = ProviderInstanceId.make("codex");

it.effect.each(
  (
    [
      [false, "during delivery"],
      [false, "during delivery", "claudeAgent"],
      [false, "before dispatch"],
      [true, "after delivery"],
      [true, "without native steering"],
      [true, "with interrupting native steering"],
      [true, "with native Claude steering", "claudeAgent"],
      [true, "at the next tool boundary", "claudeAgent"],
      [true, "settled only"],
      [true, "settled only", "claudeAgent"],
      [false, "during continuation"],
      ["question", "during delivery"],
    ] as const
  ).map(([kind, timing, provider = "codex"]) => ({
    mailbox: kind === true,
    question: kind === "question",
    timing,
    provider,
    label:
      kind === "question" ? "delegated task question" : kind ? "mailbox notification" : "steering",
  })),
)(
  "delivers $label when completion wins $timing ($provider)",
  ({ mailbox, question, timing, provider }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const driver = ProviderDriverKind.make(provider);
        const instanceId = ProviderInstanceId.make(provider);
        const modelSelection = { instanceId, model: "test-model" };
        const cwd = yield* checkpointWorkspace(
          `steering-completion-${timing.replaceAll(" ", "-")}`,
        );
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        const started: ProviderAdapter.ProviderAdapterV2TurnInput[] = [];
        const steerEntered = yield* Deferred.make<void>();
        const rejectSteer = yield* Deferred.make<void>();
        let steerCalls = 0;
        const capabilities = {
          ...CodexProviderCapabilitiesV2,
          turns: {
            ...CodexProviderCapabilitiesV2.turns,
            supportsActiveSteering: timing !== "without native steering",
            activeSteeringInterruptsTools: timing === "with interrupting native steering",
          },
        };
        const adapter: ProviderAdapter.ProviderAdapterV2["Service"] = {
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
                  Effect.gen(function* () {
                    steerCalls += 1;
                    if (timing === "after delivery" || timing === "during continuation") return;
                    yield* Deferred.succeed(steerEntered, undefined);
                    yield* Deferred.await(rejectSteer);
                    return yield* new ProviderAdapter.ProviderAdapterSteerRunError({
                      driver,
                      providerThreadId: turn.providerThread.id,
                      providerTurnId: turn.providerTurnId,
                      cause: "turn already completed",
                    });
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
          const threadId = ThreadId.make("thread:steering-completion");
          const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
            orchestrator.streamDomainEvents.pipe(
              Stream.filter(predicate),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped,
            );
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create"),
            threadId,
            projectId: ProjectId.make("project:steering-completion"),
            title: "Steering race",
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
            threadId,
            messageId: MessageId.make("message:first"),
            text: "first",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          const running = yield* watch(
            (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
          );
          yield* worker.drain();
          yield* Fiber.join(running);
          const first = started[0]!;
          const messageId = MessageId.make("message:steering");
          const taskId = NodeId.make("task:mailbox");
          if (mailbox) {
            const sink = yield* EventSink.EventSinkV2;
            const current = yield* orchestrator.getThreadProjection(threadId);
            const parentRun = current.runs.find((run) => run.id === first.runId)!;
            const now = yield* DateTime.now;
            yield* sink.write({
              events: [
                {
                  id: EventId.make("mailbox:cohort"),
                  type: "run.updated",
                  threadId,
                  runId: first.runId,
                  occurredAt: now,
                  payload: {
                    ...parentRun,
                    delegatedCompletion: {
                      disposition: "open",
                      nextGeneration: 2,
                      delivery: { generation: 1, messageId, taskIds: [taskId] },
                    },
                  },
                },
                {
                  id: EventId.make("mailbox:task"),
                  type: "subagent.updated",
                  threadId,
                  runId: first.runId,
                  nodeId: taskId,
                  occurredAt: now,
                  payload: {
                    id: taskId,
                    threadId,
                    runId: first.runId,
                    parentNodeId: first.rootNodeId,
                    origin: "app_owned",
                    createdBy: "agent",
                    driver,
                    providerInstanceId: instanceId,
                    providerThreadId: null,
                    childThreadId: null,
                    nativeTaskRef: null,
                    prompt: "Do background work",
                    title: "Background test",
                    model: null,
                    completionWake: timing === "settled only" ? "settled_only" : "always",
                    completionDelivery: { state: "claimed", observedByRunId: null },
                    status: "completed",
                    result: "done",
                    startedAt: now,
                    completedAt: now,
                    updatedAt: now,
                  },
                },
              ],
            });
          }
          if (question) {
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
          }
          const dispatchSteer = orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("steer"),
            threadId,
            messageId,
            text: "fix the popover",
            attachments: [
              {
                type: "image",
                id: "steering-screenshot",
                name: "image.png",
                mimeType: "image/png",
                sizeBytes: 10,
              },
            ],
            dispatchMode:
              mailbox || question
                ? { type: "queue_after_active" }
                : { type: "steer_active", targetRunId: first.runId },
            createdBy: mailbox || question ? "agent" : "user",
            creationSource: mailbox || question ? "server" : "web",
            ...(question
              ? {
                  notification: {
                    source: { kind: "delegated_task", taskIds: [taskId] },
                    outcome: "updated",
                    summary: "Delegated task has a question",
                  },
                }
              : {}),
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
          if (timing !== "before dispatch") yield* dispatchSteer;
          if (mailbox && provider === "claudeAgent") {
            const projection = yield* orchestrator.getThreadProjection(threadId);
            assert.isTrue(
              projection.messages.find((message) => message.id === messageId)?.atToolBoundary,
            );
            assert.isTrue(
              projection.runs.some(
                (run) => run.userMessageId === messageId && run.status === "queued",
              ),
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
              assert.equal(
                delivered.messages.find((row) => row.id === messageId)?.runId,
                first.runId,
              );
              assert.equal(delivered.subagents[0]?.completionDelivery?.state, "delivered");
              return;
            }
          }
          if (timing === "during continuation") {
            const projection = yield* orchestrator.getThreadProjection(threadId);
            const turn = projection.providerTurns[0]!;
            const failed = yield* watch(
              (event) =>
                event.type === "provider-turn.updated" && event.payload.status === "failed",
            );
            yield* Queue.offer(events, {
              type: "provider_turn.updated",
              driver,
              providerTurn: { ...turn, status: "failed", completedAt: yield* DateTime.now },
            });
            yield* Fiber.join(failed);
            yield* worker.drain();
            assert.equal(steerCalls, 1);
            assert.lengthOf(started, 1);
            const continued = yield* orchestrator.getThreadProjection(threadId);
            assert.equal(continued.runs[0]?.status, "running");
            assert.equal(
              continued.messages.find((message) => message.id === messageId)?.runId,
              first.runId,
            );
            return;
          }
          if (timing === "after delivery") yield* worker.drain();
          const delivery =
            timing === "during delivery" ? yield* worker.runOnce().pipe(Effect.forkScoped) : null;
          if (delivery !== null) yield* Deferred.await(steerEntered);
          const completed = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === first.runId &&
              event.payload.status === "completed",
          );
          const projection = yield* orchestrator.getThreadProjection(threadId);
          const turn = projection.providerTurns[0]!;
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
          if (delivery !== null) {
            yield* Deferred.succeed(rejectSteer, undefined);
            yield* Fiber.join(delivery);
          }
          if (delivery !== null && !question) {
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
          if (timing === "before dispatch") yield* dispatchSteer;
          yield* worker.drain();
          yield* orchestrator.resumeQueuedRuns;
          yield* worker.drain();
          if (timing === "after delivery") {
            assert.equal(steerCalls, 1);
            assert.equal(started.length, 1);
            if (mailbox) {
              const delivered = yield* orchestrator.getThreadProjection(threadId);
              assert.equal(delivered.subagents[0]?.completionDelivery?.state, "delivered");
              assert.equal(delivered.subagents[0]?.completionDelivery?.observedByRunId, null);
              assert.equal(delivered.runs[0]?.delegatedCompletion?.delivery, null);
              assert.equal(
                delivered.turnItems.filter((item) => item.type === "notification").length,
                1,
              );
              yield* orchestrator.dispatch({
                type: "notification.delivery.accept",
                commandId: CommandId.make("duplicate-acceptance"),
                threadId,
                messageId,
              });
              yield* worker.drain();
              assert.equal(steerCalls, 1);
              yield* orchestrator.dispatch({
                type: "delegated_task.completion-delivery.acknowledge",
                commandId: CommandId.make("read-result"),
                parentThreadId: threadId,
                taskId,
                observedByRunId: first.runId,
              });
              const acknowledged = yield* orchestrator.getThreadProjection(threadId);
              assert.equal(acknowledged.subagents[0]?.completionDelivery?.state, "acknowledged");
            }
            return;
          }
          assert.equal(started.length, 2);
          assert.equal(started[1]?.message.messageId, messageId);
          if (mailbox) assert.include(started[1]?.message.text ?? "", String(taskId));
          else assert.equal(started[1]?.message.text, "fix the popover");
          assert.deepEqual(started[1]?.message.attachments, [
            {
              type: "image",
              id: "steering-screenshot",
              name: "image.png",
              mimeType: "image/png",
              sizeBytes: 10,
            },
          ]);
          assert.equal(steerCalls, timing === "during delivery" ? 1 : 0);
          const final = yield* orchestrator.getThreadProjection(threadId);
          if (question) {
            assert.deepEqual(final.thread.modelSelection, composerSelection);
            assert.deepEqual(started[1]?.modelSelection, composerSelection);
          }
          if (!mailbox && !question) {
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
              mailbox || question
                ? item.type === "notification"
                : item.type === "user_message" && item.messageId === messageId,
            ).length,
            1,
          );
          if (!mailbox && !question) {
            assert.equal(
              final.visibleTurnItems.filter(
                ({ item }) => item.type === "user_message" && item.messageId === messageId,
              ).length,
              1,
            );
          }
          yield* worker.drain();
          assert.equal(started.length, 2);
        }).pipe(
          Effect.provide(
            ProviderReplayHarness.layerWithRegistry(
              { name: `steering-completion-${timing}` },
              ProviderAdapterRegistry.layerSingle(adapter),
              { runEffectWorker: false },
            ),
          ),
        );
      }),
    ),
);

const runSelection = {
  instanceId,
  model: "test-model",
  options: [{ id: "effort", value: "xhigh" }],
};

const composerSelection = {
  ...runSelection,
  options: [...runSelection.options, { id: "fastMode", value: false }],
};

const claudeSteerSettings = (steerDelivery: "toolBoundary" | "upstream") =>
  ServerSettings.layerTest({
    responseStreamingMode: "turn",
    providerInstances: {
      [instanceId]: { driver: ProviderDriverKind.make("claudeAgent"), config: { steerDelivery } },
    },
  }).pipe(Layer.orDie);

const supervised = { runtimeMode: "approval-required", interactionMode: "default" } as const;

const nextTurnSelectionHarness = Effect.fn("nextTurnSelectionHarness")(function* (
  name: string,
  {
    canRestart = false,
    canSteer = true,
    activeSteeringInterruptsTools = false,
    beforeInterrupt = Effect.void,
    interruptTurn = Effect.void,
    steeringAcceptsAttachments = true,
    nativeGoals,
    providerDriver,
    runContinuationWorker = true,
    settingsLayer = ServerSettings.layerTest({ responseStreamingMode: "turn" }).pipe(Layer.orDie),
    onSteer = () => Effect.void,
    flushAgentMessagesAtBoundary,
    afterCommandCommit,
    extraAdapters = [],
    beforeFirstTurnStarts = () => Effect.void,
    beforePrompt = () => Effect.void,
    rejectPrompt = () => false,
    rejectionConfirmed = true,
    rejectWithCodexBusy = false,
    interruptBeforeAcceptance = () => false,
    replacementNativeThreadId,
  }: {
    canRestart?: boolean;
    canSteer?: boolean;
    activeSteeringInterruptsTools?: boolean;
    beforeInterrupt?: Effect.Effect<void>;
    interruptTurn?: Effect.Effect<void>;
    steeringAcceptsAttachments?: boolean;
    nativeGoals?: boolean | undefined;
    providerDriver?: ProviderDriverKind;
    runContinuationWorker?: boolean;
    settingsLayer?: Layer.Layer<ServerSettings.ServerSettingsService>;
    onSteer?: (
      turn: ProviderAdapter.ProviderAdapterV2SteerInput,
    ) => Effect.Effect<void, ProviderAdapter.ProviderAdapterV2Error>;
    flushAgentMessagesAtBoundary?: ProviderAdapter.ProviderAdapterV2SessionRuntime["flushAgentMessagesAtBoundary"];
    afterCommandCommit?: (commandId: CommandId) => Effect.Effect<void>;
    extraAdapters?: ReadonlyArray<ProviderAdapter.ProviderAdapterV2["Service"]>;
    /** Runs while the first run is still starting, before its provider turn opens. */
    beforeFirstTurnStarts?: (
      threadId: ThreadId,
    ) => Effect.Effect<
      void,
      Orchestrator.OrchestratorV2Error,
      Orchestrator.OrchestratorV2 | ServerSettings.ServerSettingsService
    >;
    beforePrompt?: (
      turn: ProviderAdapter.ProviderAdapterV2TurnInput,
    ) => Effect.Effect<void, ProviderAdapter.ProviderAdapterV2Error>;
    rejectPrompt?: (turn: ProviderAdapter.ProviderAdapterV2TurnInput) => boolean;
    rejectionConfirmed?: boolean;
    rejectWithCodexBusy?: boolean;
    interruptBeforeAcceptance?: (turn: ProviderAdapter.ProviderAdapterV2TurnInput) => boolean;
    replacementNativeThreadId?: string;
  } = {},
) {
  const driver =
    providerDriver ?? ProviderDriverKind.make(nativeGoals === undefined ? "codex" : "opencode");
  const cwd = yield* checkpointWorkspace(name);
  const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
  const started: ProviderAdapter.ProviderAdapterV2TurnInput[] = [];
  const steered: string[] = [];
  const steeredSelections: Array<ModelSelection | undefined> = [];
  const interrupted: ProviderTurnId[] = [];
  const backgrounded: Array<
    Parameters<
      NonNullable<ProviderAdapter.ProviderAdapterV2SessionRuntime["backgroundSubagents"]>
    >[0]
  > = [];
  const capabilities = {
    ...CodexProviderCapabilitiesV2,
    turns: {
      ...CodexProviderCapabilitiesV2.turns,
      supportsActiveSteering: canSteer,
      supportsSteeringByInterruptRestart: canRestart,
      activeSteeringInterruptsTools,
      activeSteeringAcceptsAttachments: steeringAcceptsAttachments,
      ...(nativeGoals === undefined ? {} : { supportsNativeGoals: nativeGoals }),
    },
  };
  const adapter: ProviderAdapter.ProviderAdapterV2["Service"] = {
    instanceId,
    driver,
    getCapabilities: () => Effect.succeed(capabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (input) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const turnUpdated = (
          turn: ProviderAdapter.ProviderAdapterV2TurnInput,
          status: "running" | "interrupted",
          unaccepted = false,
        ) =>
          Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: {
              id: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
              providerThreadId: turn.providerThread.id,
              nodeId: turn.rootNodeId,
              runAttemptId: turn.attemptId,
              nativeTurnRef: unaccepted
                ? null
                : {
                    driver,
                    nativeId: `native:${turn.attemptId}`,
                    strength: "strong",
                  },
              ordinal: turn.providerTurnOrdinal,
              status,
              startedAt: unaccepted ? null : now,
              completedAt: status === "running" ? null : now,
              ...(unaccepted ? { promptDropped: true } : {}),
            },
          });
        const startTurn = (turn: ProviderAdapter.ProviderAdapterV2TurnInput) =>
          Effect.gen(function* () {
            yield* beforePrompt(turn);
            const prepared = yield* turn.preparePrompt?.() ?? Effect.undefined;
            started.push(
              prepared === undefined
                ? turn
                : {
                    ...turn,
                    message: {
                      ...turn.message,
                      text: [
                        ...prepared.blocks.slice(0, prepared.blocksBeforeLead ?? 0),
                        prepared.leadText ?? prepared.leadPrefix + turn.message.text,
                        ...prepared.blocks.slice(prepared.blocksBeforeLead ?? 0),
                      ].join("\n\n"),
                    },
                  },
            );
            if (rejectPrompt(turn)) {
              return yield* new ProviderAdapter.ProviderAdapterTurnStartError({
                driver,
                threadId: turn.threadId,
                providerThreadId: turn.providerThread.id,
                runId: turn.runId,
                refusedBeforePrompt: rejectionConfirmed && !rejectWithCodexBusy,
                ...(rejectWithCodexBusy
                  ? {
                      cause: new ProviderAdapter.ProviderAdapterProtocolError({
                        driver,
                        reason: "provider_start_busy",
                        detail: "Codex remained busy after three turn start attempts",
                      }),
                    }
                  : {}),
              });
            }
            if (interruptBeforeAcceptance(turn)) {
              yield* turnUpdated(turn, "interrupted", true);
              yield* Queue.offer(events, {
                type: "turn.terminal",
                driver,
                providerThreadId: turn.providerThread.id,
                providerTurnId: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
                runOrdinal: turn.runOrdinal,
                status: "interrupted",
                failure: null,
                threadDisposition: "reusable",
              });
              return;
            }
            yield* turnUpdated(turn, "running");
          });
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
            model: runSelection.model,
            capabilities,
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
          events: Stream.fromQueue(events),
          ...(flushAgentMessagesAtBoundary === undefined ? {} : { flushAgentMessagesAtBoundary }),
          ensureThread: ({ threadId, forceNewNativeThread }) =>
            Effect.succeed({
              id: ProviderThreadId.make(`provider-thread:${threadId}`),
              driver,
              providerInstanceId: instanceId,
              providerSessionId: input.providerSessionId,
              appThreadId: threadId,
              ownerNodeId: null,
              nativeThreadRef: {
                driver,
                nativeId: (forceNewNativeThread && replacementNativeThreadId) || "native-thread",
                strength: "strong",
              },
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
          startTurn,
          compactThread: startTurn,
          steerTurn: (turn) =>
            Effect.sync(() => {
              steered.push(turn.message.text);
              steeredSelections.push(turn.modelSelection);
            }).pipe(Effect.andThen(onSteer(turn))),
          backgroundSubagents: (input) =>
            Effect.sync(() => {
              backgrounded.push(input);
            }),
          interruptTurn: ({ providerTurnId }) =>
            beforeInterrupt.pipe(
              Effect.andThen(
                Effect.sync(() => {
                  interrupted.push(providerTurnId);
                }),
              ),
              Effect.andThen(interruptTurn),
              Effect.andThen(
                Effect.forEach(
                  started.filter(
                    (turn) =>
                      ProviderTurnId.make(`provider-turn:${turn.attemptId}`) === providerTurnId,
                  ),
                  (turn) =>
                    turnUpdated(turn, "interrupted").pipe(
                      Effect.andThen(
                        Queue.offer(events, {
                          type: "turn.terminal",
                          driver,
                          providerThreadId: turn.providerThread.id,
                          providerTurnId,
                          runOrdinal: turn.runOrdinal,
                          status: "interrupted",
                          failure: null,
                          threadDisposition: "reusable",
                        }),
                      ),
                    ),
                  { discard: true },
                ),
              ),
            ),
          respondToRuntimeRequest: () => Effect.void,
          readThreadSnapshot: () => Effect.die("unused"),
          rollbackThread: () => Effect.die("unused"),
          forkThread: () => Effect.die("unused"),
        };
      }),
  };
  const databaseLayer = SqlitePersistence.layerMemory;
  const layerRuntime = ProviderReplayHarness.layerWithRegistry(
    { name },
    ProviderAdapterRegistry.layerFromAdapters([adapter, ...extraAdapters]),
    {
      runEffectWorker: false,
      runContinuationWorker,
      databaseLayer,
      settingsLayer,
      ...(afterCommandCommit === undefined ? {} : { afterCommandCommit }),
    },
  );
  const layer = ThreadManagement.layer.pipe(
    Layer.provideMerge(settingsLayer),
    Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(databaseLayer))),
    Layer.provideMerge(layerRuntime),
  );
  const createThread = Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threadId = ThreadId.make(`thread:${name}`);
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create"),
      threadId,
      projectId: ProjectId.make(`project:${name}`),
      title: "Steer with changed options",
      modelSelection: runSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: cwd,
      createdBy: "user",
      creationSource: "web",
    });
    return threadId;
  });
  const startFirstTurn = Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const threadId = yield* createThread;
    const running = yield* orchestrator.streamDomainEvents.pipe(
      Stream.filter(
        (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
      ),
      Stream.take(1),
      Stream.runDrain,
      Effect.forkScoped,
    );
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("first"),
      threadId,
      messageId: MessageId.make("message:first"),
      text: "first",
      attachments: [],
      modelSelection: runSelection,
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    yield* beforeFirstTurnStarts(threadId);
    yield* worker.drain();
    yield* Fiber.join(running);
    // Ingestion checks turn ownership under this lock after committing the running turn.
    yield* (yield* ThreadCommandExecutor.ThreadCommandExecutor).withLock(threadId, Effect.void);
    return threadId;
  });
  return {
    cwd,
    databaseLayer,
    events,
    started,
    steered,
    steeredSelections,
    interrupted,
    backgrounded,
    layer,
    createThread,
    startFirstTurn,
  };
});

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
          const notification =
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
            yield* orchestrator.dispatch({
              type: "thread.create",
              commandId: CommandId.make("create-question-child"),
              threadId: notification.source.childThreadId,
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
                  threadId: notification.source.childThreadId,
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
                    childThreadId: notification.source.childThreadId,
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
            text: `${notification.summary}\nexit 0: built 12 files`,
            notification,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: "server",
          });
          yield* worker.drain();
          const after = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(
            steered,
            steers ? [`${notification.summary}\nexit 0: built 12 files`] : [],
          );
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

it.effect("force sends multiple queued messages and can force send a requeued message again", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "multiple-promoted-messages",
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const queue = (text: string, commandId: string) =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(commandId),
            threadId,
            messageId: MessageId.make(`message:${text}`),
            text,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
        for (const text of ["one", "two", "remaining"]) yield* queue(text, `queue-${text}`);
        const promote = Effect.fn("test.promote")(function* (text: string, commandId: string) {
          const projection = yield* orchestrator.getThreadProjection(threadId);
          const queued = projection.runs.find(
            (run) =>
              run.status === "queued" && run.userMessageId === MessageId.make(`message:${text}`),
          )!;
          yield* orchestrator.dispatch({
            type: "queued-message.promote-to-steer",
            commandId: CommandId.make(commandId),
            threadId,
            queuedRunId: queued.id,
            targetRunId: started[0]!.runId,
          });
        });
        yield* promote("one", "promote-one");
        yield* promote("two", "promote-two");
        yield* worker.drain();
        assert.deepEqual(steered, ["one", "two"]);

        // The completion-race fallback redispatches the same message into the queue.
        yield* queue("one", "requeue-one");
        const requeued = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(
          requeued.turnItems.find(
            (item) => item.type === "user_message" && item.messageId === "message:one",
          )?.status,
          "pending",
        );
        yield* promote("one", "promote-one-again");
        yield* worker.drain();
        assert.deepEqual(steered, ["one", "two", "one"]);
        assert.lengthOf(started, 1);
        const final = yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(
          final.runs.filter((run) => run.status === "queued").map((run) => run.userMessageId),
          [MessageId.make("message:remaining")],
        );
        for (const text of ["one", "two"]) {
          const items = final.turnItems.filter(
            (item) => item.type === "user_message" && item.messageId === `message:${text}`,
          );
          assert.lengthOf(items, 1);
          assert.equal(items[0]?.status, "completed");
        }
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("keeps a message queued when send now races with a running turn", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, layer, startFirstTurn } =
        yield* nextTurnSelectionHarness("send-queued-race");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("queue"),
          threadId,
          messageId: MessageId.make("message:queued"),
          text: "queued",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        const before = yield* orchestrator.getThreadProjection(threadId);
        const queued = before.runs.find((run) => run.status === "queued")!;
        const error = yield* orchestrator
          .dispatch({
            type: "queued-run.start",
            commandId: CommandId.make("send-now"),
            threadId,
            runId: queued.id,
          })
          .pipe(Effect.flip);
        yield* worker.drain();
        assert.equal(error._tag, "OrchestratorDispatchError");
        assert.equal(started.length, 1);
        const after = yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(after.runs, before.runs);
      }).pipe(Effect.provide(layer));
    }),
  ),
);

// regression: #19210 a provider that can restart the turn must still steer, since restarting ends its native subagents
it.effect(
  "steers a changed turn-scoped selection into a running turn the provider could restart",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, steeredSelections, layer, startFirstTurn } =
          yield* nextTurnSelectionHarness("steering-selection-change", { canRestart: true });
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
          // The adapter gets each steer's selection so it can switch the live turn, and back.
          assert.deepEqual(steeredSelections, [composerSelection, runSelection, runSelection]);
          assert.equal(back.thread.providerInstanceId, instanceId);
          assert.deepEqual(back.thread.modelSelection, runSelection);
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect("restarts the turn for an image when native steering takes text only", () =>
  Effect.gen(function* () {
    const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
      "steering-text-only-attachment",
      { canRestart: true, steeringAcceptsAttachments: false },
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      const before = yield* orchestrator.getThreadProjection(threadId);
      const originalStart = before.runs[0]!.startedAt;
      assert.isNotNull(originalStart);
      // A feedback card the run showed before the restart, still waiting for the user.
      const card = {
        type: "feedback_request.record" as const,
        threadId,
        runId: before.runs[0]!.id,
        nodeId: before.runs[0]!.rootNodeId!,
        turnItemId: TurnItemId.make("turn-item:feedback-request:steer"),
        preview: {
          kind: "bug" as const,
          subject: "general",
          expected: "a",
          actual: "b",
          workaround: "",
          trace: null,
        },
      };
      yield* orchestrator.dispatch({
        ...card,
        commandId: CommandId.make("feedback-pending"),
        feedbackStatus: "pending",
      });
      yield* TestClock.adjust("10 seconds");
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("steer-image"),
        threadId,
        messageId: MessageId.make("message:steer-image"),
        text: "look at this",
        attachments: [
          {
            type: "image",
            id: ChatAttachmentId.make("steer-image"),
            name: "screenshot.png",
            mimeType: "image/png",
            sizeBytes: 4,
          },
        ],
        modelSelection: runSelection,
        dispatchMode: { type: "steer_active", targetRunId: started[0]!.runId },
        createdBy: "user",
        creationSource: "web",
      });
      yield* worker.drain();
      const after = yield* orchestrator.getThreadProjection(threadId);
      assert.equal(after.runs[0]?.id, before.runs[0]?.id);
      assert.deepEqual(after.runs[0]?.startedAt, originalStart);
      assert.equal(after.attempts[0]?.status, "superseded");
      const restartedAt = yield* DateTime.now;
      assert.deepEqual(after.attempts[1]?.startedAt, restartedAt);
      assert.deepEqual(
        after.nodes.find((node) => node.id === after.runs[0]?.rootNodeId)?.startedAt,
        restartedAt,
      );
      assert.deepEqual(steered, []);
      assert.deepEqual(
        started.map((turn) => [turn.message.text, turn.message.attachments.length]),
        [
          ["first", 0],
          ["look at this", 1],
        ],
      );
      // The restart replaced the root, and the user's answer can still close the card.
      assert.notEqual(after.runs[0]?.rootNodeId, card.nodeId);
      yield* orchestrator.dispatch({
        ...card,
        commandId: CommandId.make("feedback-sent"),
        feedbackStatus: "sent",
      });
      const closed = (yield* orchestrator.getThreadProjection(threadId)).turnItems.find(
        (item) => item.id === card.turnItemId,
      );
      assert.deepInclude(closed, {
        status: "completed",
        feedbackStatus: "sent",
        nodeId: card.nodeId,
      });
    }).pipe(Effect.provide(layer));
  }),
);

it.effect.each(["complete", "stop-before-end"] as const)(
  "starts a steer that missed the turn in its place on the saved next-turn selection: %s",
  (timing) =>
    Effect.gen(function* () {
      const { events, started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        `steering-selection-follow-up-${timing}`,
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("steer"),
          threadId,
          messageId: MessageId.make("message:steer"),
          text: "late steer",
          attachments: [],
          modelSelection: composerSelection,
          dispatchMode: { type: "steer_active", targetRunId: first.runId },
          createdBy: "user",
          creationSource: "web",
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("queued-later"),
          threadId,
          messageId: MessageId.make("message:queued-later"),
          text: "queued later",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        if (timing === "stop-before-end") {
          yield* orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("stop"),
            threadId,
            runId: first.runId,
            holdQueue: true,
          });
        }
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
        if (timing === "stop-before-end") {
          const queued = (yield* orchestrator.getThreadProjection(threadId)).runs
            .filter((run) => run.status === "queued")
            .toSorted((left, right) => (left.queuePosition ?? 0) - (right.queuePosition ?? 0));
          assert.deepEqual(
            queued.map((run) => [run.userMessageId, run.queueHeld === true]),
            [
              [MessageId.make("message:steer"), false],
              [MessageId.make("message:queued-later"), false],
            ],
          );
          return;
        }
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();

        const projection = yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(steered, []);
        assert.equal(started.length, 2);
        assert.equal(started[1]?.message.messageId, MessageId.make("message:steer"));
        assert.deepEqual(started[1]?.modelSelection, composerSelection);
        assert.deepEqual(projection.thread.modelSelection, composerSelection);
        const message = projection.turnItems.find(
          (item) =>
            item.type === "user_message" && item.messageId === MessageId.make("message:steer"),
        );
        assert.equal(message?.runId, started[1]!.runId);
        assert.isAbove(
          message!.ordinal,
          Math.max(
            ...projection.turnItems
              .filter((item) => item.runId === first.runId)
              .map((item) => item.ordinal),
          ),
        );
      }).pipe(Effect.provide(layer));
    }),
);

const declinedSteerTimings = [
  "complete",
  "stop-before-decline",
  "stop-after-decline",
  "queued-model",
  "two-steers",
] as const;

it.effect.each(declinedSteerTimings)(
  "persists a declined steer without blocking the worker: %s",
  (timing) =>
    Effect.gen(function* () {
      let beforeDecline: Effect.Effect<void> = Effect.void;
      const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        `steering-declined-${timing}`,
        {
          onSteer: (turn) =>
            Effect.suspend(() => beforeDecline).pipe(
              Effect.andThen(
                Effect.fail(
                  new ProviderAdapter.ProviderAdapterSteerDeclinedError({
                    driver,
                    providerThreadId: turn.providerThread.id,
                    providerTurnId: turn.providerTurnId,
                  }),
                ),
              ),
            ),
        },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        const stop = orchestrator
          .dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("stop"),
            threadId,
            runId: first.runId,
            holdQueue: true,
          })
          .pipe(Effect.asVoid, Effect.orDie);
        if (timing === "stop-before-decline") beforeDecline = stop;
        const steerSelection = { ...runSelection, model: "steer-model" };
        if (timing === "queued-model") {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("queued-model"),
            threadId,
            messageId: MessageId.make("message:queued-model"),
            text: "already queued",
            attachments: [],
            modelSelection: composerSelection,
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
          beforeDecline = Effect.forEach(["queued-later", "steer-later", "queued-last"], (id) =>
            orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(id),
              threadId,
              messageId: MessageId.make(`message:${id}`),
              text: id,
              attachments: [],
              dispatchMode:
                id === "steer-later"
                  ? { type: "steer_active", targetRunId: first.runId }
                  : { type: "queue_after_active" },
              createdBy: "user",
              creationSource: "web",
            }),
          ).pipe(Effect.asVoid, Effect.orDie);
        }
        if (timing === "two-steers") {
          // The second steer arrives before the first is declined.
          beforeDecline = orchestrator
            .dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("steer-second"),
              threadId,
              messageId: MessageId.make("message:steer-second"),
              text: "second",
              attachments: [],
              dispatchMode: { type: "steer_active", targetRunId: first.runId },
              createdBy: "user",
              creationSource: "web",
            })
            .pipe(
              Effect.andThen(Effect.sync(() => (beforeDecline = Effect.void))),
              Effect.asVoid,
              Effect.orDie,
            );
        }
        const messageId = MessageId.make("message:declined");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("steer"),
          threadId,
          messageId,
          text: "follow up",
          attachments: [],
          ...(timing === "queued-model" ? { modelSelection: steerSelection } : {}),
          dispatchMode: { type: "steer_active", targetRunId: first.runId },
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();
        const pending = yield* orchestrator.getThreadProjection(threadId);
        const queued = pending.runs.find(
          (run) => run.userMessageId === messageId && run.id !== first.runId,
        );
        const effects = yield* (yield* EffectOutbox.EffectOutboxV2).listByCommandId(
          CommandId.make("steer"),
        );
        assert.deepEqual(
          effects.map((effect) => [effect.request.type, effect.status]),
          [["provider-turn.steer", "succeeded"]],
        );
        assert.equal(started.length, 1);
        if (timing === "stop-before-decline") {
          assert.isUndefined(queued);
          return;
        }
        assert.equal(queued?.status, "queued");
        assert.equal(queued?.userMessageId, messageId);
        if (timing === "queued-model") {
          assert.deepEqual(queued?.modelSelection, steerSelection);
          assert.deepEqual(
            pending.runs
              .filter((run) => run.status === "queued")
              .toSorted(
                (left, right) =>
                  (left.queuePosition ?? left.ordinal) - (right.queuePosition ?? right.ordinal),
              )
              .map((run) => run.userMessageId),
            [
              MessageId.make("message:queued-model"),
              messageId,
              MessageId.make("message:queued-later"),
              MessageId.make("message:steer-later"),
              MessageId.make("message:queued-last"),
            ],
          );
          return;
        }
        if (timing === "two-steers") {
          assert.deepEqual(
            pending.runs
              .filter((run) => run.status === "queued")
              .toSorted(
                (left, right) =>
                  (left.queuePosition ?? left.ordinal) - (right.queuePosition ?? right.ordinal),
              )
              .map((run) => run.userMessageId),
            [messageId, MessageId.make("message:steer-second")],
          );
          return;
        }
        if (timing === "stop-after-decline") {
          yield* stop;
          yield* worker.drain();
          yield* orchestrator.resumeQueuedRuns;
          yield* worker.drain();
          const held = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(held.runs.find((run) => run.id === queued?.id)?.queueHeld, true);
          assert.equal(started.length, 1);
          return;
        }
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
        yield* Fiber.join(settled);
        yield* worker.drain();
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();
        assert.equal(started.length, 2);
        assert.equal(started[1]?.message.messageId, messageId);
        assert.equal(started[1]?.runId, queued?.id);
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.scoped),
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

// regression: #41509 a declined steer of a delegated completion wake must still queue the wake
it.effect("queues a delegated completion wake whose steer the provider declined", () =>
  Effect.gen(function* () {
    const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
      "steering-declined-delegated-completion",
      {
        onSteer: (turn) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterSteerDeclinedError({
              driver,
              providerThreadId: turn.providerThread.id,
              providerTurnId: turn.providerTurnId,
            }),
          ),
      },
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      const first = started[0]!;
      const messageId = MessageId.make("message:declined-wake");
      const taskId = NodeId.make("task:declined-wake");
      const parentRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.id === first.runId,
      )!;
      const now = yield* DateTime.now;
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          {
            id: EventId.make("event:declined-wake:cohort"),
            type: "run.updated",
            threadId,
            runId: first.runId,
            occurredAt: now,
            payload: {
              ...parentRun,
              delegatedCompletion: {
                disposition: "open",
                nextGeneration: 2,
                delivery: { generation: 1, messageId, taskIds: [taskId] },
              },
            },
          },
          {
            id: EventId.make("event:declined-wake:task"),
            type: "subagent.updated",
            threadId,
            runId: first.runId,
            nodeId: taskId,
            occurredAt: now,
            payload: {
              id: taskId,
              threadId,
              runId: first.runId,
              parentNodeId: first.rootNodeId,
              origin: "app_owned",
              createdBy: "agent",
              driver,
              providerInstanceId: instanceId,
              providerThreadId: null,
              childThreadId: null,
              nativeTaskRef: null,
              prompt: "Do background work",
              title: "Background test",
              model: null,
              completionWake: "always",
              completionDelivery: { state: "claimed", observedByRunId: null },
              status: "completed",
              result: "done",
              startedAt: now,
              completedAt: now,
              updatedAt: now,
            },
          },
        ],
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("wake"),
        threadId,
        messageId,
        text: "Delegated task completed",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        delegatedCompletion: { parentRunId: first.runId, generation: 1, taskIds: [taskId] },
        createdBy: "agent",
        creationSource: "server",
      });
      yield* worker.drain();
      const effects = yield* (yield* EffectOutbox.EffectOutboxV2).listByCommandId(
        CommandId.make("wake"),
      );
      assert.deepEqual(
        effects.map((effect) => [effect.request.type, effect.status]),
        [["provider-turn.steer", "succeeded"]],
        "the declined steer's queue fallback was rejected",
      );
      const pending = yield* orchestrator.getThreadProjection(threadId);
      const queued = pending.runs.find(
        (run) => run.userMessageId === messageId && run.id !== first.runId,
      );
      assert.equal(queued?.status, "queued");

      const turn = pending.providerTurns[0]!;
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
      assert.equal(started[1]?.message.messageId, messageId, "the parent was never woken");
    }).pipe(Effect.provide(layer));
  }),
);

// regression: #26695 cancelling a Copilot prompt to steer it kills its background agents
it.effect("queues a steer until the turn ends when the provider cannot steer it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { events, started, steered, interrupted, layer, startFirstTurn } =
        yield* nextTurnSelectionHarness("steering-unsupported", { canSteer: false });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        const messageId = MessageId.make("message:steer");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("steer"),
          threadId,
          messageId,
          text: "follow up",
          attachments: [],
          modelSelection: runSelection,
          dispatchMode: { type: "start_immediately" },
          deliveryIntent: "steer",
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();

        const held = yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(steered, []);
        assert.deepEqual(interrupted, []);
        assert.equal(started.length, 1);
        assert.equal(held.runs.find((run) => run.id === first.runId)?.status, "running");
        const queued = held.runs.find((run) => run.userMessageId === messageId);
        assert.equal(queued?.status, "queued");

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
        const turn = held.providerTurns[0]!;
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

        assert.deepEqual(interrupted, []);
        assert.equal(started.length, 2);
        assert.equal(started[1]?.runId, queued?.id);
        assert.equal(started[1]?.message.text, "follow up");
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect(
  "refuses a limited caller's steer into a turn started before its thread was lowered",
  () =>
    Effect.gen(function* () {
      const { steered, layer, startFirstTurn } =
        yield* nextTurnSelectionHarness("steer-above-limit");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        // Codex keeps its session, and its running turn the full-access policy it started with.
        yield* orchestrator.dispatch({
          type: "thread.runtime-mode.set",
          commandId: CommandId.make("lower"),
          threadId,
          runtimeMode: "approval-required",
        });
        const steer = {
          type: "message.dispatch",
          commandId: CommandId.make("steer"),
          threadId,
          messageId: MessageId.make("message:steer"),
          text: "follow up",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          deliveryIntent: "steer",
          createdBy: "agent",
          creationSource: "mcp",
        } as const;
        const refused = yield* orchestrator
          .dispatch(steer)
          .pipe(Effect.provideService(DispatchModeLimit, supervised), Effect.flip);
        assert.ok(refused._tag === "OrchestratorThreadAboveModeLimitError");
        assert.equal(refused.runtimeMode, "full-access");
        yield* worker.drain();
        assert.deepEqual(steered, []);

        // The refusal records nothing, and a caller without the limit still reaches the turn.
        yield* orchestrator.dispatch(steer);
        yield* worker.drain();
        assert.lengthOf(steered, 1);

        // The turn's own record decides: one that started within the limit takes the steer.
        const attempt = (yield* orchestrator.getThreadProjection(threadId)).attempts[0]!;
        assert.deepEqual(attempt.startedModes, {
          runtimeMode: "full-access",
          interactionMode: "default",
        });
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              id: EventId.make("started-supervised"),
              type: "run-attempt.updated",
              threadId,
              occurredAt: yield* DateTime.now,
              payload: { ...attempt, startedModes: supervised },
            },
          ],
        });
        yield* orchestrator
          .dispatch({
            ...steer,
            commandId: CommandId.make("steer-within"),
            messageId: MessageId.make("message:steer-within"),
          })
          .pipe(Effect.provideService(DispatchModeLimit, supervised));
        yield* worker.drain();
        assert.lengthOf(steered, 2);
      }).pipe(Effect.provide(layer));
    }),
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
        .dispatch({ ...steer("steer"), deliveryIntent: "auto" })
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

it.effect("refuses a limited caller's answer to a turn started above its limit", () =>
  Effect.gen(function* () {
    const { started, layer, startFirstTurn } = yield* nextTurnSelectionHarness("answer-above");
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = yield* startFirstTurn;
      const now = yield* DateTime.now;
      const requestId = RuntimeRequestId.make("request:question");
      const session = (yield* orchestrator.getThreadProjection(threadId)).providerSessions[0]!;
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          {
            id: EventId.make("question"),
            type: "runtime-request.updated",
            threadId,
            occurredAt: now,
            payload: {
              id: requestId,
              nodeId: started[0]!.rootNodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: { type: "live", providerSessionId: session.id },
              createdAt: now,
              resolvedAt: null,
            },
          },
        ],
      });
      yield* orchestrator.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("lower"),
        threadId,
        runtimeMode: "approval-required",
      });
      const respond = {
        type: "runtime-request.respond",
        commandId: CommandId.make("respond"),
        threadId,
        requestId,
        decision: "accept",
      } as const;
      const refused = yield* orchestrator
        .dispatch(respond)
        .pipe(Effect.provideService(DispatchModeLimit, supervised), Effect.flip);
      assert.ok(refused._tag === "OrchestratorThreadAboveModeLimitError");
      assert.equal(refused.runtimeMode, "full-access");

      yield* orchestrator.dispatch(respond);
      assert.equal(
        (yield* orchestrator.getThreadProjection(threadId)).runtimeRequests[0]?.status,
        "resolved",
      );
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

const queueReportingNotice = Effect.fn("queueReportingNotice")(function* (
  threadId: ThreadId,
  messageId: MessageId,
  text: string,
  inboxOnly?: true,
) {
  const engine = yield* Orchestrator.OrchestratorV2;
  const owner = (yield* engine.getThreadProjection(threadId)).thread;
  const reporterId = ThreadId.make(`thread:reporter:${messageId}`);
  yield* engine.dispatch({
    type: "thread.create",
    commandId: CommandId.make(`create:${reporterId}`),
    threadId: reporterId,
    projectId: owner.projectId,
    title: text,
    modelSelection: owner.modelSelection,
    runtimeMode: "auto",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    reportTo: { threadId },
    createdBy: "user",
    creationSource: "web",
  });
  yield* engine.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make(`send:${messageId}`),
    threadId,
    messageId,
    text,
    attachments: [],
    dispatchMode: { type: "queue_after_active" },
    createdBy: "agent",
    creationSource: "server",
    inboxOnly,
    notification: {
      source: { kind: "reporting_thread", childThreadId: reporterId },
      outcome: "completed",
      summary: text,
    },
  });
  return reporterId;
});

const sendBatchFixture = Effect.fnUntraced(function* (
  threadId: ThreadId,
  text: string,
  kind: "agent" | "user" | "scheduled" | "command",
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
    createdBy: kind === "user" ? "user" : "agent",
    creationSource: kind === "user" ? "web" : kind === "agent" ? "mcp" : "server",
    ...(!starts && (kind === "user" || kind === "scheduled")
      ? { queueIntent: "queue" as const }
      : {}),
    ...(kind === "agent" || kind === "command" ? { nowDelivery: true } : {}),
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
        event.payload.status === "completed",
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
  yield* Queue.offer(harness.events, {
    type: "provider_turn.updated",
    driver: input.providerThread.driver,
    providerTurn: { ...turn, status: "completed", completedAt: yield* DateTime.now },
  });
  yield* Queue.offer(harness.events, {
    type: "turn.terminal",
    driver: input.providerThread.driver,
    providerThreadId: turn.providerThreadId,
    providerTurnId: turn.id,
    runOrdinal: input.runOrdinal,
    status: "completed",
    failure: null,
    threadDisposition: "reusable",
  });
  yield* Fiber.join(settled);
  yield* worker.drain();
  yield* orchestrator.resumeQueuedRuns;
  yield* worker.drain();
});

it.effect.each([
  { provider: "codex", author: "user" },
  { provider: "codex", author: "agent" },
  { provider: "claudeAgent", author: "user" },
  { provider: "claudeAgent", author: "agent" },
] as const)(
  "a $author Now message sent during $provider compaction runs ahead of Queue",
  ({ provider, author }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const name = `compact-before-queue-${provider}-${author}`;
        const harness = yield* nextTurnSelectionHarness(name, {
          providerDriver: ProviderDriverKind.make(provider),
          canSteer: false,
          canRestart: false,
        });
        yield* Effect.gen(function* () {
          const engine = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* harness.startFirstTurn;
          const send = (id: string, text: string, now: boolean) =>
            engine.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(id),
              messageId: MessageId.make(id),
              threadId,
              text,
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: now ? author : "user",
              creationSource: now && author === "agent" ? "mcp" : "web",
              ...(now ? { deliveryIntent: "auto" } : { explicitQueue: true }),
            });
          yield* send("compact", "/compact", false);
          yield* send("queued-before-compact", "Do the later task.", false);
          yield* worker.drain();
          yield* finishBatchFixtureTurn(harness, threadId, 0);
          assert.equal(harness.started[1]?.message.messageId, "compact");
          yield* send("now-during-compact", "Keep the earlier context.", true);
          const queued = (yield* engine.getThreadProjection(threadId)).runs.find(
            (run) => run.userMessageId === "now-during-compact",
          );
          assert.include(queued, {
            nowDelivery: true,
            steerAfterCompactionMessageId: MessageId.make("compact"),
          });
          yield* finishBatchFixtureTurn(harness, threadId, 1);
          assert.equal(harness.started[2]?.message.messageId, "now-during-compact");
          assert.notInclude(harness.started[2]!.message.text, "Do the later task.");
          yield* finishBatchFixtureTurn(harness, threadId, 2);
          assert.equal(harness.started[3]?.message.messageId, "queued-before-compact");
          yield* finishBatchFixtureTurn(harness, threadId, 3);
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
        const autoId = MessageId.make("message:auto-during-compact");
        const steerId = MessageId.make("message:steer-during-compact");
        const fyiId = MessageId.make("message:fyi-during-compact");
        const editedId = MessageId.make("message:edit-during-compact");
        yield* send(autoId, "Auto update", { deliveryIntent: "auto" });
        yield* send(steerId, "Explicit steer", { deliveryIntent: "steer" });
        // Whole-turn Now work can wait here, but earlier whole-turn input would block these steers.
        if (cursor) {
          yield* send(attachedId, "Attached update", {
            deliveryIntent: "steer",
            attachments: [imageAttachment],
          });
        }
        yield* send(editedId, "Edit this", { deliveryIntent: "auto" });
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
                event.payload.userMessageId === steerId ||
                event.payload.userMessageId === unreadId ||
                event.payload.userMessageId === attachedId) &&
              event.payload.status === "cancelled",
          ),
          Stream.takeUntil(
            (event) => event.type === "run.updated" && event.payload.userMessageId === attachedId,
          ),
          Stream.take(3),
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
        assert.equal(after.runs.find((run) => run.id === edited.id)?.status, "queued");
        assert.equal(after.runs.find((run) => run.id === edited.id)?.deliveryIntent, undefined);
      }).pipe(Effect.provide(harness.layer));
    }),
  ),
);

it.effect.each(["user", "scheduled"] as const)(
  "runs waiting Now prompts before an intervening explicitly queued %s prompt",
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
            ["message:first", "message:alpha", "message:barrier"],
          );
          assert.include(harness.started[1]!.message.text, "bravo");
          assert.notInclude(harness.started[1]!.message.text, "barrier");
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect.each([
  { lead: "user", alreadyRunning: false, late: false },
  { lead: "agent", alreadyRunning: false, late: false },
  { lead: "agent", alreadyRunning: false, late: true },
  { lead: "command", alreadyRunning: false, late: false },
  { lead: "user", alreadyRunning: true, late: false },
  { lead: "user", alreadyRunning: false, late: true },
] as const)(
  "attaches an FYI to the next $lead prompt (busy: $alreadyRunning, preparing: $late)",
  ({ lead, alreadyRunning, late }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const preparing = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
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
          const sendLead = sendBatchFixture(threadId, "Next prompt", lead, lead !== "command");
          const submitting = late
            ? yield* sendLead.pipe(Effect.andThen(worker.drain()), Effect.forkScoped)
            : undefined;
          if (late) yield* Deferred.await(preparing);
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
          assert.equal(receiving.message.messageId, "message:Next prompt");
          if (late) {
            assert.notInclude(receiving.message.text, "FYI details");
            assert.equal((yield* orchestrator.getThreadShell(threadId))?.agentInbox?.count, 1);
            yield* finishBatchFixtureTurn(harness, threadId, previousTurns);
            yield* sendBatchFixture(threadId, "Following prompt", lead, true);
            yield* worker.drain();
            const following = harness.started[previousTurns + 1]!;
            assert.include(following.message.text, "FYI details");
            assert.isTrue(following.message.text.endsWith("Following prompt"));
            yield* finishBatchFixtureTurn(harness, threadId, previousTurns + 1);
            return;
          }

          assert.include(receiving.message.text, "FYI details");
          assert.match(receiving.message.text, /\[T3 Code: delivered \d\d:\d\dZ\]/u);
          assert.isTrue(receiving.message.text.endsWith("Next prompt"));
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
          const receipt = projection.turnItems.find(
            (item) =>
              item.type === "notification" &&
              item.source.kind === "agent_fyi" &&
              item.runId === receiving.runId,
          );
          if (receipt?.type !== "notification") assert.fail("Missing delivered FYI receipt");
          assert.exists(receipt.inboxDeliveredAt);
          assert.deepEqual(receipt.inboxEntries, [
            {
              kind: "fyi",
              messageId: inboxSend.messageId,
              text: inboxSend.text,
              sentAt: receipt.inboxSentAt,
            },
          ]);
          assert.isUndefined((yield* orchestrator.getThreadShell(threadId))?.agentInbox);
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
  "delivers passive context before waiting Now prompts and runs Queue prompts separately",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* nextTurnSelectionHarness("delivery-tiers");
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* harness.startFirstTurn;
          const send = (text: string, tier: "inbox" | "now" | "queue") =>
            orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`send:${text}`),
              messageId: MessageId.make(`message:${text}`),
              threadId,
              text,
              attachments: [],
              createdBy: "agent",
              creationSource: "mcp",
              senderThreadId: ThreadId.make("thread:sender"),
              dispatchMode: { type: "queue_after_active" },
              ...(tier === "inbox" ? { inboxOnly: true } : {}),
              ...(tier === "now" ? { nowDelivery: true } : {}),
              ...(tier === "queue" ? { explicitQueue: true } : {}),
            });
          yield* send("Queue first.", "queue");
          yield* send("Earlier FYI.", "inbox");
          yield* send("First Now prompt.", "now");
          yield* send("Queue second.", "queue");
          yield* send("Second Now prompt.", "now");
          const runs = (yield* orchestrator.getThreadProjection(threadId)).runs;
          const queued = runs.find((run) => run.userMessageId === "message:Queue first.")!;
          const now = runs.find((run) => run.userMessageId === "message:First Now prompt.")!;
          const crossed = yield* orchestrator
            .dispatch({
              type: "queued-run.reorder",
              commandId: CommandId.make("queue-cross-now"),
              threadId,
              runId: queued.id,
              beforeRunId: now.id,
              queueTierOnly: true,
            })
            .pipe(Effect.flip);
          assert.include(
            userFacingDispatchErrorMessage(crossed),
            "Only Queue messages can be reordered within their tier",
          );
          const secondQueued = runs.find((run) => run.userMessageId === "message:Queue second.")!;
          yield* orchestrator.dispatch({
            type: "queued-run.reorder",
            commandId: CommandId.make("reorder-within-queue"),
            threadId,
            runId: secondQueued.id,
            beforeRunId: queued.id,
            queueTierOnly: true,
          });
          yield* worker.drain();
          assert.lengthOf(harness.started, 1);
          yield* finishBatchFixtureTurn(harness, threadId, 0);
          const joined = harness.started[1]!.message.text;
          assert.isBelow(joined.indexOf("Earlier FYI."), joined.indexOf("First Now prompt."));
          assert.isBelow(joined.indexOf("First Now prompt."), joined.indexOf("Second Now prompt."));
          assert.notInclude(joined, "Queue first.");
          yield* finishBatchFixtureTurn(harness, threadId, 1);
          assert.include(harness.started[2]!.message.text, "Queue second.");
          assert.notInclude(harness.started[2]!.message.text, "Queue first.");
          yield* finishBatchFixtureTurn(harness, threadId, 2);
          assert.include(harness.started[3]!.message.text, "Queue first.");
          yield* finishBatchFixtureTurn(harness, threadId, 3);
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect.each(["steer", "auto"] as const)(
  "%s starts an idle thread and delivers earlier passive input before the new prompt",
  (mode) =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* nextTurnSelectionHarness(`idle-now-${mode}`);
        yield* Effect.gen(function* () {
          const threads = yield* ThreadManagement.ThreadManagementService;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* harness.createThread;
          const projectId = ProjectId.make(`project:idle-now-${mode}`);
          const send = (text: string, inboxOnly?: true) =>
            threads.sendToThread({
              projectId,
              threadId,
              commandId: CommandId.make(`send:${text}`),
              messageId: MessageId.make(`message:${text}`),
              text,
              attachments: [],
              senderThreadId: ThreadId.make("thread:sender"),
              mode,
              createdBy: "agent",
              creationSource: "mcp",
              ...(inboxOnly === undefined ? {} : { inboxOnly }),
            });
          yield* send("Background checks passed.", true);
          yield* worker.drain();
          assert.lengthOf(harness.started, 0);
          const result = yield* send("Inspect the checks.");
          yield* worker.drain();
          assert.equal(result.delivery, "started");
          assert.lengthOf(harness.started, 1);
          const text = harness.started[0]!.message.text;
          assert.include(text, "Background checks passed.");
          assert.isTrue(text.endsWith("Inspect the checks."));
          yield* finishBatchFixtureTurn(harness, threadId, 0);
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect(
  "drains passive overflow oldest first without splitting an FYI or losing the waiting prompt",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* nextTurnSelectionHarness("delivery-tier-overflow");
        yield* Effect.gen(function* () {
          const engine = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* harness.startFirstTurn;
          const half = Math.floor(PROVIDER_SEND_TURN_MAX_INPUT_CHARS / 2);
          const messages = [
            "First FYI: " + "first ".repeat(Math.ceil(half / 6)) + "First end.",
            "Second FYI: " + "second ".repeat(Math.ceil(half / 7)) + "Second end.",
            "Third FYI: " + "third ".repeat(Math.ceil(half / 6)) + "Third end.",
          ];
          for (const [index, text] of messages.entries()) {
            yield* engine.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`overflow:${index}`),
              messageId: MessageId.make(`overflow:${index}`),
              threadId,
              text,
              attachments: [],
              createdBy: "agent",
              creationSource: "mcp",
              senderThreadId: ThreadId.make("thread:sender"),
              dispatchMode: { type: "queue_after_active" },
              inboxOnly: true,
            });
          }
          yield* engine.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("overflow:trigger"),
            messageId: MessageId.make("overflow:trigger"),
            threadId,
            text: "Use the three updates.",
            attachments: [],
            createdBy: "agent",
            creationSource: "mcp",
            dispatchMode: { type: "queue_after_active" },
            explicitQueue: true,
          });
          yield* worker.drain();
          assert.lengthOf(harness.started, 1);
          for (const [index, text] of messages.entries()) {
            yield* finishBatchFixtureTurn(harness, threadId, index);
            const input = harness.started[index + 1]!.message;
            assert.include(input.text, text);
            assert.isAtMost(input.text.length, PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
            if (index < messages.length - 1) {
              assert.equal(input.messageId, `overflow:${index}`);
              assert.notInclude(input.text, "Use the three updates.");
            } else {
              assert.equal(input.messageId, "overflow:trigger");
              assert.isTrue(input.text.endsWith("Use the three updates."));
            }
          }
          yield* finishBatchFixtureTurn(harness, threadId, messages.length);
          assert.lengthOf(harness.started, messages.length + 1);
          assert.isUndefined((yield* engine.getThreadShell(threadId))?.agentInbox);
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect.each([false, true])(
  "delivers an earlier FYI before a prompt that only overflows with its sender note (queued: %s)",
  (queued) =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* nextTurnSelectionHarness("delivery-tier-sender-note-overflow");
        yield* Effect.gen(function* () {
          const engine = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = queued ? yield* harness.startFirstTurn : yield* harness.createThread;
          const half = Math.floor(PROVIDER_SEND_TURN_MAX_INPUT_CHARS / 2);
          const fyi = "a".repeat(half);
          const prompt = "b".repeat(half - 500);
          yield* engine.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("send:before-long-agent"),
            messageId: MessageId.make("message:before-long-agent"),
            threadId,
            text: fyi,
            attachments: [],
            createdBy: "agent",
            creationSource: "mcp",
            senderThreadId: ThreadId.make("thread:passive-sender"),
            dispatchMode: { type: "queue_after_active" },
            inboxOnly: true,
          });
          yield* engine.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("send:long-agent"),
            messageId: MessageId.make("message:long-agent"),
            threadId,
            text: prompt,
            attachments: [],
            createdBy: "agent",
            creationSource: "mcp",
            senderThreadId: ThreadId.make(`thread:${"agent-sender-".repeat(50)}`),
            dispatchMode: { type: queued ? "queue_after_active" : "start_immediately" },
          });
          yield* worker.drain();
          if (queued) yield* finishBatchFixtureTurn(harness, threadId, 0);
          const firstDelivery = queued ? 1 : 0;
          const first = harness.started[firstDelivery]!.message;
          assert.equal(first.messageId, "message:before-long-agent");
          assert.include(first.text, fyi);
          yield* finishBatchFixtureTurn(harness, threadId, firstDelivery);
          const second = harness.started[firstDelivery + 1]!.message;
          assert.equal(second.messageId, "message:long-agent");
          assert.isTrue(second.text.endsWith(prompt));
          assert.notInclude(second.text, fyi);
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect("rejects an FYI that cannot fit a delivery with its framing", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const name = "delivery-tier-fyi-limit";
      const harness = yield* nextTurnSelectionHarness(name);
      yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const threadId = yield* harness.createThread;
        const send = (id: string, text: string) =>
          threads.sendToThread({
            projectId: ProjectId.make(`project:${name}`),
            threadId,
            commandId: CommandId.make(id),
            messageId: MessageId.make(id),
            text,
            attachments: [],
            createdBy: "agent",
            creationSource: "mcp",
            senderThreadId: ThreadId.make("thread:fyi-author"),
            mode: "auto",
            inboxOnly: true,
          });
        const rejected = yield* Effect.flip(
          send("oversized-fyi", "a".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS)),
        );
        assert.equal(rejected._tag, "OrchestratorCommandRejectedError");
        assert.include("cause" in rejected ? rejected.cause : "", "adding FYI delivery details");
        assert.isUndefined((yield* engine.getThreadShell(threadId))?.agentInbox);

        const fits = "b".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS - 1000);
        yield* send("valid-fyi", fits);
        yield* sendBatchFixture(threadId, "Review the update", "user", true);
        yield* worker.drain();
        const input = harness.started[0]!.message.text;
        assert.include(input, fits);
        assert.isAtMost(input.length, PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
        assert.isTrue(input.endsWith("Review the update"));
      }).pipe(Effect.provide(harness.layer));
    }),
  ),
);

it.effect("records a legacy oversized FYI as undelivered and advances the trigger", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const name = "delivery-tier-legacy-fyi-limit";
      const harness = yield* nextTurnSelectionHarness(name);
      yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const threadId = yield* harness.createThread;
        const fyi = yield* threads.sendToThread({
          projectId: ProjectId.make(`project:${name}`),
          threadId,
          commandId: CommandId.make("send:legacy-fyi"),
          messageId: MessageId.make("message:legacy-fyi"),
          text: "Original update",
          attachments: [],
          createdBy: "agent",
          creationSource: "mcp",
          senderThreadId: ThreadId.make("thread:fyi-author"),
          mode: "auto",
          inboxOnly: true,
        });
        const now = yield* DateTime.now;
        yield* sink.write({
          events: [
            {
              id: EventId.make("event:legacy-fyi"),
              type: "message.updated",
              threadId,
              runId: fyi.run.id,
              occurredAt: now,
              payload: { ...fyi.message, text: "a".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS) },
            },
          ],
        });
        const next = "Continue to the next task";
        const received = yield* engine.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.userMessageId === MessageId.make(`message:${next}`) &&
              event.payload.status === "starting",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* sendBatchFixture(threadId, next, "user", true);
        yield* worker.drain();
        yield* Fiber.join(received);
        yield* worker.drain();
        const projection = yield* engine.getThreadProjection(threadId);
        assert.equal(projection.runs.find(({ id }) => id === fyi.run.id)?.status, "failed");
        assert.include(harness.started[0]!.message.text, next);
        assert.notInclude(harness.started[0]!.message.text, "a".repeat(100));
        assert.isTrue(projection.turnItems.some((item) => item.title === "Message is too long"));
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

it.effect.each(["normal", "overflow"] as const)(
  "clears a withdrawn reporting FYI when its owner sends the next prompt (%s)",
  (size) =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* nextTurnSelectionHarness("withdrawn-inbox-fyi");
        yield* Effect.gen(function* () {
          const engine = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* harness.createThread;
          const messageId = MessageId.make("message:report-to:withdrawn-fyi");
          const reporterId = yield* queueReportingNotice(
            threadId,
            messageId,
            "Withdrawn FYI",
            true,
          );
          assert.equal((yield* engine.getThreadShell(threadId))?.agentInbox?.count, 1);
          yield* engine.dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make("clear:withdrawn-inbox-fyi"),
            threadId: reporterId,
            reportTo: null,
          });
          yield* engine.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("send:after-withdrawal"),
            messageId: MessageId.make("message:after-withdrawal"),
            threadId,
            text:
              size === "normal" ? "Next prompt" : "x".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS),
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          assert.lengthOf(harness.started, 1);
          assert.equal(harness.started[0]?.message.messageId, "message:after-withdrawal");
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
        const endsBeforeAcceptance = (turn: ProviderAdapter.ProviderAdapterV2TurnInput) => {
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

// regression: #33454 a steer that restarts a completion wake run left its cohort claimed forever
const startCompletionWake = Effect.fn("startCompletionWake")(function* (
  harness: Pick<
    Effect.Success<ReturnType<typeof nextTurnSelectionHarness>>,
    "events" | "started" | "startFirstTurn"
  >,
  userRunBeforeWake = false,
  batchLead?: MessageId,
  rejectBatch = false,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
  const sink = yield* EventSink.EventSinkV2;
  const threadId = yield* harness.startFirstTurn;
  const watchRun = (runId: string, status: string) =>
    orchestrator.streamDomainEvents.pipe(
      Stream.filter(
        (event) =>
          event.type === "run.updated" &&
          event.payload.id === runId &&
          event.payload.status === status,
      ),
      Stream.take(1),
      Stream.runDrain,
      Effect.forkScoped,
    );
  const watchTurnRunning = (ordinal: number) =>
    orchestrator.streamDomainEvents.pipe(
      Stream.filter(
        (event) =>
          event.type === "provider-turn.updated" &&
          event.payload.status === "running" &&
          event.payload.ordinal === ordinal,
      ),
      Stream.take(1),
      Stream.runDrain,
      Effect.forkScoped,
    );
  const finishTurn = (turn: ProviderAdapter.ProviderAdapterV2TurnInput) =>
    Effect.gen(function* () {
      const providerTurn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns.find(
        (candidate) => candidate.runAttemptId === turn.attemptId,
      )!;
      const settled = yield* watchRun(turn.runId, "completed");
      yield* Queue.offer(harness.events, {
        type: "provider_turn.updated",
        driver,
        providerTurn: {
          ...providerTurn,
          status: "completed",
          completedAt: yield* DateTime.now,
        },
      });
      yield* Queue.offer(harness.events, {
        type: "turn.terminal",
        driver,
        providerThreadId: providerTurn.providerThreadId,
        providerTurnId: providerTurn.id,
        runOrdinal: turn.runOrdinal,
        status: "completed",
        failure: null,
        threadDisposition: "reusable",
      });
      yield* Fiber.join(settled);
      yield* worker.drain();
    });

  const origin = harness.started[0]!;
  const firstTaskId = NodeId.make("task:steered-wake-first");
  const siblingTaskId = NodeId.make("task:steered-wake-sibling");
  const now = yield* DateTime.now;
  yield* sink.write({
    events: [firstTaskId, siblingTaskId].map((taskId) => ({
      id: EventId.make(`event:seed:${taskId}`),
      type: "subagent.updated" as const,
      threadId,
      runId: origin.runId,
      nodeId: taskId,
      occurredAt: now,
      payload: {
        id: taskId,
        threadId,
        runId: origin.runId,
        parentNodeId: origin.rootNodeId,
        origin: "app_owned" as const,
        createdBy: "agent" as const,
        driver,
        providerInstanceId: instanceId,
        providerThreadId: null,
        childThreadId: null,
        remoteChild: {
          environmentId: EnvironmentId.make("environment:box"),
          threadId: ThreadId.make(`thread:remote:${taskId}`),
          label: "box",
        },
        nativeTaskRef: null,
        prompt: "Do background work",
        title: null,
        model: null,
        completionWake: "always" as const,
        completionDelivery: { state: "pending" as const, observedByRunId: null },
        status: "running" as const,
        result: null,
        startedAt: now,
        completedAt: null,
        updatedAt: now,
      },
    })),
  });
  yield* finishTurn(origin);
  // The wake queues behind a user run that started after the origin run finished.
  if (userRunBeforeWake) {
    const userRunning = yield* watchTurnRunning(2);
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("command:user-run"),
      threadId,
      messageId: MessageId.make("message:user-run"),
      text: "unrelated question",
      attachments: [],
      modelSelection: runSelection,
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    yield* worker.drain();
    yield* Fiber.join(userRunning);
  }

  const completeTask = (taskId: NodeId) =>
    orchestrator.dispatch({
      type: "delegated_task.remote.complete",
      commandId: CommandId.make(`command:remote-complete:${taskId}`),
      parentThreadId: threadId,
      taskId,
      status: "completed",
      result: `${taskId} finished`,
      stoppedThere: "ran-out",
    });
  const batchReporterId =
    batchLead === undefined
      ? undefined
      : yield* queueReportingNotice(threadId, batchLead, "A reporting thread finished.");
  yield* completeTask(firstTaskId);
  const firstDelivery = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
    (run) => run.id === origin.runId,
  )!.delegatedCompletion!.delivery!;
  assert.deepEqual(firstDelivery.taskIds, [firstTaskId]);
  yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make("command:first-wake"),
    threadId,
    messageId: firstDelivery.messageId,
    text: "Delegated task completed",
    attachments: [],
    modelSelection: runSelection,
    dispatchMode: { type: "queue_after_active" },
    delegatedCompletion: {
      parentRunId: origin.runId,
      generation: firstDelivery.generation,
      taskIds: firstDelivery.taskIds,
    },
    createdBy: "agent",
    creationSource: "server",
  });
  const wakeOrdinal = userRunBeforeWake ? 3 : 2;
  const wakeRunning = rejectBatch ? undefined : yield* watchTurnRunning(wakeOrdinal);
  if (userRunBeforeWake) yield* finishTurn(harness.started[1]!);
  yield* orchestrator.resumeQueuedRuns;
  yield* worker.drain();
  if (wakeRunning !== undefined) yield* Fiber.join(wakeRunning);
  const wake = harness.started[wakeOrdinal - 1]!;
  assert.equal(wake.message.messageId, batchLead ?? firstDelivery.messageId);
  if (userRunBeforeWake && !rejectBatch) {
    // The wake's run holds a compaction, so the origin run's records are older than the window.
    const compactedAt = yield* DateTime.now;
    yield* sink.write({
      events: [
        {
          id: EventId.make("event:wake-compaction"),
          type: "turn-item.updated" as const,
          threadId,
          runId: wake.runId,
          nodeId: wake.rootNodeId,
          occurredAt: compactedAt,
          payload: {
            id: TurnItemId.make("item:wake-compaction"),
            threadId,
            runId: wake.runId,
            nodeId: wake.rootNodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1_000,
            status: "completed" as const,
            title: null,
            startedAt: compactedAt,
            completedAt: compactedAt,
            updatedAt: compactedAt,
            type: "compaction" as const,
            driver,
          },
        },
      ],
    });
  }

  return {
    threadId,
    origin,
    wake,
    wakeOrdinal,
    firstTaskId,
    siblingTaskId,
    watchRun,
    watchTurnRunning,
    finishTurn,
    completeTask,
    firstDelivery,
    batchReporterId,
  };
});

const restartCompletionWake = Effect.fn("restartCompletionWake")(function* (
  harness: Parameters<typeof startCompletionWake>[0],
  siblingFinishesFirst: boolean,
  userRunBeforeWake = false,
  intentNamesTarget = false,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
  const {
    threadId,
    origin,
    wake,
    wakeOrdinal,
    firstTaskId,
    siblingTaskId,
    watchRun,
    watchTurnRunning,
    finishTurn,
    completeTask,
  } = yield* startCompletionWake(harness, userRunBeforeWake);

  if (siblingFinishesFirst) {
    yield* completeTask(siblingTaskId);
  }

  // The provider cannot steer natively, so the steer restarts the wake run.
  const steeredRunning = yield* watchTurnRunning(wakeOrdinal + 1);
  yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make("command:steer-wake"),
    threadId,
    messageId: MessageId.make("message:steer-wake"),
    text: "also check the logs",
    attachments: [],
    modelSelection: runSelection,
    ...(intentNamesTarget
      ? { dispatchMode: { type: "start_immediately" as const }, deliveryIntent: "restart" as const }
      : { dispatchMode: { type: "steer_active" as const, targetRunId: wake.runId } }),
    createdBy: "user",
    creationSource: "web",
  });
  yield* worker.drain();
  yield* Fiber.join(steeredRunning);
  const steered = harness.started[wakeOrdinal]!;
  assert.equal(steered.runId, wake.runId);
  assert.equal(
    (yield* orchestrator.getThreadProjection(threadId)).attempts.find(
      (attempt) => attempt.id === steered.attemptId,
    )?.reason,
    "steering_restart",
  );
  return {
    threadId,
    origin,
    wake,
    steered,
    firstTaskId,
    siblingTaskId,
    watchRun,
    finishTurn,
    completeTask,
  };
});

it.effect.each(["live", "restart", "accepted before restart", "rejected"] as const)(
  "settles a delegated completion that joined a report turn (%s)",
  (path) =>
    Effect.gen(function* () {
      const harness = yield* nextTurnSelectionHarness("joined-delegated-completion", {
        canSteer: false,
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
            Effect.provide(IdAllocator.layer),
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
      }).pipe(Effect.provide(Layer.merge(store, harness.layer)));
    }),
);

it.effect("wakes the parent for a sibling result after a steer restarts the completion wake", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const harness = yield* nextTurnSelectionHarness("steered-completion-wake", {
        canRestart: true,
        canSteer: false,
      });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const {
          threadId,
          origin,
          wake,
          steered,
          firstTaskId,
          siblingTaskId,
          watchRun,
          finishTurn,
          completeTask,
        } = yield* restartCompletionWake(harness, false);

        // A follow-up queued behind the wake starts once the terminal-run listener has settled it.
        const followUp = MessageId.make("message:follow-up");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("command:follow-up"),
          threadId,
          messageId: followUp,
          text: "follow up",
          attachments: [],
          modelSelection: runSelection,
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        const followUpRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.userMessageId === followUp,
        )!;
        const followUpStarted = yield* watchRun(followUpRun.id, "starting");
        yield* finishTurn(steered);
        yield* Fiber.join(followUpStarted);
        assert.equal(
          (yield* orchestrator.getThreadProjection(threadId)).runs.find(
            (run) => run.id === wake.runId,
          )?.status,
          "completed",
        );

        yield* completeTask(siblingTaskId);
        const final = yield* orchestrator.getThreadProjection(threadId);
        const tasks = new Map(
          final.subagents.map((task) => [task.id, task.completionDelivery?.state]),
        );
        assert.deepInclude(
          final.runs.find((run) => run.id === origin.runId)?.delegatedCompletion?.delivery ?? {},
          { generation: 2, taskIds: [siblingTaskId] },
          "the sibling finished after the steered wake but no new completion wake was reserved",
        );
        assert.equal(tasks.get(siblingTaskId), "claimed");
        assert.equal(
          tasks.get(firstTaskId),
          "delivered",
          "the steered wake run's own task stays claimed after that run completed",
        );
      }).pipe(Effect.provide(harness.layer));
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
          { canRestart: true, canSteer: false },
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
          }) satisfies ProviderAdapter.ProviderAdapterV2Event;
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

it.effect.each(["auto", "deferred", "promote-edited"] as const)(
  "rejects expanded steering input before commit: %s",
  (delivery) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, steered, interrupted, layer, startFirstTurn } =
          yield* nextTurnSelectionHarness(`oversized-steer-${delivery}`, { canRestart: true });
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const outbox = yield* EffectOutbox.EffectOutboxV2;
          const sink = yield* EventSink.EventSinkV2;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          const citation = serializeAssistantCitation({
            version: 1,
            environmentId: EnvironmentId.make("env"),
            threadId,
            messageId: MessageId.make("assistant"),
            text: "\u0001".repeat(8_000),
            start: 0,
            end: 8_000,
            prefix: "",
            suffix: "",
          });
          const text = `${"x".repeat(80_000)}${citation}`;
          // Context excerpts are not part of the limit, matching the web composer's check.
          const largeContextText =
            "Read [one](t3-context://v1/terminal/one) and [two](t3-context://v1/terminal/two)";
          const context = {
            version: 1 as const,
            records: (["one", "two"] as const).map((id) => ({
              version: 1 as const,
              kind: "terminal" as const,
              contextId: ComposerContextId.make(id),
              label: id,
              terminalId: "terminal",
              terminalLabel: "Terminal",
              lineStart: 1,
              lineEnd: 1,
              text: "y".repeat(COMPOSER_CONTEXT_TERMINAL_TEXT_MAX_CHARS),
            })),
          };
          assert.isBelow(text.length, PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
          assert.isAbove(
            expandAssistantCitationsForProvider(text).length,
            PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
          );
          assert.isAbove(
            projectComposerContextForProvider({
              text: largeContextText,
              records: context.records,
            }).length,
            PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
          );
          if (delivery === "deferred") {
            const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
            yield* sink.write({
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
          const commandId = CommandId.make("oversized-steer");
          let command: Parameters<typeof orchestrator.dispatch>[0] = {
            type: "message.dispatch",
            commandId,
            threadId,
            messageId: MessageId.make("oversized"),
            text,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            deliveryIntent: delivery === "deferred" ? "steer" : "auto",
            createdBy: "user",
            creationSource: "mobile",
          };
          if (delivery === "promote-edited") {
            yield* orchestrator.dispatch({
              ...command,
              commandId: CommandId.make("queue"),
              text: "Initially valid queued message",
              dispatchMode: { type: "queue_after_active" },
              deliveryIntent: undefined,
            });
            const queued = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
              (run) => run.status === "queued",
            )!;
            yield* orchestrator.dispatch({
              type: "queued-run.edit",
              commandId: CommandId.make("edit"),
              threadId,
              runId: queued.id,
              text,
            });
            command = {
              type: "queued-message.promote-to-steer",
              commandId,
              threadId,
              queuedRunId: queued.id,
              targetRunId: first.runId,
            };
          }
          const before = yield* orchestrator.getThreadProjection(threadId);
          const sequence = yield* orchestrator.getThreadEventSequence(threadId);
          const error = yield* orchestrator.dispatch(command).pipe(Effect.flip);
          assert.instanceOf(error, Orchestrator.OrchestratorCommandRejectedError);
          assert.equal(
            userFacingDispatchErrorMessage(error),
            `Message exceeds 120,000 characters after expanding quotes (it has ${expandAssistantCitationsForProvider(text).length.toLocaleString("en-US")}). Shorten it and try again.`,
          );
          assert.deepEqual(yield* outbox.listByCommandId(commandId), []);
          assert.deepEqual(yield* sink.readByCommandId({ commandId }).pipe(Stream.runCollect), []);
          yield* worker.drain();
          assert.equal(yield* orchestrator.getThreadEventSequence(threadId), sequence);
          assert.deepEqual(yield* orchestrator.getThreadProjection(threadId), before);
          assert.deepEqual(steered, []);
          assert.deepEqual(interrupted, []);
          assert.lengthOf(started, 1);
          if (delivery === "auto") {
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("large-context-steer"),
              threadId,
              messageId: MessageId.make("large-context"),
              text: largeContextText,
              context,
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              deliveryIntent: "auto",
              createdBy: "user",
              creationSource: "mobile",
            });
            yield* worker.drain();
            assert.lengthOf(steered, 1);
          }
        }).pipe(Effect.provide(layer));
      }),
    ),
);

it.effect.each(["queue_after_active", "start_immediately"] as const)(
  "rejects an over-limit message from a workflow before commit: %s",
  (dispatchMode) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `oversized-system-${dispatchMode}`,
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const before = yield* orchestrator.getThreadProjection(threadId);
          const error = yield* orchestrator
            .dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("oversized-system"),
              threadId,
              messageId: MessageId.make("oversized-system"),
              text: "x".repeat(PROVIDER_SEND_TURN_MAX_INPUT_CHARS + 30_000),
              attachments: [],
              dispatchMode: { type: dispatchMode },
              createdBy: "system",
              creationSource: "server",
            })
            .pipe(Effect.flip);
          assert.instanceOf(error, Orchestrator.OrchestratorCommandRejectedError);
          yield* worker.drain();
          assert.deepEqual(yield* orchestrator.getThreadProjection(threadId), before);
          assert.lengthOf(started, 1);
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

it.effect.each([
  { label: "steered into the last turn starts from its checkpoint", steered: true },
  { label: "removed from the queue snapshots the workspace", steered: false },
])("a turn after a queued message $label", ({ steered }) =>
  Effect.gen(function* () {
    const { cwd, events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
      `baseline-after-queued-${steered}`,
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      const send = (
        name: string,
        dispatchMode: { readonly type: "queue_after_active" | "start_immediately" },
      ) =>
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(name),
          threadId,
          messageId: MessageId.make(`message:${name}`),
          text: name,
          attachments: [],
          modelSelection: runSelection,
          dispatchMode,
          createdBy: "user",
          creationSource: "web",
        });
      yield* send("queued", { type: "queue_after_active" });
      const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.status === "queued",
      )!;
      yield* orchestrator.dispatch(
        steered
          ? {
              type: "queued-message.promote-to-steer",
              commandId: CommandId.make("promote"),
              threadId,
              queuedRunId: queuedRun.id,
              targetRunId: started[0]!.runId,
            }
          : {
              type: "queued-run.cancel",
              commandId: CommandId.make("remove"),
              threadId,
              runId: queuedRun.id,
            },
      );
      yield* worker.drain();
      const completed = yield* orchestrator.streamDomainEvents.pipe(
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
      const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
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
      yield* Fiber.join(completed);
      yield* worker.drain();
      yield* send("next", { type: "start_immediately" });
      yield* worker.drain();

      const end = (yield* orchestrator.getThreadProjection(threadId)).checkpoints.find(
        (checkpoint) => checkpoint.runId === started[0]!.runId,
      )!;
      // --verify prints a commit only when the ref resolves to one.
      const commitOf = (ref: string) =>
        ChildProcessSpawner.ChildProcessSpawner.use((spawner) =>
          spawner.string(
            ChildProcess.make("git", ["rev-parse", "--verify", `${ref}^{commit}`], { cwd }),
          ),
        ).pipe(Effect.provide(NodeServices.layer));
      const baselineRef = `${end.ref.slice(0, end.ref.lastIndexOf("/"))}/${queuedRun.ordinal}`;
      const [baseline, source] = [yield* commitOf(baselineRef), yield* commitOf(end.ref)];
      assert.match(baseline, /^[0-9a-f]{40,64}\n$/);
      assert.match(source, /^[0-9a-f]{40,64}\n$/);
      assert.strictEqual(baseline === source, steered);
    }).pipe(Effect.provide(layer));
  }),
);

it.effect("steers a promoted scheduled delivery with the thread's current selection", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "promote-scheduled-selection",
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        // Bound scheduled tasks send like ScheduledTaskService: no model of their own.
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("scheduled"),
          threadId,
          messageId: MessageId.make("message:scheduled"),
          scheduledTaskId: ScheduledTaskId.make("task:scheduled"),
          text: "scheduled",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });
        const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.status === "queued",
        )!;
        assert.deepEqual(queuedRun.modelSelection, runSelection);
        yield* orchestrator.dispatch({
          type: "thread.model-selection.set",
          commandId: CommandId.make("select-composer"),
          threadId,
          modelSelection: composerSelection,
        });
        yield* orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("promote"),
          threadId,
          queuedRunId: queuedRun.id,
          targetRunId: started[0]!.runId,
        });
        yield* worker.drain();

        const projection = yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(steered, [
          '[T3 Code: scheduled task "task:scheduled" sent this prompt, not the user typing in this chat.]\n\nscheduled',
        ]);
        assert.deepEqual(projection.thread.modelSelection, composerSelection);
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("steers a deferred agent message on a pick made while it waited", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, steered, steeredSelections, layer, startFirstTurn, events } =
        yield* nextTurnSelectionHarness("deferred-agent-steer-selection");
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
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
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("agent-steer"),
          threadId,
          messageId: MessageId.make("message:agent-steer"),
          text: "agent steer",
          attachments: [],
          dispatchMode: { type: "steer_active", targetRunId: started[0]!.runId },
          createdBy: "agent",
          creationSource: "mcp",
        });
        const deferred = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.status === "queued",
        )!;
        assert.equal(deferred.steerWhenReadyRunId, started[0]!.runId);
        yield* orchestrator.dispatch({
          type: "thread.model-selection.set",
          commandId: CommandId.make("select-composer"),
          threadId,
          modelSelection: composerSelection,
        });
        const promoted = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === deferred.id &&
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
        assert.deepEqual(steeredSelections, [composerSelection]);
        assert.deepEqual(
          (yield* orchestrator.getThreadProjection(threadId)).thread.modelSelection,
          composerSelection,
        );
      }).pipe(Effect.provide(layer));
    }),
  ),
);

const claudeSelection = {
  instanceId: ProviderInstanceId.make("claudeAgent"),
  model: "claude-test",
};

const claudeAdapter: ProviderAdapter.ProviderAdapterV2["Service"] = {
  instanceId: claudeSelection.instanceId,
  driver: ProviderDriverKind.make("claudeAgent"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("the Claude instance never starts a turn here"),
};

// Queues a scheduled delivery behind the Codex turn, stops that turn (Stop holds the queue), then
// switches the thread to Claude: a thread changes instance only while no run is active.
const scheduledDeliveryAfterClaudeSwitch = (name: string, text: string) =>
  Effect.gen(function* () {
    const harness = yield* nextTurnSelectionHarness(name, {
      canRestart: false,
      canSteer: true,
      interruptTurn: Effect.void,
      steeringAcceptsAttachments: true,
      nativeGoals: undefined,
      extraAdapters: [claudeAdapter],
    });
    const queueAndSwitch = Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = yield* harness.startFirstTurn;
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("scheduled"),
        threadId,
        messageId: MessageId.make("message:scheduled"),
        scheduledTaskId: ScheduledTaskId.make("task:scheduled"),
        text,
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "user",
        creationSource: "web",
      });
      const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.status === "queued",
      )!;
      assert.equal(queuedRun.providerInstanceId, instanceId);
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const first = harness.started[0]!;
      yield* orchestrator.dispatch({
        type: "run.interrupt",
        commandId: CommandId.make("stop"),
        threadId,
        runId: first.runId,
        holdQueue: true,
      });
      yield* worker.drain();
      const stopped = (yield* orchestrator.getThreadProjection(threadId)).runs;
      assert.equal(stopped.find((run) => run.id === first.runId)?.status, "interrupted");
      const held = stopped.find((run) => run.id === queuedRun.id);
      assert.equal(held?.status, "queued");
      assert.isTrue(held?.queueHeld);
      yield* orchestrator.dispatch({
        type: "thread.model-selection.set",
        commandId: CommandId.make("select-claude"),
        threadId,
        modelSelection: claudeSelection,
      });
      return { threadId, queuedRun };
    });
    return { ...harness, queueAndSwitch };
  });

it.effect("checks an edited scheduled /goal against the thread's current provider", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { layer, queueAndSwitch } = yield* scheduledDeliveryAfterClaudeSwitch(
        "edit-scheduled-goal",
        "scheduled",
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const { threadId, queuedRun } = yield* queueAndSwitch;
        const editError = yield* orchestrator
          .dispatch({
            type: "queued-run.edit",
            commandId: CommandId.make("edit"),
            threadId,
            runId: queuedRun.id,
            text: "/goal pause",
          })
          .pipe(Effect.flip);

        assert.match(String(editError.cause), /Claude goals cannot be paused or resumed/);
        assert.equal(
          (yield* orchestrator.getThreadProjection(threadId)).messages.find(
            (message) => message.id === queuedRun.userMessageId,
          )?.text,
          "scheduled",
        );
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect("checks a queued scheduled /goal against the thread's current provider at start", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, layer, queueAndSwitch } = yield* scheduledDeliveryAfterClaudeSwitch(
        "start-scheduled-goal",
        "/goal pause",
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const { threadId, queuedRun } = yield* queueAndSwitch;
        yield* orchestrator.dispatch({
          type: "queue.resume",
          commandId: CommandId.make("resume"),
          threadId,
        });
        yield* orchestrator.resumeQueuedRuns;
        yield* worker.drain();

        const projection = yield* orchestrator.getThreadProjection(threadId);
        const failure = projection.turnItems.find(
          (item) => item.type === "error" && item.runId === queuedRun.id,
        );
        assert.equal(started.length, 1);
        assert.equal(projection.runs.find((run) => run.id === queuedRun.id)?.status, "failed");
        assert.equal(
          failure?.type === "error" ? failure.failure.code : null,
          "queued_start_failed",
        );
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

// regression: #32891 a restart that arrives after the turn ended is lost
it.effect.each([
  { status: "completed", settled: true },
  { status: "completed", settled: false },
  { status: "interrupted", settled: true },
  { status: "interrupted", settled: false },
  { status: "cancelled", settled: false },
] as const)(
  "starts a restart that missed the turn ($status, run settled: $settled) as a new turn",
  ({ status, settled: runSettled }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { events, started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          `restart-after-${status}-${runSettled ? "settled" : "unsettled"}`,
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          const first = started[0]!;
          const turn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
          const turnEnded = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "provider-turn.updated" &&
                event.payload.id === turn.id &&
                event.payload.status === status,
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          yield* Queue.offer(events, {
            type: "provider_turn.updated",
            driver,
            providerTurn: { ...turn, status, completedAt: yield* DateTime.now },
          });
          yield* Fiber.join(turnEnded);
          const settleRun = Effect.gen(function* () {
            const settled = yield* orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "run.updated" &&
                  event.payload.id === first.runId &&
                  event.payload.status !== "running",
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped,
            );
            yield* Queue.offer(events, {
              type: "turn.terminal",
              driver,
              providerThreadId: turn.providerThreadId,
              providerTurnId: turn.id,
              runOrdinal: first.runOrdinal,
              status,
              failure: null,
              threadDisposition: "reusable",
            });
            yield* Fiber.join(settled);
            yield* worker.drain();
          });
          if (runSettled) yield* settleRun;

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
          if (!runSettled) {
            const restartLeftQueue = yield* orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "run.updated" &&
                  event.payload.userMessageId === "message:restart" &&
                  event.payload.status !== "queued",
              ),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped,
            );
            yield* settleRun;
            yield* Fiber.join(restartLeftQueue);
            yield* worker.drain();
          }

          assert.deepEqual(steered, []);
          assert.deepEqual(
            started.map((turn) => turn.message.text),
            ["first", "restart"],
          );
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

it.effect("queues a plain send behind the stopped queue and releases its hold", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "plain-send-after-stop",
        {
          beforeInterrupt: Deferred.succeed(entered, undefined).pipe(
            Effect.andThen(Deferred.await(release)),
          ),
        },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const send = (id: string, delivery: "queue" | "auto") =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(id),
            threadId,
            messageId: MessageId.make(`message:${id}`),
            text: id,
            attachments: [],
            modelSelection: runSelection,
            ...(delivery === "queue"
              ? { dispatchMode: { type: "queue_after_active" } }
              : { dispatchMode: { type: "start_immediately" }, deliveryIntent: "auto" }),
            createdBy: "user",
            creationSource: "web",
          });
        yield* send("queued", "queue");
        yield* orchestrator.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("stop"),
          threadId,
          runId: started[0]!.runId,
          holdQueue: true,
        });
        // The provider has not stopped yet, so a plain send still resolves to a steer.
        yield* send("sent", "auto");
        const stopping = yield* worker.drain().pipe(Effect.forkScoped);
        yield* Deferred.await(entered);

        const projection = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(started.length, 1);
        const queued = projection.runs
          .filter((run) => run.status === "queued")
          .sort((left, right) => (left.queuePosition ?? 0) - (right.queuePosition ?? 0));
        assert.deepEqual(
          queued.map(
            (run) => projection.messages.find((message) => message.id === run.userMessageId)?.text,
          ),
          ["queued", "sent"],
        );
        // The user sent it, so the queue they stopped runs again once the provider stops.
        assert.isFalse(queued.some((run) => run.queueHeld === true));
        yield* Deferred.succeed(release, undefined);
        yield* Fiber.join(stopping);
        yield* worker.drain();
        assert.deepEqual(steered, []);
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

it.effect("Claude claims a shared passive entry ahead of its Now prompt at a tool boundary", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const harness = yield* nextTurnSelectionHarness("active-passive-claude", {
        providerDriver: ProviderDriverKind.make("claudeAgent"),
        settingsLayer: claudeSteerSettings("toolBoundary"),
      });
      yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const threadId = yield* harness.startFirstTurn;
        const send = (text: string, inboxOnly?: true) =>
          threads.sendToThread({
            projectId: ProjectId.make("project:active-passive-claude"),
            commandId: CommandId.make(`send:${text}`),
            messageId: MessageId.make(`message:${text}`),
            threadId,
            text,
            attachments: [],
            senderThreadId: ThreadId.make("thread:reporter"),
            mode: "auto",
            createdBy: "agent",
            creationSource: "mcp",
            ...(inboxOnly === undefined ? {} : { inboxOnly }),
          });
        yield* send("First passive detail.", true);
        yield* send("Another passive detail.", true);
        yield* send("Now use those details.");
        yield* send("This later update arrives after Now.", true);
        const first = harness.started[0]!;
        const offers = yield* offerAtToolBoundary(threadId, first.runId);
        const groups = groupAgentReportOffers(offers);
        assert.lengthOf(groups, 1);
        const blocks = groups[0]!.blocks!;
        assert.lengthOf(blocks, 2);
        assert.include(blocks[0], "First passive detail.");
        assert.include(blocks[0], "Another passive detail.");
        assert.include(blocks[1], "Now use those details.");
        yield* receiveAtToolBoundary(threadId, first.runId, groups[0]!.offers);
        const received = (yield* engine.getThreadProjection(threadId)).turnItems
          .filter((item) => item.runId === first.runId)
          .flatMap<number | MessageId | undefined>((item) =>
            item.type === "notification" && item.source.kind === "agent_fyi"
              ? [item.fyiCount]
              : item.type === "user_message" && item.messageId === "message:Now use those details."
                ? [item.messageId]
                : [],
          );
        assert.deepEqual(received, [2, MessageId.make("message:Now use those details.")]);
        const later = yield* offerAtToolBoundary(threadId, first.runId);
        assert.deepEqual(
          later.map(({ text }) => text),
          ["This later update arrives after Now."],
        );
        yield* receiveAtToolBoundary(threadId, first.runId, later);
        assert.deepEqual(yield* offerAtToolBoundary(threadId, first.runId), []);
      }).pipe(Effect.provide(harness.layer));
    }),
  ),
);

it.effect.each(["bulk", "individual", "receipt", "hold", "restart", "timeout"] as const)(
  "keeps Queue behind claimed Codex FYI and Now input through $0 settlement after completion",
  (settlement) =>
    Effect.scoped(
      Effect.gen(function* () {
        const name = "codex-stale-boundary-before-queue";
        const harness = yield* nextTurnSelectionHarness(name);
        yield* Effect.gen(function* () {
          const engine = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
          const threadId = yield* harness.startFirstTurn;
          const runId = harness.started[0]!.runId;
          const send = (text: string, mode: "queue" | "auto", inboxOnly?: true) =>
            threads.sendToThread({
              projectId: ProjectId.make(`project:${name}`),
              commandId: CommandId.make(`send:${text}`),
              messageId: MessageId.make(`message:${text}`),
              threadId,
              text,
              attachments: [],
              senderThreadId: ThreadId.make("thread:reporter"),
              mode,
              createdBy: "agent",
              creationSource: "mcp",
              ...(inboxOnly === undefined ? {} : { inboxOnly }),
            });
          const older = yield* send("Older Queue", "queue");
          yield* send("Earlier FYI", "auto", true);
          yield* send("Now input", "auto");
          const offers = yield* offerAtToolBoundary(threadId, runId);
          assert.deepEqual(
            offers.map(({ text }) => text),
            ["Earlier FYI", "Now input"],
          );
          yield* finishBatchFixtureTurn(harness, threadId, 0);
          assert.lengthOf(harness.started, 1, "Queue must wait for the open offers");

          yield* send("New Queue", "queue");
          const blockedSelection = yield* engine
            .dispatch({
              type: "queued-run.start",
              commandId: CommandId.make("start-selected-while-fenced"),
              threadId,
              runId: older.run.id,
            })
            .pipe(Effect.flip);
          assert.instanceOf(blockedSelection, Orchestrator.OrchestratorCommandRejectedError);
          assert.include(
            String("cause" in blockedSelection ? blockedSelection.cause : undefined),
            "try Send now again",
          );
          if (settlement === "restart") {
            yield* engine.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("restart-while-fenced"),
              messageId: MessageId.make("message:Restart input"),
              threadId,
              text: "Restart input",
              attachments: [],
              dispatchMode: { type: "restart_active", targetRunId: runId },
              createdBy: "agent",
              creationSource: "mcp",
            });
          }
          yield* worker.drain();
          assert.lengthOf(harness.started, 1, "New sends must respect the same fence");

          if (settlement === "bulk" || settlement === "restart") {
            yield* requests.withdrawAgentMessages!({ threadId, runId, offers });
          } else if (settlement === "timeout") {
            yield* requests.abandonAgentMessages!({
              threadId,
              runId,
              offers,
              error: "Steer timed out",
            });
          } else {
            yield* requests.withdrawAgentMessages!({ threadId, runId, offers: [offers[0]!] });
            yield* worker.drain();
            assert.lengthOf(harness.started, 1, "Queue must wait for the last open offer");
            const last = { threadId, runId, offers: [offers[1]!] };
            if (settlement === "hold") yield* requests.abandonAgentMessages!(last);
            else if (settlement === "receipt") yield* requests.acknowledgeAgentMessages!(last);
            else yield* requests.withdrawAgentMessages!(last);
          }
          yield* worker.drain();
          const resumed = harness.started[1];
          if (settlement === "timeout") {
            assert.equal(resumed?.message.messageId, "message:Older Queue");
            const { runs } = yield* engine.getThreadProjection(threadId);
            for (const { queuedRunId } of offers) {
              const held = runs.find(({ id }) => id === queuedRunId);
              assert.isTrue(held?.deliveryUncertain);
              assert.isUndefined(held?.boundaryOffer);
            }
          } else if (settlement === "receipt" || settlement === "hold") {
            assert.notInclude(resumed?.message.text, "Earlier FYI");
            assert.equal(resumed?.message.messageId, "message:Older Queue");
            const now = (yield* engine.getThreadProjection(threadId)).runs.find(
              ({ userMessageId }) => userMessageId === "message:Now input",
            );
            if (settlement === "hold") assert.isTrue(now?.deliveryUncertain);
            else assert.equal(now?.status, "cancelled");
          } else {
            assert.equal(
              resumed?.message.messageId,
              settlement === "restart" ? "message:Restart input" : "message:Now input",
            );
            assert.include(resumed?.message.text, "Earlier FYI");
            assert.notInclude(resumed?.message.text, "Older Queue");
            assert.notInclude(resumed?.message.text, "New Queue");
            yield* finishBatchFixtureTurn(harness, threadId, 1);
            if (settlement === "restart") {
              assert.equal(harness.started[2]?.message.messageId, "message:Now input");
              yield* finishBatchFixtureTurn(harness, threadId, 2);
            }
            const queueIndex = settlement === "restart" ? 3 : 2;
            assert.equal(harness.started[queueIndex]?.message.messageId, "message:Older Queue");
            yield* finishBatchFixtureTurn(harness, threadId, queueIndex);
            assert.equal(harness.started[queueIndex + 1]?.message.messageId, "message:New Queue");
          }
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect("holds an open report offer on startup without a delivery receipt", () =>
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
      IdAllocator.layer,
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
      assert.include(abandoned, { status: "queued", queueHeld: true, deliveryUncertain: true });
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

const imageAttachment: ChatAttachment = {
  type: "image",
  id: "attachment-1",
  name: "screen.png",
  mimeType: "image/png",
  sizeBytes: 1,
};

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
  "delivers a Now update from $createdBy at the next Codex tool boundary",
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
          assert.equal(result.delivery, "queued");
          const offers = yield* offerAtToolBoundary(threadId, started[0]!.runId);
          assert.deepEqual(
            offers.map(({ text, createdBy }) => ({ text, createdBy })),
            [{ text: "progress update", createdBy }],
          );
          yield* receiveAtToolBoundary(threadId, started[0]!.runId, offers);
          assert.deepEqual(steered, []);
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

        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("legacy-native-steer"),
          threadId,
          messageId: MessageId.make("message:legacy-native-steer"),
          text: "progress update",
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
      const attempts: ProviderAdapter.ProviderAdapterV2TurnInput[] = [];
      const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "text-only-message-batch",
        {
          providerDriver: textDriver,
          rejectPrompt: (turn) => !accepted && turn.runOrdinal === 2,
          ...(recovering
            ? {
                replacementNativeThreadId: "recovered-native-thread",
                beforePrompt: (turn: ProviderAdapter.ProviderAdapterV2TurnInput) =>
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
            const refused = yield* orchestrator
              .dispatch({
                type: "queued-run.cancel",
                commandId: CommandId.make("cancel-offered"),
                threadId,
                runId: sent.run.id,
              })
              .pipe(Effect.flip);
            assert.equal(refused._tag, "OrchestratorCommandRejectedError");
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

          // Claude started the offer before stopping, so its late receipt joins the stopped turn.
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
          assert.include(second.message.text, "Try again.");
          assert.include(second.message.text, "progress update");
          assert.deepEqual(steered, []);
          assert.deepEqual(backgrounded, firstTurnSignals);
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
          assert.deepEqual(steered, atToolBoundary ? [] : ["queued"]);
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

it.effect.each([
  { steerDelivery: "toolBoundary", held: false },
  { steerDelivery: "upstream", held: false },
  { steerDelivery: "upstream", held: true },
] as const)(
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
                payload: {
                  ...queuedRun,
                  ...(held ? { queueHeld: true } : { delegatedTaskId: NodeId.make("node:task") }),
                },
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

it.effect(
  "ends the run as interrupted when the provider finishes before an accepted Stop reaches it",
  () =>
    Effect.gen(function* () {
      const interruptReached = yield* Deferred.make<void>();
      const releaseInterrupt = yield* Deferred.make<void>();
      const { events, started, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
        "stop-loses-to-completion",
        {
          beforeInterrupt: Deferred.succeed(interruptReached, undefined).pipe(
            Effect.andThen(Deferred.await(releaseInterrupt)),
          ),
        },
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        const first = started[0]!;
        yield* orchestrator.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("stop"),
          threadId,
          runId: first.runId,
        });
        const draining = yield* worker.drain().pipe(Effect.forkScoped);
        yield* Deferred.await(interruptReached);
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
        yield* Deferred.succeed(releaseInterrupt, undefined);
        yield* Fiber.join(draining);
        yield* worker.drain();

        const projection = yield* orchestrator.getThreadProjection(threadId);
        const run = projection.runs.find((candidate) => candidate.id === first.runId);
        assert.equal(run?.status, "interrupted");
        assert.isNotNull(run?.checkpointId);
        assert.deepEqual(
          projection.turnItems.flatMap((item) =>
            item.type === "run_interrupt_result" ? [item.message] : [],
          ),
          ["Stopped by user"],
        );
      }).pipe(Effect.provide(layer));
    }),
);

const goalHarness = Effect.fn("goalHarness")(function* (
  name: string,
  {
    activeSteeringInterruptsTools = false,
    nativeGoals,
  }: { activeSteeringInterruptsTools?: boolean; nativeGoals?: boolean | undefined } = {},
) {
  const harness = yield* nextTurnSelectionHarness(name, {
    activeSteeringInterruptsTools,
    nativeGoals,
  });
  const send = (
    id: string,
    text: string,
    delivery: "queue" | "auto" | "agent_auto" | "agent_steer",
    freshContext = false,
  ) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      if (delivery === "agent_auto" || delivery === "agent_steer") {
        return yield* (yield* ThreadManagement.ThreadManagementService).sendToThread({
          projectId: ProjectId.make(`project:${name}`),
          commandId: CommandId.make(id),
          threadId: ThreadId.make(`thread:${name}`),
          messageId: MessageId.make(`message:${id}`),
          text,
          attachments: [],
          mode: delivery === "agent_auto" ? "auto" : "steer",
          createdBy: "agent",
          creationSource: "mcp",
        });
      }
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(id),
        threadId: ThreadId.make(`thread:${name}`),
        messageId: MessageId.make(`message:${id}`),
        text,
        attachments: [],
        modelSelection: runSelection,
        ...(freshContext ? { freshContext } : {}),
        ...(delivery === "queue"
          ? { dispatchMode: { type: "queue_after_active" } }
          : { dispatchMode: { type: "start_immediately" }, deliveryIntent: "auto" }),
        createdBy: "user",
        creationSource: "web",
      });
    });
  const read = (threadId: ThreadId) =>
    Effect.gen(function* () {
      const projection = yield* (yield* Orchestrator.OrchestratorV2).getThreadProjection(threadId);
      const textOf = (run: (typeof projection.runs)[number]) =>
        projection.messages.find((message) => message.id === run.userMessageId)?.text;
      return {
        queue: projection.runs
          .filter((run) => run.status === "queued")
          .toSorted((left, right) => (left.queuePosition ?? 0) - (right.queuePosition ?? 0))
          .map(textOf),
        started: harness.started.map((turn) => turn.message.text),
        stopRequested: projection.turnItems.some(
          (item) =>
            item.type === "run_interrupt_request" && item.runId === harness.started[0]?.runId,
        ),
      };
    });
  return { ...harness, send, read };
});

it.effect.each([undefined, false, true])(
  "goal dispatch stops the active turn only with native support: %s",
  (nativeGoals) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { steered, layer, startFirstTurn, send, read } = yield* goalHarness("goal-steer", {
          nativeGoals,
        });
        yield* Effect.gen(function* () {
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* startFirstTurn;
          yield* send("queued", "queued", "queue");
          yield* send("goal", "/goal all tests pass", "auto");
          yield* worker.drain();

          assert.deepEqual(steered, []);
          assert.deepEqual(yield* read(threadId), {
            queue: nativeGoals === false ? ["queued", "/goal all tests pass"] : ["queued"],
            started: nativeGoals === false ? ["first"] : ["first", "/goal all tests pass"],
            stopRequested: nativeGoals !== false,
          });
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

it.effect("restarts by stopping the running turn when the provider cannot interrupt-restart", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { started, steered, layer, startFirstTurn, send, read } = yield* goalHarness(
        "restart-without-interrupt-restart",
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = yield* startFirstTurn;
        yield* send("queued", "queued", "queue");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("restart"),
          threadId,
          messageId: MessageId.make("message:restart"),
          text: "do this instead",
          attachments: [],
          modelSelection: runSelection,
          dispatchMode: { type: "restart_active", targetRunId: started[0]!.runId },
          createdBy: "agent",
          creationSource: "server",
        });
        yield* worker.drain();

        assert.deepEqual(steered, []);
        assert.deepEqual(yield* read(threadId), {
          queue: ["queued"],
          started: ["first", "do this instead"],
          stopRequested: true,
        });
      }).pipe(Effect.provide(layer));
    }),
  ),
);

it.effect.each(["restart", "steer"] as const)(
  "%s on an interrupt-restart provider delivers passive input before its prompt",
  (mode) =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* nextTurnSelectionHarness("restart-with-inbox", {
          canRestart: true,
          canSteer: mode === "restart",
        });
        yield* Effect.gen(function* () {
          const engine = yield* Orchestrator.OrchestratorV2;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threadId = yield* harness.startFirstTurn;
          const projectId = ProjectId.make("project:restart-with-inbox");
          const send = (
            text: string,
            mode: "auto" | "restart" | "steer" | "queue",
            inboxOnly?: true,
          ) =>
            threads.sendToThread({
              projectId,
              threadId,
              commandId: CommandId.make(`send:${text}`),
              messageId: MessageId.make(`message:${text}`),
              text,
              attachments: [],
              senderThreadId: ThreadId.make("thread:sender"),
              createdBy: "agent",
              creationSource: "mcp",
              mode,
              ...(inboxOnly === undefined ? {} : { inboxOnly }),
            });
          yield* send("Earlier FYI.", "auto", true);
          const waiting = yield* send("A waiting message.", mode === "restart" ? "auto" : "queue");
          const update = yield* send("Restart using the background checks.", mode);
          if (mode === "restart") assert.equal(update.delivery, "restarted");
          yield* worker.drain();
          const started = harness.started[1]!;
          assert.include(started.message.text, "Earlier FYI.");
          assert.isTrue(started.message.text.endsWith("Restart using the background checks."));
          assert.notInclude(started.message.text, "A waiting message.");
          const records = yield* engine.getThreadProjection(threadId);
          assert.equal(records.runs.find(({ id }) => id === waiting.run.id)?.status, "queued");
        }).pipe(Effect.provide(harness.layer));
      }),
    ),
);

it.effect.each(["auto", "restart"] as const)(
  "starts an idle %s ahead of an older held queue",
  (mode) =>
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
              (event) =>
                event.type === "provider-turn.updated" && event.payload.status === "running",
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
            deliveryIntent: mode,
            ...(mode === "auto" ? { nowDelivery: true } : {}),
            createdBy: "agent",
            creationSource: "mcp",
          });
          yield* worker.drain();
          assert.lengthOf(started, 2, "the held queue must not strand the send on an idle thread");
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

it.effect("replays an accepted steer after its target turn completes", () =>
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
        mode: "steer",
        createdBy: "agent",
        creationSource: "mcp",
      } as const;
      const accepted = yield* threadManagement.sendToThread(input);
      assert.equal(accepted.delivery, "queued");
      yield* worker.drain();
      const first = started[0]!;
      const offers = yield* offerAtToolBoundary(threadId, first.runId);
      assert.lengthOf(offers, 1);
      yield* receiveAtToolBoundary(threadId, first.runId, offers);

      const waiting = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === first.runId &&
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
        runOrdinal: first.runOrdinal,
        status: "completed",
        failure: null,
        threadDisposition: "reusable",
      });
      yield* Fiber.join(waiting);
      yield* worker.drain();

      const replayed = yield* threadManagement.sendToThread(input);
      assert.equal(replayed.dispatch.replayed, true);
      assert.equal(replayed.delivery, "steered");
      assert.equal(replayed.message.id, accepted.message.id);
      assert.equal(replayed.run.id, first.runId);
      assert.equal(replayed.run.status, "completed");

      const fresh = yield* threadManagement.sendToThread({
        ...input,
        commandId: CommandId.make("fresh-steer"),
        messageId: MessageId.make("message:fresh-steer"),
      });
      assert.equal(fresh.delivery, "started");
      yield* worker.drain();
      assert.deepEqual(steered, []);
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

it.effect("promoting a queued /context moves it first and does not steer", () =>
  Effect.gen(function* () {
    const { started, steered, layer, startFirstTurn, send, read } =
      yield* goalHarness("slash-promote");
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      yield* send("queued", "queued", "queue");
      yield* send("context", "/context", "queue");
      const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.userMessageId === MessageId.make("message:context"),
      )!;
      yield* orchestrator.dispatch({
        type: "queued-message.promote-to-steer",
        commandId: CommandId.make("promote"),
        threadId,
        queuedRunId: queuedRun.id,
        targetRunId: started[0]!.runId,
      });
      yield* worker.drain();

      assert.deepEqual(steered, []);
      assert.deepEqual(yield* read(threadId), {
        queue: ["/context", "queued"],
        started: ["first"],
        stopRequested: false,
      });
    }).pipe(Effect.provide(layer));
  }),
);

it.effect("does not report success when Send now cannot move a queued command any further", () =>
  Effect.gen(function* () {
    const { started, steered, layer, startFirstTurn, send, read } = yield* goalHarness(
      "slash-promote-already-first",
    );
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      yield* send("ultrathink", "/ultrathink about how to set this up", "queue");
      const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.userMessageId === MessageId.make("message:ultrathink"),
      )!;
      const promoted = yield* orchestrator
        .dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("promote"),
          threadId,
          queuedRunId: queuedRun.id,
          targetRunId: started[0]!.runId,
        })
        .pipe(Effect.flip, Effect.option);
      yield* worker.drain();

      assert.deepEqual(steered, []);
      assert.deepEqual(yield* read(threadId), {
        queue: ["/ultrathink about how to set this up"],
        started: ["first"],
        stopRequested: false,
      });
      // Nothing changed, so the click must come back as an error the client can show.
      assert.isTrue(promoted._tag === "Some");
    }).pipe(Effect.provide(layer));
  }),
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

it.effect("stops the running turn for a goal an agent steers into it", () =>
  Effect.gen(function* () {
    const { started, steered, layer, startFirstTurn, read } = yield* goalHarness("goal-raw-steer");
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = yield* startFirstTurn;
      // Agent sends carry a raw steer target and no delivery intent.
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("goal"),
        threadId,
        messageId: MessageId.make("message:goal"),
        text: "/goal ship it",
        attachments: [],
        modelSelection: runSelection,
        dispatchMode: { type: "steer_active", targetRunId: started[0]!.runId },
        createdBy: "agent",
        creationSource: "server",
      });
      yield* worker.drain();

      assert.deepEqual(steered, []);
      assert.deepEqual(yield* read(threadId), {
        queue: [],
        started: ["first", "/goal ship it"],
        stopRequested: true,
      });
    }).pipe(Effect.provide(layer));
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
          assert.deepEqual((yield* read(threadId)).queue, ["queued"]);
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
  "starts an agent $mode update after Stop with a $turnStatus provider turn and keeps Queue held",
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
            type: "message.dispatch",
            commandId: CommandId.make("queue-before-stop"),
            threadId,
            messageId: MessageId.make("message:queue-before-stop"),
            text: "Explicit Queue stays held.",
            attachments: [],
            explicitQueue: true,
            dispatchMode: { type: "queue_after_active" },
            createdBy: "user",
            creationSource: "web",
          });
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
          const ended = yield* orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === started[0]!.runId &&
                event.payload.status === "interrupted",
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkScoped,
          );
          const sent = yield* sendUpdate(threadId, "agent", mode);
          yield* Fiber.join(ended);
          yield* orchestrator.resumeQueuedRuns;
          yield* worker.drain();

          const projection = yield* orchestrator.getThreadProjection(threadId);
          assert.deepEqual(steered, []);
          assert.isTrue(sent.run.nowDelivery);
          const next = projection.runs.find((run) => run.id === sent.run.id);
          assert.oneOf(next?.status, ["starting", "running"]);
          assert.notEqual(next?.queueHeld, true);
          assert.include(
            projection.runs.find((run) => run.userMessageId === "message:queue-before-stop"),
            { status: "queued", queueHeld: true },
          );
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
          const sent = yield* sendUpdate(threadId, "user", "auto");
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
          assert.deepEqual(offers[0]?.attachments, []);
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
            const cancellation = yield* orchestrator
              .dispatch({
                type: "queued-run.cancel",
                commandId: CommandId.make("cancel"),
                threadId,
                runId: sent.run.id,
              })
              .pipe(Effect.flip);
            assert.include(
              userFacingDispatchErrorMessage(cancellation),
              "awaiting provider confirmation",
            );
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
              assert.equal(refused._tag, "OrchestratorCommandRejectedError");
              assert.include(userFacingDispatchErrorMessage(refused), "try Send now again");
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
          if (settlement === "receipt" || settlement === "retry" || settlement === "cancel") {
            assert.equal(message.runId, first.runId);
            const item = settled.turnItems.find(
              (item) => item.type === "user_message" && item.messageId === message.id,
            )!;
            assert.equal(item.providerTurnId, turn.id);
            assert.equal(item.nodeId, turn.nodeId);
            assert.equal(message.createdBy, "user");
            assert.deepEqual(message.attachments, []);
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
        const { events, started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(
          "native-boundary-mixed-batch",
          { activeSteeringInterruptsTools: true },
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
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
                attachments: [],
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
          yield* Fiber.join(replyCommitted);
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
        }).pipe(Effect.provide(layer));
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

it.effect("an agent's Now update joins the running turn ahead of its own Queue message", () =>
  Effect.gen(function* () {
    const name = "agent-auto-after-explicit-queue";
    const { started, steered, layer, startFirstTurn } = yield* nextTurnSelectionHarness(name);
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const manager = yield* ThreadManagementService.ThreadManagementService;
      const threadId = yield* startFirstTurn;
      const send = (text: string, mode: "auto" | "queue") =>
        manager.sendToThread({
          projectId: ProjectId.make(`project:${name}`),
          threadId,
          commandId: CommandId.make(text),
          messageId: MessageId.make(text),
          text,
          attachments: [],
          mode,
          createdBy: "agent",
          creationSource: "mcp",
          senderThreadId: ThreadId.make("thread:sender"),
        });
      const later = yield* send("later", "queue");
      const now = yield* send("now", "auto");
      yield* worker.drain();

      const first = started[0]!;
      const offers = yield* offerAtToolBoundary(threadId, first.runId);
      assert.deepEqual(
        offers.map(({ text }) => text),
        ["now"],
      );
      yield* receiveAtToolBoundary(threadId, first.runId, offers);
      const projection = yield* orchestrator.getThreadProjection(threadId);
      assert.equal(later.delivery, "queued");
      assert.equal(now.delivery, "queued");
      assert.equal(projection.messages.find(({ id }) => id === now.message.id)?.runId, first.runId);
      assert.deepEqual(
        projection.runs.filter(({ status }) => status === "queued").map(({ id }) => id),
        [later.run.id],
      );
      assert.deepEqual(steered, []);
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

it.effect.each([
  { provider: "codex", sender: "agent", completion: "return" },
  { provider: "codex", sender: "user", completion: "return" },
  { provider: "claudeAgent", sender: "agent", completion: "return" },
  { provider: "codex", sender: "user", completion: "cancel after commit" },
] as const)(
  "a $sender Now send reaches the running $provider turn with earlier passive input ($completion)",
  ({ provider, sender, completion }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const name = `mcp-auto-live-${provider}`;
        const committed = yield* Deferred.make<void>();
        const deliveredNow = yield* Deferred.make<void>();
        const liveCommandId = CommandId.make("send-live");
        let flush: Effect.Effect<void> = Effect.void;
        const harness = yield* nextTurnSelectionHarness(name, {
          providerDriver: ProviderDriverKind.make(provider),
          ...(completion === "cancel after commit"
            ? {
                afterCommandCommit: (id: CommandId) =>
                  id === liveCommandId
                    ? Deferred.succeed(committed, undefined).pipe(Effect.andThen(Effect.never))
                    : Effect.void,
              }
            : {}),
          ...(provider === "codex"
            ? { flushAgentMessagesAtBoundary: () => Effect.suspend(() => flush) }
            : {}),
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
          yield* threads.sendToThread({
            projectId: ProjectId.make(`project:${name}`),
            commandId: CommandId.make("fyi-before-live"),
            threadId,
            messageId: MessageId.make("fyi-before-live"),
            text: "Context for the update.",
            attachments: [],
            senderThreadId,
            createdBy: "agent",
            creationSource: "mcp",
            mode: "auto",
            inboxOnly: true,
          });
          const activeRunId = harness.started[0]!.runId;
          const liveMessageId = MessageId.make("send-live");
          const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
          const running = (yield* engine.getThreadProjection(threadId)).providerTurns.find(
            (turn) => turn.status === "running",
          )!;
          const delivered: string[] = [];
          flush = Effect.gen(function* () {
            const target = { threadId, runId: activeRunId };
            const offers = yield* requests.claimAgentMessages!({
              ...target,
              providerTurnId: running.id,
            });
            delivered.push(...offers.map(({ messageId }) => messageId));
            yield* requests.acknowledgeAgentMessages!({ ...target, offers });
            if (offers.some(({ messageId }) => messageId === liveMessageId))
              yield* Deferred.succeed(deliveredNow, undefined);
          });
          if (sender === "agent") {
            yield* threads.sendToThread({
              projectId: ProjectId.make(`project:${name}`),
              commandId: liveCommandId,
              threadId,
              messageId: liveMessageId,
              text: "Update the current work.",
              attachments: [],
              senderThreadId,
              createdBy: "agent",
              creationSource: "mcp",
              mode: "auto",
            });
          } else {
            const send = engine.dispatch({
              type: "message.dispatch",
              commandId: liveCommandId,
              threadId,
              messageId: liveMessageId,
              text: "Update the current work.",
              attachments: [],
              createdBy: "user",
              creationSource: "web",
              nowDelivery: true,
              deliveryIntent: "steer",
              dispatchMode: { type: "start_immediately" },
            });
            if (completion === "cancel after commit") {
              const sender = yield* send.pipe(Effect.forkScoped);
              yield* Deferred.await(committed);
              assert.deepEqual(delivered, []);
              yield* Fiber.interrupt(sender);
            } else {
              yield* send;
            }
          }
          if (provider === "claudeAgent") {
            assert.deepEqual(delivered, []);
            yield* flush;
          }
          yield* Deferred.await(deliveredNow);
          yield* worker.drain();
          assert.deepEqual(delivered, ["fyi-before-live", liveMessageId]);
          const projection = yield* engine.getThreadProjection(threadId);
          assert.equal(
            projection.messages.find(({ id }) => id === liveMessageId)?.runId,
            activeRunId,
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

const queueDrainRaceCases = [
  "steer",
  "queue",
  "stale-steer",
  "starting",
  "starting-with-inbox",
  "starting-with-structured",
] as const;

it.effect.each(queueDrainRaceCases)(
  "preserves priority over earlier %s before the idle queue drains",
  (mode) =>
    Effect.scoped(
      Effect.gen(function* () {
        const name = "mcp-now-before-drain";
        const startupBoundary = yield* Deferred.make<ProviderTurnId>();
        const harness = yield* nextTurnSelectionHarness(name, {
          flushAgentMessagesAtBoundary: (id) =>
            Deferred.succeed(startupBoundary, id).pipe(Effect.asVoid),
        });
        yield* Effect.gen(function* () {
          const engine = yield* Orchestrator.OrchestratorV2;
          const sink = yield* EventSink.EventSinkV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const threadId = yield* harness.startFirstTurn;
          const messageId = MessageId.make("old-steer");
          const startsQueuedTurn =
            mode === "starting" ||
            mode === "starting-with-inbox" ||
            mode === "starting-with-structured";
          yield* engine.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("old-steer"),
            threadId,
            messageId,
            text: "Older steer.",
            attachments: [],
            createdBy: "user",
            creationSource: "web",
            ...(mode === "queue" || startsQueuedTurn ? { explicitQueue: true as const } : {}),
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
          if (startsQueuedTurn) {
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
          if (mode === "starting-with-inbox") {
            yield* threads.sendToThread({
              ...send,
              projectId: ProjectId.make(`project:${name}`),
              commandId: CommandId.make("fyi-before-startup-steer"),
              messageId: MessageId.make("fyi-before-startup-steer"),
              text: "Context for the startup steer.",
              senderThreadId: ThreadId.make("thread:sender"),
              mode: "auto",
              inboxOnly: true,
            });
          } else if (mode === "starting-with-structured") {
            yield* threads.sendToThread({
              ...send,
              projectId: ProjectId.make(`project:${name}`),
              commandId: CommandId.make("structured-before-startup-steer"),
              messageId: MessageId.make("structured-before-startup-steer"),
              text: "Return a structured result in the next turn.",
              mode: "auto",
              outputSchema: { type: "object", properties: {}, additionalProperties: false },
            });
          }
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
          const boundaryReady = startsQueuedTurn
            ? yield* engine.streamDomainEvents.pipe(
                Stream.filter(
                  (event) =>
                    event.type === "provider-turn.updated" &&
                    event.runId === older.id &&
                    event.payload.status === "running",
                ),
                Stream.take(1),
                Stream.runDrain,
                Effect.forkScoped({ startImmediately: true }),
              )
            : undefined;
          yield* worker.drain();
          assert.equal(harness.started[1]?.runId, mode === "queue" ? newer.run.id : older.id);
          assert.equal(newer.delivery, mode === "queue" ? "started" : "queued");
          assert.isTrue(newer.run.nowDelivery);
          if (boundaryReady !== undefined) {
            const projection = yield* engine.getThreadProjection(threadId);
            const attempt = projection.runs.find((run) => run.id === older.id)?.activeAttemptId;
            if (
              !projection.providerTurns.some(
                (turn) => turn.runAttemptId === attempt && turn.status === "running",
              )
            )
              yield* Fiber.join(boundaryReady);
            if (mode !== "starting-with-structured") {
              assert.equal(
                yield* Deferred.await(startupBoundary),
                ProviderTurnId.make(`provider-turn:${attempt}`),
              );
            }
            const offers = yield* offerAtToolBoundary(threadId, older.id);
            assert.deepEqual(
              offers.map(({ messageId }) => messageId),
              mode === "starting-with-inbox"
                ? ["fyi-before-startup-steer", send.messageId]
                : mode === "starting"
                  ? [send.messageId]
                  : [],
            );
            yield* receiveAtToolBoundary(threadId, older.id, offers);
            assert.deepEqual(harness.steered, []);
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
