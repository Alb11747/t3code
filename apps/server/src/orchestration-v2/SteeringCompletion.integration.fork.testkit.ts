import type { ChatAttachment } from "@t3tools/contracts/chatAttachment";

import * as Layer from "effect/Layer";
import * as ThreadManagement from "./ThreadManagementService.ts";
import { assert } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  EventId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  ProviderTurnId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

export const driver = ProviderDriverKind.make("codex");

export const instanceId = ProviderInstanceId.make("codex");

export const runSelection = {
  instanceId,
  model: "test-model",
  options: [{ id: "effort", value: "xhigh" }],
};

export const composerSelection = {
  ...runSelection,
  options: [...runSelection.options, { id: "fastMode", value: false }],
};

export const supervised = { runtimeMode: "approval-required", interactionMode: "default" } as const;

export const nextTurnSelectionHarness = Effect.fn("nextTurnSelectionHarness")(function* (
  name: string,
  {
    canRestart = false,
    canSteer = true,
    activeSteeringInterruptsTools = false,
    activeSteeringDuringCompaction = true,
    beforeInterrupt = Effect.void,
    interruptTurn = Effect.void,
    steeringAcceptsAttachments = true,
    nativeGoals,
    providerDriver,
    runContinuationWorker = true,
    settingsLayer = ServerSettings.layerTest({ responseStreamingMode: "turn" }).pipe(Layer.orDie),
    onSteer = () => Effect.void,
    switchTargets = [],
    beforeFirstTurnStarts = () => Effect.void,
    beforePrompt = () => Effect.void,
    rejectPrompt = () => false,
    rejectionConfirmed = true,
    rejectWithCodexBusy = false,
    interruptBeforeAcceptance = () => false,
    replacementNativeThreadId,
    sessionOverrides,
    needsOwnTurn,
    superseded,
  }: {
    canRestart?: boolean;
    canSteer?: boolean;
    activeSteeringInterruptsTools?: boolean;
    activeSteeringDuringCompaction?: boolean;
    beforeInterrupt?: Effect.Effect<void>;
    interruptTurn?: Effect.Effect<void>;
    steeringAcceptsAttachments?: boolean;
    nativeGoals?: boolean | undefined;
    providerDriver?: ProviderDriverKind;
    runContinuationWorker?: boolean;
    settingsLayer?: Layer.Layer<ServerSettings.ServerSettingsService>;
    onSteer?: (
      turn: ProviderAdapter.ProviderAdapterSteerInput,
    ) => Effect.Effect<void, ProviderAdapter.ProviderAdapterError>;
    /** More instances to switch to; one with the same driver resumes the native conversation. */
    switchTargets?: ReadonlyArray<{
      readonly instanceId: ProviderInstanceId;
      readonly driver: ProviderDriverKind;
    }>;
    /** Runs while the first run is still starting, before its provider turn opens. */
    beforeFirstTurnStarts?: (
      threadId: ThreadId,
    ) => Effect.Effect<
      void,
      Orchestrator.OrchestratorV2Error,
      Orchestrator.OrchestratorV2 | ServerSettings.ServerSettingsService
    >;
    beforePrompt?: (
      turn: ProviderAdapter.ProviderAdapterTurnInput,
    ) => Effect.Effect<void, ProviderAdapter.ProviderAdapterError>;
    rejectPrompt?: (turn: ProviderAdapter.ProviderAdapterTurnInput) => boolean;
    rejectionConfirmed?: boolean;
    rejectWithCodexBusy?: boolean;
    interruptBeforeAcceptance?: (turn: ProviderAdapter.ProviderAdapterTurnInput) => boolean;
    replacementNativeThreadId?: string;
    sessionOverrides?: () => Pick<ProviderAdapter.ProviderAdapterSessionRuntime, "codexRoute"> &
      Partial<
        Pick<
          ProviderAdapter.ProviderAdapterSessionRuntime,
          | "resumeThread"
          | "workBlockingReplacement"
          | "workHoldingAccountMove"
          | "owesAnyBackgroundWake"
        >
      >;
    needsOwnTurn?: ProviderAdapter.ProviderAdapter["Service"]["needsOwnTurn"];
    superseded?: Effect.Effect<void>;
  } = {},
) {
  const driver =
    providerDriver ?? ProviderDriverKind.make(nativeGoals === undefined ? "codex" : "opencode");
  const cwd = yield* checkpointWorkspace(name);
  const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
  const eventsByInstance = new Map([[instanceId, events]]);
  for (const target of switchTargets) {
    eventsByInstance.set(
      target.instanceId,
      yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>(),
    );
  }
  const started: ProviderAdapter.ProviderAdapterTurnInput[] = [];
  const steered: string[] = [];
  const steeredSelections: Array<ModelSelection | undefined> = [];
  const interrupted: ProviderTurnId[] = [];
  const backgrounded: Array<
    Parameters<NonNullable<ProviderAdapter.ProviderAdapterSessionRuntime["backgroundSubagents"]>>[0]
  > = [];
  const capabilities = {
    ...CodexProviderCapabilities,
    turns: {
      ...CodexProviderCapabilities.turns,
      supportsActiveSteering: canSteer,
      supportsSteeringByInterruptRestart: canRestart,
      activeSteeringInterruptsTools,
      activeSteeringDuringCompaction,
      activeSteeringAcceptsAttachments: steeringAcceptsAttachments,
      ...(nativeGoals === undefined ? {} : { supportsNativeGoals: nativeGoals }),
    },
  };
  const makeAdapter = (
    instanceId: ProviderInstanceId,
    driver: ProviderDriverKind,
    events: Queue.Queue<ProviderAdapter.ProviderAdapterEvent>,
    idSuffix = "",
  ): ProviderAdapter.ProviderAdapter["Service"] => ({
    instanceId,
    driver,
    getCapabilities: () => Effect.succeed(capabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    ...(needsOwnTurn === undefined ? {} : { needsOwnTurn }),
    ...(superseded === undefined ? {} : { superseded }),
    openSession: (input) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const turnUpdated = (
          turn: ProviderAdapter.ProviderAdapterTurnInput,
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
        const startTurn = (turn: ProviderAdapter.ProviderAdapterTurnInput) =>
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
          ensureThread: ({ threadId, forceNewNativeThread }) =>
            Effect.succeed({
              id: ProviderThreadId.make(`provider-thread:${threadId}${idSuffix}`),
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
          ...sessionOverrides?.(),
        };
      }),
  });
  const databaseLayer = SqlitePersistence.layerMemory;
  const layerRuntime = ProviderReplayHarness.layerWithRegistry(
    { name },
    ProviderAdapterRegistry.layerFromAdapters(
      [
        makeAdapter(instanceId, driver, events),
        ...switchTargets.map((target) =>
          makeAdapter(
            target.instanceId,
            target.driver,
            eventsByInstance.get(target.instanceId)!,
            `:${target.instanceId}`,
          ),
        ),
      ],
      {
        continuationKeys: Object.fromEntries(
          [{ instanceId, driver }, ...switchTargets]
            .filter((target) => target.driver === driver)
            .map((target) => [target.instanceId, "shared"]),
        ),
      },
    ),
    { runEffectWorker: false, runContinuationWorker, databaseLayer, settingsLayer },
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
    eventsByInstance,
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

export const queueReportingNotice = Effect.fn("queueReportingNotice")(function* (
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

/** Linked tasks still running for the turn that delegated them. */
export const seedRemoteTasks = Effect.fn("seedRemoteTasks")(function* (
  origin: ProviderAdapter.ProviderAdapterTurnInput,
  taskIds: ReadonlyArray<NodeId>,
) {
  const sink = yield* EventSink.EventSinkV2;
  const threadId = origin.threadId;
  const now = yield* DateTime.now;
  yield* sink.write({
    events: taskIds.map((taskId) => ({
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
});

// regression: #33454 a steer that restarts a completion wake run left its cohort claimed forever
// These cases dispatch the first reserved wake directly, with the continuation worker off.
export const startCompletionWake = Effect.fn("startCompletionWake")(function* (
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
  const finishTurn = (turn: ProviderAdapter.ProviderAdapterTurnInput) =>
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
  yield* seedRemoteTasks(origin, [firstTaskId, siblingTaskId]);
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

export const restartCompletionWake = Effect.fn("restartCompletionWake")(function* (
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

export const imageAttachment: ChatAttachment = {
  type: "image",
  id: "attachment-1",
  name: "screen.png",
  mimeType: "image/png",
  sizeBytes: 1,
};

export const goalHarness = Effect.fn("goalHarness")(function* (
  name: string,
  {
    activeSteeringInterruptsTools = false,
    nativeGoals,
    needsOwnTurn,
  }: {
    activeSteeringInterruptsTools?: boolean;
    nativeGoals?: boolean | undefined;
    needsOwnTurn?: ProviderAdapter.ProviderAdapter["Service"]["needsOwnTurn"];
  } = {},
) {
  const harness = yield* nextTurnSelectionHarness(name, {
    activeSteeringInterruptsTools,
    nativeGoals,
    needsOwnTurn,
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

export const seedClaimedMailbox = Effect.fnUntraced(function* (
  threadId: ThreadId,
  first: ProviderAdapter.ProviderAdapterTurnInput,
  messageId: MessageId,
  taskId: NodeId,
  settledOnly: boolean,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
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
          driver: first.providerThread.driver,
          providerInstanceId: first.providerThread.providerInstanceId,
          providerThreadId: null,
          childThreadId: null,
          nativeTaskRef: null,
          prompt: "Do background work",
          title: "Background test",
          model: null,
          completionWake: settledOnly ? "settled_only" : "always",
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
});
