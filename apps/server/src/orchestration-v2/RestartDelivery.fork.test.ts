import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderTurnId,
  ThreadId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ServerActivation } from "../serverActivation.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderRuntimeRecoveryService from "./ProviderRuntimeRecoveryService.ts";
import * as RuntimeLayer from "./runtimeLayer.ts";
import { createWatchingThread, delegate, send } from "./ThreadStop.fork.testkit.ts";
import * as ProjectionReplay from "../../testkit/ProjectionReplay.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

// Fork (rules: restart-delivery). Ported from the runtimeLayer lifecycle test that fork commit
// e2593ac261 changed and upstream later deleted with that file.

const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "test" };
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("Restart delivery tests must not open a provider process"),
} as ProviderAdapter.ProviderAdapter["Service"];
const layerDatabase = SqlitePersistence.layerMemory;
// Read-only oracle: projections still equal a replay of the unpruned test log.
const layerProjectionReplay = ProjectionReplay.layer.pipe(
  Layer.provide(
    Layer.merge(
      EventStore.layerFromOrchestrationEventStore.pipe(
        Layer.provide(RuntimeLayer.layerEventInfrastructure),
      ),
      ProjectionStore.layer,
    ),
  ),
  Layer.provide(Layer.mergeAll(layerDatabase, NodeServices.layer, NodeCrypto.layer)),
);
// The harness's recovery service is runtimeLayer's, whose `recover` is the real startup path.
const makeLayerTest = (
  options: Pick<
    ProviderReplayHarness.ProviderReplayLayerOptions,
    "continuationRequests" | "continueThreadsAfterServerUpdate"
  > = {},
) =>
  Layer.merge(
    ProviderReplayHarness.layerWithRegistry(
      { name: "restart-delivery" },
      ProviderAdapterRegistry.layerFromAdapters([adapter]),
      {
        runEffectWorker: false,
        databaseLayer: layerDatabase,
        ...options,
      },
    ),
    layerProjectionReplay,
  );
const layerTest = makeLayerTest();

it.effect.each([
  { trigger: "startup", started: true },
  { trigger: "shutdown", started: true },
  { trigger: "startup", started: false },
  { trigger: "shutdown", started: false },
] as const)(
  "preserves queued messages across $trigger with started=$started, holding them behind an unaccepted start",
  ({ trigger, started }) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const recovery = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const threadId = ThreadId.make(`queue-hold-${trigger}-${started}`);
      yield* orchestrator.dispatch({
        type: "thread.create",
        createdBy: "user",
        creationSource: "web",
        commandId: CommandId.make(`${threadId}:create`),
        threadId,
        projectId: ProjectId.make(`${threadId}:project`),
        title: "Recover queue",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
      });
      for (const [index, text] of ["Active", "First queued", "Second queued"].entries()) {
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "user",
          creationSource: "web",
          commandId: CommandId.make(`${threadId}:message:${index}`),
          threadId,
          messageId: MessageId.make(`${threadId}:message:${index}`),
          text,
          attachments: [],
          modelSelection,
          dispatchMode: { type: index === 0 ? "start_immediately" : "queue_after_active" },
        });
      }
      const before = yield* orchestrator.getThreadProjection(threadId);
      const source = before.runs[0]!;
      if (started) {
        yield* (yield* EventSink.EventSinkV2).write({
          events: [
            {
              id: EventId.make(`${threadId}:started`),
              type: "run.updated",
              threadId,
              occurredAt: yield* DateTime.now,
              payload: { ...source, status: "running", startedAt: yield* DateTime.now },
            },
            {
              id: EventId.make(`${threadId}:accepted`),
              type: "provider-turn.updated",
              threadId,
              runId: source.id,
              occurredAt: yield* DateTime.now,
              payload: {
                id: ProviderTurnId.make(`${threadId}:turn`),
                providerThreadId: source.providerThreadId!,
                nodeId: source.rootNodeId!,
                runAttemptId: source.activeAttemptId,
                nativeTurnRef: null,
                ordinal: 1,
                status: "running",
                startedAt: yield* DateTime.now,
                completedAt: null,
              },
            },
          ],
        });
      }
      const queued = before.runs.filter((run) => run.status === "queued");
      assert.equal(queued.length, 2);
      const pendingStartsOf = (runId: (typeof queued)[number]["id"]) =>
        outbox
          .listByCommandId(CommandId.make(`command:system:start-queued:${runId}`))
          .pipe(Effect.map((effects) => effects.filter((effect) => effect.status === "pending")));
      yield* recovery.reconcile(trigger);
      // Startup as the server runs it: reconcile, settle boundary offers, then resume queues.
      yield* recovery.recover;
      assert.isTrue((yield* (yield* ProjectionReplay.ProjectionReplay).rebuild).valid);
      if (started) {
        // Nothing queued reached the provider, so the queue resumes on its own, in order.
        const resumed = yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(
          resumed.runs.map((run) => [run.id, run.status, run.queueHeld === true]),
          [
            [source.id, "cancelled", false],
            [queued[0]!.id, "starting", false],
            [queued[1]!.id, "queued", false],
          ],
        );
        // Exactly once: one start for the head of the queue, none yet for the message behind it.
        assert.lengthOf(yield* pendingStartsOf(queued[0]!.id), 1);
        assert.lengthOf(yield* pendingStartsOf(queued[1]!.id), 0);
        assert.lengthOf(resumed.runs, 3, "recovery must not duplicate runs");
        assert.deepEqual(resumed.messages, before.messages, "recovery must not alter messages");
        return;
      }
      const held = yield* orchestrator.getThreadProjection(threadId);
      // The source's start may already be with the provider, so it and the queue behind it hold.
      assert.deepEqual(
        held.runs.map((run) => run.status),
        ["queued", "queued", "queued"],
      );
      assert.deepInclude(
        held.runs.find((run) => run.id === source.id),
        { status: "queued", queueHeld: true, queuePosition: 1 },
      );
      const prompt = held.turnItems.find(
        (item) => item.type === "user_message" && item.messageId === source.userMessageId,
      );
      assert.deepInclude(prompt, {
        inputIntent: "queued_turn",
        status: "pending",
        startedAt: null,
        completedAt: null,
      });
      for (const [index, run] of queued.entries()) {
        assert.deepEqual(
          held.runs.find((row) => row.id === run.id),
          { ...run, queueHeld: true, queuePosition: index + 2 },
        );
        assert.deepEqual(
          held.messages.find((row) => row.id === run.userMessageId),
          before.messages.find((row) => row.id === run.userMessageId),
        );
        assert.equal(
          held.attempts.find((row) => row.id === run.activeAttemptId)?.status,
          "pending",
        );
        assert.equal(held.nodes.find((row) => row.id === run.rootNodeId)?.status, "pending");
      }
      const first = queued[0]!;
      yield* orchestrator.resumeQueuedRuns;
      const resume = {
        type: "queue.resume" as const,
        commandId: CommandId.make(`${threadId}:resume`),
        threadId,
      };
      yield* orchestrator.dispatch(resume);
      yield* orchestrator.dispatch(resume);
      const resumed = yield* orchestrator.getThreadProjection(threadId);
      assert.equal(resumed.runs.find((run) => run.id === source.id)?.status, "starting");
      assert.equal(resumed.runs.find((run) => run.id === first.id)?.status, "queued");
      assert.isFalse(resumed.runs.some((run) => run.status === "queued" && run.queueHeld));
      assert.equal(resumed.messages.find((row) => row.id === source.userMessageId)?.text, "Active");
      assert.equal(
        resumed.attempts.find((row) => row.id === source.activeAttemptId)?.status,
        "pending",
      );
      assert.equal(resumed.nodes.find((row) => row.id === source.rootNodeId)?.status, "pending");
      // Recovery command identities include the restart timestamp.
      yield* TestClock.adjust("1 millis");
      yield* recovery.reconcile("startup");
      yield* orchestrator.dispatch({
        ...resume,
        commandId: CommandId.make(`${threadId}:resume-again`),
      });
      const pendingStarts = yield* pendingStartsOf(source.id);
      assert.lengthOf(pendingStarts, 1);
      assert.deepEqual(pendingStarts[0]?.request, {
        type: "provider-turn.start",
        runId: source.id,
      });
      const afterRetries = yield* orchestrator.getThreadProjection(threadId);
      assert.equal(
        afterRetries.runs.length,
        3,
        "resume retries must not duplicate messages or runs",
      );
      assert.lengthOf(afterRetries.messages, before.messages.length);
    }).pipe(Effect.provide(layerTest)),
);

// What the projections hold once a provider accepted the thread's first turn.
const turnEvents = Effect.fnUntraced(function* (
  threadId: ThreadId,
  status: "running" | "completed",
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const now = yield* DateTime.now;
  const run = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
  const completedAt = status === "completed" ? now : null;
  const common = { threadId, runId: run.id, occurredAt: now };
  return [
    {
      ...common,
      id: EventId.make(`${threadId}:run`),
      type: "run.updated",
      payload: { ...run, status, startedAt: now, completedAt },
    },
    {
      ...common,
      id: EventId.make(`${threadId}:turn`),
      type: "provider-turn.updated",
      payload: {
        id: ProviderTurnId.make(`${threadId}:turn`),
        providerThreadId: run.providerThreadId!,
        nodeId: run.rootNodeId!,
        runAttemptId: run.activeAttemptId,
        nativeTurnRef: null,
        ordinal: 1,
        status,
        startedAt: now,
        completedAt,
      },
    },
  ] satisfies OrchestrationV2DomainEvent[];
});

// A running first turn in a known native session, the only kind a restart can resume.
const resumableTurnEvents = Effect.fnUntraced(function* (threadId: ThreadId) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const now = yield* DateTime.now;
  const { providerThreads, runs } = yield* orchestrator.getThreadProjection(threadId);
  const providerSessionId = ProviderSessionId.make(threadId);
  return [
    {
      id: EventId.make(`${threadId}:session`),
      type: "provider-session.attached",
      threadId,
      occurredAt: now,
      payload: {
        id: providerSessionId,
        driver: adapter.driver,
        providerInstanceId: instanceId,
        status: "ready",
        cwd: "/repo",
        model: modelSelection.model,
        capabilities: CodexProviderCapabilities,
        createdAt: now,
        updatedAt: now,
        lastError: null,
      },
    },
    {
      id: EventId.make(`${threadId}:provider-thread`),
      type: "provider-thread.updated",
      threadId,
      occurredAt: now,
      payload: {
        ...providerThreads.find((thread) => thread.id === runs[0]!.providerThreadId)!,
        providerSessionId,
        status: "active",
        nativeThreadRef: { driver: adapter.driver, nativeId: "native", strength: "strong" },
      },
    },
    ...(yield* turnEvents(threadId, "running")),
  ] satisfies OrchestrationV2DomainEvent[];
});

const resultSent = Effect.fnUntraced(function* (parentThreadId: ThreadId) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  yield* orchestrator.streamDomainEventsFrom(0).pipe(
    Stream.filter(
      (event) =>
        event.type === "message.updated" &&
        event.threadId === parentThreadId &&
        event.payload.delegatedCompletion !== undefined,
    ),
    Stream.take(1),
    Stream.runDrain,
  );
});

// 2026-12-22: recovering one thread reported its task to a coordinator that was already recovered.
// The end of recovery then cancelled that turn's start, and it stayed on "Starting" for good.
it.effect.each([
  { parent: "running", recoveredFirst: "parent", queued: false },
  { parent: "running", recoveredFirst: "parent", queued: true },
  { parent: "completed", recoveredFirst: "child", queued: false },
] as const)(
  "starts each turn once after recovery ($parent parent, $recoveredFirst first, queued message: $queued)",
  ({ parent: parentStatus, recoveredFirst, queued }) => {
    const offered = Deferred.makeUnsafe<void>();
    const activated = Deferred.makeUnsafe<void>();
    let taken = 0;
    const layerRequests = Layer.effect(
      ProviderContinuationRequests.ProviderContinuationRequests,
      Effect.map(ProviderContinuationRequests.ProviderContinuationRequests, (requests) => ({
        ...requests,
        offer: (request: ProviderContinuationRequests.ProviderContinuationRequest) =>
          requests.offer(request).pipe(Effect.andThen(Deferred.succeed(offered, undefined))),
        take: requests.take.pipe(Effect.tap(() => Effect.sync(() => taken++))),
      })),
    ).pipe(Layer.provide(ProviderContinuationRequests.layer));
    return Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const now = yield* DateTime.now;
      // Threads recover in the order of their ids here, and the child's starts with "thread:".
      const parentThreadId = ThreadId.make(recoveredFirst === "parent" ? "a-parent" : "z-parent");
      yield* createWatchingThread(parentThreadId, 1);
      yield* send(parentThreadId, "start", "start_immediately");
      const childThreadId = yield* delegate(parentThreadId, "review");
      if (queued) yield* send(parentThreadId, "next", "queue_after_active");
      // Recovered last, so there is still work to do after the child's recovery.
      const lastThreadId = ThreadId.make("z-last");
      yield* createWatchingThread(lastThreadId, 2);
      yield* send(lastThreadId, "start", "start_immediately");
      const child = (yield* orchestrator.getThreadProjection(childThreadId)).runs[0]!;
      const helper = NodeId.make("native-helper");
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          ...(yield* turnEvents(parentThreadId, parentStatus)),
          ...(yield* turnEvents(childThreadId, "completed")),
          // The child owes its result until this helper ends, and recovering the child ends it.
          {
            id: EventId.make("helper"),
            type: "subagent.updated",
            threadId: childThreadId,
            runId: child.id,
            nodeId: helper,
            occurredAt: now,
            payload: {
              id: helper,
              threadId: childThreadId,
              runId: child.id,
              parentNodeId: child.rootNodeId!,
              origin: "provider_native",
              createdBy: "agent",
              driver: adapter.driver,
              providerInstanceId: instanceId,
              providerThreadId: null,
              childThreadId: null,
              nativeTaskRef: null,
              prompt: "Look something up",
              title: null,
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
      const { recover } = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
      yield* recover;
      const [task] = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents;
      assert.isNull(task?.result, "recovery's own events have no effect until it is over");
      yield* orchestrator.recoverDelegatedTasks;
      yield* Deferred.await(offered);
      assert.strictEqual(taken, 0);
      yield* Deferred.succeed(activated, undefined);
      yield* resultSent(parentThreadId);
      const parent = yield* orchestrator.getThreadProjection(parentThreadId);
      assert.deepEqual(
        parent.runs.map((run) => run.status),
        [
          parentStatus === "running" ? "cancelled" : "completed",
          "starting",
          ...(queued ? ["queued"] : []),
        ],
      );
      assert.lengthOf(
        parent.messages.filter((message) => message.delegatedCompletion !== undefined),
        1,
      );
      // What the worker finds when it starts: that turn, once, and nothing left from before.
      const claimed = yield* outbox.claimNext({ workerId: "worker" });
      assert.deepEqual(Option.getOrUndefined(claimed)?.request, {
        type: "provider-turn.start",
        runId: parent.runs[1]!.id,
      });
      assert.isTrue(Option.isNone(yield* outbox.claimNext({ workerId: "worker" })));
    }).pipe(
      Effect.provide(
        makeLayerTest({ continuationRequests: layerRequests }).pipe(
          Layer.provide(Layer.succeed(ServerActivation, Deferred.await(activated))),
        ),
      ),
    );
  },
);

// 2026-12-22: the result started first and counted as newer work, so T3 dropped "Continue where you
// left off" and the coordinator never got back to the turn the restart had cut off.
it.effect.each([1, 2])(
  "resumes a cut-off parent before it gets a result, restarts: %i",
  (count) => {
    const activated = Deferred.makeUnsafe<void>();
    return Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const parentThreadId = ThreadId.make("parent");
      yield* createWatchingThread(parentThreadId, 1);
      yield* send(parentThreadId, "start", "start_immediately");
      const childThreadId = yield* delegate(parentThreadId, "review");
      yield* (yield* EventSink.EventSinkV2).write({
        events: [
          ...(yield* resumableTurnEvents(parentThreadId)),
          ...(yield* turnEvents(childThreadId, "completed")),
        ],
      });
      const { recover } = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
      yield* recover;
      if (count === 2) {
        // The second restart cuts off the resumed turn before the provider starts it.
        yield* worker.runOnce();
        yield* TestClock.adjust("1 millis");
        yield* recover;
      }
      yield* orchestrator.recoverDelegatedTasks;
      yield* Deferred.succeed(activated, undefined);
      yield* worker.runOnce();
      yield* resultSent(parentThreadId);
      const parent = yield* orchestrator.getThreadProjection(parentThreadId);
      const resumed = parent.runs.slice(0, count);
      assert.deepEqual(
        parent.runs.map((run) => [run.status, run.restartContinuationOfRunId]),
        [
          ...resumed.map((_, index) => ["cancelled", parent.runs[index - 1]?.id]),
          ["starting", resumed.at(-1)!.id],
          ["queued", undefined],
        ],
      );
    }).pipe(
      Effect.provide(
        makeLayerTest({ continueThreadsAfterServerUpdate: true }).pipe(
          Layer.provide(Layer.succeed(ServerActivation, Deferred.await(activated))),
        ),
      ),
    );
  },
);

const automaticMessage = (threadId: ThreadId, text: string) =>
  Effect.flatMap(Orchestrator.OrchestratorV2, (orchestrator) =>
    orchestrator.dispatch({
      type: "message.dispatch",
      createdBy: "agent",
      creationSource: "server",
      commandId: CommandId.make(`${threadId}:${text}`),
      threadId,
      messageId: MessageId.make(`${threadId}:${text}`),
      text,
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
    }),
  );

const turnStarts = Effect.fnUntraced(function* (messageId: string) {
  yield* (yield* Orchestrator.OrchestratorV2).streamDomainEventsFrom(0).pipe(
    Stream.filter(
      (event) =>
        event.type === "run.updated" &&
        event.payload.userMessageId === messageId &&
        event.payload.status === "starting",
    ),
    Stream.take(1),
    Stream.runDrain,
  );
});

// The state and "of" of each run, in the order the thread shows them.
const runStates = (threadId: ThreadId) =>
  Effect.gen(function* () {
    const { runs } = yield* (yield* Orchestrator.OrchestratorV2).getThreadProjection(threadId);
    return runs.map(
      (run) =>
        `${run.status}${run.restartContinuationOfRunId === undefined ? "" : ` resume of ${runs.findIndex(({ id }) => id === run.restartContinuationOfRunId)}`}`,
    );
  });

// Any other automatic message took the place of the resumed turn in the same way.
it.effect.each([1, 2])(
  "resumes a cut-off turn before an automatic message, restarts: %i",
  (count) =>
    Effect.gen(function* () {
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const { recover } = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
      const threadId = ThreadId.make("thread");
      yield* createWatchingThread(threadId, 1);
      yield* send(threadId, "start", "start_immediately");
      yield* (yield* EventSink.EventSinkV2).write({
        events: yield* resumableTurnEvents(threadId),
      });
      yield* recover;
      if (count === 2) {
        // The second restart cuts off the resumed turn before the provider starts it.
        yield* worker.runOnce();
        yield* TestClock.adjust("1 millis");
        yield* recover;
      }
      yield* automaticMessage(threadId, "notice");
      // A later message must not start the one already waiting.
      yield* automaticMessage(threadId, "second notice");
      yield* worker.runOnce();
      assert.sameMembers(yield* runStates(threadId), [
        "cancelled",
        ...(count === 2 ? ["cancelled resume of 0"] : []),
        "queued",
        "queued",
        `starting resume of ${count - 1}`,
      ]);
    }).pipe(Effect.provide(makeLayerTest({ continueThreadsAfterServerUpdate: true }))),
);

it.effect("starts a person's message at once instead of resuming a cut-off turn", () =>
  Effect.gen(function* () {
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const { recover } = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
    const threadId = ThreadId.make("thread");
    yield* createWatchingThread(threadId, 1);
    yield* send(threadId, "start", "start_immediately");
    yield* (yield* EventSink.EventSinkV2).write({ events: yield* resumableTurnEvents(threadId) });
    yield* recover;
    yield* automaticMessage(threadId, "notice");
    yield* send(threadId, "new plan", "start_immediately");
    yield* worker.runOnce();
    assert.deepEqual(yield* runStates(threadId), ["cancelled", "queued", "starting"]);
  }).pipe(Effect.provide(makeLayerTest({ continueThreadsAfterServerUpdate: true }))),
);

it.effect("starts a message that began to wait just as the resume was declined", () =>
  Effect.gen(function* () {
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const { recover } = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
    const threadId = ThreadId.make("thread");
    yield* createWatchingThread(threadId, 1);
    yield* send(threadId, "start", "start_immediately");
    yield* (yield* EventSink.EventSinkV2).write({ events: yield* resumableTurnEvents(threadId) });
    yield* recover;
    // Declining starts the queue first and settles the effect after it, so this message arrives
    // when nothing else will start it.
    const claimed = Option.getOrThrow(yield* outbox.claimNext({ workerId: "worker" }));
    assert.equal(claimed.request.type, "provider-runtime.continue");
    yield* automaticMessage(threadId, "notice");
    assert.deepEqual(yield* runStates(threadId), ["cancelled", "queued"]);
    const started = yield* turnStarts(`${threadId}:notice`).pipe(Effect.forkChild);
    yield* outbox.succeed({ effectId: claimed.id, workerId: "worker" });
    yield* Fiber.join(started);
    assert.deepEqual(yield* runStates(threadId), ["cancelled", "starting"]);
  }).pipe(Effect.provide(makeLayerTest({ continueThreadsAfterServerUpdate: true }))),
);

/** Declines without newer work, so nothing but the decision itself can start what waits. */
const settleRestartEffect = Effect.gen(function* () {
  const outbox = yield* EffectOutbox.EffectOutboxV2;
  const claimed = Option.getOrThrow(yield* outbox.claimNext({ workerId: "worker" }));
  assert.equal(claimed.request.type, "provider-runtime.continue");
  yield* outbox.succeed({ effectId: claimed.id, workerId: "worker" });
});

it.effect("starts a server message past a person's held message once the resume is declined", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    const { recover } = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
    const threadId = ThreadId.make("thread");
    yield* createWatchingThread(threadId, 1);
    yield* send(threadId, "start", "start_immediately");
    yield* send(threadId, "held", "queue_after_active");
    const held = (yield* orchestrator.getThreadProjection(threadId)).runs[1]!;
    yield* sink.write({
      events: [
        ...(yield* resumableTurnEvents(threadId)),
        {
          id: EventId.make("held"),
          type: "run.updated",
          threadId,
          runId: held.id,
          occurredAt: yield* DateTime.now,
          payload: { ...held, queueHeld: true },
        },
      ],
    });
    yield* recover;
    yield* automaticMessage(threadId, "notice");
    assert.deepEqual(yield* runStates(threadId), ["cancelled", "queued", "queued"]);
    const started = yield* turnStarts(`${threadId}:notice`).pipe(Effect.forkChild);
    yield* settleRestartEffect;
    yield* Fiber.join(started);
  }).pipe(Effect.provide(makeLayerTest({ continueThreadsAfterServerUpdate: true }))),
);
