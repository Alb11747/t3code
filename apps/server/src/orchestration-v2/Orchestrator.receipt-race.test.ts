import { vi } from "vite-plus/test";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  IsoDateTime,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  RunId,
  ThreadId,
  OrchestrationV2ShellSnapshotJson,
  OrchestrationV2ThreadShellJson,
  OrchestrationV2LimitRecovery,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import * as EffectWorker from "./EffectWorker.ts";
import { codexHoldStartEffect, EffectOutboxV2 } from "./EffectOutbox.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as EventSink from "./EventSink.ts";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { presentThreadShell } from "../../../../packages/client-runtime/src/state/models.ts";

const encodeShellSnapshot = Schema.encodeEffect(OrchestrationV2ShellSnapshotJson);
const oldRecovery = Schema.Struct({
  requestId: OrchestrationV2LimitRecovery.fields.requestId,
  runId: RunId,
  resetAt: IsoDateTime,
  nextCheckAt: Schema.optional(IsoDateTime),
  autoResume: Schema.Boolean,
  snooze: Schema.optional(Schema.Boolean),
});
const oldThread = OrchestrationV2ThreadShellJson.mapFields((fields) => ({
  ...fields,
  limitRecovery: Schema.optional(Schema.NullOr(oldRecovery)),
}));
const oldSnapshot = OrchestrationV2ShellSnapshotJson.mapFields((fields) => ({
  ...fields,
  threads: Schema.Array(oldThread),
  archivedThreads: Schema.Array(oldThread),
}));
const decodeLegacyShellSnapshot = Schema.decodeEffect(oldSnapshot);

const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "gpt-5.1-codex" };
// Holds model-selection planning until both racing commands have read no receipt.
let capabilityGate: Effect.Effect<void> | undefined;
const providerStart = vi.fn(() => Effect.void);
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () =>
    (capabilityGate ?? Effect.void).pipe(Effect.as(CodexProviderCapabilitiesV2)),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: (
    input: Parameters<ProviderAdapter.ProviderAdapterV2["Service"]["openSession"]>[0],
  ) =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const driver = ProviderDriverKind.make("codex");
      return {
        instanceId,
        driver,
        providerSessionId: input.providerSessionId,
        providerSession: {
          id: input.providerSessionId,
          driver,
          providerInstanceId: instanceId,
          status: "ready",
          cwd: input.runtimePolicy.cwd ?? process.cwd(),
          model: modelSelection.model,
          capabilities: CodexProviderCapabilitiesV2,
          createdAt: now,
          updatedAt: now,
          lastError: null,
        },
        events: Stream.never,
        ensureThread: (request: ProviderAdapter.ProviderAdapterV2EnsureThreadInput) =>
          Effect.succeed({
            id:
              request.existingProviderThread?.id ??
              ProviderThreadId.make("provider-thread:credit-race"),
            driver,
            providerInstanceId: instanceId,
            providerSessionId: input.providerSessionId,
            appThreadId: request.threadId,
            ownerNodeId: null,
            nativeThreadRef: { driver, nativeId: "credit-race", strength: "strong" },
            nativeConversationHeadRef: null,
            status: "idle",
            firstRunOrdinal: null,
            lastRunOrdinal: null,
            handoffIds: [],
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
          } as const),
        resumeThread: (request: {
          readonly providerThread: import("@t3tools/contracts").OrchestrationV2ProviderThread;
        }) => Effect.succeed(request.providerThread),
        startTurn: (turn: ProviderAdapter.ProviderAdapterV2TurnInput) =>
          Effect.suspend(() => turn.beforeCodexSubmission?.() ?? Effect.void).pipe(
            Effect.andThen(() => providerStart()),
          ),
        steerTurn: () => Effect.die("Unexpected steer in receipt race"),
        interruptTurn: () => Effect.die("Unexpected interrupt in receipt race"),
        respondToRuntimeRequest: () => Effect.die("Unexpected runtime request in receipt race"),
        readThreadSnapshot: () => Effect.die("Unexpected snapshot read in receipt race"),
        rollbackThread: () => Effect.die("Unexpected rollback in receipt race"),
        forkThread: () => Effect.die("Unexpected fork in receipt race"),
      } satisfies ProviderAdapter.ProviderAdapterV2SessionRuntime;
    }),
} satisfies ProviderAdapter.ProviderAdapterV2["Service"];
const layerDatabase = SqlitePersistence.layerMemory;
const layerTest = Layer.mergeAll(
  layerDatabase,
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest), Layer.provide(layerDatabase)),
  ProviderReplayHarness.layerWithRegistry(
    { name: "receipt-race" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    { databaseLayer: layerDatabase, runEffectWorker: false },
  ).pipe(
    Layer.provide(
      Layer.succeed(ThreadUsage.ThreadUsageCheck, {
        refreshCodexCreditPolicies: Effect.void,
        changes: Stream.never,
        check: () => Effect.succeed({ status: "available" }),
      }),
    ),
  ),
);

it.effect("a command id reused concurrently for two threads succeeds for only one", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const threadIds = [ThreadId.make("thread:race-a"), ThreadId.make("thread:race-b")];
    for (const threadId of threadIds) {
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make(`create:${threadId}`),
        threadId,
        projectId: ProjectId.make("project:receipt-race"),
        title: threadId,
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
    }

    const arrived = yield* Ref.make(0);
    const bothArrived = yield* Deferred.make<void>();
    capabilityGate = Effect.gen(function* () {
      if ((yield* Ref.updateAndGet(arrived, (count) => count + 1)) === 2) {
        yield* Deferred.succeed(bothArrived, undefined);
      }
      yield* Deferred.await(bothArrived);
    });
    const setModel = (threadId: ThreadId) =>
      orchestrator.dispatch({
        type: "thread.model-selection.set",
        commandId: CommandId.make("command:shared"),
        threadId,
        modelSelection: { ...modelSelection, model: "gpt-6" },
      });
    const exits = yield* Effect.forEach(threadIds, (threadId) => Effect.exit(setModel(threadId)), {
      concurrency: "unbounded",
    }).pipe(Effect.ensuring(Effect.sync(() => (capabilityGate = undefined))));

    const winner = exits.findIndex(Exit.isSuccess);
    const loser = exits.findIndex(Exit.isFailure);
    assert.isAtLeast(winner, 0);
    assert.isAtLeast(loser, 0);
    const winnerExit = exits[winner]!;
    const loserExit = exits[loser]!;
    assert.isTrue(Exit.isSuccess(winnerExit) && Exit.isFailure(loserExit));
    if (Exit.isFailure(loserExit)) {
      const error = Cause.findErrorOption(loserExit.cause);
      assert.isTrue(error._tag === "Some");
      if (error._tag === "Some") {
        assert.equal(error.value._tag, "OrchestratorCommandIdConflictError");
        if (error.value._tag === "OrchestratorCommandIdConflictError") {
          assert.equal(error.value.receiptThreadId, threadIds[winner]);
          assert.equal(error.value.commandThreadId, threadIds[loser]);
        }
      }
    }

    const models = yield* Effect.forEach(threadIds, (threadId) =>
      projections.getThreadShell(threadId).pipe(Effect.map((shell) => shell?.modelSelection.model)),
    );
    assert.equal(models[winner], "gpt-6");
    assert.equal(models[loser], "gpt-5.1-codex");

    const noOpArrived = yield* Ref.make(0);
    const bothNoOpsArrived = yield* Deferred.make<void>();
    const getThreadRecords = projections.getThreadRecords;
    using _records = vi.spyOn(projections, "getThreadRecords").mockImplementation((...args) =>
      Effect.gen(function* () {
        if ((yield* Ref.updateAndGet(noOpArrived, (count) => count + 1)) === 2) {
          yield* Deferred.succeed(bothNoOpsArrived, undefined);
        }
        yield* Deferred.await(bothNoOpsArrived);
        return yield* getThreadRecords(...args);
      }),
    );
    const closeShare = (threadId: ThreadId) =>
      orchestrator.dispatch({
        type: "thread.guest-share.close",
        commandId: CommandId.make("command:shared-noop"),
        threadId,
      });
    const noOpExits = yield* Effect.forEach(
      threadIds,
      (threadId) => Effect.exit(closeShare(threadId)),
      {
        concurrency: "unbounded",
      },
    );
    const noOpWinner = noOpExits.findIndex(Exit.isSuccess);
    const noOpLoser = noOpExits.findIndex(Exit.isFailure);
    assert.isAtLeast(noOpWinner, 0);
    assert.isAtLeast(noOpLoser, 0);
    const noOpFailure = noOpExits[noOpLoser]!;
    if (Exit.isFailure(noOpFailure)) {
      const error = Cause.findErrorOption(noOpFailure.cause);
      assert.isTrue(error._tag === "Some");
      if (error._tag === "Some") {
        assert.equal(error.value._tag, "OrchestratorCommandIdConflictError");
      }
    }
    const noOpReplay = yield* closeShare(threadIds[noOpWinner]!);
    const noOpSuccess = noOpExits[noOpWinner]!;
    if (Exit.isSuccess(noOpSuccess)) {
      assert.equal(noOpReplay.sequence, noOpSuccess.value.sequence);
      assert.deepEqual(noOpReplay.storedEvents, []);
    }

    // The winner's own thread still replays its receipt.
    const replay = yield* setModel(threadIds[winner]!);
    if (Exit.isSuccess(winnerExit)) {
      assert.equal(replay.sequence, winnerExit.value.sequence);
      assert.isAbove(replay.storedEvents.length, 0);
      assert.deepEqual(
        replay.storedEvents.map((stored) => stored.sequence),
        winnerExit.value.storedEvents.map((stored) => stored.sequence),
      );
    }
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each([true, false])(
  "claims a held Codex start once when the grant wins the race: %s",
  (grantWins) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = ThreadId.make("thread:credit-race");
      const worktreePath = yield* FileSystem.FileSystem.use((fs) => fs.makeTempDirectoryScoped());

      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create:credit-race"),
        threadId,
        projectId: ProjectId.make("project:receipt-race"),
        title: "Credit grant",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath,
        createdBy: "user",
        creationSource: "web",
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("send:credit-race"),
        threadId,
        messageId: MessageId.make("message:credit-race"),
        text: "Review the patch.",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const run = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
      const now = yield* DateTime.now;
      const token = EventId.make("event:credit-race:held");
      const held = {
        ...run,
        codexUsageHold: { token, reason: "usage-limit", resetAt: null },
      } as const;
      const runEvent = (id: EventId, payload: typeof run) =>
        ({
          id,
          type: "run.updated",
          threadId,
          runId: run.id,
          occurredAt: now,
          payload,
        }) as const;
      providerStart.mockClear();
      yield* sink.write({ events: [runEvent(token, held)] });
      const environment = EnvironmentId.make("environment:credit-race");
      const snapshot = yield* projections.getShellSnapshot();
      const storedShell = snapshot.threads.find((shell) => shell.id === threadId);
      const projectedShell = ProjectionStore.threadShellFromProjection(
        yield* orchestrator.getThreadProjection(threadId),
      );
      assert.isDefined(storedShell);
      assert.equal(presentThreadShell(environment, storedShell).runtime?.status, "waiting");
      assert.equal(presentThreadShell(environment, projectedShell).runtime?.status, "waiting");
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const outbox = yield* EffectOutboxV2;
      yield* outbox.enqueue([
        codexHoldStartEffect({
          threadId,
          runId: run.id,
          attemptId: run.activeAttemptId!,
          token,
          nextCheckAt: DateTime.formatIso(DateTime.add(now, { hours: 1 })),
        }),
      ]);
      while (yield* worker.runOnce()) {
        // Drain the original start and any title effects while the admission is still parked.
      }
      yield* outbox.wakeCodexHolds(threadId);
      const grant = orchestrator.dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make("grant:credit-race"),
        threadId,
        allowCodexCreditsForRunId: run.id,
      });
      if (grantWins) {
        const write = sink.writeIfRunCurrent;
        let granted = false;
        using _write = vi.spyOn(sink, "writeIfRunCurrent").mockImplementation((input) => {
          if (
            granted ||
            !input.events.some(
              (event) => event.type === "run.updated" && event.payload.status === "running",
            )
          )
            return write(input);
          granted = true;
          return grant.pipe(Effect.orDie, Effect.andThen(write(input)));
        });
        yield* worker.runOnce();
        assert.isTrue(
          granted,
          JSON.stringify(yield* outbox.get(`effect:codex-usage-hold:${token}`)),
        );
        assert.equal(providerStart.mock.calls.length, 0);
        yield* worker.runOnce();
      } else {
        const beforeClaim = yield* projections.getRun(threadId, run.id);
        assert.equal(beforeClaim?.codexUsageHold?.token, token);
        assert.isTrue(yield* worker.runOnce());
        assert.equal((yield* projections.getRun(threadId, run.id))?.status, "running");

        // Replay the grant's pre-claim read without holding the thread lock during submission.
        using read = vi
          .spyOn(projections, "getRun")
          .mockImplementationOnce(() => Effect.succeed(beforeClaim));
        assert.isTrue(Exit.isFailure(yield* Effect.exit(grant)));
        assert.isAtLeast(read.mock.calls.length, 2);
      }
      assert.equal(providerStart.mock.calls.length, 1);
      assert.equal(
        (yield* projections.getRun(threadId, run.id))?.allowCodexCredits,
        grantWins ? true : undefined,
      );
    }).pipe(Effect.provide(Layer.merge(layerTest, NodeServices.layer))),
);

it.effect("decodes a snapshot with an unknown Codex reset using the old recovery schema", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("thread:unknown-codex-reset");
    yield* orchestrator.dispatch({
      type: "thread.create",
      threadId,
      commandId: CommandId.make("command:unknown-codex-reset"),
      projectId: ProjectId.make("project:receipt-race"),
      title: "Unknown reset",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const thread = yield* projections.getThread(threadId);
    const now = yield* DateTime.now;
    const resetAt = DateTime.formatIso(DateTime.add(now, { minutes: 15 }));
    yield* sink.write({
      events: [
        {
          type: "thread.metadata-updated",
          id: EventId.make("unknown-codex-reset"),
          threadId,
          occurredAt: now,
          payload: {
            ...thread,
            limitRecovery: {
              runId: RunId.make("run:unknown-codex-reset"),
              resetUnknown: true,
              resetAt,
              autoResume: true,
            },
          },
        },
      ],
    });
    const snapshot = yield* projections.getShellSnapshot();
    const candidate = yield* encodeShellSnapshot({
      ...snapshot,
      projects: [],
    });
    const decoded = yield* decodeLegacyShellSnapshot(candidate);
    assert.equal(
      decoded.threads.find((row) => row.id === threadId)?.limitRecovery?.resetAt,
      resetAt,
    );
  }).pipe(Effect.provide(layerTest)),
);
