import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  RunAttemptId,
  RunId,
  RuntimeRequestId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Layer from "effect/Layer";
import {
  makeProviderThread,
  makeRun,
  makeThread,
  providerThreadUpdatedEvent,
  runEvent,
  threadCreatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
const layer = EventSink.layer.pipe(
  Layer.provideMerge(
    Layer.merge(
      EventStore.layer,
      ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
    ),
  ),
  Layer.provide(Sqlite.layerMemory),
);

it.effect("rejects a planned approval response after the request closes", () =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const threadId = ThreadId.make("approval-thread");
    const providerInstanceId = ProviderInstanceId.make("codex");
    const nodeId = NodeId.make("approval-node");
    const requestId = RuntimeRequestId.make("approval-request");
    const request = {
      id: requestId,
      nodeId,
      providerTurnId: null,
      nativeRequestRef: null,
      kind: "command",
      status: "pending",
      responseCapability: {
        type: "live",
        providerSessionId: ProviderSessionId.make("approval-session"),
      },
      createdAt: now,
      resolvedAt: null,
    } as const;
    yield* sink.write({
      events: [
        {
          id: EventId.make("approval-thread-created"),
          type: "thread.created",
          threadId,
          occurredAt: now,
          payload: {
            id: threadId,
            projectId: ProjectId.make("project"),
            title: "Approval",
            createdBy: "user",
            creationSource: "web",
            providerInstanceId,
            modelSelection: { instanceId: providerInstanceId, model: "gpt-5" },
            runtimeMode: "auto-accept-edits",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
            archivedAt: null,
            deletedAt: null,
            settledOverride: null,
            settledAt: null,
            snoozedUntil: null,
            snoozedAt: null,
            lastVisitedAt: null,
          },
        },
        {
          id: EventId.make("approval-pending"),
          type: "runtime-request.updated",
          threadId,
          occurredAt: now,
          payload: request,
        },
      ],
    });
    const response = {
      commandId: CommandId.make("approve"),
      commandType: "runtime-request.respond",
      threadId,
      acceptedAt: now,
      effects: [],
      events: [
        {
          id: EventId.make("approval-response"),
          type: "runtime-request.updated",
          threadId,
          occurredAt: now,
          payload: { ...request, status: "resolved", resolvedAt: now, decision: "accept" },
        },
      ],
    } as const;
    yield* sink.write({
      events: [
        {
          id: EventId.make("approval-withdrawn"),
          type: "runtime-request.updated",
          threadId,
          occurredAt: now,
          payload: { ...request, status: "cancelled", resolvedAt: now },
        },
      ],
    });
    const rejected = yield* sink.commitCommand(response);
    assert.equal(rejected.receipt.status, "rejected");
    assert.deepEqual(rejected.storedEvents, []);
    assert.equal((yield* projections.getRuntimeRequest(threadId, requestId))?.status, "cancelled");
    assert.deepEqual((yield* sink.commitCommand(response)).receipt, rejected.receipt);
  }).pipe(Effect.provide(layer)),
);

// December 26, 2026: the command wake ran, but the finished command still blocked the parent.
it.effect.each(["before", "after"] as const)(
  "does not restore a command cleared %s its wake claims the provider thread",
  (order) =>
    Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("command-wake");
      const providerThreadId = ProviderThreadId.make("codex");
      const activeAttemptId = RunAttemptId.make("waiting");
      const old = makeRun(threadId, RunId.make("waiting"), now, {
        providerThreadId,
        activeAttemptId,
      });
      const command = (taskId: string) =>
        ({ taskId, runId: old.id, kind: "command", awaited: true }) as const;
      const remaining = order === "before" ? [command("running")] : [];
      const waiting = makeProviderThread(threadId, providerThreadId, now, {
        pendingBackgroundTasks: [command("finished"), ...remaining],
      });
      yield* sink.write({
        events: [
          threadCreatedEvent("thread", makeThread(threadId, now)),
          runEvent("waiting", "run.created", old),
          providerThreadUpdatedEvent("marked", waiting),
        ],
      });
      const clear = sink.writeIfProviderThreadOwner({
        providerThreadId,
        runId: old.id,
        activeAttemptId,
        expectedLastRunOrdinal: old.ordinal,
        events: [
          providerThreadUpdatedEvent("clear", {
            ...waiting,
            pendingBackgroundTasks: remaining,
          }),
        ],
      });
      const attempt = RunAttemptId.make("wake");
      const wake = makeRun(threadId, RunId.make("wake"), now, {
        providerThreadId,
        ordinal: 2,
        activeAttemptId: attempt,
        status: "starting",
      });
      // Dispatch planned from the waiting snapshot before the adapter published the clear.
      const claim = { ...waiting, lastRunOrdinal: wake.ordinal, status: "active" as const };
      if (order === "before") assert.isTrue((yield* clear).committed);
      yield* sink.commitCommand({
        commandType: "message.dispatch",
        commandId: CommandId.make("wake"),
        threadId,
        acceptedAt: now,
        effects: [],
        events: [providerThreadUpdatedEvent("claim", claim), runEvent("wake", "run.created", wake)],
      });
      if (order === "after") assert.isTrue((yield* clear).committed);
      const started = yield* sink.writeIfRunCurrent({
        threadId,
        runId: wake.id,
        activeAttemptId: attempt,
        expectedStatus: "starting",
        loadedFromBackgroundTasks: claim.pendingBackgroundTasks,
        events: [providerThreadUpdatedEvent("loaded", claim)],
      });
      assert.isTrue(started.committed);
      const stored = (yield* projections.getThreadProjection(threadId)).providerThreads[0]!;
      assert.equal(stored.lastRunOrdinal, wake.ordinal);
      assert.deepEqual(stored.pendingBackgroundTasks, remaining);
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "a superseding turn revokes outage ownership without replaying stale queue snapshots",
  () =>
    Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("outage");
      const queued = (id: string, ordinal: number) =>
        makeRun(threadId, RunId.make(id), now, { ordinal, status: "queued", queueHeld: true });
      const old = makeRun(threadId, RunId.make("old"), now, { status: "failed" });
      const prompt = queued("prompt", 2);
      const wake = queued("wake", 3);
      const notice = makeRun(threadId, RunId.make("notice"), now, {
        ordinal: 4,
        status: "running",
        startedAt: now,
      });
      yield* sink.write({
        events: [
          threadCreatedEvent("thread", makeThread(threadId, now)),
          ...[old, prompt, wake, notice].map((r) =>
            runEvent(r.id, "run.created", { ...r, queueHeld: undefined }),
          ),
        ],
      });
      const owned = { ...prompt, outageHeld: true as const };
      const ownedWake = { ...wake, outageHeld: true as const };
      yield* sink.write({
        events: [
          runEvent("hold", "run.updated", owned),
          runEvent("hold-wake", "run.updated", ownedWake),
        ],
      });
      yield* sink.write({ events: [runEvent("late", "run.updated", old)] });
      assert.isTrue((yield* store.getHeldQueuedRuns(threadId)).every((r) => r.outageHeld));
      yield* sink.write({
        events: [
          runEvent("failed", "run.updated", { ...ownedWake, status: "failed", completedAt: now }),
          runEvent("reorder", "run.updated", { ...owned, queuePosition: 4 }),
        ],
      });
      const { runs } = yield* store.getThreadRecords(threadId, ["runs"]);
      assert.equal(runs.find((r) => r.id === wake.id)?.status, "failed");
      assert.deepInclude(
        runs.find((r) => r.id === prompt.id)!,
        { queueHeld: true, queuePosition: 4 },
      );
      assert.isFalse(runs.some((r) => r.outageHeld));
      yield* sink.write({
        events: [
          runEvent("edit", "run.updated", owned),
          runEvent("send", "run.created", { ...queued("late-send", 5), outageHeld: true }),
        ],
      });
      const held = yield* store.getHeldQueuedRuns(threadId);
      assert.lengthOf(held, 2);
      assert.isFalse(held.some((r) => r.outageHeld));
      const fresh = queued("fresh", 6);
      yield* sink.write({
        events: [runEvent("fresh", "run.created", { ...fresh, queueHeld: undefined })],
      });
      yield* sink.write({
        events: [runEvent("fresh-hold", "run.updated", { ...fresh, outageHeld: true })],
      });
      assert.isTrue((yield* store.getHeldQueuedRuns(threadId)).some((r) => r.outageHeld));
      yield* sink.write({
        events: [
          runEvent("cancel", "run.updated", { ...notice, status: "cancelled", completedAt: now }),
        ],
      });
      assert.isFalse((yield* store.getHeldQueuedRuns(threadId)).some((r) => r.outageHeld));
    }).pipe(Effect.provide(layer)),
);

it.effect.each(["starting", "running"] as const)(
  "restart cancellation preserves outage holds for an unaccepted %s notice",
  (status) =>
    Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("unaccepted-notice");
      const prompt = makeRun(threadId, RunId.make("prompt"), now, { status: "queued" });
      const notice = makeRun(threadId, RunId.make("notice"), now, { ordinal: 2, status });
      yield* sink.write({
        events: [
          threadCreatedEvent("thread", makeThread(threadId, now)),
          runEvent("prompt", "run.created", prompt),
          runEvent("notice", "run.created", notice),
        ],
      });
      yield* sink.write({
        events: [runEvent("hold", "run.updated", { ...prompt, queueHeld: true, outageHeld: true })],
      });
      // Startup rewinds a running notice if the provider never accepted it.
      yield* sink.write({
        events: [
          runEvent("cancel", "run.updated", {
            ...notice,
            status: "cancelled",
            startedAt: null,
            completedAt: now,
          }),
        ],
      });
      assert.deepEqual(
        (yield* store.getHeldQueuedRuns(threadId)).map((r) => [r.id, r.outageHeld]),
        [[prompt.id, true]],
      );
    }).pipe(Effect.provide(layer)),
);
