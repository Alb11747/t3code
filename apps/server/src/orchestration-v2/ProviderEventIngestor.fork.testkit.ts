import { assert } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { NodeId, RuntimeRequestId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DomainEvent,
  OrchestrationV2ExecutionNode,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerConfig from "../config.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderEventIngestor from "./ProviderEventIngestor.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";

const layerTestDatabase = SqlitePersistence.layerMemory;
const layerTestStores = Layer.merge(
  EventStore.layer,
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layer)),
).pipe(Layer.provide(layerTestDatabase));

export const layerTestEventSink = EventSink.layer.pipe(
  Layer.provide(Layer.mergeAll(layerTestStores, layerTestDatabase)),
);

const layerGit = GitVcsDriver.layer.pipe(
  Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "ingestor-git-" })),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

const layerEmptyInstances = Layer.succeed(ProviderInstanceRegistry.ProviderInstanceRegistry, {
  getInstance: () => Effect.undefined,
  listInstances: Effect.succeed([]),
  listUnavailable: Effect.succeed([]),
  streamChanges: Stream.empty,
  subscribeChanges: Effect.never,
});
export const makeLayerTest = <E>(
  ingestorEventSink: Layer.Layer<EventSink.EventSinkV2, E>,
  instances = layerEmptyInstances,
) =>
  Layer.mergeAll(
    instances,
    layerTestDatabase,
    layerTestStores,
    layerTestEventSink,
    IdAllocator.layer,
    ThreadCommandExecutor.layer,
    ProviderEventIngestor.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          instances,
          layerTestStores,
          ingestorEventSink,
          IdAllocator.layer,
          ThreadCommandExecutor.layer,
        ).pipe(Layer.provideMerge(layerGit)),
      ),
    ),
  ).pipe(Layer.provideMerge(layerGit));
export const layerTest = makeLayerTest(layerTestEventSink);
export const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.4",
} satisfies ModelSelection;
export const CODEX_DRIVER = ProviderDriverKind.make("codex");

export function threadCreatedEvent(
  now: DateTime.Utc,
): Effect.Effect<
  OrchestrationV2DomainEvent,
  IdAllocator.IdAllocatorV2Error,
  IdAllocator.IdAllocatorV2
> {
  return Effect.gen(function* () {
    const idAllocator = yield* IdAllocator.IdAllocatorV2;
    const projectId = yield* idAllocator.allocate.project({
      fixtureName: "provider-event-ingestor",
    });
    const threadId = yield* idAllocator.allocate.thread({
      fixtureName: "provider-event-ingestor",
      projectId,
    });
    const providerThreadId = idAllocator.derive.providerThread({
      driver: CODEX_DRIVER,
      nativeThreadId: "native-thread",
    });
    const thread: OrchestrationV2AppThread = {
      createdBy: "user",
      creationSource: "web",
      id: threadId,
      projectId,
      title: "Provider event ingestor",
      providerInstanceId: modelSelection.instanceId,
      modelSelection: modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      branchPullRequest: null,
      activeOrderKey: null,
      activeProviderThreadId: providerThreadId,
      lineage: {
        parentThreadId: null,
        relationshipToParent: null,
        rootThreadId: threadId,
      },
      forkedFrom: null,
      createdAt: now,
      updatedAt: now,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    };

    return {
      id: yield* idAllocator.allocate.event({ threadId }),
      type: "thread.created",
      threadId,
      occurredAt: now,
      payload: thread,
    };
  });
}

export const checkAnswer = (update: "turn completion" | "question conversion") =>
  Effect.gen(function* () {
    const eventSink = yield* EventSink.EventSinkV2;
    const eventStore = yield* EventStore.EventStoreV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const idAllocator = yield* IdAllocator.IdAllocatorV2;
    const now = yield* DateTime.now;
    const threadEvent = yield* threadCreatedEvent(now);
    const threadId = threadEvent.threadId;
    const providerSessionId = yield* idAllocator.allocate.providerSession({
      providerInstanceId: modelSelection.instanceId,
      threadId,
    });
    const providerThreadId = idAllocator.derive.providerThread({
      driver: CODEX_DRIVER,
      nativeThreadId: `${threadId}:race`,
    });
    const providerTurnId = idAllocator.derive.providerTurn({
      driver: CODEX_DRIVER,
      nativeTurnId: `${threadId}:race`,
    });
    const nodeId = NodeId.make(`${threadId}:question`);
    const request: OrchestrationV2RuntimeRequest = {
      id: RuntimeRequestId.make(`${threadId}:question`),
      nodeId,
      providerTurnId,
      nativeRequestRef: null,
      kind: "user_input",
      status: "pending",
      responseCapability: { type: "live", providerSessionId },
      createdAt: now,
      resolvedAt: null,
    };
    const node: OrchestrationV2ExecutionNode = {
      id: nodeId,
      threadId,
      runId: null,
      parentNodeId: null,
      rootNodeId: nodeId,
      kind: "user_input_request",
      status: "waiting",
      countsForRun: false,
      providerThreadId,
      providerTurnId,
      nativeItemRef: null,
      runtimeRequestId: request.id,
      checkpointScopeId: null,
      startedAt: now,
      completedAt: null,
    };
    const item: OrchestrationV2TurnItem = {
      id: TurnItemId.make(`${threadId}:question`),
      threadId,
      runId: null,
      nodeId,
      providerThreadId,
      providerTurnId,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "waiting",
      title: "Which option?",
      startedAt: now,
      completedAt: null,
      updatedAt: now,
      type: "user_input_request",
      requestId: request.id,
      questions: [],
    };
    const seedEvents: Array<OrchestrationV2DomainEvent> = [threadEvent];
    for (const payload of [
      { type: "runtime-request.updated" as const, payload: request },
      { type: "node.updated" as const, payload: node },
      { type: "turn-item.updated" as const, payload: item },
    ])
      seedEvents.push({
        id: yield* idAllocator.allocate.event({ threadId }),
        threadId,
        occurredAt: now,
        ...payload,
      });
    yield* eventSink.write({ events: seedEvents });
    const normalized = yield* Deferred.make<void>();
    const releaseWrite = yield* Deferred.make<void>();
    const gatedSink = EventSink.EventSinkV2.of({
      ...eventSink,
      write: (input) =>
        Deferred.succeed(normalized, undefined).pipe(
          Effect.andThen(Deferred.await(releaseWrite)),
          Effect.andThen(eventSink.write(input)),
        ),
    });
    const ingestor = yield* ProviderEventIngestor.ProviderEventIngestorV2.pipe(
      Effect.provide(Layer.fresh(ProviderEventIngestor.layer)),
      Effect.provideService(EventSink.EventSinkV2, gatedSink),
    );
    const pendingWrite = yield* ingestor
      .ingestNormalized({
        providerSessionId,
        providerInstanceId: modelSelection.instanceId,
        threadId,
        event:
          update === "turn completion"
            ? {
                type: "provider_turn.updated",
                driver: CODEX_DRIVER,
                providerTurn: {
                  id: providerTurnId,
                  providerThreadId,
                  nodeId,
                  runAttemptId: null,
                  nativeTurnRef: null,
                  ordinal: 1,
                  status: "completed",
                  startedAt: now,
                  completedAt: now,
                },
              }
            : {
                type: "runtime_request.updated",
                driver: CODEX_DRIVER,
                runtimeRequest: { ...request, responseCapability: { type: "message" } },
              },
      })
      .pipe(Effect.forkScoped);
    yield* Deferred.await(normalized);
    const answers = { decision: "Use the existing workspace" };
    const responseEvents: Array<OrchestrationV2DomainEvent> = [];
    for (const payload of [
      {
        type: "runtime-request.updated" as const,
        payload: { ...request, status: "resolved" as const, answers, resolvedAt: now },
      },
      {
        type: "node.updated" as const,
        payload: { ...node, status: "completed" as const, completedAt: now },
      },
      {
        type: "turn-item.updated" as const,
        payload: { ...item, status: "completed" as const, completedAt: now },
      },
    ])
      responseEvents.push({
        id: yield* idAllocator.allocate.event({ threadId }),
        threadId,
        occurredAt: now,
        ...payload,
      });
    yield* eventSink.write({ events: responseEvents });
    yield* Deferred.succeed(releaseWrite, undefined);
    const committed = yield* Fiber.join(pendingWrite);
    assert.deepEqual(
      committed.map((stored) => stored.event.type),
      update === "turn completion" ? ["provider-turn.updated"] : [],
    );
    const projection = yield* projections.getThreadProjection(threadId);
    const answered = projection.runtimeRequests.find((entry) => entry.id === request.id)!;
    assert.equal(answered.status, "resolved");
    assert.deepEqual(answered.answers, answers);
    assert.equal(projection.nodes.find((entry) => entry.id === nodeId)!.status, "completed");
    assert.equal(projection.turnItems.find((entry) => entry.id === item.id)!.status, "completed");
    const history = yield* eventStore.read({ threadId }).pipe(Stream.runCollect);
    assert.isFalse(
      history.some(
        (stored) =>
          stored.event.type === "runtime-request.updated" &&
          stored.event.payload.status === "cancelled",
      ),
    );
  });
