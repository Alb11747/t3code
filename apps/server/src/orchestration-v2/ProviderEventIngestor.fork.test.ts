import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import { NodeId, RuntimeRequestId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2RuntimeRequest,
  OrchestrationV2ExecutionNode,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import * as ProjectionStore from "./ProjectionStore.ts";
import * as EventSink from "./EventSink.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderEventIngestor from "./ProviderEventIngestor.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import { UsageLimitResetFallback } from "../usage/UsageLimitSources.ts";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";

import {
  modelSelection,
  CODEX_DRIVER,
  layerTest,
  layerTestEventSink,
  makeLayerTest,
  threadCreatedEvent,
  checkAnswer,
} from "./ProviderEventIngestor.fork.testkit.ts";
import { CursorProviderCapabilities } from "@t3tools/provider-cursor/testing";
it.effect("takes a hub's reset for an unreset usage_limit, then refreshes the snapshot", () =>
  Effect.gen(function* () {
    const refreshed = yield* Deferred.make<void>();
    const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
      instanceId: ProviderInstanceId.make("cursor-work"),
      driver: ProviderDriverKind.make("cursor"),
      getCapabilities: () => Effect.succeed(CursorProviderCapabilities),
      planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
      openSession: () => Effect.die("Snapshot refresh must not start a provider session"),
    };
    const instance: ProviderInstance = {
      instanceId: ProviderInstanceId.make("cursor-work"),
      driverKind: ProviderDriverKind.make("cursor"),
      continuationIdentity: {
        driverKind: ProviderDriverKind.make("cursor"),
        continuationKey: "work",
      },
      enabled: true,
      displayName: undefined,
      orchestrationAdapter: adapter,
      textGeneration: {
        generateBranchName: () => Effect.die("unused"),
        generateCommitMessage: () => Effect.die("unused"),
        generatePrContent: () => Effect.die("unused"),
        generateThreadTitle: () => Effect.die("unused"),
        generateReviewGuide: () => Effect.die("unused"),
        generateTranscriptionPostProcessing: () => Effect.die("unused"),
      },
      snapshot: {
        refreshUsage: () => Deferred.succeed(refreshed, undefined).pipe(Effect.asVoid),
        getSnapshot: Effect.succeed({
          auth: { status: "authenticated", endpoint: "http://hub.test:8317" },
        } as ServerProvider),
        refresh: Effect.die("unused"),
        resolveMaintenance: () => Effect.die("unused"),
        applyUsageLimits: () => Effect.die("unused"),
        streamChanges: Stream.empty,
      },
    };
    const lookups: ProviderInstanceId[] = [];
    const hubLookups: Array<[string, string, string | null]> = [];
    const instances = Layer.succeed(ProviderInstanceRegistry.ProviderInstanceRegistry, {
      listInstances: Effect.succeed([instance]),
      listUnavailable: Effect.succeed([]),
      streamChanges: Stream.empty,
      subscribeChanges: Effect.never,
      getInstance: (id) =>
        Effect.sync(() => {
          lookups.push(id);
          return id === instance.instanceId ? instance : undefined;
        }),
    });
    yield* Effect.gen(function* () {
      const now = yield* DateTime.now;
      const eventSink = yield* EventSink.EventSinkV2;
      const ingestor = yield* ProviderEventIngestor.ProviderEventIngestorV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const threadEvent = yield* threadCreatedEvent(now);
      yield* eventSink.write({ events: [threadEvent] });
      const input = {
        providerSessionId: yield* idAllocator.allocate.providerSession({
          providerInstanceId: instance.instanceId,
          threadId: threadEvent.threadId,
        }),
        providerInstanceId: instance.instanceId,
        threadId: threadEvent.threadId,
      };
      for (const failureClass of ["validation_error", "usage_limit"] as const) {
        const stored = yield* ingestor.ingestNormalized({
          ...input,
          event: {
            type: "turn.terminal",
            driver: instance.driverKind,
            providerThreadId: idAllocator.derive.providerThread({
              driver: instance.driverKind,
              nativeThreadId: "limited",
            }),
            providerTurnId: idAllocator.derive.providerTurn({
              driver: instance.driverKind,
              nativeTurnId: failureClass,
            }),
            runOrdinal: 1,
            failureItemOrdinal: 1,
            submittedModel: "retry-model",
            status: "failed",
            failure: makeProviderFailure({
              class: failureClass,
              message: "Provider rejected turn.",
            }),
            threadDisposition: "reusable",
          },
        });
        assert.equal(stored.length, 1);
        if (failureClass === "validation_error") assert.deepEqual(lookups, []);
        else {
          const event = stored[0]?.event;
          assert.equal(
            event?.type === "turn-item.updated" && event.payload.type === "error"
              ? event.payload.failure.resetAt
              : undefined,
            "2026-11-13T18:00:00.000Z",
          );
        }
      }
      assert.deepEqual(lookups, [instance.instanceId, instance.instanceId]);
      assert.deepEqual(hubLookups, [["cursor", "http://hub.test:8317", "retry-model"]]);
      yield* Deferred.await(refreshed);
    }).pipe(
      Effect.provide(
        makeLayerTest(layerTestEventSink, instances).pipe(
          Layer.provide(NodeCrypto.layerSecureRandom),
        ),
      ),
      Effect.provideService(UsageLimitResetFallback, {
        resetAt: (driver, endpoint, model) =>
          Effect.sync(() => {
            hubLookups.push([driver, endpoint, model]);
            return "2026-11-13T18:00:00.000Z";
          }),
      }),
    );
  }),
);

it.layer(layerTest.pipe(Layer.provide(NodeCrypto.layerSecureRandom)))(
  "ProviderEventIngestorV2",
  (it) => {
    it.effect("preserves an answer committed during question conversion", () =>
      checkAnswer("question conversion"),
    );

    it.effect.each(["interrupted", "control"] as const)(
      "rejects a late pending event for a withdrawn approval after %s",
      (terminal) =>
        Effect.gen(function* () {
          const now = yield* DateTime.now;
          const eventSink = yield* EventSink.EventSinkV2;

          const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
          const ingestor = yield* ProviderEventIngestor.ProviderEventIngestorV2;
          const idAllocator = yield* IdAllocator.IdAllocatorV2;
          const threadEvent = yield* threadCreatedEvent(now);
          const threadId = threadEvent.threadId;
          const providerSessionId = yield* idAllocator.allocate.providerSession({
            providerInstanceId: modelSelection.instanceId,
            threadId,
          });
          const providerThreadId = idAllocator.derive.providerThread({
            driver: CODEX_DRIVER,
            nativeThreadId: `${threadId}:questions`,
          });
          const providerTurnId = idAllocator.derive.providerTurn({
            driver: CODEX_DRIVER,
            nativeTurnId: `${threadId}:questions`,
          });
          const nodeId = NodeId.make(`${threadId}:approval`);

          const request: OrchestrationV2RuntimeRequest = {
            id: RuntimeRequestId.make(`${threadId}:approval`),
            nodeId,
            providerTurnId: providerTurnId,
            nativeRequestRef: null,
            kind: "command",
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
            kind: "approval_request",
            status: "waiting",
            countsForRun: false,
            providerThreadId,
            providerTurnId: request.providerTurnId,
            nativeItemRef: null,
            runtimeRequestId: request.id,
            checkpointScopeId: null,
            startedAt: now,
            completedAt: null,
          };
          const item: OrchestrationV2TurnItem = {
            id: TurnItemId.make(`${threadId}:approval`),
            threadId,
            runId: null,
            nodeId,
            providerThreadId,
            providerTurnId: request.providerTurnId,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 0,
            status: "waiting",
            title: "Which option?",
            startedAt: now,
            completedAt: null,
            updatedAt: now,

            type: "approval_request",
            requestId: request.id,
            requestKind: "command",
          };
          yield* eventSink.write({ events: [threadEvent] });
          if (terminal === "interrupted") {
            yield* ingestor.ingestNormalized({
              providerSessionId,
              providerInstanceId: modelSelection.instanceId,
              threadId,
              event: {
                type: "runtime_request.updated",
                driver: CODEX_DRIVER,
                runtimeRequest: request,
                artifacts: { node, turnItem: item },
              },
            });
          }
          const input = {
            providerSessionId,
            providerInstanceId: modelSelection.instanceId,
            threadId,
            event:
              terminal === "control"
                ? {
                    type: "turn.terminal" as const,
                    driver: CODEX_DRIVER,
                    providerThreadId,
                    providerTurnId,
                    runOrdinal: 1,
                    status: "completed" as const,
                    failure: null,
                    threadDisposition: "reusable" as const,
                  }
                : {
                    type: "provider_turn.updated" as const,
                    driver: CODEX_DRIVER,

                    providerTurn: {
                      id: providerTurnId,
                      providerThreadId,
                      nodeId: NodeId.make(`${threadId}:root`),
                      runAttemptId: null,
                      nativeTurnRef: null,
                      ordinal: 1,
                      status: terminal,
                      startedAt: now,
                      completedAt: now,
                    },
                  },
          };

          yield* ingestor.ingestNormalized(input);
          const before = yield* projectionStore.getRuntimeResponseContext(threadId, request.id);
          // Upstream cancels a turn's live approvals when the turn ends, so the provider's
          // withdrawal after an interrupted turn finds the approval already closed.
          assert.equal(before.request?.status, terminal === "control" ? undefined : "cancelled");
          const withdrawal = yield* ingestor.ingestNormalized({
            providerSessionId,
            providerInstanceId: modelSelection.instanceId,
            threadId,
            event: {
              type: "runtime_request.updated",
              driver: CODEX_DRIVER,
              runtimeRequest: { ...request, status: "cancelled", resolvedAt: now },
              artifacts: {
                node: { ...node, status: "cancelled", completedAt: now },
                turnItem: { ...item, status: "cancelled", completedAt: now },
              },
            },
          });
          assert.deepEqual(
            withdrawal.map((stored) => stored.event.type),
            terminal === "control" ? ["runtime-request.updated"] : [],
          );
          const closedApproval = yield* projectionStore.getRuntimeResponseContext(
            threadId,
            request.id,
          );
          assert.equal(closedApproval.request?.status, "cancelled");
          if (terminal === "control") {
            assert.isUndefined(closedApproval.node);
            assert.isUndefined(closedApproval.item);
          } else {
            assert.equal(closedApproval.node?.status, "cancelled");
            assert.equal(closedApproval.item?.status, "cancelled");
          }
          const latePending = yield* ingestor.ingestNormalized({
            providerSessionId,
            providerInstanceId: modelSelection.instanceId,
            threadId,
            event: {
              type: "runtime_request.updated",
              driver: CODEX_DRIVER,
              runtimeRequest: request,
              artifacts: { node: node, turnItem: item },
            },
          });
          assert.deepEqual(latePending, []);
          const afterLatePending = yield* projectionStore.getRuntimeResponseContext(
            threadId,
            request.id,
          );
          assert.equal(afterLatePending.request?.status, "cancelled");
        }),
    );
  },
);
