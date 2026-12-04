import { assert } from "@effect/vitest";
import {
  type OrchestrationV2DomainEvent,
  type ProviderDriverKind,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Effect from "effect/Effect";
import { vi } from "vite-plus/test";

import * as EventSink from "./EventSink.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderEventIngestor from "./ProviderEventIngestor.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";

/**
 * A provider builds a native child's lineage from its parent as the turn starts. When that parent
 * moved to another root since (reparentSubagent), the child joins the parent's current root, read
 * under the parent's lock, which the move also holds.
 */
export const verifyNativeChildTakesItsParentsCurrentRoot = <E, R>(
  rootThread: Effect.Effect<OrchestrationV2DomainEvent, E, R>,
  driver: ProviderDriverKind,
) =>
  Effect.gen(function* () {
    const eventSink = yield* EventSink.EventSinkV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const ingestor = yield* ProviderEventIngestor.ProviderEventIngestorV2;
    const idAllocator = yield* IdAllocator.IdAllocatorV2;
    const executor = yield* ThreadCommandExecutor.ThreadCommandExecutor;
    const rootEvent = yield* rootThread;
    if (rootEvent.type !== "thread.created") throw new Error("Expected thread fixture");
    const root = rootEvent.payload;
    const parentThreadId = ThreadId.make(`${root.id}:moved-parent`);
    const newRootThreadId = ThreadId.make(`${root.id}:new-root`);
    const parent = {
      ...root,
      id: parentThreadId,
      title: "Moved subagent",
      activeProviderThreadId: null,
      lineage: {
        parentThreadId: newRootThreadId,
        relationshipToParent: "subagent" as const,
        rootThreadId: newRootThreadId,
      },
    };
    yield* eventSink.write({
      events: [
        rootEvent,
        {
          ...rootEvent,
          id: yield* idAllocator.allocate.event({ threadId: parentThreadId }),
          threadId: parentThreadId,
          payload: parent,
        },
      ],
    });
    const childThreadId = idAllocator.derive.threadFromProviderThread({
      driver,
      nativeThreadId: "native-child-of-moved-parent",
    });
    const providerSessionId = yield* idAllocator.allocate.providerSession({
      providerInstanceId: root.modelSelection.instanceId,
      threadId: parentThreadId,
    });
    const locks: Array<ThreadId> = [];
    const withLock = executor.withLock;
    const recordLock: typeof withLock = (key, effect) =>
      withLock(
        key,
        Effect.andThen(
          Effect.sync(() => locks.push(key)),
          effect,
        ),
      );
    // Recorded as each lock is acquired.
    const lockSpy = vi.spyOn(executor, "withLock").mockImplementation(recordLock);
    yield* ingestor
      .ingestNormalized({
        providerSessionId,
        providerInstanceId: root.modelSelection.instanceId,
        threadId: parentThreadId,
        event: {
          type: "app_thread.created",
          driver,
          appThread: {
            ...parent,
            id: childThreadId,
            title: "Native child",
            // The snapshot the adapter took before its parent moved.
            lineage: {
              parentThreadId,
              relationshipToParent: "subagent",
              rootThreadId: root.id,
            },
          },
        },
      })
      .pipe(Effect.ensuring(Effect.sync(() => lockSpy.mockRestore())));
    assert.deepEqual(locks.slice(0, 2), [parentThreadId, childThreadId]);
    assert.equal(
      (yield* projections.findThread(childThreadId))?.lineage.rootThreadId,
      newRootThreadId,
    );
  });
