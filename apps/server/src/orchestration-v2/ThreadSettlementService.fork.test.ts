import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import { EventId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as TestClock from "effect/testing/TestClock";

import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadSettlementService from "./ThreadSettlementService.ts";
import {
  appThread,
  at,
  DAY_MS,
  makeHarness,
  makeSnapshot,
  makeThread,
  NOW,
  NOW_MS,
  projectionStoreSql,
  runWhenDonePolicy,
  runWhenDoneWorker,
  settledEvent,
  shell,
  startHarness,
} from "./ThreadSettlementService.fork.testkit.ts";

describe("resolveAutoSettlementAt (fork)", () => {
  runWhenDonePolicy({ shell, at, DAY_MS, NOW_MS });
});

describe("ThreadSettlementServiceV2 fork suites (legacy harness)", () => {
  runWhenDoneWorker({ NOW, makeThread, makeHarness, makeSnapshot, startHarness });

  it.effect(
    "coalesces bulk cleanup wakes and still drains children discovered during a sweep",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse(NOW));
        const store = yield* ProjectionStore.ProjectionStoreV2;
        const sweepStarted = yield* Deferred.make<void>();
        const releaseSweep = yield* Deferred.make<void>();
        const childSettled = yield* Deferred.make<void>();
        const parent = appThread("bulk-parent", null);
        const child = {
          ...appThread("bulk-child", null),
          lineage: {
            parentThreadId: parent.id,
            rootThreadId: parent.id,
            relationshipToParent: "subagent" as const,
          },
        };
        const marker = appThread("bulk-marker", "settled");
        const parents = [
          parent,
          ...Array.from({ length: 233 }, (_, i) => appThread(`bulk-parent-${i}`, null)),
        ];
        for (const thread of [...parents, child, marker]) {
          yield* store.apply({
            type: "thread.created",
            id: EventId.make(`created:${thread.id}`),
            threadId: thread.id,
            occurredAt: thread.createdAt,
            payload: thread,
          });
        }
        let blockNextSweep = false;
        const fixture = yield* makeHarness({
          snapshot: makeSnapshot([]),
          settings: {
            ...DEFAULT_SERVER_SETTINGS,
            sidebarAutoSettleAfterDays: null,
            sidebarAutoSettleOnMerge: false,
          },
          projections: {
            ...store,
            getSettlementCandidates: (threadId, readOptions) =>
              Effect.gen(function* () {
                const candidates = yield* store.getSettlementCandidates(threadId, readOptions);
                if (blockNextSweep) {
                  blockNextSweep = false;
                  yield* Deferred.succeed(sweepStarted, undefined);
                  yield* Deferred.await(releaseSweep);
                }
                return candidates;
              }),
          },
          onDispatch: (command): Effect.Effect<void> =>
            Effect.gen(function* () {
              const thread = yield* store.getThread(command.threadId);
              const event = settledEvent({
                ...thread,
                settledOverride: "settled",
                settledAt: DateTime.makeUnsafe(NOW),
              });
              yield* store.apply(event);
              yield* fixture.publishEvent(event);
              yield* Deferred.succeed(childSettled, undefined);
            }).pipe(Effect.orDie),
        });
        yield* Effect.gen(function* () {
          const service = yield* ThreadSettlementService.ThreadSettlementServiceV2;
          yield* startHarness(service, fixture.activation, fixture.snapshotReads);
          yield* Ref.set(fixture.candidateReads, []);
          blockNextSweep = true;
          yield* fixture.publishEvent(settledEvent(marker));
          yield* Deferred.await(sweepStarted);

          for (const [i, thread] of parents.entries()) {
            const type = (["thread.settled", "thread.archived", "thread.deleted"] as const)[i % 3]!;
            const event: OrchestrationV2DomainEvent = {
              type,
              id: EventId.make(`bulk:${thread.id}`),
              threadId: thread.id,
              occurredAt: DateTime.makeUnsafe(NOW),
              payload: {
                ...thread,
                ...(type === "thread.settled"
                  ? { settledOverride: "settled" as const, settledAt: DateTime.makeUnsafe(NOW) }
                  : type === "thread.archived"
                    ? { archivedAt: DateTime.makeUnsafe(NOW) }
                    : { deletedAt: DateTime.makeUnsafe(NOW) }),
              },
            };
            yield* store.apply(event);
            yield* fixture.publishEvent(event);
          }
          const markDelivery = (id: string) =>
            fixture
              .publishEvent({
                type: "thread.created",
                id: EventId.make(id),
                threadId: marker.id,
                occurredAt: marker.createdAt,
                payload: marker,
              })
              .pipe(
                // The next event is observed only after the previous handler has finished enqueueing.
                Effect.andThen(
                  Queue.take(fixture.observedEvents).pipe(
                    Effect.repeat({ until: (seen) => seen === id }),
                  ),
                ),
              );
          yield* markDelivery("bulk-delivered");
          yield* Deferred.succeed(releaseSweep, undefined);
          yield* Deferred.await(childSettled);
          yield* markDelivery("child-delivered");
          yield* service.drain;

          expect(yield* Ref.get(fixture.candidateReads)).toEqual([undefined, undefined, undefined]);
          expect((yield* Ref.get(fixture.commands)).map((command) => command.threadId)).toEqual([
            child.id,
          ]);
          expect((yield* store.getThread(child.id)).settledOverride).toBe("settled");
          expect(yield* Ref.get(fixture.branchCalls)).toEqual([]);
          expect(yield* Ref.get(fixture.summaryCalls)).toEqual([]);
        }).pipe(Effect.provide(fixture.layer));
      }).pipe(Effect.provide(projectionStoreSql)),
  );
});
