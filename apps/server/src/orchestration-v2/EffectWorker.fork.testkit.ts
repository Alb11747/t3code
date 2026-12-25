import type { EffectWorkerFixtures } from "./EffectWorker.test.ts";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  ProjectId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as TestClock from "effect/testing/TestClock";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";

export function runEffectWorkerForkSuite({
  layerExecutorFor,
  threadId,
  runId,
  restartEffect,
}: EffectWorkerFixtures) {
  it.effect(
    "wakes a held Codex start across restart and rechecks without blocking other effects",
    () =>
      Effect.gen(function* () {
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        yield* TestClock.setTime(Date.parse("2026-12-02T12:00:00Z"));
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread:held-codex");
        const runId = RunId.make("run:held-codex");
        const holdEffectId = "effect:codex-usage-hold:event:held-codex";
        const workerId = "test-worker";
        yield* outbox.enqueue([
          {
            id: holdEffectId,
            commandId: CommandId.make("command:held-codex"),
            threadId,
            request: {
              type: "provider-turn.admit",
              runId,
              attemptId: RunAttemptId.make("attempt:held-codex"),
              codexHoldToken: "event:held-codex",
            },
            availableAt: DateTime.add(now, { minutes: 15 }),
          },
          {
            id: "effect:unrelated",
            commandId: CommandId.make("command:unrelated"),
            threadId,
            request: { type: "terminal.cleanup" },
          },
        ]);
        const beforeWake = yield* outbox.claimNext({ workerId });
        assert.equal(Option.getOrThrow(beforeWake).id, "effect:unrelated");
        yield* outbox.succeed({ effectId: "effect:unrelated", workerId });
        assert.deepEqual(yield* outbox.reconcileAfterProcessLoss, { requeued: 0, cancelled: 0 });
        assert.isTrue(Option.isNone(yield* outbox.claimNext({ workerId })));

        yield* outbox.wakeCodexHolds(threadId);
        yield* outbox.wakeCodexHolds(threadId);
        const resumed = Option.getOrThrow(yield* outbox.claimNext({ workerId }));
        assert.equal(resumed.id, holdEffectId);
        assert.deepEqual(resumed.request, {
          type: "provider-turn.admit",
          runId,
          attemptId: RunAttemptId.make("attempt:held-codex"),
          codexHoldToken: "event:held-codex",
        });
        const codexWakeRevision = yield* outbox.codexWakeRevision;
        yield* outbox.wakeCodexHolds(threadId);
        yield* outbox.retry({
          effectId: holdEffectId,
          workerId,
          error: "",
          delayMs: 0,
          admission: {
            _tag: "CodexAdmissionDelay",
            availableAt: DateTime.add(now, { minutes: 15 }),
            codexWakeRevision,
          },
        });
        const rechecked = Option.getOrThrow(yield* outbox.claimNext({ workerId }));
        assert.equal(rechecked.id, holdEffectId);
        assert.equal(rechecked.attemptCount, 1);
        assert.deepEqual(yield* outbox.reconcileAfterProcessLoss, { requeued: 1, cancelled: 0 });
        assert.equal(Option.getOrThrow(yield* outbox.claimNext({ workerId })).id, holdEffectId);
        yield* outbox.succeed({ effectId: holdEffectId, workerId });
        yield* outbox.wakeCodexHolds(threadId);
        assert.isTrue(Option.isNone(yield* outbox.claimNext({ workerId })));
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            EffectOutbox.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
            TestClock.layer(),
          ),
        ),
      ),
  );

  it.effect.each(["runOnce", "runRecoveryOnce", "drain"] as const)(
    "%s waits for settlement after the daemon slot timeout",
    (operation) =>
      Effect.gen(function* () {
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        const effectId = "effect:long-execution";
        yield* outbox.enqueue([
          {
            id: effectId,
            commandId: CommandId.make("command:long-execution"),
            threadId,
            request: { type: "terminal.cleanup" },
          },
        ]);
        const reached = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const completed = yield* Deferred.make<void>();
        const layerWorker = EffectWorker.layer.pipe(
          Layer.provide(
            Layer.merge(
              Layer.succeed(EffectOutbox.EffectOutboxV2, outbox),
              Layer.succeed(
                EffectWorker.OrchestrationEffectExecutorV2,
                EffectWorker.OrchestrationEffectExecutorV2.of({
                  execute: () =>
                    Deferred.succeed(reached, undefined).pipe(
                      Effect.andThen(Deferred.await(release)),
                    ),
                }),
              ),
            ),
          ),
        );
        const settling = yield* Effect.gen(function* () {
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const result =
            operation === "drain"
              ? yield* worker.drain(1)
              : yield* operation === "runOnce" ? worker.runOnce() : worker.runRecoveryOnce;
          yield* Deferred.succeed(completed, undefined);
          return result;
        }).pipe(Effect.provide(layerWorker), Effect.forkScoped);
        yield* Deferred.await(reached);
        yield* TestClock.adjust("30 seconds");
        assert.isFalse(yield* Deferred.isDone(completed));
        yield* Deferred.succeed(release, undefined);
        assert.strictEqual(yield* Fiber.join(settling), operation === "drain" ? 1 : true);
        assert.deepEqual(
          yield* outbox.get(effectId).pipe(Effect.map(Option.map((effect) => effect.status))),
          Option.some("succeeded"),
        );
      }).pipe(
        Effect.provide(EffectOutbox.layer.pipe(Layer.provide(SqlitePersistence.layerMemory))),
      ),
  );

  it.effect("wakes the queue when a restart continuation fails for the last time", () =>
    Effect.gen(function* () {
      const processLossCount = 1;
      const now = yield* DateTime.now;
      const instanceId = ProviderInstanceId.make("codex");
      const events = yield* Ref.make<ReadonlyArray<string>>([]);
      const layer = layerExecutorFor({
        events,
        continueAfterRestart: true,
        threads: {
          getThreadRecords: () =>
            Effect.succeed({
              thread: {
                id: threadId,
                projectId: ProjectId.make("project:executor-recovery"),
                providerInstanceId: instanceId,
                archivedAt: null,
                deletedAt: null,
                lineage: { parentThreadId: null, relationshipToParent: null },
              },
              runs: [
                {
                  id: runId,
                  providerInstanceId: instanceId,
                  status: "cancelled",
                  requestedAt: DateTime.subtract(now, { minutes: 22 }),
                  completedAt: now,
                  ordinal: 1,
                },
              ],
              messages: [],
              providerTurns: [],
              runtimeRequests: [],
              turnItems: [],
              attempts: [],
            } as unknown as OrchestrationV2ThreadProjection),
          dispatch: () =>
            Ref.update(events, (entries) => [...entries, "dispatch"]).pipe(
              Effect.andThen(Effect.fail(new Error("dispatch failed") as never)),
            ),
          recoverDelegatedTask: () =>
            Ref.update(events, (entries) => [...entries, "recover-child"]),
          resumeQueue: () => Ref.update(events, (entries) => [...entries, "resume-queue"]),
        },
      });
      yield* Effect.gen(function* () {
        const executor = yield* EffectWorker.OrchestrationEffectExecutorV2;
        yield* Effect.flip(
          executor.execute(
            {
              ...restartEffect(now, { type: "detach" }),
              request: { type: "provider-runtime.continue", sourceRunId: runId, processLossCount },
            },
            { willRetry: false },
          ),
        );
      }).pipe(Effect.provide(layer));
      // No retry is left to admit a run, so the queue behind it starts.
      assert.deepEqual(yield* Ref.get(events), ["dispatch", "recover-child", "resume-queue"]);
    }),
  );
}
