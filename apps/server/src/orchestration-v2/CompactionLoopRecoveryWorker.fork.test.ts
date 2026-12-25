import { assert, describe, it } from "@effect/vitest";
import { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import { CODEX_COMPACTION_LOOP_CODE } from "./Adapters/CodexCompactionLoop.fork.ts";
import { compactionLoopContinuationId } from "./CompactionLoopRecovery.fork.ts";
import * as CompactionLoopRecoveryWorker from "./CompactionLoopRecoveryWorker.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";

const threadId = ThreadId.make("thread:loop");
const runId = RunId.make("run:loop");

const failedRun = { type: "run.updated", payload: { threadId, id: runId, status: "failed" } };
const failureItem = {
  type: "turn-item.updated",
  payload: {
    type: "error",
    status: "failed",
    threadId,
    runId,
    failure: { code: CODEX_COMPACTION_LOOP_CODE },
  },
};

const start = (outcome: "verified" | "held") =>
  Effect.gen(function* () {
    const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
    const checked: Array<unknown> = [];
    const resumed: Array<unknown> = [];
    const done = yield* Deferred.make<void>();
    const orchestrator = {
      streamDomainEvents: Stream.fromQueue(events),
      checkCompactionLoop: (input: unknown) =>
        Effect.sync(() => {
          checked.push(input);
          return outcome;
        }).pipe(
          Effect.tap(() => (outcome === "held" ? Deferred.succeed(done, undefined) : Effect.void)),
        ),
      resumeAfterOutage: (input: unknown) =>
        Effect.sync(() => {
          resumed.push(input);
          return "resumed" as const;
        }).pipe(Effect.tap(() => Deferred.succeed(done, undefined))),
    };
    yield* Layer.build(
      CompactionLoopRecoveryWorker.layer.pipe(
        Layer.provide(Layer.succeed(Orchestrator.OrchestratorV2, orchestrator as never)),
      ),
    );
    return { events, checked, resumed, done };
  });

// rules.md#compaction-loop
describe("compaction loop recovery worker", () => {
  it.effect("continues a verified thread with the marked continuation", () =>
    Effect.gen(function* () {
      const { events, checked, resumed, done } = yield* start("verified");
      yield* Queue.offer(events, failureItem as never);
      yield* Deferred.await(done);
      assert.deepEqual(checked, [{ threadId, runId }]);
      assert.deepEqual(resumed, [
        {
          threadId,
          runId,
          messageId: compactionLoopContinuationId(threadId, runId),
          failureCode: CODEX_COMPACTION_LOOP_CODE,
        },
      ]);
    }).pipe(Effect.scoped),
  );

  it.effect("checks a failed run and leaves a held result alone", () =>
    Effect.gen(function* () {
      const { events, checked, resumed, done } = yield* start("held");
      yield* Queue.offer(events, failedRun as never);
      yield* Deferred.await(done);
      assert.lengthOf(checked, 1);
      assert.isEmpty(resumed);
    }).pipe(Effect.scoped),
  );
});
