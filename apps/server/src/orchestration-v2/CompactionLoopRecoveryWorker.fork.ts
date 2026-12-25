/**
 * Fork: answers each Codex compaction-loop failure with its one automatic check, then the marked
 * continuation when the reloaded context measured normal (rules.md#compaction-loop). Reacts to live
 * events only: after a restart a loop failure stays held until a person acts.
 */
import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import { forkParked } from "../serverActivation.ts";
import { CODEX_COMPACTION_LOOP_CODE } from "./Adapters/CodexCompactionLoop.fork.ts";
import { compactionLoopContinuationId } from "./CompactionLoopRecovery.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const scope = yield* Effect.scope;
    // A second trigger while a check runs reruns it after, so a failure committed late is seen.
    const running = new Map<string, boolean>();
    const recover = Effect.fn("CompactionLoopRecoveryWorker.recover")(
      function* (threadId: ThreadId, runId: RunId) {
        const outcome = yield* orchestrator.checkCompactionLoop({ threadId, runId });
        if (outcome !== "verified") return;
        yield* orchestrator.resumeAfterOutage({
          threadId,
          runId,
          messageId: compactionLoopContinuationId(threadId, runId),
          failureCode: CODEX_COMPACTION_LOOP_CODE,
        });
      },
      (effect, threadId) =>
        effect.pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("orchestration-v2.compaction-loop.recovery-failed", {
              threadId,
              cause,
            }),
          ),
        ),
    );

    const trigger = (threadId: ThreadId, runId: RunId): Effect.Effect<void> => {
      const key = `${threadId}\n${runId}`;
      if (running.has(key)) {
        running.set(key, true);
        return Effect.void;
      }
      running.set(key, false);
      return recover(threadId, runId).pipe(
        Effect.andThen(
          Effect.suspend(() => {
            const again = running.get(key) === true;
            running.delete(key);
            return again ? trigger(threadId, runId) : Effect.void;
          }),
        ),
        Effect.onInterrupt(() => Effect.sync(() => running.delete(key))),
      );
    };

    // The failure item and the run's failed status can commit in either order; both trigger.
    yield* forkParked(
      Stream.runForEach(orchestrator.streamDomainEvents, (event) => {
        const failed =
          event.type === "run.updated"
            ? event.payload.status === "failed"
              ? event.payload
              : undefined
            : event.type === "turn-item.updated" &&
                event.payload.type === "error" &&
                event.payload.status === "failed" &&
                event.payload.failure.code === CODEX_COMPACTION_LOOP_CODE &&
                event.payload.runId !== null
              ? { threadId: event.payload.threadId, id: event.payload.runId }
              : undefined;
        return failed === undefined
          ? Effect.void
          : trigger(failed.threadId, failed.id).pipe(Effect.forkIn(scope), Effect.asVoid);
      }),
    );
  }),
);
