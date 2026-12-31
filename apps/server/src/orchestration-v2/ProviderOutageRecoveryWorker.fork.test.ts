import { assert, it } from "@effect/vitest";
import { CommandId, MessageId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as Scheduler from "../scheduling/Scheduler.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderOutageRecoveryWorker from "./ProviderOutageRecoveryWorker.fork.ts";

it.effect.each([0, 4, Infinity])(
  "limits successful outage starts and respects the recovery window (%s refusals)",
  (refusals) =>
    Effect.gen(function* () {
      const startMs = Date.parse("2026-11-28T07:06:00.000Z");
      yield* TestClock.setTime(startMs);
      const threadId = ThreadId.make("thread:outage");
      let refused = 0;
      const probes: Array<number> = [];
      const resumes: Array<{ readonly atMs: number; readonly runId: RunId }> = [];
      let candidate: ProjectionStore.ProjectionOutageRecoveryCandidate | null = {
        id: threadId,
        latestRunId: RunId.make("run:outage:0"),
        // A permanent refusal starts near the end of the window to exercise expiry.
        failedAt: DateTime.makeUnsafe(
          refusals === Infinity ? startMs - 86_400_000 + 30_000 : startMs,
        ),
        failedRunMessageId: MessageId.make("message:user"),
      };
      const layer = ProviderOutageRecoveryWorker.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Scheduler.layer,
            Layer.mock(ProjectionStore.ProjectionStoreV2)({
              getOutageRecoveryCandidates: () =>
                Effect.sync(() => (candidate === null ? [] : [candidate])),
            }),
            Layer.mock(Orchestrator.OrchestratorV2)({
              streamDomainEvents: Stream.never,
              // The proxy hangs for the first two probes.
              providerEndpointReachable: () =>
                Clock.currentTimeMillis.pipe(
                  Effect.map((nowMs) => {
                    probes.push(nowMs - startMs);
                    return refusals === Infinity || probes.length > 2;
                  }),
                ),
              resumeAfterOutage: (input) =>
                refused < refusals
                  ? Effect.sync(() => refused++).pipe(
                      Effect.andThen(
                        Effect.fail(
                          new Orchestrator.OrchestratorDispatchError({
                            commandId: CommandId.make("refused"),
                            commandType: "message.dispatch",
                            cause: "start would queue",
                          }),
                        ),
                      ),
                    )
                  : Clock.currentTimeMillis.pipe(
                      Effect.map((nowMs) => {
                        resumes.push({ atMs: nowMs - startMs, runId: input.runId });
                        // The continuation starts, then fails to reach the provider again.
                        candidate = {
                          id: threadId,
                          latestRunId: RunId.make(`run:outage:${resumes.length}`),
                          failedAt: DateTime.makeUnsafe(nowMs),
                          failedRunMessageId: input.messageId,
                        };
                        return "resumed" as const;
                      }),
                    ),
            }),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        yield* TestClock.adjust("4 minutes");
        if (refusals === Infinity) {
          assert.equal(refused, 1);
          assert.lengthOf(probes, 1);
          assert.isEmpty(resumes);
          return;
        }
        // 30 s after the failure, then 1 and 2 minutes after each failed probe.
        assert.deepEqual(probes, [30_000, 90_000, 210_000]);
        assert.deepEqual(
          resumes,
          refusals === 0 ? [{ atMs: 210_000, runId: RunId.make("run:outage:0") }] : [],
        );
        yield* TestClock.adjust("2 hours");
        assert.equal(refused, refusals);
        // Each failed continuation waits on in the same cycle, and the third resume is the last.
        assert.deepEqual(
          resumes.map((resume) => resume.runId),
          ["run:outage:0", "run:outage:1", "run:outage:2"].map((id) => RunId.make(id)),
        );
        assert.isAbove(resumes[1]!.atMs - resumes[0]!.atMs, 4 * 60_000);
      }).pipe(Effect.provide(layer));
    }),
);
