import { assert, it } from "@effect/vitest";
import { RunId, ThreadId, type OrchestrationV2ServerCommand } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as Scheduler from "../scheduling/Scheduler.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderOutageRecoveryWorker from "./ProviderOutageRecoveryWorker.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";

it.effect("waits for the endpoint, then resumes a thread its outage failed once", () =>
  Effect.gen(function* () {
    const startMs = Date.parse("2026-11-28T07:06:00.000Z");
    yield* TestClock.setTime(startMs);
    const probes: Array<number> = [];
    const dispatched: Array<OrchestrationV2ServerCommand> = [];
    let resumedAtMs: number | null = null;
    const candidate = {
      id: ThreadId.make("thread:outage"),
      latestRunId: RunId.make("run:outage"),
      failedAt: DateTime.makeUnsafe(startMs),
      hasQueuedRuns: false,
    };
    const layer = ProviderOutageRecoveryWorker.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Scheduler.layer,
          Layer.mock(ProjectionStore.ProjectionStoreV2)({
            // The resumed turn starts, so the thread stops being a candidate.
            getOutageRecoveryCandidates: () =>
              Effect.succeed(resumedAtMs === null ? [candidate] : []),
          }),
          Layer.mock(ThreadManagement.ThreadManagementService)({
            dispatch: (command) =>
              Clock.currentTimeMillis.pipe(
                Effect.map((nowMs) => {
                  dispatched.push(command);
                  resumedAtMs = nowMs;
                  return {} as never;
                }),
              ),
          }),
          Layer.mock(Orchestrator.OrchestratorV2)({
            streamDomainEvents: Stream.never,
            // The proxy hangs for the first two probes.
            providerEndpointReachable: () =>
              Clock.currentTimeMillis.pipe(
                Effect.map((nowMs) => {
                  probes.push(nowMs - startMs);
                  return probes.length > 2;
                }),
              ),
          }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      yield* TestClock.adjust("10 minutes");
      // 30 s after the failure, then 1 and 2 minutes after each failed probe.
      assert.deepEqual(probes, [30_000, 90_000, 210_000]);
      assert.equal(resumedAtMs, startMs + 210_000);
      assert.lengthOf(dispatched, 1);
      assert.deepInclude(dispatched[0], {
        type: "message.dispatch",
        threadId: candidate.id,
        text: "Continue where you left off.",
      });
    }).pipe(Effect.provide(layer));
  }),
);
