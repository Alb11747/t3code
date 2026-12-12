import { assert, it } from "@effect/vitest";
import { MessageId, type OrchestrationV2DomainEvent, RunId, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as Scheduler from "../scheduling/Scheduler.ts";
import { DOMAIN_EVENT_RESUBSCRIBE_DELAY } from "./DomainEventWatch.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderOutageRecoveryWorker from "./ProviderOutageRecoveryWorker.fork.ts";

it.effect("waits for the endpoint, resumes, and stops after three failed continuations", () =>
  Effect.gen(function* () {
    const startMs = Date.parse("2026-11-28T07:06:00.000Z");
    yield* TestClock.setTime(startMs);
    const threadId = ThreadId.make("thread:outage");
    const probes: Array<number> = [];
    const resumes: Array<{ readonly atMs: number; readonly runId: RunId }> = [];
    let candidate: ProjectionStore.ProjectionOutageRecoveryCandidate | null = {
      id: threadId,
      latestRunId: RunId.make("run:outage:0"),
      failedAt: DateTime.makeUnsafe(startMs),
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
                  return probes.length > 2;
                }),
              ),
            resumeAfterOutage: (input) =>
              Clock.currentTimeMillis.pipe(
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
      // 30 s after the failure, then 1 and 2 minutes after each failed probe.
      assert.deepEqual(probes, [30_000, 90_000, 210_000]);
      assert.deepEqual(resumes, [{ atMs: 210_000, runId: RunId.make("run:outage:0") }]);
      yield* TestClock.adjust("2 hours");
      // Each failed continuation waits on in the same cycle, and the third resume is the last.
      assert.deepEqual(
        resumes.map((resume) => resume.runId),
        ["run:outage:0", "run:outage:1", "run:outage:2"].map((id) => RunId.make(id)),
      );
      assert.isAbove(resumes[1]!.atMs - resumes[0]!.atMs, 4 * 60_000);
    }).pipe(Effect.provide(layer));
  }),
);

// Dec 12, 2026: a failed domain event stream left the idle sweep asleep, so a new outage waited
// up to the due hint's 10-minute backstop.
it.effect("resubscribes after the event stream fails", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-12-12T09:00:00.000Z"));
    let queries = 0;
    const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
    const layer = ProviderOutageRecoveryWorker.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Scheduler.layer,
          Layer.mock(ProjectionStore.ProjectionStoreV2)({
            getOutageRecoveryCandidates: () => Effect.sync(() => (queries++, [])),
          }),
          Layer.mock(Orchestrator.OrchestratorV2)({
            streamDomainEvents: Stream.die(new Error("event stream lost")),
            domainEventsFromNow: Effect.succeed(Stream.fromQueue(events)),
          }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      yield* TestClock.adjust("1 second");
      assert.strictEqual(queries, 1);
      // The catch-up rechecks what the gap missed; later events wake the sweep again.
      yield* TestClock.adjust(DOMAIN_EVENT_RESUBSCRIBE_DELAY);
      yield* TestClock.adjust("5 seconds");
      assert.strictEqual(queries, 2);
      yield* Queue.offer(events, { type: "run.updated", payload: { status: "failed" } } as never);
      yield* TestClock.adjust("5 seconds");
      assert.strictEqual(queries, 3);
    }).pipe(Effect.provide(layer));
  }),
);
