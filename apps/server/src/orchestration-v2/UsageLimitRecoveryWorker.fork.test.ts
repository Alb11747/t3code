import { assert, it } from "@effect/vitest";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import { DOMAIN_EVENT_RESUBSCRIBE_DELAY } from "./DomainEventWatch.fork.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";

// Dec 12, 2026: a failed domain event stream left the idle sweep asleep, so a thread that hit
// its usage limit afterwards waited up to the due hint's 10-minute backstop for recovery.
it.effect("limit recovery resubscribes after the event stream fails", () =>
  Effect.gen(function* () {
    const startMs = Date.parse("2026-12-12T09:00:00.000Z");
    yield* TestClock.setTime(startMs);
    const queries: Array<number> = [];
    const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
    const layer = UsageLimitRecoveryWorker.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Scheduler.layer,
          Layer.mock(ProjectionStore.ProjectionStoreV2)({
            getLimitRecoveryCandidates: () =>
              Clock.currentTimeMillis.pipe(
                Effect.map((nowMs) => queries.push(nowMs - startMs)),
                Effect.as([]),
              ),
            getLimitRecoveryWakeAt: () => Effect.succeed(null),
          }),
          Layer.mock(ThreadManagement.ThreadManagementService)({}),
          Layer.mock(Orchestrator.OrchestratorV2)({
            streamDomainEvents: Stream.die(new Error("event stream lost")),
            domainEventsFromNow: Effect.succeed(Stream.fromQueue(events)),
          }),
          Layer.mock(ServerSettings.ServerSettingsService)({
            getSettings: Effect.succeed({
              autoResumeLimitedThreads: true,
              snoozeLimitedThreads: false,
            } as never),
            streamChanges: Stream.never,
          }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      yield* TestClock.adjust("1 second");
      assert.deepStrictEqual(queries, [0]);
      // The catch-up rechecks what the gap missed; later events wake the sweep again.
      yield* TestClock.adjust(DOMAIN_EVENT_RESUBSCRIBE_DELAY);
      yield* TestClock.adjust("5 seconds");
      assert.strictEqual(queries.length, 2);
      yield* Queue.offer(events, { type: "run.updated", payload: { status: "failed" } } as never);
      yield* TestClock.adjust("5 seconds");
      assert.strictEqual(queries.length, 3);
    }).pipe(Effect.provide(layer));
  }),
);

// The catch-up reads whether hub sources loaded when it runs, not when the worker started.
it.effect("the Codex hold wake catch-up includes hub runs once sources are ready", () =>
  Effect.gen(function* () {
    const wakes: Array<unknown> = [];
    const layer = UsageLimitRecoveryWorker.layerCodexHoldWake.pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(EffectOutbox.EffectOutboxV2)({
            wakeCodexHolds: (...args) => Effect.sync(() => void wakes.push(args)),
            hasCodexQuotaHolds: Effect.succeed(false),
          }),
          Layer.succeed(ThreadUsage.ThreadUsageCheck, {
            changes: Stream.never,
            refreshCodexCreditPolicies: Effect.void,
            check: () => Effect.succeed({ status: "unknown" }),
            codexSourcesReady: Effect.void,
          }),
          Layer.mock(ServerSettings.ServerSettingsService)({ streamChanges: Stream.never }),
          Layer.mock(Orchestrator.OrchestratorV2)({
            streamDomainEvents: Stream.die(new Error("event stream lost")),
            domainEventsFromNow: Effect.succeed(Stream.never),
          }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      yield* TestClock.adjust("1 second");
      wakes.length = 0;
      yield* TestClock.adjust(DOMAIN_EVENT_RESUBSCRIBE_DELAY);
      assert.deepStrictEqual(wakes, [[]]);
    }).pipe(Effect.provide(layer));
  }),
);
