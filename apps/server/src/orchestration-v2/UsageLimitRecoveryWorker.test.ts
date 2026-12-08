import { assert, describe, it } from "@effect/vitest";
import {
  ProviderInstanceId,
  RunId,
  ThreadId,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";
import { limitRecoveryCommand } from "./UsageLimitRecoveryWorker.ts";

it.effect("idle sweeps skip SQL until the next wake time or a relevant event", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-07-01T09:00:00.000Z"));
    const startMs = Date.parse("2026-07-01T09:00:00.000Z");
    const queries = yield* Queue.unbounded<number>();
    const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
    const layer = UsageLimitRecoveryWorker.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Scheduler.layer,
          Layer.mock(ProjectionStore.ProjectionStoreV2)({
            getLimitRecoveryCandidates: () =>
              Clock.currentTimeMillis.pipe(
                Effect.flatMap((nowMs) => Queue.offer(queries, nowMs - startMs)),
                Effect.as([]),
              ),
            // One armed thread resets at 60s.
            getLimitRecoveryWakeAt: (now) =>
              Effect.succeed(
                DateTime.toEpochMillis(now) < startMs + 60_000 ? startMs + 60_000 : null,
              ),
          }),
          Layer.mock(ThreadManagement.ThreadManagementService)({}),
          Layer.mock(Orchestrator.OrchestratorV2)({
            streamDomainEvents: Stream.fromQueue(events),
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
      assert.equal(yield* Queue.take(queries), 0);
      // Eleven idle ticks before the recorded wake time, then the wake tick itself.
      yield* TestClock.adjust("60 seconds");
      assert.equal(yield* Queue.take(queries), 60_000);
      yield* Queue.offer(events, {
        type: "turn-item.updated",
        payload: { type: "assistant_message" },
      } as never);
      yield* TestClock.adjust("30 seconds");
      yield* Queue.offer(events, { type: "run.updated", payload: { status: "failed" } } as never);
      yield* TestClock.adjust("5 seconds");
      // A streaming item at 90s does not wake it; the failed run does on the 95s tick.
      assert.equal(yield* Queue.take(queries), 95_000);
    }).pipe(Effect.provide(layer));
  }),
);

const HOUR_MS = 60 * 60 * 1000;
const nowMs = Date.parse("2026-10-19T12:00:00.000Z");

const failedThread = (failedAgoMs: number, resetAgoMs: number) => {
  const failedAt = DateTime.makeUnsafe(nowMs - failedAgoMs);
  const candidate: ProjectionStore.ProjectionLimitRecoveryCandidate = {
    id: ThreadId.make("thread:limited"),
    status: "failed",
    lastErrorClass: "usage_limit",
    usageLimitResetAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs - resetAgoMs)),
    latestRunId: RunId.make("run:limited"),
    latestRunCompletedAt: failedAt,
    updatedAt: failedAt,
    archivedAt: null,
    settledOverride: null,
    pendingRuntimeRequest: null,
    limitRecovery: null,
    snoozedUntil: null,
  };
  return candidate;
};

describe("limitRecoveryCommand arming", () => {
  it("does not freshly arm a failure whose reset passed days ago", () => {
    const thread = failedThread(5 * 24 * HOUR_MS, 4 * 24 * HOUR_MS);
    assert.isNull(limitRecoveryCommand(thread, true, nowMs));
    assert.isNull(limitRecoveryCommand(thread, true, nowMs, true));
  });

  it("still arms a failure whose reset only just passed", () => {
    const thread = failedThread(6 * HOUR_MS, HOUR_MS);
    const arm = limitRecoveryCommand(thread, true, nowMs);
    assert.equal(arm?.type, "thread.metadata.update");
  });

  it("arms Until Reset without inventing a reset and leaves Return Error disarmed", () => {
    const thread = {
      ...failedThread(HOUR_MS, 0),
      codex: true,
      usageLimitResetAt: null,
    };
    const command = limitRecoveryCommand({ ...thread, codexQuotaWait: "until-reset" }, true, nowMs);
    assert.equal(command?.type, "thread.metadata.update");
    if (command?.type === "thread.metadata.update") {
      assert.isTrue(command.limitRecovery?.resetUnknown);
      assert.isAbove(Date.parse(command.limitRecovery?.resetAt ?? ""), nowMs);
    }
    assert.isNull(limitRecoveryCommand({ ...thread, codexQuotaWait: "return-error" }, true, nowMs));
  });

  it("arms auto-resume for a turn paused until its reset even with the setting off", () => {
    const thread = failedThread(HOUR_MS, -HOUR_MS);
    assert.isNull(limitRecoveryCommand(thread, false, nowMs));
    const arm = limitRecoveryCommand({ ...thread, pausedUntilReset: true }, false, nowMs);
    assert.deepInclude(arm?.type === "thread.metadata.update" ? arm.limitRecovery : null, {
      autoResume: true,
    });
  });
});

describe("usage recovery checks", () => {
  it.effect.each([
    { name: "moves a due wait to a new reset", early: false, status: "limited" as const },
    // Regression: a limit with no reset sent "Continue" into a known-limited account.
    {
      name: "waits out a reset-less limit's evidence instead of continuing",
      early: false,
      status: "limited" as const,
      resetless: true,
    },
    { name: "dispatches when a due refresh fails", early: false, status: "unknown" as const },
    {
      name: "wakes a recovery snooze on an early reading",
      early: true,
      status: "available" as const,
    },
  ] as ReadonlyArray<{
    readonly name: string;
    readonly early: boolean;
    readonly status: "limited" | "unknown" | "available";
    readonly resetless?: boolean;
  }>)("$name", ({ early, status, resetless }) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(nowMs);
      const failure = failedThread(HOUR_MS, early ? -HOUR_MS : 0);
      const failureReset = failure.usageLimitResetAt!;
      const nextResetAt = DateTime.formatIso(DateTime.makeUnsafe(nowMs + 2 * HOUR_MS));
      const candidate = {
        ...failure,
        codex: true,
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
        snoozedUntil: early ? DateTime.makeUnsafe(failureReset) : null,
        limitRecovery: {
          runId: failure.latestRunId!,
          resetAt: failureReset,
          autoResume: true,
          snooze: early,
        },
      };
      const changes = yield* Queue.unbounded<void>();
      const events = yield* Ref.make<ReadonlyArray<string>>([]);
      const dispatches = yield* Ref.make<ReadonlyArray<OrchestrationV2ServerCommand>>([]);
      const layer = UsageLimitRecoveryWorker.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Scheduler.layer,
            Layer.succeed(ThreadUsage.ThreadUsageCheck, {
              refreshCodexCreditPolicies: Effect.void,
              changes: Stream.fromQueue(changes),
              check: (input) =>
                Effect.sync(() => assert.equal(input.cwd, "/workspace/override")).pipe(
                  Effect.andThen(
                    Ref.update(events, (all) => [...all, input.refresh ? "refresh" : "cached"]),
                  ),
                  Effect.as(
                    status === "limited"
                      ? resetless
                        ? { status, resetAt: null, evidenceExpiresAt: nextResetAt }
                        : { status, resetAt: nextResetAt }
                      : { status },
                  ),
                ),
            }),
            Layer.mock(ProjectionStore.ProjectionStoreV2)({
              getLimitRecoveryCandidates: ({ includeWaiting }) =>
                Effect.succeed(early && !includeWaiting ? [] : [candidate]),
              getLimitRecoveryWakeAt: () => Effect.succeed(Date.parse(failureReset)),
            }),
            Layer.mock(ThreadManagement.ThreadManagementService)({
              getThreadRecords: (id) => {
                assert.equal(id, candidate.id);
                return Effect.succeed({ thread: { worktreePath: "/workspace/override" } } as never);
              },
              dispatch: (command) =>
                Ref.update(dispatches, (all) => [...all, command]).pipe(Effect.as({} as never)),
            }),
            Layer.mock(Orchestrator.OrchestratorV2)({
              streamDomainEvents: Stream.never,
              autoArmLimitRecovery: ({ limitRecovery }) =>
                Ref.update(events, (all) => [
                  ...all,
                  "rescheduled to " + limitRecovery.nextCheckAt,
                ]),
            }),
            Layer.mock(ServerSettings.ServerSettingsService)({
              getSettings: Effect.succeed({ autoResumeLimitedThreads: true } as never),
              streamChanges: Stream.never,
            }),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        if (early) {
          yield* Queue.offer(changes, undefined);
          yield* TestClock.adjust("5 seconds");
        } else {
          yield* TestClock.adjust(1);
        }
        const observed = yield* Ref.get(events);
        const sent = yield* Ref.get(dispatches);
        if (status === "limited") {
          assert.deepEqual(observed, ["refresh", "rescheduled to " + nextResetAt]);
          assert.deepEqual(sent, []);
        } else {
          assert.deepEqual(observed, [early ? "cached" : "refresh"]);
          assert.lengthOf(sent, 1);
          assert.equal(sent[0]?.type, "message.dispatch");
          if (sent[0]?.type === "message.dispatch") {
            assert.equal(sent[0].usageLimitReady, early ? true : undefined);
          }
        }
      }).pipe(Effect.provide(layer));
    }),
  );
});
