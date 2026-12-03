import { type ClaudeKeepWarmHold, RunId, ThreadId } from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { ClaudeKeepWarm } from "../provider/ClaudeKeepWarm.ts";
import { waitForRunStart } from "./RunStartOutcome.ts";

const threadId = ThreadId.make("thread:startup");
const runId = RunId.make("run:startup");
const resetAt = "2026-12-01T23:30:00.000Z";

const setup = (
  provider?: "claudeAgent" | "codex" | "muse" | "acpRegistry",
  strength: "strong" | "weak" = provider === "acpRegistry" ? "weak" : "strong",
  hold: ClaudeKeepWarmHold = { account: "claude-test", releaseAt: resetAt, resetAt },
) =>
  Effect.gen(function* () {
    const listening = yield* Deferred.make<void>();
    const progress = {
      type: "turn-item.updated",
      runId,
      payload: { type: "assistant_message", providerTurnId: "turn:startup" },
    } as const;
    const events = yield* Queue.unbounded<{
      event: typeof progress | { type: "thread.metadata-updated" };
    }>();
    let state: "starting" | "started" | "held" | "failed" | "accepted-failed" = "starting";
    const threads = {
      getThreadEventSequence: () => Effect.succeed(0),
      getThreadRecords: () =>
        Effect.sync(() => ({
          runs: [
            {
              id: runId,
              status:
                state === "held" || state === "started"
                  ? "running"
                  : state === "accepted-failed"
                    ? "failed"
                    : state,
              activeAttemptId: provider === undefined ? null : "attempt:startup",
              rootNodeId: "node:startup",
            },
          ],
          providerTurns:
            provider === undefined
              ? []
              : [
                  {
                    id: "turn:startup",
                    nodeId: "node:startup",
                    runAttemptId: "attempt:startup",
                    startedAt: resetAt,
                    status:
                      state === "accepted-failed" || state === "failed" ? "failed" : "running",
                    nativeTurnRef: { driver: provider, strength },
                  },
                ],
          turnItems:
            state === "started" || state === "accepted-failed"
              ? [{ type: "assistant_message", providerTurnId: "turn:startup" }]
              : state === "failed"
                ? [
                    {
                      type: "error",
                      status: "failed",
                      runId,
                      nodeId: "node:startup",
                      updatedAt: DateTime.makeUnsafe(0),
                      failure: { message: "Account refused the request." },
                    },
                  ]
                : [],
        })),
      getThreadShell: () =>
        Effect.sync(() => ({
          activeRunId: runId,
          deletedAt: null,
          lastError: "An unrelated run failed.",
          keepWarmHold: state === "held" ? hold : null,
        })),
      streamStoredEventsFrom: () =>
        Stream.fromEffect(Deferred.succeed(listening, undefined)).pipe(
          Stream.flatMap(() => Stream.fromQueue(events)),
        ),
    } as unknown as Parameters<typeof waitForRunStart>[0];
    return {
      listening,
      wait: waitForRunStart(threads, { threadId, runId }),
      move: (next: typeof state) =>
        Effect.sync(() => {
          state = next;
        }).pipe(
          Effect.andThen(
            Queue.offer(events, {
              event: next === "started" ? progress : { type: "thread.metadata-updated" },
            }),
          ),
        ),
    };
  });

it.effect("reports a router hold that arrives while the first turn is starting", () =>
  Effect.gen(function* () {
    const harness = yield* setup();
    const waiting = yield* Effect.forkScoped(harness.wait);
    yield* Deferred.await(harness.listening);
    yield* harness.move("held");
    const outcome = yield* Fiber.join(waiting);
    assert.equal(outcome.state, "held");
    if (outcome.state !== "held") return;
    assert.equal(outcome.hold?.kind, "keep_warm");
    assert.equal(outcome.hold?.account, "claude-test");
    assert.equal(outcome.hold?.releaseAt, resetAt);
    assert.include(outcome.next, 'action: "release"');
  }),
);

it.effect.each([
  {
    kind: "account_hold",
    flags: { waitingForAccount: true, resetUnknown: true },
    action: "stop_waiting",
  },
  { kind: "paced", flags: { paced: true, usageHoldOverride: true }, action: "release" },
  { kind: "reserve", flags: { protectedReserve: true }, action: "switch" },
  { kind: "short_cap", flags: { reason: "short_cap", usageHoldOverride: true }, action: "release" },
] as const)(
  "reports the confirmed $kind hold before earlier provider progress",
  ({ kind, flags, action }) =>
    Effect.gen(function* () {
      const harness = yield* setup("codex", "strong", {
        kind: "pin",
        account: "claude-test",
        resetAt,
        releaseAt: resetAt,
        ...flags,
      });
      yield* harness.move("held");
      const outcome = yield* harness.wait;
      assert.equal(outcome.state, "held");
      if (outcome.state !== "held") return;
      assert.equal(outcome.hold?.kind, kind);
      assert.equal(outcome.hold?.resetAt, "resetUnknown" in flags ? null : resetAt);
      assert.equal(outcome.hold?.action, action);
    }),
);

it.effect("uses the persisted startup failure even if the provider never accepts", () =>
  Effect.gen(function* () {
    const harness = yield* setup();
    yield* harness.move("failed");
    assert.deepEqual(yield* harness.wait, {
      state: "failed",
      reason: "Account refused the request.",
    });
  }),
);

it.effect("checks a pending run before the background router poll would report it", () =>
  Effect.gen(function* () {
    const harness = yield* setup();
    const keepWarm = yield* ClaudeKeepWarm;
    const waiting = yield* Effect.forkScoped(
      harness.wait.pipe(
        Effect.provideService(ClaudeKeepWarm, {
          ...keepWarm,
          checkStartupHold: (thread, run) => {
            assert.equal(thread, threadId);
            assert.equal(run, runId);
            return harness.move("held");
          },
        }),
      ),
    );
    yield* Deferred.await(harness.listening);
    yield* TestClock.adjust("10 seconds");
    assert.equal((yield* Fiber.join(waiting)).state, "held");
  }),
);

it.effect.each(["codex", "claudeAgent"] as const)(
  "keeps a provider-accepted turn started when it later fails (%s)",
  (provider) =>
    Effect.gen(function* () {
      const harness = yield* setup(provider);
      yield* harness.move("accepted-failed");
      assert.equal((yield* harness.wait).state, "started");
    }),
);

it.effect.each(["claudeAgent", "acpRegistry", "muse"] as const)(
  "leaves %s pending while only its local provider turn exists",
  (provider) =>
    Effect.gen(function* () {
      const harness = yield* setup(provider);
      const waiting = yield* Effect.forkScoped(harness.wait);
      yield* Deferred.await(harness.listening);
      yield* TestClock.adjust("15 seconds");
      assert.equal((yield* Fiber.join(waiting)).state, "still-starting");
    }),
);

it.effect.each(["acpRegistry", "muse"] as const)(
  "reports a rejection after %s publishes its local provider turn",
  (provider) =>
    Effect.gen(function* () {
      const harness = yield* setup(provider);
      const waiting = yield* Effect.forkScoped(harness.wait);
      yield* Deferred.await(harness.listening);
      yield* harness.move("failed");
      assert.deepEqual(yield* Fiber.join(waiting), {
        state: "failed",
        reason: "Account refused the request.",
      });
    }),
);

it.effect.each(["claudeAgent", "acpRegistry", "muse"] as const)(
  "reports a %s start after progress is observed for its provider turn",
  (provider) =>
    Effect.gen(function* () {
      const harness = yield* setup(provider);
      const waiting = yield* Effect.forkScoped(harness.wait);
      yield* Deferred.await(harness.listening);
      yield* harness.move("started");
      assert.equal((yield* Fiber.join(waiting)).state, "started");
    }),
);

it.effect("reports a Codex start from the provider turn acknowledgement", () =>
  Effect.gen(function* () {
    const harness = yield* setup("codex");
    assert.equal((yield* harness.wait).state, "started");
  }),
);

it.effect("reports an ACP start after the provider supplies the prompt ID", () =>
  Effect.gen(function* () {
    const harness = yield* setup("acpRegistry", "strong");
    assert.equal((yield* harness.wait).state, "started");
  }),
);
