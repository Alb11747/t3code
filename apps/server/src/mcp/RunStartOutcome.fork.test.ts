import type { ClaudeKeepWarmHold } from "@t3tools/contracts/claudeKeepWarm.fork";
import { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { ClaudeKeepWarm } from "../provider/ClaudeKeepWarm.fork.ts";
import { queuedReceiptOutcome, runReceiptStatus, waitForRunStart } from "./RunStartOutcome.fork.ts";

const threadId = ThreadId.make("thread:startup");
const runId = RunId.make("run:startup");
const resetAt = "2026-12-01T23:30:00.000Z";
const startedAt = DateTime.makeUnsafe("2026-12-01T23:00:00.000Z");
const quotaWaitSince = "2026-12-01T23:00:01.000Z";

const setup = (
  provider?: "claudeAgent" | "codex" | "muse" | "acpRegistry",
  strength: "strong" | "weak" = provider === "acpRegistry" ? "weak" : "strong",
  hold: ClaudeKeepWarmHold = {
    account: "claude-test",
    releaseAt: resetAt,
    resetAt,
    quotaWaitSince,
  },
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
    let state:
      | "starting"
      | "preparing"
      | "completed"
      | "started"
      | "held"
      | "failed"
      | "accepted-failed" = "starting";
    let completeOnProviderRead = false;
    const threads = {
      getThreadEventSequence: () => Effect.succeed(0),
      getThreadRecords: (_threadId: ThreadId, fields: ReadonlyArray<string>) =>
        Effect.sync(() => {
          if (completeOnProviderRead && fields.includes("providerTurns")) state = "completed";
          return {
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
              provider === undefined || state === "preparing"
                ? []
                : [
                    {
                      id: "turn:startup",
                      nodeId: "node:startup",
                      runAttemptId: "attempt:startup",
                      startedAt,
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
          };
        }),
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
    const observe = waitForRunStart(threads, { threadId, runId });
    return {
      listening,
      observe,
      wait: observe.pipe(Effect.map(({ startOutcome }) => startOutcome!)),
      completeDuringEvidence: Effect.sync(() => {
        state = "started";
        completeOnProviderRead = true;
      }),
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

it.effect("reports completion between the initial run read and the provider evidence", () =>
  Effect.gen(function* () {
    const harness = yield* setup("codex");
    yield* harness.completeDuringEvidence;
    const observation = yield* harness.observe;
    assert.equal(observation.startOutcome?.state, "started");
    assert.equal(observation.status, "completed");
  }),
);

it.effect.each([
  { from: "preparing", to: "started", status: "running" },
  { from: "starting", to: "completed", status: "completed" },
  { from: "starting", to: "accepted-failed", status: "failed" },
] as const)("carries $status into a receipt after starting from $from", ({ from, to, status }) =>
  Effect.gen(function* () {
    const harness = yield* setup("claudeAgent");
    yield* harness.move(from);
    const observing = yield* Effect.forkScoped(harness.observe);
    yield* Deferred.await(harness.listening);
    yield* harness.move(to);
    const observation = yield* Fiber.join(observing);
    assert.equal(observation.startOutcome?.state, "started");
    assert.equal(runReceiptStatus(observation.status, observation.startOutcome), status);
  }),
);

it.effect("reports a router hold that arrives while the first turn is starting", () =>
  Effect.gen(function* () {
    const harness = yield* setup("claudeAgent");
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
        quotaWaitSince,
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

it.effect("keeps a hold older than the current provider turn ambiguous", () =>
  Effect.gen(function* () {
    const harness = yield* setup("claudeAgent", "strong", {
      releaseAt: resetAt,
      resetAt,
      quotaWaitSince: "2026-12-01T22:59:59.000Z",
    });
    yield* harness.move("held");
    const waiting = yield* Effect.forkScoped(harness.wait);
    yield* Deferred.await(harness.listening);
    yield* TestClock.adjust("15 seconds");
    const outcome = yield* Fiber.join(waiting);
    assert.equal(outcome.state, "still-starting");
    assert.include(outcome.reason, "cannot confirm it applies to this turn");
  }),
);

it.effect("checks a pending run before the background router poll would report it", () =>
  Effect.gen(function* () {
    const harness = yield* setup("claudeAgent");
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

it.effect("tells the sender which background work a message behind an account move waits for", () =>
  Effect.gen(function* () {
    const run = { threadId, status: "queued" };
    const outcome = (ahead: object) =>
      queuedReceiptOutcome(
        {
          getThreadRecords: () => Effect.succeed({ runs: [{ ...run, ...ahead }, run] }),
        } as unknown as Parameters<typeof queuedReceiptOutcome>[0],
        run as unknown as Parameters<typeof queuedReceiptOutcome>[1],
      );
    const held = yield* outcome({ waitsForBackgroundWork: { work: ["Run the tests"] } });
    assert.equal(held?.state, "held");
    assert.include(held?.reason, "Run the tests");
    assert.include(held?.reason, "account change");
    const replacement = yield* outcome({
      waitsForBackgroundWork: { reason: "claude_replacement", work: ["Run the tests"] },
    });
    assert.equal(replacement?.state, "held");
    assert.include(replacement?.reason, "Run the tests");
    assert.include(replacement?.reason, "automatically");
    assert.include(replacement?.reason, "cannot skip");
    assert.notInclude(replacement?.reason, "account");
    assert.isUndefined(yield* outcome({}));
  }),
);

it.effect.each([true, false])("explains a Claude hold on Send now (waiting message %s)", (own) =>
  Effect.gen(function* () {
    const run = { threadId, id: runId, status: "queued", activeAttemptId: null };
    const parked = {
      ...run,
      id: own ? runId : "other",
      waitsForBackgroundWork: { reason: "claude_replacement", work: ["Watch build"] },
    };
    const observed = yield* waitForRunStart(
      {
        getThreadEventSequence: () => Effect.succeed(0),
        getThreadShell: () => Effect.succeed({ deletedAt: null }),
        getThreadRecords: (_id: ThreadId, _fields: unknown, filter: { runIds?: unknown }) =>
          Effect.succeed({ runs: own ? [parked] : filter.runIds ? [run] : [parked, run] }),
      } as unknown as Parameters<typeof waitForRunStart>[0],
      { threadId, runId },
    );
    assert.equal(observed.startOutcome?.state, "held");
    assert.include(observed.startOutcome?.reason, "Watch build");
    assert.notInclude(observed.startOutcome?.reason, "account");
  }),
);
