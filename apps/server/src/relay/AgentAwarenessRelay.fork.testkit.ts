import { assert, describe, it } from "@effect/vitest";
import { EventId, RunId, RuntimeRequestId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import type { RelayAgentActivityState } from "@t3tools/contracts/relay";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import type * as AgentAwarenessRelay from "./AgentAwarenessRelay.ts";

const STARTED = DateTime.makeUnsafe("2026-09-04T12:00:00.000Z");
const MARKED = "2026-09-04T12:01:00.000Z";
const LATER = DateTime.makeUnsafe("2026-09-04T12:02:00.000Z");

/** A needs-attention mark reaches the phone once, in place of the end of its run. */
export function runNeedsAttentionRelayForkSuite<E>(input: {
  readonly threadId: ThreadId;
  readonly childThreadId: ThreadId;
  readonly shell: (overrides?: Partial<OrchestrationV2ThreadShell>) => OrchestrationV2ThreadShell;
  readonly waitingChild: () => OrchestrationV2ThreadShell;
  readonly makeTestRelay: (options: {
    readonly readShell: (threadId: ThreadId) => Effect.Effect<OrchestrationV2ThreadShell | null>;
    readonly domainEvents?: Stream.Stream<OrchestrationV2DomainEvent>;
  }) => Effect.Effect<
    {
      readonly relay: AgentAwarenessRelay.AgentAwarenessRelay["Service"];
      readonly publications: ReadonlyArray<{ readonly state: RelayAgentActivityState | null }>;
    },
    E,
    Scope.Scope
  >;
}) {
  const { threadId, childThreadId, shell, waitingChild } = input;
  const run = { latestRunId: RunId.make("run:marked"), latestRunStartedAt: STARTED };
  const mark = { reason: "Pay the invoice", at: MARKED };

  const setup = Effect.fnUntraced(function* (
    domainEvents?: Stream.Stream<OrchestrationV2DomainEvent>,
  ) {
    const parent = yield* Ref.make<OrchestrationV2ThreadShell | null>(
      shell({ ...run, status: "running" }),
    );
    const child = yield* Ref.make<OrchestrationV2ThreadShell | null>(null);
    const { relay, publications } = yield* input.makeTestRelay({
      readShell: (id) => Ref.get(id === threadId ? parent : child),
      ...(domainEvents === undefined ? {} : { domainEvents }),
    });
    const settle = TestClock.adjust("5 seconds").pipe(Effect.andThen(relay.drain));
    const show = (overrides: Partial<OrchestrationV2ThreadShell>) =>
      Ref.set(parent, shell({ ...run, ...overrides }));
    return {
      relay,
      child,
      settle,
      show,
      publish: (overrides: Partial<OrchestrationV2ThreadShell>) =>
        show(overrides).pipe(Effect.andThen(relay.publishThread(threadId)), Effect.andThen(settle)),
      phases: () => publications.map(({ state }) => state?.phase ?? null),
    };
  });

  describe("a thread marked as needing the user", () => {
    it.effect("sends one wait in place of the run's end, also after the mark is cleared", () =>
      Effect.gen(function* () {
        const { publish, phases } = yield* setup();
        yield* publish({ status: "running" });
        yield* publish({ status: "running", needsAttention: mark });
        yield* publish({ status: "completed", needsAttention: mark, updatedAt: LATER });
        yield* publish({
          status: "completed",
          needsAttention: { ...mark, reason: "Pay it today" },
        });
        assert.deepEqual(phases(), ["running", "waiting_for_input"]);

        yield* publish({ status: "completed", needsAttention: null, updatedAt: LATER });
        yield* publish({ status: "completed", title: "Renamed", updatedAt: LATER });
        assert.deepEqual(phases(), ["running", "waiting_for_input", null]);
      }),
    );

    it.effect("still reports a failure, a later run, and an end after an early clear", () =>
      Effect.gen(function* () {
        const { publish, phases } = yield* setup();
        yield* publish({ status: "running", needsAttention: mark });
        yield* publish({ status: "failed", needsAttention: mark });
        const next = { latestRunId: RunId.make("run:next"), latestRunStartedAt: LATER };
        yield* publish({ ...next, status: "running", needsAttention: mark });
        yield* publish({ ...next, status: "completed", needsAttention: mark });
        assert.deepEqual(phases(), ["waiting_for_input", "failed", "running", "completed"]);

        const last = { latestRunId: RunId.make("run:last") };
        const newMark = { ...mark, at: "2026-09-04T12:03:00.000Z" };
        yield* publish({ ...last, status: "running", needsAttention: newMark });
        yield* publish({ ...last, status: "running" });
        yield* publish({ ...last, status: "completed" });
        assert.deepEqual(phases().slice(4), ["waiting_for_input", "running", "completed"]);
      }),
    );

    it.effect(
      "does not return after the thread's own request, a restart, or on other threads",
      () =>
        Effect.gen(function* () {
          const { publish, phases } = yield* setup();
          const running = { status: "running", needsAttention: mark } as const;
          yield* publish(running);
          yield* publish({
            ...running,
            pendingRuntimeRequest: {
              id: RuntimeRequestId.make("own-request"),
              kind: "command",
              createdAt: LATER,
            },
          });
          yield* publish(running);
          yield* publish({ status: "completed", needsAttention: mark });
          assert.deepEqual(phases(), [
            "waiting_for_input",
            "waiting_for_approval",
            "running",
            null,
          ]);

          const queued = yield* setup();
          yield* queued.publish(running);
          yield* queued.publish({
            ...running,
            latestRunStartedAt: null,
            latestRunRequestedAt: LATER,
          });
          yield* queued.publish(running);
          assert.deepEqual(queued.phases(), ["waiting_for_input", "running"]);

          yield* TestClock.setTime(DateTime.toEpochMillis(LATER));
          const restarted = yield* setup();
          const done = { status: "completed", latestRunCompletedAt: STARTED } as const;
          yield* restarted.publish({
            ...done,
            needsAttention: { ...mark, reason: "Pay it today" },
          });
          assert.notInclude(restarted.phases(), "waiting_for_input");
          assert.notInclude(restarted.phases(), "completed");
        }),
    );

    it.effect("alerts once when a subagent's request takes its place", () =>
      Effect.gen(function* () {
        const { relay, child, publish, settle, phases } = yield* setup();
        const card = {
          ...waitingChild(),
          pendingRuntimeRequest: {
            id: RuntimeRequestId.make("child-card"),
            kind: "user_input",
            createdAt: LATER,
            blocking: true,
            userOnly: true,
          },
        } as const;
        yield* publish({ status: "completed", needsAttention: mark });
        yield* Ref.set(child, card);
        yield* relay.publishThread(childThreadId);
        yield* settle;
        assert.deepEqual(phases(), ["waiting_for_input", "waiting_for_input"]);
        yield* Ref.set(child, { ...card, pendingRuntimeRequest: null });
        yield* relay.publishThread(childThreadId);
        yield* settle;
        assert.deepEqual(phases().slice(2), [null]);
      }),
    );

    it.effect("updates the phone at once when an auto-settle change clears the mark", () =>
      Effect.gen(function* () {
        const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
        const pulls = yield* Queue.unbounded<void>();
        const { relay, show, publish, settle, phases } = yield* setup(
          Stream.fromEffectRepeat(
            Queue.offer(pulls, undefined).pipe(Effect.andThen(Queue.take(events))),
          ),
        );
        yield* relay.start();
        yield* Queue.take(pulls);
        const setAutoSettle = Queue.offer(events, {
          id: EventId.make("event:auto-settle"),
          type: "thread.auto-settle-set",
          threadId,
          occurredAt: LATER,
          payload: shell(),
        } as unknown as OrchestrationV2DomainEvent).pipe(
          Effect.andThen(Queue.take(pulls)),
          Effect.andThen(relay.drain),
          Effect.andThen(settle),
        );
        // An unmarked thread's unsettled result stays quiet.
        yield* show({ status: "completed", latestRunCompletedAt: LATER });
        yield* setAutoSettle;
        assert.deepEqual(phases(), []);
        yield* publish({ status: "completed", needsAttention: mark });
        yield* show({ status: "completed" });
        yield* setAutoSettle;
        assert.deepEqual(phases(), ["waiting_for_input", null]);
      }),
    );
  });
}
