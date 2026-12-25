import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import type * as Semaphore from "effect/Semaphore";

export const UPDATE_WAIT_LIMIT = Duration.hours(12);

interface InstanceGate {
  readonly room: Semaphore.Semaphore;
  readonly sessions: ReadonlySet<{
    readonly requestIdleRelease: Deferred.Deferred<void>;
    readonly closed: Deferred.Deferred<void>;
  }>;
}

/**
 * Waits until nothing uses the instances, without holding back new work: an execution overtakes a
 * waiter for every permit. Sessions close at their next idle moment instead of staying warm.
 */
export const whenIdle = Effect.fnUntraced(function* (
  gates: ReadonlyArray<InstanceGate>,
  permits: number,
) {
  while (true) {
    for (const gate of gates) yield* gate.room.withPermits(permits)(Effect.void);
    const sessions = gates.flatMap((gate) => [...gate.sessions]);
    if (sessions.length === 0) return;
    for (const session of sessions) yield* Deferred.succeed(session.requestIdleRelease, undefined);
    for (const session of sessions) yield* Deferred.await(session.closed);
  }
});

export const make = (gate: {
  readonly whenIdle: (instanceIds: ReadonlyArray<ProviderInstanceId>) => Effect.Effect<void>;
}) => {
  const active = new Set<string>();

  /**
   * Repeats `attempt` until it no longer reports `busy` instances, waiting for them in between.
   * It holds no gate or update lock while it waits, and keeps a second update of `targetKey` out.
   */
  const run = <A, E, R>(input: {
    readonly targetKey: string;
    readonly attempt: Effect.Effect<A, E, R>;
    readonly busy: Ref.Ref<ReadonlyArray<ProviderInstanceId> | null>;
    readonly onWaiting: (result: A) => Effect.Effect<unknown>;
    readonly expired: Effect.Effect<A, E, R>;
    readonly alreadyRunning: E;
  }) =>
    Effect.acquireUseRelease(
      Effect.sync(() => !active.has(input.targetKey) && active.add(input.targetKey) !== undefined),
      (acquired) =>
        Effect.gen(function* () {
          if (!acquired) return yield* Effect.fail(input.alreadyRunning);
          const expiresAt = (yield* Clock.currentTimeMillis) + Duration.toMillis(UPDATE_WAIT_LIMIT);
          while (true) {
            const result = yield* input.attempt;
            const instanceIds = yield* Ref.getAndSet(input.busy, null);
            if (instanceIds === null) return result;
            yield* input.onWaiting(result);
            // Only the wait expires: an installer that has started must not be cut off.
            const idle = yield* gate
              .whenIdle(instanceIds)
              .pipe(
                Effect.timeoutOption(Math.max(0, expiresAt - (yield* Clock.currentTimeMillis))),
              );
            if (Option.isNone(idle)) return yield* input.expired;
          }
        }),
      (acquired) => Effect.sync(() => acquired && active.delete(input.targetKey)),
    );

  return { run };
};
