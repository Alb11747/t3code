import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Ref from "effect/Ref";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

import * as ProviderInstallationGate from "./ProviderInstallationGate.ts";
import * as ProviderUpdateWait from "./providerUpdateWait.fork.ts";

const CODEX = ProviderInstanceId.make("codex");

it.effect("waits for sessions and running work while new work still starts", () =>
  Effect.gen(function* () {
    const gate = yield* ProviderInstallationGate.ProviderInstallationGate;
    const scope = yield* Scope.make();
    const requestIdleRelease = yield* Deferred.make<void>();
    const closed = yield* Deferred.make<void>();
    // Closes like a provider session: `closed` is added first, so it settles last.
    yield* Scope.addFinalizer(scope, Deferred.succeed(closed, undefined));
    yield* gate.execute(CODEX, Effect.void, { scope, requestIdleRelease, closed });
    const finishWork = yield* Deferred.make<void>();
    const work = yield* gate
      .execute(CODEX, Deferred.await(finishWork))
      .pipe(Effect.forkScoped({ startImmediately: true }));

    const idle = yield* gate.whenIdle([CODEX]).pipe(Effect.forkScoped({ startImmediately: true }));
    assert.strictEqual(yield* gate.execute(CODEX, Effect.succeed("started")), "started");
    yield* Deferred.succeed(finishWork, undefined);
    yield* Fiber.join(work);
    yield* Deferred.await(requestIdleRelease);
    assert.strictEqual(yield* gate.execute(CODEX, Effect.succeed("started")), "started");
    assert.isUndefined(idle.pollUnsafe());

    yield* Scope.close(scope, Exit.void);
    yield* Fiber.join(idle);
  }).pipe(Effect.provide(ProviderInstallationGate.layer)),
);

it.effect("refuses a second update while one waits, and stops waiting after the limit", () =>
  Effect.gen(function* () {
    const wait = ProviderUpdateWait.make({ whenIdle: () => Effect.never });
    const waiting = yield* Deferred.make<void>();
    const busy = yield* Ref.make<ReadonlyArray<ProviderInstanceId> | null>(null);
    let attempts = 0;
    const input = {
      targetKey: "codex",
      attempt: Effect.suspend(() => {
        attempts++;
        return Ref.set(busy, [CODEX]).pipe(Effect.as("busy"));
      }),
      busy,
      onWaiting: () => Deferred.succeed(waiting, undefined),
      expired: Effect.succeed("expired"),
      alreadyRunning: "already running",
    };
    const first = yield* wait.run(input).pipe(Effect.forkScoped);
    yield* Deferred.await(waiting);

    assert.strictEqual(yield* Effect.flip(wait.run(input)), "already running");
    yield* TestClock.adjust(ProviderUpdateWait.UPDATE_WAIT_LIMIT);
    assert.strictEqual(yield* Fiber.join(first), "expired");
    assert.strictEqual(attempts, 1);
  }),
);

it.effect("waits again when work starts during an attempt, then finishes", () =>
  Effect.gen(function* () {
    const wait = ProviderUpdateWait.make({ whenIdle: () => Effect.void });
    const busy = yield* Ref.make<ReadonlyArray<ProviderInstanceId> | null>(null);
    let attempts = 0;
    let waits = 0;
    const input = {
      targetKey: "codex",
      attempt: Effect.suspend(() =>
        ++attempts < 3 ? Ref.set(busy, [CODEX]).pipe(Effect.as("busy")) : Effect.succeed("updated"),
      ),
      busy,
      onWaiting: () => Effect.sync(() => waits++),
      expired: Effect.succeed("expired"),
      alreadyRunning: "already running",
    };
    assert.strictEqual(yield* wait.run(input), "updated");
    assert.deepStrictEqual([attempts, waits], [3, 2]);
    // The finished update no longer keeps another one out.
    assert.strictEqual(yield* wait.run(input), "updated");
  }),
);
