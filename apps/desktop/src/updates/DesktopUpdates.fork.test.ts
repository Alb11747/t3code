import { assert, describe, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";
import * as DesktopUpdates from "./DesktopUpdates.ts";
import { flushCallbacks, makeHarness } from "./updatesTestHarness.ts";

describe("DesktopUpdates", () => {
  it.effect(
    "keeps release links on the configured fork through channel changes and updater events",
    () => {
      const harness = makeHarness({
        appUpdateYml: "provider: github\nowner: Alb11747\nrepo: t3code\n",
      });
      return Effect.scoped(
        Effect.gen(function* () {
          const updates = yield* DesktopUpdates.DesktopUpdates;
          yield* updates.configure;
          assert.equal(
            (yield* updates.getState).releaseHistoryUrl,
            "https://github.com/Alb11747/t3code/releases",
          );
          yield* updates.setChannel("nightly");
          harness.emit("update-available", { version: "1.2.4-nightly.20260709.766" });
          yield* flushCallbacks;
          assert.equal(
            (yield* updates.getState).releaseHistoryUrl,
            "https://github.com/Alb11747/t3code/releases",
          );
          assert.equal(
            harness.sentStates.at(-1)?.releaseHistoryUrl,
            "https://github.com/Alb11747/t3code/releases",
          );
        }),
      ).pipe(Effect.provide(Layer.merge(TestClock.layer(), harness.layer)));
    },
  );

  it.effect("waits for pending window state before handing an install to the updater", () =>
    Effect.gen(function* () {
      const flushing = yield* Deferred.make<void>();
      const flushed = yield* Deferred.make<void>();
      const installing = yield* Deferred.make<void>();
      const harness = makeHarness({
        flushMainWindowBounds: Deferred.succeed(flushing, undefined).pipe(
          Effect.andThen(Deferred.await(flushed)),
        ),
        quitAndInstall: Deferred.succeed(installing, undefined).pipe(Effect.asVoid),
      });

      yield* Effect.scoped(
        Effect.gen(function* () {
          const updates = yield* DesktopUpdates.DesktopUpdates;
          yield* updates.configure;
          harness.emit("update-downloaded", { version: "1.2.4" });
          yield* flushCallbacks;
          const install = yield* updates.install.pipe(Effect.forkScoped);
          const first = yield* Effect.race(
            Deferred.await(flushing).pipe(Effect.as("flush")),
            Deferred.await(installing).pipe(Effect.as("install")),
          );
          assert.equal(first, "flush");
          assert.equal(harness.quitAndInstalls(), 0);
          yield* Deferred.succeed(flushed, undefined);
          assert.isTrue((yield* Fiber.join(install)).accepted);
          assert.equal(harness.quitAndInstalls(), 1);
        }),
      ).pipe(Effect.provide(Layer.merge(TestClock.layer(), harness.layer)));
    }),
  );
});
