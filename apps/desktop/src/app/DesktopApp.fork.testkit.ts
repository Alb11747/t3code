import type { DesktopAppFixtures } from "./DesktopApp.test.ts";
import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Fiber from "effect/Fiber";
import * as DesktopShutdown from "./DesktopShutdown.ts";

export function runDesktopAppForkSuite({ runStubbedDesktop }: DesktopAppFixtures) {
  it.effect("restores the tray before the WSL splash checks window visibility", () =>
    Effect.gen(function* () {
      const windowStarted = yield* Deferred.make<void>();
      const events: string[] = [];
      const app = yield* runStubbedDesktop({
        localEnvironmentEnabled: true,
        wslOnly: true,
        environment: { platform: "win32" },
        fileSystem: FileSystem.layerNoop({}),
        record: (event) => Effect.sync(() => void events.push(event)),
        windowStarted,
        registerLinuxUrlHandler: Effect.void,
      });
      yield* Deferred.await(windowStarted);
      assert.deepEqual(
        events.filter((event) => ["tray", "connecting splash", "backend"].includes(event)),
        ["tray", "connecting splash", "backend"],
      );
      yield* (yield* DesktopShutdown.DesktopShutdown).request;
      yield* Fiber.join(app);
    }).pipe(Effect.provide(DesktopShutdown.layer)),
  );
}
