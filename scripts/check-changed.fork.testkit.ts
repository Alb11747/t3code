import { expect } from "vite-plus/test";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as TestClock from "effect/testing/TestClock";
import { directImporterTests, runSteps, type Step } from "./check-changed.ts";

export function runCheckChangedForkSuite({
  launcherFixture,
}: {
  launcherFixture: (options: { includeImporter: true }) => Disposable & {
    source: string;
    importer: string;
    write: (file: string, contents: string) => void;
    run: (
      failStep?: string,
      extraArgs?: readonly string[],
    ) => { status: number | null; stdout: string; stderr: string };
    calls: () => Array<{ args: string[] }>;
  };
}) {
  describe("check:changed", () => {
    it.effect(
      "keeps weighted steps within the budget and gives exclusive steps the whole budget in order",
      () =>
        Effect.gen(function* () {
          const startedAt: Record<string, number> = {};
          let active = 0;
          let maxActive = 0;
          const step = (
            name: string,
            options: { weight?: number; exclusive?: boolean } = {},
          ): Step<never> => {
            const slots = options.exclusive ? 3 : Math.min(options.weight ?? 1, 3);
            return {
              name,
              ...options,
              run: Effect.gen(function* () {
                startedAt[name] = (yield* Clock.currentTimeMillis) / 1000;
                active += slots;
                maxActive = Math.max(maxActive, active);
                yield* Effect.sleep("1 second");
                active -= slots;
                return { ok: true, output: "" };
              }),
            };
          };
          const fiber = yield* runSteps(
            [
              step("light 1"),
              // Above the budget, so it holds every slot rather than never starting.
              step("heavy", { weight: 5 }),
              step("pair", { weight: 2 }),
              step("light 2"),
              step("test 1", { exclusive: true }),
              step("light 3"),
              step("test 2", { exclusive: true }),
            ],
            { concurrency: 3, timeoutSeconds: 60 },
          ).pipe(Effect.forkChild);
          yield* TestClock.adjust("10 seconds");
          const results = yield* Fiber.join(fiber);

          assert.deepStrictEqual(
            results.map((result) => result.outcome),
            ["pass", "pass", "pass", "pass", "pass", "pass", "pass"],
          );
          assert.strictEqual(maxActive, 3);
          // Lighter steps queued behind the heavy one never start ahead of it.
          assert.deepStrictEqual(startedAt, {
            "light 1": 0,
            heavy: 1,
            pair: 2,
            "light 2": 2,
            "test 1": 3,
            "light 3": 4,
            "test 2": 5,
          });
        }),
    );

    it.effect("adds direct importers without following transitive imports", () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped();
        const entries = {
          "runtime/EventSink.ts": "export const event = 1;",
          "runtime/helper.ts": 'export { event } from "./EventSink.ts";',
          "other/EventSink.ts": "export const event = 2;",
          "apps/web/src/view.ts": "export const view = 1;",
          "tests/FoundationPersistence.test.ts":
            'import {\n  event,\n} from "../runtime/EventSink.js";',
          "tests/Shutdown.test.ts": 'void import("../runtime/EventSink.ts");',
          "tests/Alias.test.ts": 'import { view } from "~/view";',
          "tests/DeletedSource.test.ts": 'import "../runtime/removed.js";',
          "tests/Transitive.test.ts": 'import { event } from "../runtime/helper.ts";',
          "tests/SameBasename.test.ts": 'import { event } from "../other/EventSink.ts";',
          "tests/Comment.test.ts": '// import "../runtime/EventSink.ts";',
        };
        for (const [file, source] of Object.entries(entries)) {
          const target = path.join(root, file);
          yield* fs.makeDirectory(path.dirname(target), { recursive: true });
          yield* fs.writeFileString(target, source);
        }
        const result = yield* directImporterTests(
          root,
          ["runtime/EventSink.ts", "runtime/removed.ts", "apps/web/src/view.ts"],
          [
            ...Object.keys(entries).filter((file) => file.endsWith(".test.ts")),
            "tests/Removed.test.ts",
          ],
          new Set(),
        );
        assert.deepStrictEqual(result, [
          "tests/FoundationPersistence.test.ts",
          "tests/Shutdown.test.ts",
          "tests/Alias.test.ts",
          "tests/DeletedSource.test.ts",
        ]);
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
    );
  });
  it("opts into direct importers even after caching a default check", () => {
    using project = launcherFixture({ includeImporter: true });
    project.write(project.source, "export const value = 2;\n");

    const defaults = project.run();
    expect(defaults.status, defaults.stdout + defaults.stderr).toBe(0);
    expect(project.calls().some(({ args }) => args.includes(project.importer))).toBe(false);

    const optedIn = project.run("", ["--direct-importers"]);
    expect(optedIn.status, optedIn.stdout + optedIn.stderr).toBe(0);
    expect(
      project.calls().some(({ args }) => args[0] === "test" && args.includes(project.importer)),
    ).toBe(true);
  });
}
