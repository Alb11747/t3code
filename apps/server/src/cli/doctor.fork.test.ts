// oxlint-disable effecttsgo/node-builtin-import -- The reclaim test stubs statfs so its 12.8 GiB fixture passes the free-space check.
import * as NodeFSP from "node:fs/promises";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { assert, it } from "@effect/vitest";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as TestClock from "effect/testing/TestClock";
import { vi } from "vite-plus/test";

import * as BootService from "../cloud/bootService.ts";
import { DatabaseMaintenance } from "../persistence/DatabaseMaintenance.ts";
import * as ProcessRunner from "../processRunner.ts";
import { runDoctor } from "./doctor.ts";

vi.mock("node:fs/promises", { spy: true });

// An empty home, so no boot service unit installed on this machine is read.
const layerHost = Layer.mergeAll(
  ProcessRunner.layer,
  Layer.effect(
    HostProcess.HomeDirectory,
    Effect.gen(function* () {
      return yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
    }),
  ),
  Layer.succeed(HostProcess.Environment, {}),
).pipe(
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, FetchHttpClient.layer)),
);


it.effect(
  "estimates how long reclaiming takes, warns the app is unavailable, and reports each step with its elapsed time",
  () =>
    Effect.gen(function* () {
      const disk = vi.spyOn(NodeFSP, "statfs").mockImplementation(async () => ({
        type: 0,
        bsize: 1024,
        blocks: 1024 ** 3,
        bfree: 1024 ** 3,
        bavail: 1024 ** 3,
        files: 0,
        ffree: 0,
      }));
      yield* Effect.addFinalizer(() => Effect.sync(() => disk.mockRestore()));
      const output: string[] = [];
      const steps = [
        ["prune-events", "65 seconds"],
        ["vacuum", "701 seconds"],
        ["rebuild-search", "1 second"],
        ["checkpoint", "1 second"],
      ] as const;
      const fs = yield* FileSystem.FileSystem;
      const stateDir = yield* fs.makeTempDirectoryScoped();
      const path = yield* Path.Path;
      const dbPath = path.join(stateDir, "statev2.sqlite");
      yield* fs.writeFileString(dbPath, "");
      const file = yield* fs.stat(dbPath);
      yield* runDoctor(
        {
          dbPath,
          serverRuntimeStatePath: path.join(stateDir, "server-runtime.json"),
        },
        { fix: true, dryRun: false, interactive: false },
      ).pipe(
        Effect.provide(
          Layer.mergeAll(
            Layer.mock(BootService.BootService)({
              withStopped: (operation) =>
                Effect.sync(() => output.push("<pause>")).pipe(
                  Effect.andThen(operation),
                  Effect.ensuring(Effect.sync(() => output.push("<resume>"))),
                ),
            }),
            Layer.succeed(DatabaseMaintenance, {
              inspect: () =>
                Effect.succeed({
                  databaseBytes: 12.8 * 1024 ** 3,
                  reclaimableBytes: 0,
                  file,
                  autoVacuum: 0,
                  legacyDatabaseBytes: null,
                  legacyOnlyRecords: null,
                }),
              compact: (_databasePath, _target, onStep) =>
                Effect.gen(function* () {
                  for (const [step, duration] of steps) {
                    if (onStep) yield* onStep(step);
                    yield* TestClock.adjust(duration);
                  }
                  return {
                    beforeBytes: 12.8 * 1024 ** 3,
                    afterBytes: 12.8 * 1024 ** 3,
                    deletedEventCount: 1,
                    deletedReceiptCount: 0,
                  };
                }),
              removeLegacyDatabase: () => Effect.void,
            }),
          ),
        ),
        Effect.provideService(Console.Console, {
          ...globalThis.console,
          log: (...args: ReadonlyArray<unknown>) => {
            output.push(...args.join(" ").split("\n"));
          },
        }),
      );

      const paused = output.indexOf("<pause>");
      const resumed = output.indexOf("<resume>");
      assert.isAbove(paused, -1, "the repair must run with the service paused");
      const beforePause = output.slice(0, paused).join("\n");
      const description = beforePause.slice(beforePause.indexOf("Reclaim database space"));
      assert.include(description, "12.80 GiB", "the repair must state the database size up front");
      assert.include(
        description,
        "about 7-27 minutes",
        "the repair must estimate its time from the live data, written about three times",
      );
      assert.include(description, "can't open", "the repair must say the app is unavailable");
      const progress = output
        .slice(paused + 1, resumed)
        .filter((line) => line.trim() !== "" && !line.trim().startsWith("Done"))
        .map((line) => /\[(\d+:\d{2})\]/.exec(line)?.[1] ?? `unprefixed: ${line}`);
      assert.deepEqual(
        progress,
        ["0:00", "1:05", "12:46", "12:47"],
        "each compaction step must print one line with the elapsed time as it starts",
      );
      assert.include(output, "Done in 12:48: 12.80 GiB -> 12.80 GiB, 1 superseded event removed.");
    }).pipe(Effect.provide(layerHost)),
);
