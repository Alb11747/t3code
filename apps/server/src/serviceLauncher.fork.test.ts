import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { SERVICE_LAUNCHER_PROTOCOL } from "./cloud/serviceProtocol.ts";
import { main, readServiceState, writeServiceState } from "./serviceLauncher.ts";

it.layer(NodeServices.layer)("fork service recovery", (it) => {
  it.effect(
    "refuses an ambiguous cache and rolls back an old pending upstream target before trial",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-fork-launcher-" });
        const state = path.join(baseDir, "runtime", "service-state.json");
        const fromVersion = "1.0.0-nightly.20261214.6183.fork";
        const targetVersion = "1.1.0";
        const older = "1.0.0-nightly.20261213.6100.fork";
        for (const version of [older, fromVersion, targetVersion]) {
          const dir = path.join(baseDir, "runtime", "versions", version);
          yield* fs.makeDirectory(dir, { recursive: true });
          yield* fs.writeFileString(path.join(dir, ".install-complete"), version);
          yield* fs.writeFileString(
            path.join(dir, "t3"),
            `#!${process.execPath}\nprocess.exit(${version === fromVersion ? 0 : 42});\n`,
            { mode: 0o755 },
          );
        }
        const marker = path.join(
          baseDir,
          "runtime",
          "versions",
          targetVersion,
          ".install-complete",
        );
        yield* fs.writeFileString(marker, "incomplete");
        yield* Effect.promise(() =>
          expect(main({ baseDir })).rejects.toThrow("Active child exited unexpectedly (0)"),
        );
        assert.equal(
          (yield* Effect.promise(() => readServiceState(state))).activeVersion,
          fromVersion,
        );
        yield* fs.remove(state);
        yield* fs.writeFileString(marker, targetVersion);
        yield* Effect.promise(() => expect(main({ baseDir })).rejects.toThrow("multiple runtimes"));
        assert.isFalse(yield* fs.exists(state));
        yield* Effect.promise(() =>
          writeServiceState(state, {
            protocol: SERVICE_LAUNCHER_PROTOCOL,
            activeVersion: fromVersion,
            update: {
              id: "update-1",
              fromVersion,
              targetVersion,
              status: "pending",
              dbPath: path.join(baseDir, "state.sqlite"),
            },
          }),
        );
        yield* Effect.promise(() =>
          expect(main({ baseDir })).rejects.toThrow("Active child exited unexpectedly (0)"),
        );
        const selected = yield* Effect.promise(() => readServiceState(state));
        assert.equal(selected.activeVersion, fromVersion);
        assert.equal(selected.update?.status, "failed");
        expect(selected.update).toMatchObject({ reason: "upstream-target-refused" });
      }),
  );
});
