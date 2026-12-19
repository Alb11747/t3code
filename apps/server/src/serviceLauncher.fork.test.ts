import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { renderBootServicePlist } from "./cloud/bootService.ts";
import { SERVICE_LAUNCHER_PROTOCOL } from "./cloud/serviceProtocol.ts";
import { Launcher, main, readServiceState, writeServiceState } from "./serviceLauncher.ts";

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

  // A restart after a committed update repoints the launch agent through upstream's fixed
  // launcher copy. The fork refuses moving a fork host's agent or launcher onto an upstream build.
  const forkVersion = "1.0.0-nightly.20261214.6183.fork";
  it.effect.each([
    { name: "a versioned launch agent", launcherCopy: false, target: "1.1.0", refused: true },
    { name: "the fixed launcher copy", launcherCopy: true, target: "1.1.0", refused: true },
    {
      name: "a versioned launch agent",
      launcherCopy: false,
      target: "1.0.0-nightly.20261215.6200.fork",
      refused: false,
    },
    {
      name: "the fixed launcher copy",
      launcherCopy: true,
      target: "1.0.0-nightly.20261215.6200.fork",
      refused: false,
    },
  ] as const)(
    "moves $name from a fork build to $target only within the fork",
    ({ launcherCopy, target, refused }) =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-fork-launcher-copy-" });
        const statePath = path.join(root, "runtime", "service-state.json");
        for (const version of [forkVersion, target]) {
          const dir = path.join(root, "runtime", "versions", version);
          yield* fs.makeDirectory(dir, { recursive: true });
          // Each runtime differs, so the launcher copy shows which one it holds.
          yield* fs.writeFileString(
            path.join(dir, "t3"),
            `#!${process.execPath}\n// ${version}\nsetInterval(() => {}, 1_000);\n`,
            { mode: 0o755 },
          );
          yield* fs.writeFileString(path.join(dir, ".install-complete"), `${version}\n`);
        }
        const launcherDir = path.join(root, "runtime", "launcher");
        if (launcherCopy) {
          yield* fs.makeDirectory(launcherDir, { recursive: true });
          yield* fs.copyFile(
            path.join(root, "runtime", "versions", forkVersion, "t3"),
            path.join(launcherDir, "t3"),
          );
          yield* fs.writeFileString(
            path.join(launcherDir, ".install-complete"),
            `${forkVersion}\n`,
          );
        }
        const render = (program: string) =>
          renderBootServicePlist(
            {
              program: [program, "__service-launcher"],
              baseDir: root,
              logPath: `${root}/logs/boot-service.log`,
              unitPath: `${root}/unit/t3code.plist`,
            },
            { homeDir: "/Users/test", environmentPath: "/usr/bin" },
          );
        const unitPath = `${root}/unit/t3code.plist`;
        const original = render(
          launcherCopy ? `${launcherDir}/t3` : `${root}/runtime/versions/${forkVersion}/t3`,
        );
        yield* fs.makeDirectory(path.dirname(unitPath), { recursive: true });
        yield* fs.writeFileString(unitPath, original);
        // launchd re-reads the plist at bootstrap, so the fake has nothing to reload.
        const unit = { path: unitPath, reload: async () => {} };
        // The update committed earlier; this start reconciles the unit with it.
        yield* Effect.promise(() =>
          writeServiceState(statePath, {
            protocol: SERVICE_LAUNCHER_PROTOCOL,
            activeVersion: target,
            update: {
              id: "update-1",
              fromVersion: forkVersion,
              targetVersion: target,
              status: "committed",
            },
          }),
        );
        const launcher = new Launcher(
          root,
          yield* Effect.promise(() => readServiceState(statePath)),
          { serviceUnit: unit },
        );
        const running = launcher.run();
        yield* Effect.promise(() => launcher.stop("SIGTERM"));
        yield* Effect.promise(() => running);

        const runtime = (version: string) =>
          fs.readFileString(path.join(root, "runtime", "versions", version, "t3"));
        if (refused) {
          assert.equal(yield* fs.readFileString(unitPath), original);
          if (launcherCopy) {
            assert.equal(
              yield* fs.readFileString(path.join(launcherDir, "t3")),
              yield* runtime(forkVersion),
            );
            assert.equal(
              yield* fs.readFileString(path.join(launcherDir, ".install-complete")),
              `${forkVersion}\n`,
            );
          } else {
            assert.isFalse(yield* fs.exists(launcherDir));
          }
          return;
        }
        assert.equal(yield* fs.readFileString(unitPath), render(`${launcherDir}/t3`));
        assert.equal(
          yield* fs.readFileString(path.join(launcherDir, "t3")),
          yield* runtime(target),
        );
        assert.equal(
          yield* fs.readFileString(path.join(launcherDir, ".install-complete")),
          `${target}\n`,
        );
      }),
  );
});
