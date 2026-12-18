// oxlint-disable effecttsgo/node-builtin-import -- The reclaim test stubs statfs so its 12.8 GiB fixture passes the free-space check.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NetService from "@t3tools/shared/Net";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { assert, it } from "@effect/vitest";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as Console from "effect/Console";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Path from "effect/Path";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import { Command } from "effect/cli";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import * as TestConsole from "effect/testing/TestConsole";
import * as NodeFSP from "node:fs/promises";
import { vi } from "vite-plus/test";

import * as BootService from "../cloud/bootService.ts";
import { doctorCommand, runDoctor } from "./doctor.ts";
import { DatabaseMaintenance } from "../persistence/DatabaseMaintenance.ts";
import * as ProcessRunner from "../processRunner.ts";
import { acquireServerOwnership } from "../serverOwnership.ts";
import { makePersistedServerRuntimeState } from "../serverRuntimeState.ts";

vi.mock("node:fs/promises", { spy: true });

const makeBootServiceLayer = (stateDir: string, calls: Array<string>) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const homeDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-doctor-service-home-" });
      const unitPath = path.join(
        homeDir,
        ".config",
        "systemd",
        "user",
        BootService.BOOT_SERVICE_UNIT_FILE,
      );
      yield* fs.makeDirectory(path.dirname(unitPath), { recursive: true });
      yield* fs.writeFileString(
        unitPath,
        BootService.renderBootServiceUnit({
          program: ["/usr/bin/t3", "__service-launcher"],
          baseDir: stateDir,
          logPath: path.join(stateDir, BootService.BOOT_SERVICE_LOG_FILE),
          unitPath,
        }),
      );
      const runResult = (code: number) =>
        Effect.succeed({
          stdout: "",
          stderr: "",
          code: ChildProcessSpawner.ExitCode(code),
          timedOut: false,
          stdoutTruncated: false,
          stderrTruncated: false,
          stdoutInvalidUtf8: false,
          stderrInvalidUtf8: false,
        });
      const runner = ProcessRunner.ProcessRunner.of({
        run: (input) => {
          if (input.command === "busctl") return runResult(1);
          if (input.command === "systemctl") {
            if (input.args.includes("stop")) {
              calls.push("pause");
            } else if (input.args.includes("restart")) {
              calls.push("resume");
            }
            return runResult(0);
          }
          return Effect.die(`unexpected boot service command: ${input.command}`);
        },
      });
      return BootService.layer({
        baseDir: stateDir,
        logsDir: stateDir,
        cliVersion: "0.0.0",
      }).pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.succeed(ProcessRunner.ProcessRunner, runner),
            Layer.succeed(HostProcess.Platform, "linux"),
            Layer.succeed(HostProcess.UserId, 1000),
            ConfigProvider.layer(ConfigProvider.fromEnv({ env: { HOME: homeDir } })),
          ),
        ),
      );
    }),
  );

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

it.effect("doctor --dry-run leaves the data directory and uploads alone", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-doctor-dry-run-" });
    const stateDir = path.join(baseDir, "userdata");
    const attachmentsDir = path.join(stateDir, "attachments");
    const upload = path.join(attachmentsDir, "upload.part");
    yield* fs.makeDirectory(attachmentsDir, { recursive: true });
    yield* fs.writeFileString(upload, "partial upload");
    yield* fs.utimes(upload, 0, 0);
    yield* TestClock.setTime(2 * 60 * 60 * 1_000);
    yield* SqlClient.SqlClient.pipe(
      Effect.flatMap((sql) => sql`CREATE TABLE fixture (id INTEGER)`),
      Effect.provide(NodeSqliteClient.layer({ filename: path.join(stateDir, "statev2.sqlite") })),
    );

    yield* Command.runWith(doctorCommand, { version: "0.0.0" })([
      "--base-dir",
      baseDir,
      "--fix",
      "--dry-run",
    ]).pipe(
      Effect.provide(
        ConfigProvider.layer(
          ConfigProvider.fromEnv({
            env: {
              T3CODE_PORT: "3773",
              T3CODE_TRACE_FILE: path.join(baseDir, "trace", "trace.ndjson"),
            },
          }),
        ),
      ),
    );

    assert.isTrue(yield* fs.exists(upload));
    assert.deepEqual(yield* fs.readDirectory(baseDir), ["userdata"]);
    assert.deepEqual((yield* fs.readDirectory(stateDir)).toSorted(), [
      "attachments",
      "statev2.sqlite",
    ]);
  }).pipe(Effect.provide(Layer.mergeAll(layerHost, NetService.layer))),
);

it.effect("doctor names a settings file the server rejects, and why", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-doctor-settings-" });
    const stateDir = path.join(baseDir, "userdata");
    const settingsPath = path.join(stateDir, "settings.json");
    yield* fs.makeDirectory(stateDir, { recursive: true });
    yield* fs.writeFileString(settingsPath, `{ "backgroundActivityProfile": "custom" }`);
    yield* SqlClient.SqlClient.pipe(
      Effect.flatMap((sql) => sql`CREATE TABLE fixture (id INTEGER)`),
      Effect.provide(NodeSqliteClient.layer({ filename: path.join(stateDir, "statev2.sqlite") })),
    );

    yield* Command.runWith(doctorCommand, { version: "0.0.0" })([
      "--base-dir",
      baseDir,
      "--dry-run",
    ]).pipe(
      Effect.provide(
        ConfigProvider.layer(
          ConfigProvider.fromEnv({
            env: {
              T3CODE_PORT: "3773",
              T3CODE_TRACE_FILE: path.join(baseDir, "trace", "trace.ndjson"),
            },
          }),
        ),
      ),
    );

    const output = (yield* TestConsole.logLines).join("\n");
    assert.include(output, `Settings file rejected: ${settingsPath}`);
    assert.include(output, "backgroundActivityProfile");
    assert.equal(
      yield* fs.readFileString(settingsPath),
      `{ "backgroundActivityProfile": "custom" }`,
    );
  }).pipe(Effect.provide(Layer.mergeAll(layerHost, NetService.layer, TestConsole.layer))),
);

it.effect(
  "--fix locks the home while the service is paused, names a server that holds it, keeps the V1 database, and --dry-run changes nothing",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const stateDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-doctor-" });
      const serverRuntimeStatePath = path.join(stateDir, "server-runtime.json");
      const dbPath = path.join(stateDir, "statev2.sqlite");
      yield* fs.writeFileString(dbPath, "");
      const file = yield* fs.stat(dbPath);
      const calls: string[] = [];
      const services =
        yield* Effect.context<Effect.Services<ReturnType<typeof acquireServerOwnership>>>();
      // Stands in for a server launched for the same home, for example over SSH.
      const startServer = Effect.scoped(acquireServerOwnership(serverRuntimeStatePath)).pipe(
        Effect.result,
        Effect.map((result) =>
          calls.push(result._tag === "Success" ? "server started" : result.failure._tag),
        ),
        Effect.provide(services),
      );
      const doctor = (dryRun: boolean) =>
        runDoctor(
          { dbPath, serverRuntimeStatePath },
          { fix: true, dryRun, interactive: false },
        ).pipe(
          Effect.provide(
            Layer.mergeAll(
              makeBootServiceLayer(stateDir, calls),
              Layer.succeed(DatabaseMaintenance, {
                inspect: () =>
                  Effect.succeed({
                    databaseBytes: 2000,
                    reclaimableBytes: 1000,
                    file,
                    autoVacuum: 0,
                    legacyDatabaseBytes: 4000,
                    legacyOnlyRecords: { projects: 0, threads: 0 },
                  }),
                compact: () =>
                  startServer.pipe(
                    Effect.map(() => {
                      calls.push("compact");
                      return {
                        beforeBytes: 2000,
                        afterBytes: 1000,
                        deletedEventCount: 1,
                        deletedReceiptCount: 0,
                      };
                    }),
                  ),
                removeLegacyDatabase: () => Effect.sync(() => calls.push("remove legacy")),
              }),
            ),
          ),
        );
      yield* doctor(true);
      assert.deepEqual(calls, []);
      yield* doctor(false);
      yield* startServer;
      assert.deepEqual(calls, [
        "pause",
        "ServerAlreadyRunningError",
        "compact",
        "resume",
        "server started",
      ]);

      calls.length = 0;
      const state = yield* makePersistedServerRuntimeState({
        config: { host: undefined, devUrl: undefined },
        port: 3773,
      });
      const refused = yield* Effect.scoped(
        acquireServerOwnership(serverRuntimeStatePath).pipe(
          Effect.tap((owner) => owner.publish(state)),
          Effect.andThen(doctor(false)),
        ),
      ).pipe(Effect.flip);
      assert.equal(
        refused.message,
        `Stop T3 Code server process ${state.pid}, which the background service did not start, before repairing the database.`,
      );
      assert.deepEqual(calls, ["pause", "resume"]);
    }).pipe(Effect.provide(layerHost)),
);

it.effect(
  "--fix refuses to reclaim before pausing the service when free disk space is insufficient",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const stateDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-doctor-space-" });
      const dbPath = path.join(stateDir, "statev2.sqlite");
      yield* fs.writeFileString(dbPath, "");
      const file = yield* fs.stat(dbPath);
      const calls: string[] = [];
      const hugeLiveBytes = 1024 ** 5;
      const refused = yield* runDoctor(
        {
          dbPath,
          serverRuntimeStatePath: path.join(stateDir, "server-runtime.json"),
        },
        { fix: true, dryRun: false, interactive: false },
      ).pipe(
        Effect.provide(
          Layer.mergeAll(
            makeBootServiceLayer(stateDir, calls),
            Layer.succeed(DatabaseMaintenance, {
              inspect: () =>
                Effect.succeed({
                  databaseBytes: hugeLiveBytes,
                  reclaimableBytes: 0,
                  file,
                  autoVacuum: 0,
                  legacyDatabaseBytes: null,
                  legacyOnlyRecords: null,
                }),
              compact: () =>
                Effect.sync(() => {
                  calls.push("compact");
                  return {
                    beforeBytes: hugeLiveBytes,
                    afterBytes: hugeLiveBytes,
                    deletedEventCount: 0,
                    deletedReceiptCount: 0,
                  };
                }),
              removeLegacyDatabase: () => Effect.void,
            }),
          ),
        ),
        Effect.flip,
      );
      assert.equal(refused._tag, "DatabaseInsufficientSpaceError");
      assert.include(refused.message, "of free disk space in ");
      assert.deepEqual(calls, []);
    }).pipe(Effect.provide(layerHost)),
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
