// oxlint-disable effecttsgo/node-builtin-import -- Builds a real dev home on disk.
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NetService from "@t3tools/shared/Net";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { assert, it } from "@effect/vitest";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { runDevRunnerWithInput } from "./dev-runner.ts";

const netServiceLayer = Layer.succeed(NetService.NetService, {
  canListenOnHost: () => Effect.succeed(true),
  probeListenOnHost: () => Effect.succeed(true),
  isPortAvailableOnLoopback: () => Effect.succeed(true),
  hasListenerOnHost: () => Effect.succeed(false),
  reserveLoopbackPort: () => Effect.succeed(49_152),
  findAvailablePort: (port) => Effect.succeed(port),
});

const exited = (code: number) =>
  ChildProcessSpawner.makeHandle({
    pid: ChildProcessSpawner.ProcessId(1),
    exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(code)),
    exitStatus: Effect.succeed({ _tag: "Exited", code: ChildProcessSpawner.ExitCode(code) }),
    isRunning: Effect.succeed(false),
    kill: () => Effect.void,
    unref: Effect.succeed(Effect.void),
    stdin: Sink.drain,
    stdout: Stream.empty,
    stderr: Stream.empty,
    all: Stream.empty,
    getInputFd: () => Sink.drain,
    getOutputFd: () => Stream.empty,
  });

// Spawns are recorded, not run: the drop step's own behaviour is covered by migrate-dev-db.test.ts.
const startWithDatabase = (
  dropExitCode: number,
  environment: Record<string, string> = {},
  options: {
    readonly mode?: "dev:server" | "dev:web";
    readonly liveDatabase?: boolean;
    readonly legacyOnly?: boolean;
  } = {},
) =>
  Effect.gen(function* () {
    const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3code-dev-drop-"));
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => NodeFS.rmSync(home, { recursive: true, force: true })),
    );
    NodeFS.mkdirSync(NodePath.join(home, "userdata"));
    const database = NodePath.join(
      home,
      "userdata",
      options.legacyOnly ? "state.sqlite" : "statev2.sqlite",
    );
    NodeFS.writeFileSync(database, options.legacyOnly ? "SQLite format 3\0" : "");
    const live = NodePath.join(home, "user", ".t3", "userdata", "statev2.sqlite");
    if (options.liveDatabase) {
      NodeFS.mkdirSync(NodePath.dirname(live), { recursive: true });
      NodeFS.writeFileSync(live, "");
    }
    const spawned: Array<{ readonly command: string; readonly args: ReadonlyArray<string> }> = [];
    const spawner = Layer.succeed(
      ChildProcessSpawner.ChildProcessSpawner,
      ChildProcessSpawner.make((command) => {
        const { command: executable, args } = command as unknown as {
          readonly command: string;
          readonly args: ReadonlyArray<string>;
        };
        spawned.push({ command: executable, args });
        return Effect.succeed(exited(args.includes("--drop-resumable") ? dropExitCode : 0));
      }),
    );
    const result = yield* runDevRunnerWithInput({
      mode: options.mode ?? "dev:server",
      t3Home: home,
      browser: undefined,
      autoBootstrapProjectFromCwd: undefined,
      logWebSocketEvents: undefined,
      host: undefined,
      port: 13_773,
      devUrl: undefined,
      dryRun: false,
      share: false,
      built: false,
      runArgs: [],
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          ConfigProvider.layer(ConfigProvider.fromEnv({ env: {} })),
          netServiceLayer,
          spawner,
        ),
      ),
      Effect.provideService(HostProcess.Platform, "linux"),
      Effect.provideService(HostProcess.WorkingDirectory, home),
      Effect.provideService(HostProcess.HomeDirectory, NodePath.join(home, "user")),
      Effect.provideService(HostProcess.Environment, environment),
      Effect.result,
    );
    const dropIndex = spawned.findIndex(({ args }) => args.includes("--drop-resumable"));
    return {
      result,
      drop: spawned[dropIndex]?.args,
      serverStarted: spawned.slice(dropIndex + 1).some(({ command }) => command === "vp"),
      database,
      live,
    };
  });

it.layer(NodeServices.layer)("dev-runner resumable drop", (it) => {
  it.effect("drops resumable threads from an existing database before the server starts", () =>
    Effect.gen(function* () {
      const run = yield* startWithDatabase(0);
      assert.isTrue(run.result._tag === "Success");
      assert.deepEqual(run.drop?.slice(-2), ["--drop-resumable", run.database]);
      assert.isTrue(run.serverStarted);
    }).pipe(Effect.scoped),
  );

  it.effect("drops only families the live database also has, when there is one", () =>
    Effect.gen(function* () {
      const run = yield* startWithDatabase(0, {}, { liveDatabase: true });
      assert.deepEqual(run.drop?.slice(-4), [
        "--drop-resumable",
        run.database,
        "--only-families-in",
        run.live,
      ]);
    }).pipe(Effect.scoped),
  );

  it.effect("skips the drop for dev:web, which starts no server", () =>
    Effect.gen(function* () {
      const run = yield* startWithDatabase(1, {}, { mode: "dev:web" });
      assert.isTrue(run.result._tag === "Success");
      assert.isUndefined(run.drop);
    }).pipe(Effect.scoped),
  );

  it.effect("refuses a V1 database the server would import, unless kept explicitly", () =>
    Effect.gen(function* () {
      const refused = yield* startWithDatabase(0, {}, { legacyOnly: true });
      assert.isTrue(
        refused.result._tag === "Failure" &&
          refused.result.failure._tag === "DevRunnerLegacyDatabaseError",
      );
      assert.isFalse(refused.serverStarted);
      const kept = yield* startWithDatabase(
        0,
        { T3CODE_DEV_KEEP_RESUMABLE: "1" },
        { legacyOnly: true },
      );
      assert.isTrue(kept.result._tag === "Success");
    }).pipe(Effect.scoped),
  );

  it.effect("refuses to start when the drop fails", () =>
    Effect.gen(function* () {
      const run = yield* startWithDatabase(1);
      assert.isTrue(
        run.result._tag === "Failure" && run.result.failure._tag === "DevRunnerResumableDropError",
      );
      assert.isFalse(run.serverStarted);
    }).pipe(Effect.scoped),
  );

  it.effect("keeps resumable threads only on explicit opt-in", () =>
    Effect.gen(function* () {
      const run = yield* startWithDatabase(1, { T3CODE_DEV_KEEP_RESUMABLE: "1" });
      assert.isTrue(run.result._tag === "Success");
      assert.isUndefined(run.drop);
    }).pipe(Effect.scoped),
  );
});
