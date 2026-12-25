import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as ChildProcess from "effect/process/ChildProcess";

export class DevRunnerResumableDropError extends Schema.TaggedError<DevRunnerResumableDropError>()(
  "DevRunnerResumableDropError",
  { databasePath: Schema.String, exitCode: Schema.Number },
) {
  override get message(): string {
    return `Refusing to start: could not drop the threads a server would resume from ${this.databasePath} (migrate-dev-db exited ${this.exitCode}). Rebuild it with \`vp run migrate-dev-db\` while dev is stopped.`;
  }
}

export class DevRunnerLegacyDatabaseError extends Schema.TaggedError<DevRunnerLegacyDatabaseError>()(
  "DevRunnerLegacyDatabaseError",
  { databasePath: Schema.String },
) {
  override get message(): string {
    return `Refusing to start: ${this.databasePath} is a V1 database the server would import and then resume, and its resumable threads cannot be dropped first. Seed with \`vp run migrate-dev-db\` instead, or set T3CODE_DEV_KEEP_RESUMABLE=1 if it holds no live threads.`;
  }
}

/**
 * Dev and live share ~/.claude and ~/.codex, so a resumable thread copied from live data resumes
 * a live provider session. The database can arrive by any route (a raw copy skips seeding), so this
 * runs on every start, dropping only families live also has so the dev server's own threads survive.
 */
export const dropResumableBeforeStart = Effect.fn("dev-runner.dropResumableBeforeStart")(
  function* (input: { readonly stateDir: string; readonly env: NodeJS.ProcessEnv }) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const exists = (file: string) => fs.exists(file).pipe(Effect.orElseSucceed(() => false));
    const databasePath = path.join(input.stateDir, "statev2.sqlite");
    const legacyPath = path.join(input.stateDir, "state.sqlite");
    const hasDatabase = yield* exists(databasePath);
    // The server imports a V1 state.sqlite only while statev2.sqlite is missing; an empty one holds nothing.
    const legacySize = yield* fs.stat(legacyPath).pipe(
      Effect.map((info) => Number(info.size)),
      Effect.orElseSucceed(() => 0),
    );
    if (!hasDatabase && legacySize === 0) return;
    if (input.env.T3CODE_DEV_KEEP_RESUMABLE === "1") {
      yield* Effect.logWarning(
        `[dev-runner] T3CODE_DEV_KEEP_RESUMABLE=1: keeping resumable threads in ${input.stateDir}. A thread copied from live data will resume its live provider session.`,
      );
      return;
    }
    if (!hasDatabase) {
      return yield* new DevRunnerLegacyDatabaseError({ databasePath: legacyPath });
    }
    const repoRoot = path.dirname(path.dirname(import.meta.dirname));
    const live = path.join(yield* HostProcess.HomeDirectory, ".t3", "userdata", "statev2.sqlite");
    const onlyLive = (yield* exists(live)) ? ["--only-families-in", live] : [];
    const exitCode = yield* ChildProcess.make(
      yield* HostProcess.ExecutablePath,
      [
        path.join(repoRoot, "apps/server/scripts/migrate-dev-db.ts"),
        "--drop-resumable",
        databasePath,
        ...onlyLive,
      ],
      {
        cwd: repoRoot,
        stdin: "ignore",
        stdout: "inherit",
        stderr: "inherit",
        env: input.env,
        extendEnv: false,
      },
    ).pipe(
      Effect.flatMap((child) => child.exitCode),
      Effect.scoped,
      Effect.map(Number),
      Effect.catch((cause) =>
        Effect.logError("[dev-runner] could not run migrate-dev-db --drop-resumable", cause).pipe(
          Effect.as(-1),
        ),
      ),
    );
    if (exitCode !== 0) {
      return yield* new DevRunnerResumableDropError({ databasePath, exitCode });
    }
  },
);
