import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { ChildProcess } from "effect/process";

export class DevRunnerResumableDropError extends Schema.TaggedError<DevRunnerResumableDropError>()(
  "DevRunnerResumableDropError",
  { databasePath: Schema.String, exitCode: Schema.Number },
) {
  override get message(): string {
    return `Refusing to start: could not drop the threads a server would resume from ${this.databasePath} (migrate-dev-db exited ${this.exitCode}). Rebuild it with \`vp run migrate-dev-db\` while dev is stopped.`;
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
    const databasePath = path.join(input.stateDir, "statev2.sqlite");
    if (!(yield* fs.exists(databasePath).pipe(Effect.orElseSucceed(() => false)))) return;
    if (input.env.T3CODE_DEV_KEEP_RESUMABLE === "1") {
      yield* Effect.logWarning(
        `[dev-runner] T3CODE_DEV_KEEP_RESUMABLE=1: keeping resumable threads in ${databasePath}. A thread copied from live data will resume its live provider session.`,
      );
      return;
    }
    const repoRoot = path.dirname(path.dirname(import.meta.dirname));
    const live = path.join(yield* HostProcess.HomeDirectory, ".t3", "userdata", "statev2.sqlite");
    const onlyLive = (yield* fs.exists(live).pipe(Effect.orElseSucceed(() => false)))
      ? ["--only-families-in", live]
      : [];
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
