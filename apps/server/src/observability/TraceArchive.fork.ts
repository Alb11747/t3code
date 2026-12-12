// @effect-diagnostics nodeBuiltinImport:off - streaming gzip from one open handle needs node:fs, node:zlib and node:stream.
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import * as NodeStreamPromises from "node:stream/promises";
import * as NodeZlib from "node:zlib";

import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as ServerConfig from "../config.ts";

/**
 * A flood of spans can turn the plain trace rotation (10 backups of 32 MiB plus the active file
 * by default, often less when `T3CODE_TRACE_MAX_BYTES` is lowered) over in well under an hour, so
 * each rotated segment is also kept gzipped (about 9x smaller on trace data) in a size-capped
 * archive beside it. Readers of the plain rotation (diagnostics, `t3 trace`) are unchanged;
 * older evidence is read with `zcat`/`zgrep`.
 *
 * Sizing target: at least two hours of history under the worst load seen with routine sampling
 * on. Replaying a December 2026 desktop PC's archive at trace level Debug with routine sampling
 * (RoutineTracing.fork.ts) gave about 0.8 MB a minute quiet, 1.5 busy and 3.7 during a
 * 200-calls-a-second getTurnItem flood; gzipped, about 0.1, 0.2 and 0.4. 256 MiB therefore holds
 * about a day of normal use and about ten hours of that flood. An unsampled flood (about 40 MB a
 * minute before the sampling fix, or at trace level Trace) still gets about an hour. Size-only
 * pruning keeps the disk bound fixed at this budget whatever the load.
 */
export const DEFAULT_TRACE_ARCHIVE_MAX_BYTES = 256 * 1024 * 1024;
const CHECK_INTERVAL = "1 minute";
const ARCHIVE_SUFFIX = ".ndjson.gz";

export interface TraceArchiveOptions {
  readonly traceFilePath: string;
  readonly archiveDir: string;
  readonly maxArchiveBytes: number;
}

// A rotated segment is never written again and renames keep its mtime, so its mtime names it
// across rotations and restarts. Compact ISO keeps names valid on Windows and sorted by age.
export const archiveName = (mtime: Date) =>
  `server.trace.${mtime.toISOString().replace(/[-:.]/g, "")}${ARCHIVE_SUFFIX}`;

class TraceArchiveError extends Schema.TaggedError<TraceArchiveError>()("TraceArchiveError", {
  file: Schema.String,
  cause: Schema.Defect(),
}) {}

const isNotFound = (cause: unknown) =>
  cause instanceof Error && "code" in cause && cause.code === "ENOENT";

/**
 * Archives one rotated segment unless an archive of it exists. Identity and content come from
 * one open handle, so a rotation between reading the name and the data cannot mix segments.
 */
const archiveSegment = (
  source: string,
  archiveDir: string,
  archived: ReadonlySet<string>,
  signal: AbortSignal,
) =>
  NodeFSP.open(source, "r").then(async (handle) => {
    let temporary: string | undefined;
    try {
      const name = archiveName((await handle.stat()).mtime);
      if (archived.has(name)) return undefined;
      const target = NodePath.join(archiveDir, name);
      temporary = `${target}.tmp`;
      await NodeStreamPromises.pipeline(
        handle.createReadStream({ autoClose: false }),
        NodeZlib.createGzip(),
        NodeFS.createWriteStream(temporary),
        { signal },
      );
      await NodeFSP.rename(temporary, target);
      return name;
    } catch (cause) {
      if (temporary !== undefined) await NodeFSP.rm(temporary, { force: true });
      throw cause;
    } finally {
      await handle.close();
    }
  });

const warn = (message: string, file: string) => (cause: unknown) =>
  Effect.logWarning(message, { file, cause });

/** Archives rotated segments not yet archived, then drops the oldest archives over budget. */
export const archiveOnce = Effect.fnUntraced(function* (options: TraceArchiveOptions) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const traceDir = path.dirname(options.traceFilePath);
  const traceBase = path.basename(options.traceFilePath);
  yield* fs.makeDirectory(options.archiveDir, { recursive: true });

  const archived = new Set(yield* fs.readDirectory(options.archiveDir));
  for (const name of archived) {
    // Left by a tick that died mid-write; only one tick runs at a time.
    if (!name.endsWith(".tmp")) continue;
    const file = path.join(options.archiveDir, name);
    yield* fs
      .remove(file, { force: true })
      .pipe(Effect.catch(warn("server trace archive could not remove a partial file", file)));
  }

  // Each failure is logged and the tick moves on, so pruning always runs.
  for (const entry of yield* fs.readDirectory(traceDir)) {
    if (!entry.startsWith(`${traceBase}.`) || !/^\d+$/.test(entry.slice(traceBase.length + 1))) {
      continue;
    }
    const source = path.join(traceDir, entry);
    const name = yield* Effect.tryPromise({
      try: (signal) => archiveSegment(source, options.archiveDir, archived, signal),
      catch: (cause) => new TraceArchiveError({ file: source, cause }),
    }).pipe(
      Effect.catch((error) =>
        // Rotation moved or dropped the file after the listing; the next tick sees its new name.
        isNotFound(error.cause)
          ? Effect.undefined
          : warn(
              "server trace archive could not archive a segment",
              source,
            )(error.cause).pipe(Effect.as(undefined)),
      ),
    );
    if (name !== undefined) archived.add(name);
  }

  const archives: Array<{ readonly name: string; readonly size: number }> = [];
  for (const name of [...archived].filter((name) => name.endsWith(ARCHIVE_SUFFIX)).toSorted()) {
    const info = yield* fs.stat(path.join(options.archiveDir, name)).pipe(Effect.option);
    if (Option.isSome(info)) archives.push({ name, size: Number(info.value.size) });
  }
  let total = archives.reduce((sum, archive) => sum + archive.size, 0);
  for (const archive of archives) {
    if (total <= options.maxArchiveBytes) break;
    const file = path.join(options.archiveDir, archive.name);
    yield* fs
      .remove(file, { force: true })
      .pipe(Effect.catch(warn("server trace archive could not remove an old archive", file)));
    total -= archive.size;
  }
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const path = yield* Path.Path;
    const options: TraceArchiveOptions = {
      traceFilePath: config.serverTracePath,
      archiveDir: path.join(path.dirname(config.serverTracePath), "server-trace-archive"),
      maxArchiveBytes: DEFAULT_TRACE_ARCHIVE_MAX_BYTES,
    };
    const tick = archiveOnce(options).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("server trace archive failed", { archiveDir: options.archiveDir, cause }),
      ),
    );
    // Sleep first so a backlog of old segments is not compressed during startup.
    yield* Effect.sleep(CHECK_INTERVAL).pipe(
      Effect.andThen(tick),
      Effect.forever,
      // The archiver must not add spans to the trace it is keeping.
      Effect.withTracerEnabled(false),
      Effect.forkScoped,
    );
  }),
);
