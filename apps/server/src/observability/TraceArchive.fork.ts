// @effect-diagnostics nodeBuiltinImport:off - streaming gzip needs node:zlib and node:fs streams.
import * as NodeFS from "node:fs";
import * as NodeStreamPromises from "node:stream/promises";
import * as NodeZlib from "node:zlib";

import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";

/**
 * Busy hosts fill the plain trace rotation (10 files of 32 MiB) in about half an hour, so
 * each rotated segment is also kept gzipped (about 9x smaller on trace data) in a size-capped
 * archive beside it. Readers of the plain rotation (diagnostics, `t3 trace`) are unchanged;
 * older evidence is read with `zcat`/`zgrep`.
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

const gzipFile = (source: string, target: string) =>
  Effect.tryPromise(() =>
    NodeStreamPromises.pipeline(
      NodeFS.createReadStream(source),
      NodeZlib.createGzip(),
      NodeFS.createWriteStream(target),
    ),
  );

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
    if (name.endsWith(".tmp")) yield* fs.remove(path.join(options.archiveDir, name));
  }

  for (const entry of yield* fs.readDirectory(traceDir)) {
    if (!entry.startsWith(`${traceBase}.`) || !/^\d+$/.test(entry.slice(traceBase.length + 1))) {
      continue;
    }
    const source = path.join(traceDir, entry);
    // Rotation may move or drop the file between listing and reading; the next tick sees it.
    const info = yield* fs.stat(source).pipe(Effect.option);
    if (Option.isNone(info) || info.value.type !== "File") continue;
    const mtime = Option.getOrUndefined(info.value.mtime);
    if (mtime === undefined) continue;
    const name = archiveName(mtime);
    if (archived.has(name)) continue;
    const target = path.join(options.archiveDir, name);
    const temporary = `${target}.tmp`;
    const written = yield* gzipFile(source, temporary).pipe(Effect.isSuccess);
    if (written) {
      yield* fs.rename(temporary, target);
      archived.add(name);
    } else {
      yield* fs.remove(temporary, { force: true });
    }
  }

  const archives: Array<{ readonly name: string; readonly size: number }> = [];
  for (const name of [...archived].filter((name) => name.endsWith(ARCHIVE_SUFFIX)).toSorted()) {
    const info = yield* fs.stat(path.join(options.archiveDir, name)).pipe(Effect.option);
    if (Option.isSome(info)) archives.push({ name, size: Number(info.value.size) });
  }
  let total = archives.reduce((sum, archive) => sum + archive.size, 0);
  for (const archive of archives) {
    if (total <= options.maxArchiveBytes) break;
    yield* fs.remove(path.join(options.archiveDir, archive.name), { force: true });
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
