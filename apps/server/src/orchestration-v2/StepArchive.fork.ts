import type { ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import {
  OrchestrationV2TurnItemJson,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Arr from "effect/Array";
import * as Cache from "effect/Cache";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- a synchronous digest that names a folder.
import * as NodeCrypto from "node:crypto";
import * as NodeUtil from "node:util";
import * as NodeZlib from "node:zlib";

import { FreeDiskBytes } from "../assets/AttachmentUpload.ts";
import * as ServerConfig from "../config.ts";
import { mayBeShortened } from "./toolItemStorage.ts";

const ITEM_COLUMNS = [
  "turn_item_id",
  "thread_id",
  "run_id",
  "node_id",
  "provider_thread_id",
  "provider_turn_id",
  "parent_item_id",
  "ordinal",
  "type",
  "status",
  "updated_at",
  "payload_json",
  "inline_work_output",
] as const;
const NODE_COLUMNS = [
  "node_id",
  "thread_id",
  "run_id",
  "parent_node_id",
  "root_node_id",
  "kind",
  "status",
  "provider_thread_id",
  "provider_turn_id",
  "runtime_request_id",
  "checkpoint_scope_id",
  "started_at",
  "completed_at",
  "payload_json",
] as const;

const COMPRESSION_LEVEL = 10;
// A full disk stops the whole server, so the archive never takes the last of it.
const MIN_FREE_BYTES = 1024 ** 3;
// Bounds how long one restore statement batch holds the writer.
const RESTORE_BATCH_SIZE = 50;
// Reopening a thread should not restore it again and again while its steps are old enough to go.
const OPENED_FOR = "1 day";

const Row = Schema.Record(Schema.String, Schema.Union([Schema.String, Schema.Number, Schema.Null]));
const ItemRow = Schema.StructWithRest(
  Schema.Struct({
    turn_item_id: Schema.String,
    thread_id: Schema.String,
    ordinal: Schema.Number,
    payload_json: Schema.String,
  }),
  [Row],
);
const SavedStep = Schema.Struct({
  v: Schema.Literal(1),
  item: ItemRow,
  node: Schema.NullOr(Row),
});
export type SavedStep = typeof SavedStep.Type;

const decodeStep = Schema.decodeUnknownSync(Schema.fromJsonString(SavedStep));
const decodeItem = Schema.decodeUnknownSync(Schema.fromJsonString(OrchestrationV2TurnItemJson));

const compress = NodeUtil.promisify<Buffer, NodeZlib.ZstdOptions, Buffer>(
  NodeZlib.zstdCompress as never,
);
const decompress = NodeUtil.promisify<Uint8Array, Buffer>(NodeZlib.zstdDecompress as never);

export class StepArchiveError extends Schema.TaggedError<StepArchiveError>()("StepArchiveError", {
  reason: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return this.reason;
  }
}

/** `steps` left the database; `output` holds the full form of steps that stay there shortened. */
type SegmentKind = "steps" | "output";

export interface StepArchiveShape {
  /** Reads these steps as they are stored, with the nodes that go with them. */
  readonly read: (
    turnItemIds: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<SavedStep>, SqlError.SqlError>;
  /** Returns once the steps are on disk and read back. None may leave the database before that. */
  readonly save: (
    threadId: string,
    kind: SegmentKind,
    steps: ReadonlyArray<SavedStep>,
  ) => Effect.Effect<void, StepArchiveError>;
  /**
   * Puts the files of an earlier `save` on disk, which a crash or a failed flush can leave unsure.
   * Nothing may leave the database because of them before that.
   */
  readonly flushSaved: (threadId: string) => Effect.Effect<void, StepArchiveError>;
  /**
   * Reads the files of steps deleted from this thread, newest first. Null is a damaged file. A file
   * that cannot be read right now fails instead, or an older version of its steps would pass for
   * the last one.
   */
  readonly savedSteps: (
    threadId: string,
  ) => Effect.Effect<
    ReadonlyArray<Effect.Effect<ReadonlyArray<SavedStep> | null, StepArchiveError>>,
    StepArchiveError
  >;
  /**
   * Puts back a thread's deleted steps, and those of the threads whose history it shows. A thread
   * must still open without them, so a failure is only logged.
   */
  readonly restore: (threadId: ThreadId) => Effect.Effect<void>;
  /** Whether `restore` is running or ran recently, so the thread must keep its steps. */
  readonly keepsOpen: (threadId: string) => Effect.Effect<boolean>;
  /** The full form of a step as `stored`, or as deleted. Most readers want `readInFull`. */
  readonly find: (input: {
    readonly threadId: ThreadId;
    readonly itemId: TurnItemId;
    readonly stored: OrchestrationV2TurnItem | null;
  }) => Effect.Effect<OrchestrationV2TurnItem | null, StepArchiveError>;
  readonly remove: (threadId: string) => Effect.Effect<void, StepArchiveError>;
}

/** Null where no archive is set up, such as in tests of other parts. */
export class StepArchive extends Context.Reference<StepArchiveShape | null>(
  "t3/orchestration-v2/StepArchive",
  { defaultValue: () => null },
) {}

/** The step as stored, or its saved copy where the cleanup deleted or shortened it. */
export const readInFull = (
  archive: StepArchiveShape | null,
  source: { readonly threadId: ThreadId; readonly itemId: TurnItemId },
  stored: OrchestrationV2TurnItem | null,
): Effect.Effect<OrchestrationV2TurnItem | null> =>
  archive === null || (stored !== null && !mayBeShortened(stored))
    ? Effect.succeed(stored)
    : archive
        .find({ ...source, stored })
        .pipe(
          Effect.catch((cause) =>
            Effect.logWarning("Could not read a saved tool call", { cause }).pipe(
              Effect.as(stored),
            ),
          ),
        );

const threadKey = (threadId: string) =>
  NodeCrypto.createHash("sha256").update(threadId).digest("hex").slice(0, 32);

export const makeAt = Effect.fnUntraced(function* (databasePath: string) {
  const sql = yield* SqlClient.SqlClient;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const platform = yield* HostProcess.Platform;
  const freeBytes = yield* FreeDiskBytes;
  const root = path.join(path.dirname(databasePath), "tool-call-archive");
  const directoryOf = (threadId: string) => path.join(root, threadKey(threadId));
  const failed = (reason: string) => (cause: unknown) => new StepArchiveError({ reason, cause });

  const segments = (threadId: string) => {
    const directory = directoryOf(threadId);
    return fs.readDirectory(directory).pipe(
      Effect.catchIf(
        (error) => error.reason._tag === "NotFound",
        () => Effect.succeed([]),
      ),
      Effect.mapError(failed("Could not list the saved tool calls")),
      Effect.map((names) =>
        names
          .flatMap((name) => {
            const match = /^(\d{8})-(steps|output)\.jsonl\.zst$/.exec(name);
            return match === null
              ? []
              : [
                  {
                    index: Number(match[1]),
                    kind: match[2] as SegmentKind,
                    file: path.join(directory, name),
                  },
                ];
          })
          .toSorted((left, right) => left.index - right.index),
      ),
    );
  };

  const decodeSteps = (lines: Buffer) =>
    lines
      .toString("utf8")
      .split("\n")
      .filter((line) => line !== "")
      .map((line) => decodeStep(line));

  const readSegment = (file: string) => {
    const unreadable = failed(`Could not read the saved tool calls in ${file}`);
    return fs.readFile(file).pipe(
      Effect.mapError(unreadable),
      Effect.flatMap((data) =>
        Effect.tryPromise({
          try: async (): Promise<ReadonlyArray<SavedStep> | null> =>
            decodeSteps(await decompress(data)),
          catch: unreadable,
        }).pipe(
          // One damaged file must not hide the others.
          Effect.catch((cause) =>
            Effect.logWarning(cause.message, { cause }).pipe(Effect.as(null)),
          ),
        ),
      ),
    );
  };

  const requireSpace = Effect.fnUntraced(function* (directory: string, bytes: number) {
    const free = yield* freeBytes(directory);
    if (free >= MIN_FREE_BYTES + bytes) return;
    return yield* new StepArchiveError({
      reason: `Too little free disk space for old tool calls: ${Math.floor(free / 1024 ** 2)} MiB is free.`,
    });
  });

  const sync = (target: string, flag: "r" | "r+") =>
    Effect.scoped(Effect.flatMap(fs.open(target, { flag }), (handle) => handle.sync));
  // Windows cannot open a directory.
  const syncDirectory = (directory: string) =>
    platform === "win32" ? Effect.void : sync(directory, "r");
  /**
   * Makes the names of renamed files last. Microsoft documents that flushing a file writes its
   * metadata changes, but does not name renames, so for a power loss on Windows this is likely
   * rather than certain.
   */
  const syncNames = (directory: string, files: ReadonlyArray<string>) =>
    platform === "win32"
      ? Effect.forEach(files, (file) => sync(file, "r+"), { discard: true })
      : syncDirectory(directory);

  /** Proves that a restore can read the file. One that it cannot must not stay. */
  const verify = (file: string, lines: Buffer) => {
    const unreadable = failed("Could not read back saved tool calls, so none were deleted");
    return fs.readFile(file).pipe(
      Effect.mapError(unreadable),
      Effect.flatMap((data) =>
        Effect.tryPromise({
          try: async () => {
            const written = await decompress(data);
            if (!written.equals(lines)) throw new Error("The file holds something else.");
            decodeSteps(written);
          },
          catch: unreadable,
        }),
      ),
      Effect.tapError(() => fs.remove(file, { force: true }).pipe(Effect.ignore)),
    );
  };

  const save: StepArchiveShape["save"] = Effect.fnUntraced(
    function* (threadId, kind, steps) {
      const directory = directoryOf(threadId);
      const known = yield* segments(threadId);
      yield* fs.makeDirectory(directory, { recursive: true, mode: 0o700 });
      if (known.length === 0) {
        yield* syncDirectory(root);
        yield* syncDirectory(path.dirname(root));
      }
      const lines = Buffer.from(steps.map((step) => `${JSON.stringify(step)}\n`).join(""));
      const data = yield* Effect.tryPromise({
        try: () =>
          compress(lines, {
            params: {
              [NodeZlib.constants.ZSTD_c_compressionLevel]: COMPRESSION_LEVEL,
              [NodeZlib.constants.ZSTD_c_checksumFlag]: 1,
            },
          }),
        catch: failed("Could not compress old tool calls, so none were deleted"),
      });
      yield* requireSpace(directory, data.length);
      const index = String((known.at(-1)?.index ?? 0) + 1).padStart(8, "0");
      const file = path.join(directory, `${index}-${kind}.jsonl.zst`);
      const temporary = `${file}.tmp`;
      yield* Effect.scoped(
        Effect.gen(function* () {
          const handle = yield* fs.open(temporary, { flag: "w", mode: 0o600 });
          yield* handle.writeAll(data);
          yield* handle.sync;
        }),
      ).pipe(
        Effect.andThen(fs.rename(temporary, file)),
        Effect.onError(() => fs.remove(temporary, { force: true }).pipe(Effect.ignore)),
      );
      yield* syncNames(directory, [file]);
      yield* verify(file, lines);
    },
    Effect.mapError((cause) =>
      cause._tag === "StepArchiveError"
        ? cause
        : failed("Could not save old tool calls, so none were deleted")(cause),
    ),
  );

  const flushSaved: StepArchiveShape["flushSaved"] = Effect.fnUntraced(function* (threadId) {
    const files = (yield* segments(threadId)).filter(({ kind }) => kind === "steps");
    if (files.length === 0) return;
    yield* syncNames(
      directoryOf(threadId),
      files.map(({ file }) => file),
    ).pipe(Effect.mapError(failed("Could not flush saved tool calls, so none were deleted")));
  });

  const read: StepArchiveShape["read"] = Effect.fnUntraced(function* (turnItemIds) {
    const items = yield* sql<typeof ItemRow.Type>`
      SELECT ${sql.literal(ITEM_COLUMNS.join(", "))} FROM orchestration_v2_projection_turn_items
      WHERE turn_item_id IN ${sql.in(turnItemIds)} ORDER BY rowid
    `.pipe(NodeSqliteClient.readOnly);
    const nodes = yield* sql<typeof Row.Type>`
      SELECT ${sql.literal(NODE_COLUMNS.join(", "))} FROM orchestration_v2_projection_nodes
      WHERE node_id IN ${sql.in(items.flatMap((item) => item.node_id ?? []))}
        AND kind IN ('tool_call', 'reasoning')
    `.pipe(NodeSqliteClient.readOnly);
    const nodesById = new Map(nodes.map((node) => [node.node_id, node]));
    return items.map((item) => ({
      v: 1 as const,
      item,
      node: nodesById.get(item.node_id ?? null) ?? null,
    }));
  });

  const savedSteps: StepArchiveShape["savedSteps"] = (threadId) =>
    Effect.map(segments(threadId), (all) =>
      all
        .filter(({ kind }) => kind === "steps")
        .toReversed()
        .map(({ file }) => readSegment(file)),
    );

  const putBack = Effect.fnUntraced(function* (threadId: string) {
    const saved = yield* savedSteps(threadId);
    // Newest first: a step saved twice changed in between, and the first insert wins.
    for (const segment of saved) {
      const steps = ((yield* segment) ?? []).filter(({ item }) => item.thread_id === threadId);
      yield* requireSpace(root, 0);
      for (let start = 0; start < steps.length; start += RESTORE_BATCH_SIZE) {
        const batch = steps.slice(start, start + RESTORE_BATCH_SIZE);
        yield* sql.withTransaction(
          Effect.gen(function* () {
            // On the writer, so a delete that was under way is already counted.
            const present = yield* sql<{ readonly turn_item_id: string }>`
              SELECT turn_item_id FROM orchestration_v2_projection_turn_items
              WHERE turn_item_id IN ${sql.in(batch.map(({ item }) => item.turn_item_id))}
            `;
            const known = new Set(present.map((row) => row.turn_item_id));
            const missing = batch.filter(({ item }) => !known.has(item.turn_item_id));
            if (!Arr.isReadonlyArrayNonEmpty(missing)) return;
            yield* sql`INSERT INTO orchestration_v2_projection_turn_items
              ${sql.insert(Arr.map(missing, ({ item }) => item))} ON CONFLICT DO NOTHING`;
            yield* sql`INSERT INTO orchestration_v2_turn_item_positions
              ${sql.insert(
                Arr.map(missing, ({ item }) => ({
                  thread_id: item.thread_id,
                  turn_item_id: item.turn_item_id,
                  ordinal: item.ordinal,
                })),
              )} ON CONFLICT DO NOTHING`;
            const nodes = missing.flatMap(({ node }) => (node === null ? [] : [node]));
            if (!Arr.isReadonlyArrayNonEmpty(nodes)) return;
            yield* sql`INSERT INTO orchestration_v2_projection_nodes
              ${sql.insert(nodes)} ON CONFLICT DO NOTHING`;
          }),
        );
        yield* Effect.yieldNow;
      }
    }
  });

  // Holds a thread from the moment its restore starts. The cleanup checks it inside each delete,
  // so a step is either deleted before the restore looks for it or not at all. A thread without
  // files is held too: its first one may be on its way.
  const opened = yield* Cache.makeWith(putBack, {
    capacity: Number.POSITIVE_INFINITY,
    timeToLive: (exit) => (Exit.isSuccess(exit) ? OPENED_FOR : 0),
  });

  const restore: StepArchiveShape["restore"] = Effect.fn("StepArchive.restore")(
    function* (threadId) {
      if (!(yield* fs.exists(root))) return;
      const threads = yield* sql<{ readonly thread_id: string }>`
        WITH RECURSIVE history(thread_id) AS (
          SELECT thread_id FROM orchestration_v2_projection_threads
          WHERE thread_id = ${threadId} AND deleted_at IS NULL
          UNION
          SELECT json_extract(fork.payload_json, '$.forkedFrom.threadId')
          FROM history
          JOIN orchestration_v2_projection_threads AS fork ON fork.thread_id = history.thread_id
          WHERE json_extract(fork.payload_json, '$.forkedFrom.type') = 'run'
        )
        SELECT thread.thread_id FROM history
        JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = history.thread_id
      `.pipe(NodeSqliteClient.readOnly);
      yield* Effect.forEach(threads, (thread) => Cache.get(opened, thread.thread_id), {
        discard: true,
      });
    },
    (effect, threadId) =>
      Effect.catch(effect, (cause) =>
        Effect.logWarning("Could not put back saved tool calls", { threadId, cause }),
      ),
  );

  const find: StepArchiveShape["find"] = Effect.fn("StepArchive.find")(function* ({
    threadId,
    itemId,
    stored,
  }) {
    let newest = stored;
    for (const { kind, file } of (yield* segments(threadId)).toReversed()) {
      const step = (yield* readSegment(file))?.find(
        ({ item }) => item.turn_item_id === itemId && item.thread_id === threadId,
      );
      if (step === undefined) continue;
      const item = yield* Effect.try({
        try: () => decodeItem(step.item.payload_json),
        catch: failed(`Could not decode the saved tool call ${itemId}`),
      });
      // Shortening keeps the time, so a copy with another one is an older version of the step.
      if (newest !== null && !DateTime.Equivalence(item.updatedAt, newest.updatedAt)) continue;
      // A step shortened before it was deleted has its full output in an older file. The copy there
      // can look shortened as well, because `capToolItemForStorage` leaves the same marks.
      if (kind === "output" || !mayBeShortened(item)) return item;
      newest ??= item;
    }
    return newest;
  });

  const shape: StepArchiveShape = {
    read,
    save,
    flushSaved,
    savedSteps,
    restore,
    find,
    keepsOpen: (threadId) => Cache.has(opened, threadId),
    remove: (threadId) =>
      fs
        .remove(directoryOf(threadId), { recursive: true, force: true })
        .pipe(Effect.mapError(failed("Could not remove a deleted thread's saved tool calls"))),
  };
  return shape;
});

export const layer = Layer.effect(
  StepArchive,
  Effect.flatMap(ServerConfig.ServerConfig, (config) => makeAt(config.dbPath)),
);
