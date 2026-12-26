import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { NodeId, ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as TestClock from "effect/testing/TestClock";
import * as SqlClient from "effect/sql/SqlClient";

import {
  makeDynamicToolItem,
  makeNode,
  makeThread,
  nodeUpdatedEvent,
  TEST_PROVIDER_DRIVER,
  threadCreatedEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import { FreeDiskBytes } from "../assets/AttachmentUpload.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionMaintenance from "./ProjectionMaintenance.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as StepArchive from "./StepArchive.fork.ts";
import { capToolItemForStorage } from "./toolItemStorage.ts";

const database = SqlitePersistence.layerMemory;
const stores = Layer.mergeAll(
  EventStore.layer.pipe(Layer.provideMerge(database)),
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest), Layer.provideMerge(database)),
);
const threadId = ThreadId.make("thread:archived");
const GIB = 1024 ** 3;

/** What the next write of an archive file does. The disk starts healthy. */
interface Disk {
  freeBytes: number;
  failWrites: boolean;
  failFlushes: boolean;
  onSaving: Effect.Effect<void>;
  onSaved: Effect.Effect<void>;
  onRead: Effect.Effect<void>;
  lockedFile: string | null;
  readonly directory: string;
}

const setup = Effect.gen(function* () {
  const real = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* real.makeTempDirectoryScoped({ prefix: "step-archive-" });
  const disk: Disk = {
    freeBytes: 100 * GIB,
    failWrites: false,
    failFlushes: false,
    onSaving: Effect.void,
    onSaved: Effect.void,
    onRead: Effect.void,
    lockedFile: null,
    directory: path.join(directory, "tool-call-archive"),
  };
  const diskError = (method: string) =>
    PlatformError.systemError({
      _tag: "Unknown",
      module: "FileSystem",
      method,
      description: "ENOSPC: no space left on device",
    });
  const fs = FileSystem.FileSystem.of({
    ...real,
    open: (file, options) =>
      Effect.map(real.open(file, options), (handle) =>
        Object.create(handle, {
          writeAll: {
            value: (data: Uint8Array) =>
              disk.failWrites
                ? Effect.andThen(
                    handle.writeAll(data.subarray(0, 10)),
                    Effect.fail(diskError("writeAll")),
                  )
                : handle.writeAll(data),
          },
          sync: {
            value: Effect.suspend(() =>
              disk.failFlushes ? Effect.fail(diskError("sync")) : handle.sync,
            ),
          },
        }),
      ),
    readFile: (file) =>
      Effect.andThen(
        Effect.suspend(() => disk.onRead),
        Effect.suspend(() =>
          disk.lockedFile !== null && file.endsWith(disk.lockedFile)
            ? Effect.fail(diskError("readFile"))
            : real.readFile(file),
        ),
      ),
    rename: (from, to) =>
      Effect.suspend(() => disk.onSaving).pipe(
        Effect.andThen(real.rename(from, to)),
        Effect.andThen(Effect.suspend(() => disk.onSaved)),
      ),
  });
  const files = real.exists(disk.directory).pipe(
    Effect.flatMap((exists) =>
      exists ? real.readDirectory(disk.directory, { recursive: true }) : Effect.succeed([]),
    ),
    Effect.map((names) => names.filter((name) => /\.(zst|tmp)$/.test(name)).length),
  );
  const layerArchive = Layer.effect(
    StepArchive.StepArchive,
    StepArchive.makeAt(path.join(directory, "state.sqlite")),
  ).pipe(
    Layer.provide(Layer.succeed(FileSystem.FileSystem, fs)),
    Layer.provide(Layer.succeed(FreeDiskBytes, () => Effect.sync(() => disk.freeBytes))),
  );
  return { disk, files, layerArchive };
});

type Setup = Effect.Success<typeof setup>;

const withArchive = <A, E>(
  test: (
    disk: Disk,
    files: Setup["files"],
  ) => Effect.Effect<
    A,
    E,
    | SqlClient.SqlClient
    | FileSystem.FileSystem
    | Path.Path
    | EventSink.EventSinkV2
    | ProjectionStore.ProjectionStoreV2
    | ProjectionMaintenance.ProjectionMaintenanceV2
  >,
) =>
  Effect.gen(function* () {
    const { disk, files, layerArchive } = yield* setup;
    return yield* test(disk, files).pipe(
      Effect.provide(
        Layer.mergeAll(EventSink.layer, ProjectionMaintenance.layer).pipe(
          Layer.provideMerge(layerArchive),
          Layer.provideMerge(stores),
        ),
      ),
    );
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped);

const ingest = (events: Parameters<EventSink.EventSinkV2["Service"]["write"]>[0]["events"]) =>
  Effect.flatMap(EventSink.EventSinkV2, (sink) => sink.write({ events }));

const prune = Effect.flatMap(ProjectionMaintenance.ProjectionMaintenanceV2, (maintenance) =>
  maintenance.pruneSteps({ keepCopy: true }),
);

/** Damages the saved files whose name ends so. */
const damage = Effect.fnUntraced(function* (disk: Disk, suffix: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const names = yield* fs.readDirectory(disk.directory, { recursive: true });
  const files = names.filter((name) => name.endsWith(suffix));
  assert.isNotEmpty(files);
  for (const name of files) {
    yield* fs.writeFile(path.join(disk.directory, name), new Uint8Array([1, 2, 3]));
  }
});

const archive = Effect.map(StepArchive.StepArchive, (value) => value!);

/** Every stored row of the thread, so a restore that loses a column shows. */
const storedRows = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  return {
    items: yield* sql`SELECT * FROM orchestration_v2_projection_turn_items ORDER BY turn_item_id`,
    nodes: yield* sql`SELECT * FROM orchestration_v2_projection_nodes ORDER BY node_id`,
    positions: yield* sql`
      SELECT * FROM orchestration_v2_turn_item_positions ORDER BY turn_item_id`,
    counts: yield* sql`
      SELECT * FROM orchestration_v2_projection_turn_item_counts ORDER BY thread_id, run_key`,
  };
});

/** A thread idle for 31 days with 60 finished steps, one more than a delete batch holds. */
const idleThread = Effect.gen(function* () {
  const now = yield* DateTime.now;
  yield* ingest([
    threadCreatedEvent("event:thread", makeThread(threadId, now)),
    ...Array.from({ length: 60 }, (_, index) => index + 1).flatMap((ordinal) => {
      const nodeId = NodeId.make(`node:${ordinal}`);
      return [
        // A node the server cannot rebuild from its step: no run names its attempt.
        nodeUpdatedEvent(
          `event:node:${ordinal}`,
          makeNode(threadId, nodeId, now, {
            rootNodeId: NodeId.make("node:root"),
            kind: "tool_call",
            status: "completed",
          }),
        ),
        turnItemUpdatedEvent(
          `event:item:${ordinal}`,
          makeDynamicToolItem(threadId, TurnItemId.make(`step-${ordinal}`), now, {
            nodeId,
            ordinal,
            output: `output ${ordinal} 🌍 ${"x".repeat(500)}`,
          }),
        ),
      ];
    }),
  ]);
  yield* TestClock.adjust("31 days");
});

const other = ThreadId.make("thread:other");
const step = (thread: ThreadId, name: string, ordinal: number, now: DateTime.Utc, output = "o") =>
  turnItemUpdatedEvent(
    `event:${name}`,
    makeDynamicToolItem(thread, TurnItemId.make(name), now, { ordinal, output }),
  );

const compaction = (now: DateTime.Utc) => {
  const {
    toolName: _toolName,
    input: _input,
    output: _output,
    ...base
  } = makeDynamicToolItem(threadId, TurnItemId.make("compaction"), now, { ordinal: 2 });
  return turnItemUpdatedEvent("event:compaction", {
    ...base,
    type: "compaction",
    driver: TEST_PROVIDER_DRIVER,
  } as OrchestrationV2TurnItem);
};

it.effect("deleted steps come back exactly when their thread opens, and go again later", () =>
  withArchive((_disk, files) =>
    Effect.gen(function* () {
      yield* idleThread;
      const before = yield* storedRows;
      const { restore, find } = yield* archive;
      assert.equal((yield* prune).deletedStepCount, 60);
      assert.lengthOf((yield* storedRows).items, 0);
      assert.equal(yield* files, 1);
      const found = yield* find({ threadId, itemId: TurnItemId.make("step-7"), stored: null });
      assert.include(JSON.stringify(found), "output 7 🌍");
      assert.isNull(yield* find({ threadId, itemId: TurnItemId.make("step-99"), stored: null }));

      yield* restore(threadId);
      assert.deepEqual(yield* storedRows, before);
      // Someone may still be reading it.
      assert.equal((yield* prune).deletedStepCount, 0);
      yield* TestClock.adjust("1 day");
      assert.equal((yield* prune).deletedStepCount, 60);
      assert.equal(yield* files, 1);
      yield* restore(threadId);
      // The cleanup may take a restored step's node, because the server rebuilds it.
      assert.deepEqual((yield* storedRows).items, before.items);
    }),
  ),
);

it.effect.each([
  {
    problem: "a failed write",
    disk: { failWrites: true },
    message: /none were deleted/,
  },
  {
    problem: "a failed flush",
    disk: { failFlushes: true },
    message: /none were deleted/,
  },
  {
    problem: "a full disk",
    disk: { freeBytes: GIB },
    message: /Too little free disk space/,
  },
])("$problem deletes nothing and says why", ({ disk: broken, message }) =>
  withArchive((disk, files) =>
    Effect.gen(function* () {
      yield* idleThread;
      const before = yield* storedRows;
      Object.assign(disk, broken);
      const error = yield* Effect.flip(prune);
      assert.match(String((error.cause as Error).message), message);
      assert.deepEqual(yield* storedRows, before);
      assert.equal(yield* files, 0);
      Object.assign(disk, { failWrites: false, failFlushes: false, freeBytes: 100 * GIB });
      assert.equal((yield* prune).deletedStepCount, 60);
    }),
  ),
);

it.effect("a crash between saving and deleting loses nothing", () =>
  withArchive((disk, files) =>
    Effect.gen(function* () {
      yield* idleThread;
      const before = yield* storedRows;
      disk.onSaved = Effect.interrupt;
      yield* Effect.exit(prune);
      assert.deepEqual(yield* storedRows, before);
      assert.equal(yield* files, 1);
      disk.onSaved = Effect.void;
      assert.equal((yield* prune).deletedStepCount, 60);
      // The first file still matches, so the steps are not saved twice.
      assert.equal(yield* files, 1);
      yield* (yield* archive).restore(threadId);
      assert.deepEqual((yield* storedRows).items, before.items);
    }),
  ),
);

it.effect.each(["linux", "win32"] as const)(
  "a file that may not have reached the disk deletes nothing until it is flushed (%s)",
  (platform) =>
    withArchive((disk, files) =>
      Effect.gen(function* () {
        yield* idleThread;
        const before = yield* storedRows;
        disk.onSaved = Effect.sync(() => {
          disk.failFlushes = true;
        });
        yield* Effect.flip(prune);
        assert.equal(yield* files, 1);
        // This pass finds the renamed file, but not that its name is on disk.
        const error = yield* Effect.flip(prune);
        assert.match(String((error.cause as Error).message), /none were deleted/);
        assert.deepEqual(yield* storedRows, before);
        disk.failFlushes = false;
        assert.equal((yield* prune).deletedStepCount, 60);
        assert.equal(yield* files, 1);
      }),
    ).pipe(Effect.provideService(HostProcess.Platform, platform)),
);

it.effect("a step that changes after it was saved is saved again before it goes", () =>
  withArchive((disk, files) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* idleThread;
      let changed = false;
      disk.onSaved = Effect.suspend(() => {
        if (changed) return Effect.void;
        changed = true;
        return Effect.orDie(sql`
          UPDATE orchestration_v2_projection_turn_items
          SET payload_json = json_set(payload_json, '$.output', 'changed')
          WHERE turn_item_id = 'step-5'
        `);
      });
      assert.equal((yield* prune).deletedStepCount, 60);
      assert.equal(yield* files, 2);
      const { restore, find } = yield* archive;
      assert.deepInclude(
        yield* find({ threadId, itemId: TurnItemId.make("step-5"), stored: null }),
        {
          output: "changed",
        },
      );
      yield* restore(threadId);
      const { items } = yield* storedRows;
      assert.lengthOf(items, 60);
      assert.include(JSON.stringify(items.find((row) => row.turn_item_id === "step-5")), "changed");
    }),
  ),
);

it.effect("a file that cannot be read back deletes nothing", () =>
  withArchive((disk, files) =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      yield* idleThread;
      const before = yield* storedRows;
      disk.onSaved = damage(disk, ".zst").pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
        Effect.orDie,
      );
      const error = yield* Effect.flip(prune);
      assert.match(String((error.cause as Error).message), /none were deleted/);
      assert.deepEqual(yield* storedRows, before);
      assert.equal(yield* files, 0);
      disk.onSaved = Effect.void;
      assert.equal((yield* prune).deletedStepCount, 60);
      yield* (yield* archive).restore(threadId);
      assert.deepEqual((yield* storedRows).items, before.items);
    }),
  ),
);

const saveWithoutDeleting = (disk: Disk) =>
  Effect.gen(function* () {
    disk.onSaved = Effect.interrupt;
    yield* Effect.exit(prune);
    disk.onSaved = Effect.void;
  });

const outputOfStep5 = Effect.map(
  Effect.flatMap(
    SqlClient.SqlClient,
    (sql) => sql<{ readonly output: string }>`
      SELECT json_extract(payload_json, '$.output') AS output
      FROM orchestration_v2_projection_turn_items WHERE turn_item_id = 'step-5'`,
  ),
  (rows) => rows[0]?.output,
);

const changeStep5 = (output: string) =>
  Effect.flatMap(
    SqlClient.SqlClient,
    (sql) => sql`
      UPDATE orchestration_v2_projection_turn_items
      SET payload_json = json_set(payload_json, '$.output', ${output})
      WHERE turn_item_id = 'step-5'`,
  );

it.effect.each([
  { files: "readable files", lockedFile: null },
  { files: "a newer file that is locked", lockedFile: "00000002-steps.jsonl.zst" },
])("a step that changed back comes back as it was deleted, with $files", ({ lockedFile }) =>
  withArchive((disk) =>
    Effect.gen(function* () {
      yield* idleThread;
      yield* changeStep5("first");
      yield* saveWithoutDeleting(disk);
      yield* changeStep5("second");
      yield* saveWithoutDeleting(disk);
      yield* changeStep5("first");
      disk.lockedFile = lockedFile;
      // The steps that never changed went when their first file was found.
      assert.equal((yield* prune).deletedStepCount, 1);
      disk.lockedFile = null;
      yield* (yield* archive).restore(threadId);
      assert.equal(yield* outputOfStep5, "first");
    }),
  ),
);

it.effect("a file locked while its thread opens does not bring back an older version", () =>
  withArchive((disk) =>
    Effect.gen(function* () {
      yield* idleThread;
      yield* saveWithoutDeleting(disk);
      yield* changeStep5("new");
      assert.equal((yield* prune).deletedStepCount, 60);
      const { restore, find } = yield* archive;
      const step5 = { threadId, itemId: TurnItemId.make("step-5"), stored: null };
      disk.lockedFile = "00000002-steps.jsonl.zst";
      yield* Effect.flip(find(step5));
      yield* restore(threadId);
      assert.isUndefined(yield* outputOfStep5);
      disk.lockedFile = null;
      yield* restore(threadId);
      assert.equal(yield* outputOfStep5, "new");
    }),
  ),
);

it.effect("a command that was stored cut down is not found as its older version", () =>
  withArchive((disk) =>
    Effect.gen(function* () {
      const itemId = TurnItemId.make("command");
      const command = (event: string, input: string, output: string, now: DateTime.Utc) => {
        const {
          toolName: _toolName,
          output: _output,
          ...base
        } = makeDynamicToolItem(threadId, itemId, now, { ordinal: 1 });
        const item = { ...base, type: "command_execution" as const, input, output, exitCode: 0 };
        return turnItemUpdatedEvent(event, capToolItemForStorage(item));
      };
      const now = yield* DateTime.now;
      yield* ingest([
        threadCreatedEvent("event:thread", makeThread(threadId, now)),
        command("event:old", "run", "old", now),
      ]);
      yield* TestClock.adjust("31 days");
      yield* saveWithoutDeleting(disk);
      yield* ingest([command("event:new", "x".repeat(200 * 1024), "new", yield* DateTime.now)]);
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const stored = yield* store.getTurnItem({ threadId, itemId });
      const saved = yield* archive;
      const inFull = yield* StepArchive.readInFull(saved, { threadId, itemId }, stored);
      assert.deepInclude(inFull, { output: "new" });
      yield* TestClock.adjust("31 days");
      assert.equal((yield* prune).deletedStepCount, 1);
      assert.deepInclude(yield* saved.find({ threadId, itemId, stored: null }), { output: "new" });
    }),
  ),
);

it.effect("output shortened after a compaction can still be read in full", () =>
  withArchive((disk, files) =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const log = `${"line\n".repeat(4_000)}done`;
      const tool = makeDynamicToolItem(threadId, TurnItemId.make("tool"), now, {
        ordinal: 1,
        output: log,
      });
      yield* ingest([
        threadCreatedEvent("event:thread", makeThread(threadId, now)),
        turnItemUpdatedEvent("event:tool", tool),
        compaction(now),
      ]);
      yield* TestClock.adjust("2 days");
      disk.failWrites = true;
      const full = yield* storedRows;
      yield* Effect.flip(prune);
      assert.deepEqual(yield* storedRows, full);
      disk.failWrites = false;
      assert.equal((yield* prune).expiredOutputCount, 1);
      const { find, restore } = yield* archive;
      yield* restore(threadId);
      const stored = yield* (yield* ProjectionStore.ProjectionStoreV2).getTurnItem({
        threadId,
        itemId: tool.id,
      });
      // Opening a busy thread must not refill the database.
      assert.deepInclude(stored, { outputExpired: true });
      assert.deepEqual(yield* find({ threadId, itemId: tool.id, stored: null }), tool);

      yield* TestClock.adjust("30 days");
      assert.equal((yield* prune).deletedStepCount, 1);
      assert.equal(yield* files, 2);
      assert.deepEqual(yield* find({ threadId, itemId: tool.id, stored: null }), tool);
    }),
  ),
);

it.effect("a command cut down when it was stored is still found with the output it had then", () =>
  withArchive(() =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const itemId = TurnItemId.make("command");
      const {
        toolName: _toolName,
        output: _output,
        ...base
      } = makeDynamicToolItem(threadId, itemId, now, { ordinal: 1 });
      yield* ingest([
        threadCreatedEvent("event:thread", makeThread(threadId, now)),
        turnItemUpdatedEvent(
          "event:command",
          capToolItemForStorage({
            ...base,
            type: "command_execution",
            input: "x".repeat(200 * 1024),
            output: `first line\n${"line\n".repeat(8_000)}`,
            exitCode: 0,
          }),
        ),
        compaction(now),
      ]);
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const stored = yield* store.getTurnItem({ threadId, itemId });
      assert.include(JSON.stringify(stored), "characters removed");
      yield* TestClock.adjust("2 days");
      assert.equal((yield* prune).expiredOutputCount, 1);
      yield* TestClock.adjust("30 days");
      assert.equal((yield* prune).deletedStepCount, 1);
      const found = yield* (yield* archive).find({ threadId, itemId, stored: null });
      assert.isTrue(JSON.stringify(found).includes("first line"), "found the shortened copy");
      assert.deepEqual(found, stored);
    }),
  ),
);

it.effect("deleting a thread deletes what was saved from it", () =>
  withArchive((_disk, files) =>
    Effect.gen(function* () {
      yield* idleThread;
      yield* prune;
      assert.equal(yield* files, 1);
      const now = yield* DateTime.now;
      yield* ingest([
        {
          ...threadCreatedEvent("event:delete", makeThread(threadId, now, { deletedAt: now })),
          type: "thread.deleted",
        },
      ]);
      const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
      yield* maintenance.purgeDeletedThread(threadId);
      assert.equal(yield* files, 0);
    }),
  ),
);

it.effect("an unreadable file stops neither the cleanup of its thread nor of others", () =>
  withArchive((disk) =>
    Effect.gen(function* () {
      yield* idleThread;
      assert.equal((yield* prune).deletedStepCount, 60);
      yield* damage(disk, ".zst");
      const now = yield* DateTime.now;
      yield* ingest([
        step(threadId, "late", 100, now),
        threadCreatedEvent("event:other", makeThread(other, now)),
        step(other, "other-step", 1, now),
      ]);
      yield* TestClock.adjust("31 days");
      const result = yield* Effect.result(prune);
      const left = (yield* storedRows).items.map((row) => row.turn_item_id);
      assert.deepEqual({ tag: result._tag, left }, { tag: "Success", left: [] });
    }),
  ),
);

it.effect("a slow restore delays only its own thread", () =>
  withArchive((disk) =>
    Effect.gen(function* () {
      yield* idleThread;
      yield* prune;
      const now = yield* DateTime.now;
      yield* ingest([threadCreatedEvent("event:other", makeThread(other, now))]);
      const gate = yield* Deferred.make<void>();
      const reading = yield* Deferred.make<void>();
      disk.onRead = Effect.andThen(Deferred.succeed(reading, undefined), Deferred.await(gate));
      const { restore } = yield* archive;
      const slow = yield* Effect.forkChild(restore(threadId));
      yield* Deferred.await(reading);
      // Hangs if it waits for the first one.
      yield* restore(other);
      yield* Deferred.succeed(gate, undefined);
      yield* Fiber.join(slow);
      assert.lengthOf((yield* storedRows).items, 60);
    }),
  ),
);

it.effect("a step added after the cleanup does not take the position of a saved one", () =>
  withArchive(() =>
    Effect.gen(function* () {
      yield* idleThread;
      yield* prune;
      const now = yield* DateTime.now;
      yield* ingest([step(threadId, "new", 1, now)]);
      yield* (yield* archive).restore(threadId);
      const { items, positions } = yield* storedRows;
      const ordinals = items.map((row) => row.ordinal);
      assert.deepEqual(
        { items: items.length, positions: positions.length, distinct: new Set(ordinals).size },
        { items: 61, positions: 61, distinct: 61 },
      );
    }),
  ),
);

it.effect("a step that changes while its output is shortened is found as it became", () =>
  withArchive((disk) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const now = yield* DateTime.now;
      yield* ingest([
        threadCreatedEvent("event:thread", makeThread(threadId, now)),
        step(threadId, "tool", 1, now, "old ".repeat(5_000)),
        compaction(now),
      ]);
      yield* TestClock.adjust("2 days");
      let changed = false;
      disk.onSaved = Effect.suspend(() => {
        if (changed) return Effect.void;
        changed = true;
        return Effect.orDie(sql`
          UPDATE orchestration_v2_projection_turn_items
          SET payload_json = json_set(payload_json, '$.output', 'new') WHERE turn_item_id = 'tool'`);
      });
      yield* prune;
      yield* TestClock.adjust("30 days");
      assert.equal((yield* prune).deletedStepCount, 1);
      const found = yield* (yield* archive).find({
        threadId,
        itemId: TurnItemId.make("tool"),
        stored: null,
      });
      assert.deepInclude(found, { output: "new" });
    }),
  ),
);

it.effect("an unreadable file does not hide the readable ones", () =>
  withArchive((disk) =>
    Effect.gen(function* () {
      yield* idleThread;
      yield* prune;
      const now = yield* DateTime.now;
      yield* ingest([step(threadId, "late", 100, now)]);
      yield* TestClock.adjust("31 days");
      yield* prune;
      yield* damage(disk, "00000002-steps.jsonl.zst");
      yield* (yield* archive).restore(threadId);
      assert.lengthOf((yield* storedRows).items, 60);
    }),
  ),
);

it.effect.each([
  { moment: "before its first file is there", hook: "onSaving" },
  { moment: "before the first delete", hook: "onSaved" },
] as const)("a thread that opens $moment keeps its steps", ({ hook }) =>
  withArchive((disk) =>
    Effect.gen(function* () {
      yield* idleThread;
      const before = yield* storedRows;
      const { restore } = yield* archive;
      disk[hook] = restore(threadId);
      assert.equal((yield* prune).deletedStepCount, 0);
      assert.deepEqual((yield* storedRows).items, before.items);
    }),
  ),
);
