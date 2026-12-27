import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import * as NodeModule from "node:module";

import {
  makeDynamicToolItem,
  makeThread,
  makeTurnItem,
  TEST_PROVIDER_DRIVER,
  threadCreatedEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import { FreeDiskBytes } from "../assets/AttachmentUpload.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as Maintenance from "./ProjectionMaintenance.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as Steps from "./StepArchive.fork.ts";

const legacy = NodeModule.createRequire(import.meta.url)(
  "../../../../fork/scripts/turn-item-archive.cjs",
) as {
  run: (options: object) => Promise<{ rows: number }>;
  restore: (
    options: object,
  ) => Promise<{ restored: number; missing: number; segmentsDone: number }>;
  verify: (options: object) => { problems: string[] };
  view: (options: object) => { output: unknown }[];
};

it.effect.each(["no expiry", "text", "image", "resource", "quoted neighbor"] as const)(
  "round trips one CLI stub through step retention (%s)",
  (kind) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "archive-interaction-" });
      const db = path.join(dir, "statev2.sqlite");
      const archiveDir = path.join(dir, "legacy");
      const store = Layer.mergeAll(
        EventStore.layer,
        ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
        Layer.effect(Steps.StepArchive, Steps.makeAt(db)).pipe(
          Layer.provide(Layer.succeed(FreeDiskBytes, () => Effect.succeed(100 * 1024 ** 3))),
        ),
      ).pipe(Layer.provideMerge(Sqlite.layerFromPath(db)));
      const layer = Layer.merge(EventSink.layer, Maintenance.layer).pipe(Layer.provideMerge(store));
      yield* Effect.gen(function* () {
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread:two-archives");
        const itemId = TurnItemId.make("tool");
        const binary = "a".repeat(12000);
        const output =
          kind === "image" || kind === "resource"
            ? [
                { type: "text", text: "x".repeat(5000) },
                kind === "image"
                  ? { type: kind, data: binary, mimeType: "image/png" }
                  : {
                      type: kind,
                      resource: { blob: binary, mimeType: "application/octet-stream" },
                    },
              ]
            : "original output ".repeat(1000);
        const sink = yield* EventSink.EventSinkV2;
        const maintenance = yield* Maintenance.ProjectionMaintenanceV2;
        const steps = (yield* Steps.StepArchive)!;
        const sql = yield* SqlClient.SqlClient;
        const read = sql<{
          payload_json: string;
        }>`SELECT payload_json FROM orchestration_v2_projection_turn_items WHERE turn_item_id = ${itemId}`;
        yield* sink.write({
          events: [
            threadCreatedEvent("create", makeThread(threadId, now, { archivedAt: now })),
            turnItemUpdatedEvent(
              "tool",
              makeDynamicToolItem(threadId, itemId, now, {
                ordinal: 1,
                input: { query: "a".repeat(1500) },
                output,
              }),
            ),
            turnItemUpdatedEvent(
              "compact",
              makeTurnItem(threadId, TurnItemId.make("compact"), now, {
                type: "compaction",
                driver: TEST_PROVIDER_DRIVER,
                ordinal: 2,
              }),
            ),
          ],
        });
        const before = yield* read;
        yield* TestClock.adjust("15 days");
        const options = {
          db,
          archiveDir,
          now: DateTime.toDateUtc(yield* DateTime.now),
          olderThanMs: 14 * 86_400_000,
          all: true,
          sleep: async () => {},
        };
        expect((yield* Effect.promise(() => legacy.run(options))).rows).toBe(1);
        const stub = yield* read;
        expect(stub[0]?.payload_json).toContain("[t3-archive:");
        if (kind === "image" || kind === "resource")
          expect(stub[0]?.payload_json).toContain('--item tool"');
        if (kind === "quoted neighbor") {
          yield* sql`UPDATE orchestration_v2_projection_turn_items
            SET payload_json = replace(payload_json, '--item tool', '--item tool-extra')
            WHERE turn_item_id = ${itemId}`;
          expect((yield* maintenance.pruneSteps({ keepCopy: true })).expiredOutputCount).toBe(1);
          expect(yield* Effect.promise(() => legacy.restore(options))).toMatchObject({
            restored: 0,
            changed: 1,
          });
          return;
        }
        if (kind !== "no expiry") {
          expect((yield* maintenance.pruneSteps({ keepCopy: true })).expiredOutputCount).toBe(0);
          expect(yield* read).toEqual(stub);
        }
        yield* TestClock.adjust("31 days");
        expect((yield* maintenance.pruneSteps({ keepCopy: true })).deletedStepCount).toBe(1);
        expect(yield* read).toHaveLength(0);
        expect(yield* Effect.promise(() => legacy.restore(options))).toMatchObject({
          missing: 1,
          segmentsDone: 0,
        });
        expect(legacy.verify(options).problems).toEqual([]);
        expect(legacy.view(options).map((entry) => entry.output)).toEqual([output]);
        yield* steps.restore(threadId);
        yield* steps.restore(threadId);
        expect(yield* read).toHaveLength(1);
        const restored = yield* Effect.promise(() => legacy.restore(options));
        expect(restored).toMatchObject({ restored: 1, changed: 0 });

        expect(yield* read).toEqual(before);
        expect((yield* Effect.promise(() => legacy.restore(options))).restored).toBe(0);
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
