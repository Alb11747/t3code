import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as NodeSqlite from "node:sqlite";
import { vi } from "vite-plus/test";

import * as DatabaseMaintenance from "./DatabaseMaintenance.ts";
import * as Sqlite from "./Sqlite.ts";

it.effect.each(["rejected", "ignored"])("refuses VACUUM when its temp directory is %s", (mode) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const maintenance = yield* DatabaseMaintenance.DatabaseMaintenance;
    const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-vacuum-" });
    const dbPath = path.join(dir, "statev2.sqlite");
    yield* Effect.void.pipe(Effect.provide(Sqlite.layerFromPath(dbPath)));
    const target = yield* maintenance.inspect(dbPath);
    const prepare = NodeSqlite.DatabaseSync.prototype.prepare;
    using statements = vi
      .spyOn(NodeSqlite.DatabaseSync.prototype, "prepare")
      .mockImplementation(function (this: NodeSqlite.DatabaseSync, sql) {
        if (sql.startsWith("PRAGMA temp_store_directory = '") && !sql.endsWith("''")) {
          if (mode === "rejected") throw new Error("not a writable directory");
          return prepare.call(this, "SELECT 1");
        }
        return prepare.call(this, sql);
      });
    const result = yield* Effect.result(maintenance.compact(dbPath, target));
    assert.isFalse(statements.mock.calls.some(([sql]) => sql === "VACUUM"));
    assert.equal(result._tag, "Failure");
  }).pipe(Effect.provide(DatabaseMaintenance.layer.pipe(Layer.provideMerge(NodeServices.layer)))),
);
