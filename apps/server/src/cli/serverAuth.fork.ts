import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";

export class ServerDatabaseMissingError extends Schema.TaggedError<ServerDatabaseMissingError>()(
  "ServerDatabaseMissingError",
  { dbPath: Schema.String },
) {
  override get message(): string {
    return `The running T3 Code server's database at ${this.dbPath} does not exist.`;
  }
}

// The running server owns the schema and has already migrated it. Updaters run the next
// release's CLI before installing it, so migrating here would fail with ServerOwnsDatabaseError
// (or change the schema under the old server). Open the file as it is and write only the
// short-lived CLI session row.
const layerServerOwnedSql = Layer.unwrap(
  Effect.gen(function* () {
    const { dbPath } = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    // Opening a missing file would create an empty database the next server start then trusts.
    if (!(yield* fs.exists(dbPath))) return yield* new ServerDatabaseMissingError({ dbPath });
    const setup = Layer.effectDiscard(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`PRAGMA busy_timeout = 5000;`;
        yield* sql`PRAGMA foreign_keys = ON;`;
      }),
    );
    return Layer.provideMerge(setup, NodeSqliteClient.layer({ filename: dbPath }));
  }),
);

/**
 * Mirrors `EnvironmentAuth.layerRuntime` without its migrate step, for commands that only call a
 * server already running on this T3 home: it never creates or migrates the database. Build it
 * only after finding the server.
 */
export const layerForRunningServer = EnvironmentAuth.layer.pipe(
  Layer.provideMerge(ManagedPolicy.layer),
  Layer.provideMerge(Layer.mergeAll(ServerSecretStore.layer, layerServerOwnedSql)),
  Layer.provideMerge(ServerEnvironment.layerIdentity),
);
