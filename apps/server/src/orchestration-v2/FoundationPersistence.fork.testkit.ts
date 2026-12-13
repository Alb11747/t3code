const seedCompaction = Effect.fnUntraced(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`INSERT INTO orchestration_v2_legacy_imports (
    thread_id, source_updated_at, shell_imported_at, transcript_imported_at, imported_message_count
  ) VALUES ('imported', '2026-10-17', '2026-10-17', '2026-10-17', 0)`;
  yield* sql`WITH RECURSIVE history(n) AS (
    SELECT 1 UNION ALL SELECT n + 1 FROM history WHERE n < 151
  ) INSERT INTO orchestration_events (
    event_id, aggregate_kind, stream_id, stream_version, event_type,
    occurred_at, actor_kind, payload_json, metadata_json, application_event_version
  ) SELECT 'event-' || n, 'thread', 'thread', n,
    CASE WHEN n IN (1, 51, 101) THEN 'message.updated' ELSE 'thread.visited' END,
    '2026-10-17', 'server', '{"id":"message"}', '{}', 2 FROM history`;
  // A pass a day ago marked the whole log; projections cover it.
  yield* sql`INSERT INTO orchestration_v2_projection_metadata (
    projection_name, schema_version, last_sequence, updated_at
  ) VALUES
    ('event-log-prune-mark', 2, 151, '1969-12-30T00:00:00.000Z'),
    ('thread-projections', 2, 151, '1969-12-30T00:00:00.000Z')
  ON CONFLICT(projection_name) DO UPDATE SET last_sequence = excluded.last_sequence`;
  yield* sql`WITH RECURSIVE history(n) AS (
    SELECT 1 UNION ALL SELECT n + 1 FROM history WHERE n < 100
  ) INSERT INTO orchestration_command_receipts (
    rowid, command_id, aggregate_kind, aggregate_id, accepted_at, result_sequence, status, command_type
  ) SELECT n * 2, 'command-' || n, 'thread', 'imported', '2026-10-17', 0, 'accepted', 'legacy' FROM history`;
});
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectionMaintenance from "./ProjectionMaintenance.ts";

export function runFoundationPersistenceForkSuite({
  workerStatements,
}: {
  workerStatements: Array<{ readonly sql: string }>;
}) {
  it.effect("does not walk receipts it already scanned on the next pass", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const filename = path.join(yield* fs.makeTempDirectoryScoped(), "fixture.sqlite");
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* seedCompaction();
        // A legacy receipt whose thread is not imported yet must be looked at again later.
        // Ordinary receipts are never pruned, so an unmarked pass would walk them every time.
        yield* sql`WITH RECURSIVE history(n) AS (
        SELECT 1 UNION ALL SELECT n + 1 FROM history WHERE n < 120
      ) INSERT INTO orchestration_command_receipts (
        rowid, command_id, aggregate_kind, aggregate_id, accepted_at, result_sequence, status, command_type
      ) SELECT 1000 + n, 'visit-' || n, 'thread', 'imported', '2026-10-17', 0, 'accepted', 'thread.visit' FROM history`;
        yield* sql`INSERT INTO projection_threads (
          thread_id, project_id, title, model_selection_json,
          runtime_mode, interaction_mode, branch, worktree_path, latest_turn_id,
          created_at, updated_at, archived_at, deleted_at
        ) VALUES (
          'not-imported', 'project', 'Legacy thread', '{"instanceId":"codex","model":"gpt-5.4"}',
          'full-access', 'default', NULL, NULL, NULL,
          '2026-01-01T00:00:00.000Z', '2026-01-04T00:00:00.000Z', NULL, NULL
        )`;
        // A v1 project receipt is legacy too but is never imported, so it must not hold the mark.
        yield* sql`INSERT INTO orchestration_command_receipts (
          rowid, command_id, aggregate_kind, aggregate_id, accepted_at, result_sequence, status, command_type
        ) VALUES (1, 'legacy-project', 'project', 'project', '2026-10-17', 0, 'accepted', 'legacy'),
          (5000, 'pending-legacy', 'thread', 'not-imported', '2026-10-17', 0, 'accepted', 'legacy')`;
        const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
        assert.equal((yield* maintenance.pruneEventStore()).deletedReceiptCount, 100);
        const [mark] = yield* sql<{ readonly last_sequence: number }>`
        SELECT last_sequence FROM orchestration_v2_projection_metadata
        WHERE projection_name = 'legacy-receipts-scanned-through'`;
        assert.equal(mark?.last_sequence, 4999);
        workerStatements.length = 0;
        yield* maintenance.pruneEventStore();
        const receiptPages = workerStatements.filter(({ sql }) =>
          sql.includes("FROM orchestration_command_receipts AS receipt"),
        );
        // One page from the mark, not a walk over every earlier receipt.
        assert.equal(receiptPages.length, 1);
        // A mark past the table's end, as VACUUM leaves it, starts the scan over.
        yield* sql`UPDATE orchestration_v2_projection_metadata SET last_sequence = 999999
        WHERE projection_name = 'legacy-receipts-scanned-through'`;
        yield* maintenance.pruneEventStore();
        const [reset] = yield* sql<{ readonly last_sequence: number }>`
        SELECT last_sequence FROM orchestration_v2_projection_metadata
        WHERE projection_name = 'legacy-receipts-scanned-through'`;
        assert.equal(reset?.last_sequence, 4999);
      }).pipe(
        Effect.provide(
          ProjectionMaintenance.layer.pipe(
            Layer.provideMerge(SqlitePersistence.layerFromPath(filename)),
          ),
        ),
      );
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
}
