import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export const ensureForkProjectionIndexes = Effect.fn("persistence.ensureForkProjectionIndexes")(
  function* () {
    const sql = yield* SqlClient.SqlClient;
    // One-shot compaction follows start time when a pending steer jumps an older queued run.
    yield* sql`
      CREATE INDEX IF NOT EXISTS fork_runs_latest_started_idx
      ON orchestration_v2_projection_runs(thread_id, CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.startedAt') END DESC)
      WHERE CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.startedAt') END IS NOT NULL
    `;
    yield* sql`
      CREATE INDEX IF NOT EXISTS fork_runs_fresh_context_idx
      ON orchestration_v2_projection_runs(thread_id, ordinal DESC)
      WHERE CASE WHEN json_valid(payload_json)
        THEN json_extract(payload_json, '$.freshContext') = 1
        ELSE 0 END
    `;
    // Outage recovery lists threads with a transport failure on every due sweep. Keep this
    // predicate identical to ProjectionStore.getOutageRecoveryCandidates, as 099 does for limits.
    yield* sql`
      CREATE INDEX IF NOT EXISTS fork_turn_items_transport_error_idx
      ON orchestration_v2_projection_turn_items(thread_id)
      WHERE type = 'error' AND status = 'failed'
        AND CASE WHEN json_valid(payload_json) THEN
          json_extract(payload_json, '$.failure.class') = 'transport_error'
          ELSE 0 END
    `;
    // Time-first cross-thread user-message search (MessageSearch.fork.ts names it in INDEXED BY),
    // so a recorded timestamp finds the message without seeking every thread. Assistant rows stay
    // out to keep it small. Older builds tolerate it: SQLite maintains it on their inserts.
    const [userTimeIndex] = yield* sql<{ readonly count: number }>`
      SELECT COUNT(*) AS count FROM sqlite_schema
      WHERE type = 'index' AND name = 'fork_messages_user_created_idx'
    `;
    if (userTimeIndex?.count === 0) {
      const [duration] = yield* Effect.timed(sql`
        CREATE INDEX IF NOT EXISTS fork_messages_user_created_idx
        ON orchestration_v2_projection_messages(created_at, message_id)
        WHERE role = 'user'
      `);
      yield* Effect.logInfo("Built fork_messages_user_created_idx", {
        durationMs: Duration.toMillis(duration),
      });
    }
    // Fork reportTo: owners look up the threads reporting to them. Keep this expression identical
    // to ProjectionStore.getReportingThreads. An index, not a column, so no migration id is taken.
    yield* sql`
      CREATE INDEX IF NOT EXISTS fork_threads_report_to_idx
      ON orchestration_v2_projection_threads(CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.reportTo.threadId') END)
      WHERE CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.reportTo.threadId') END IS NOT NULL
    `;
  },
);
