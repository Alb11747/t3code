/**
 * Fork: moves saved limits to `compactionLimits` at each start; a thread handed off from an older
 * machine can bring old ones. A custom Claude instance gone from the settings gets provider "off".
 */
import { CommandId, ThreadId } from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import { forkParked } from "../serverActivation.ts";
import * as Orchestrator from "./Orchestrator.ts";

// No index covers the old fields, so each read takes a bounded range of row ids.
const PAGE_ROWS = 500;

export const moveCompactionLimits = Effect.fn("CompactionLimitsMove.moveCompactionLimits")(
  function* () {
    const sql = yield* SqlClient.SqlClient;
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const startedAt = yield* Clock.currentTimeMillis;
    let moved = 0;
    let left = 0;
    let afterRowId = 0;
    for (;;) {
      const rows = yield* sql<{
        readonly row_id: number;
        readonly thread_id: string;
        readonly has_old_limits: number;
      }>`
        SELECT rowid AS row_id, thread_id,
          deleted_at IS NULL AND CASE WHEN json_valid(payload_json) THEN
            json_extract(payload_json, '$.autoCompactLimit') IS NOT NULL
            OR json_extract(payload_json, '$.codexNativeAutoCompactLimit') IS NOT NULL
          ELSE 0 END AS has_old_limits
        FROM orchestration_v2_projection_threads
        WHERE rowid > ${afterRowId}
        ORDER BY rowid ASC LIMIT ${PAGE_ROWS}
      `.pipe(NodeSqliteClient.readOnly);
      for (const row of rows) {
        if (row.has_old_limits !== 1) continue;
        const threadId = ThreadId.make(row.thread_id);
        yield* orchestrator
          .dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make(`server:compaction-limits-move:${threadId}:${startedAt}`),
            threadId,
            // Applied to the thread as it is by then, so limits set since this read are kept.
            compactionLimits: {},
          })
          .pipe(
            Effect.matchEffect({
              onSuccess: ({ storedEvents }) =>
                Effect.sync(() => {
                  if (storedEvents.length > 0) moved += 1;
                }),
              onFailure: (cause) => {
                left += 1;
                return Effect.logWarning("Could not move a thread's older compaction limits", {
                  threadId,
                  cause,
                });
              },
            }),
          );
      }
      if (rows.length < PAGE_ROWS) break;
      afterRowId = rows[rows.length - 1]!.row_id;
    }
    yield* Effect.logInfo("Older compaction limits of saved threads moved", { moved, left });
    return { moved, left };
  },
);

export const layer = Layer.effectDiscard(
  forkParked(
    moveCompactionLimits().pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("Could not move older compaction limits", { cause }),
      ),
    ),
  ),
);
