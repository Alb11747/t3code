import { OrchestrationV2TurnItemJson } from "@t3tools/contracts/orchestrationV2";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";

import { ORCHESTRATION_V2_PROJECTION_SCHEMA_VERSION } from "./ProjectionStore.ts";
import type { SavedStep, StepArchiveShape } from "./StepArchive.fork.ts";
import { DEFERRED_WORK_ITEM_TYPES, STEP_NODE_ITEM_TYPES } from "./threadHistoryPaging.ts";
import { expireToolItemOutput } from "./toolItemStorage.ts";

// A subagent's answer is stored in its parent, so its own steps age out first.
const SUBAGENT_IDLE_DAYS = 2;
const THREAD_IDLE_DAYS = 30;
// Agents still look up output from just before a compaction for some hours after it.
const COMPACTED_OUTPUT_DAYS = 2;

const THREAD_PAGE_SIZE = 500;
// Bounds how long one statement holds the writer; see PURGE_BATCH_SIZE in ProjectionMaintenance.
const STEP_BATCH_SIZE = 50;
const NODE_PAGE_SIZE = 200;
// Each of these rows can hold megabytes, and a page is parsed in one go.
const OUTPUT_PAGE_SIZE = 10;
// One archive file holds up to this much. Similar steps compress better together.
const ARCHIVE_PAGE_BYTES = 4 * 1024 ** 2;
const ARCHIVE_PAGE_SIZE = 500;
// Smaller rows save less than the write costs.
const MIN_EXPIRED_ITEM_BYTES = 4 * 1024;

const decodeItem = Schema.decodeUnknownOption(Schema.fromJsonString(OrchestrationV2TurnItemJson));
const encodeItem = Schema.encodeSync(Schema.fromJsonString(OrchestrationV2TurnItemJson));

/** Names the row that holds the newest compaction whose earlier output is already gone. */
export const expiredOutputMark = (threadId: string) => `expired-output:${threadId}`;

/** CTE of threads whose history a live run fork, or a fork of it, still shows, or a pending merge-back reads. */
export const shownThreads = (sql: SqlClient.SqlClient) => sql`shown(thread_id) AS (
    SELECT CASE WHEN json_valid(payload_json)
      THEN json_extract(payload_json, '$.forkedFrom.threadId') END
    FROM orchestration_v2_projection_threads
    WHERE deleted_at IS NULL
      AND (CASE WHEN json_valid(payload_json)
        THEN json_extract(payload_json, '$.forkedFrom.type') END) = 'run'
    UNION
    SELECT transfer.source_thread_id
    FROM orchestration_v2_projection_context_transfers AS transfer
    JOIN orchestration_v2_projection_threads AS target
      ON target.thread_id = transfer.target_thread_id
    WHERE transfer.type = 'merge_back' AND transfer.status = 'pending'
      AND target.deleted_at IS NULL
    UNION
    SELECT CASE WHEN json_valid(fork.payload_json)
      THEN CASE WHEN json_extract(fork.payload_json, '$.forkedFrom.type') = 'run'
        THEN json_extract(fork.payload_json, '$.forkedFrom.threadId') END
      -- A damaged fork row no longer names its source, but the transfer that made the fork does.
      ELSE (
        SELECT transfer.source_thread_id
        FROM orchestration_v2_projection_context_transfers AS transfer
        WHERE transfer.type = 'fork' AND transfer.target_thread_id = fork.thread_id
      ) END
    FROM shown
    JOIN orchestration_v2_projection_threads AS fork ON fork.thread_id = shown.thread_id
  )`;

/**
 * Deletes tool calls, their output and reasoning that nobody reads anymore. Messages, answers,
 * failed steps, checkpoints and anything the timeline shows inline stay.
 */
export const makeStepRetention = (sql: SqlClient.SqlClient, archive: StepArchiveShape | null) => {
  const stepTypes = sql.in(DEFERRED_WORK_ITEM_TYPES);
  // Both rules check this again in their write, since a pass runs for hours beside new forks.
  const protectedThread = sql`(
    -- Restoring files checks a side chat's steps to learn whether it touched them.
    -- A damaged row may be a side chat.
    CASE WHEN json_valid(thread.payload_json)
      THEN json_extract(thread.payload_json, '$.lineage.sideChat') IS 1 ELSE 1 END
    OR thread.thread_id IN (
      WITH RECURSIVE ${shownThreads(sql)}
      SELECT thread_id FROM shown WHERE thread_id IS NOT NULL
    )
  )`;
  // A provider's own subagent works in turns without a run.
  const working = sql`(
    EXISTS (
      SELECT 1 FROM orchestration_v2_projection_runs AS run
      WHERE run.thread_id = thread.thread_id
        AND run.status IN ('preparing', 'queued', 'starting', 'running', 'waiting')
    )
    OR EXISTS (
      SELECT 1 FROM orchestration_v2_projection_nodes AS root
        INDEXED BY orchestration_v2_projection_nodes_live_idx
      WHERE root.thread_id = thread.thread_id AND root.kind = 'root_turn' AND root.run_id IS NULL
        AND root.status IN ('pending', 'starting', 'running', 'waiting')
    )
  )`;

  // Deleting a thread frees the recording that a preview_recording_stop result names.
  const unread = sql`status IN ('completed', 'interrupted', 'cancelled')
    AND inline_work_output = 0
    AND NOT (type = 'dynamic_tool'
      AND CASE WHEN json_valid(payload_json)
        THEN COALESCE(json_extract(payload_json, '$.toolName'), '') LIKE '%preview_recording_stop'
        ELSE 1 END)`;

  interface IdleThread {
    readonly thread_id: string;
    readonly updated_at: string;
  }
  const idleSteps = (threadId: string) => sql`
    orchestration_v2_projection_turn_items
      INDEXED BY orchestration_v2_projection_turn_items_thread_type_idx
    WHERE thread_id = ${threadId} AND type IN ${stepTypes} AND ${unread}`;

  /** Deletes one batch: any idle steps, or those of `saved` that are still as they were saved. */
  const deleteSteps = (thread: IdleThread, saved?: ReadonlyArray<SavedStep>) =>
    sql.withTransaction(
      Effect.gen(function* () {
        // Checked inside the transaction: whoever opens the thread next finds these steps gone.
        if (archive !== null && (yield* archive.keepsOpen(thread.thread_id))) return 0;
        const rows = yield* sql<{ readonly id: string; readonly node_id: string | null }>`
          DELETE FROM orchestration_v2_projection_turn_items
          WHERE rowid IN (${
            saved === undefined
              ? sql`SELECT rowid FROM ${idleSteps(thread.thread_id)} LIMIT ${STEP_BATCH_SIZE}`
              : sql`
                SELECT rowid FROM orchestration_v2_projection_turn_items
                WHERE ${sql.or(
                  saved.map(
                    ({ item }) =>
                      sql`(turn_item_id = ${item.turn_item_id} AND payload_json = ${item.payload_json})`,
                  ),
                )} AND +thread_id = ${thread.thread_id} AND ${unread}`
          })
            -- The thread may have woken or been forked since it was read.
            AND EXISTS (
              SELECT 1 FROM orchestration_v2_projection_threads AS thread
              WHERE thread.thread_id = ${thread.thread_id}
                AND thread.updated_at = ${thread.updated_at}
                AND NOT ${protectedThread} AND NOT ${working}
            )
          RETURNING turn_item_id AS id, node_id
        `;
        if (rows.length === 0) return 0;
        yield* sql`
          DELETE FROM orchestration_v2_turn_item_positions AS gone
          WHERE thread_id = ${thread.thread_id}
            AND turn_item_id IN ${sql.in(rows.map((row) => row.id))}
            -- New items follow the last position of their run, so keeping that one keeps the
            -- others free for a restore.
            AND ${
              saved === undefined
                ? sql`TRUE`
                : sql`EXISTS (
                    SELECT 1 FROM orchestration_v2_turn_item_positions AS later
                    WHERE later.thread_id = gone.thread_id AND later.ordinal > gone.ordinal
                      AND later.ordinal < (gone.ordinal / 1000000 + 1) * 1000000
                  )`
            }
        `;
        yield* sql`
          DELETE FROM orchestration_v2_projection_nodes
          WHERE node_id IN ${sql.in(rows.flatMap((row) => row.node_id ?? []))}
            AND kind IN ('tool_call', 'reasoning')
        `;
        return rows.length;
      }),
    );

  /** As `deleteSteps` until none are left, but each step is on disk before it goes. */
  const archiveSteps = Effect.fnUntraced(function* (
    { read, save, flushSaved, savedSteps, keepsOpen }: StepArchiveShape,
    thread: IdleThread,
    betweenPages: Effect.Effect<void>,
  ) {
    const deleteSaved = Effect.fnUntraced(function* (steps: ReadonlyArray<SavedStep>) {
      let deleted = 0;
      for (let start = 0; start < steps.length; start += STEP_BATCH_SIZE) {
        deleted += yield* deleteSteps(thread, steps.slice(start, start + STEP_BATCH_SIZE));
        yield* Effect.yieldNow;
        yield* betweenPages;
      }
      return deleted;
    });
    let deleted = 0;
    for (let first = true; ; first = false) {
      if (yield* keepsOpen(thread.thread_id)) return deleted;
      const page = yield* sql<{ readonly id: string }>`
        SELECT turn_item_id AS id FROM (
          SELECT turn_item_id, bytes, SUM(bytes) OVER (ORDER BY row_id) AS total FROM (
            SELECT rowid AS row_id, turn_item_id, octet_length(payload_json) AS bytes
            FROM ${idleSteps(thread.thread_id)} LIMIT ${ARCHIVE_PAGE_SIZE}
          )
        ) WHERE total - bytes < ${ARCHIVE_PAGE_BYTES}
      `.pipe(NodeSqliteClient.readOnly);
      yield* betweenPages;
      if (page.length === 0) return deleted;
      if (first) {
        // Steps put back for a reader, or left by a crash after the save, have a file already.
        yield* flushSaved(thread.thread_id);
        let known = 0;
        // A restore takes the newest copy, so only a step that still equals that one may go.
        const seen = new Set<string>();
        for (const segment of yield* savedSteps(thread.thread_id)) {
          const saved = yield* Effect.orElseSucceed(segment, () => null);
          // Any older copy may be outdated by this file, so the steps still left are saved again.
          if (saved === null) break;
          const newest = saved.filter(({ item }) => !seen.has(item.turn_item_id));
          for (const { item } of newest) seen.add(item.turn_item_id);
          known += yield* deleteSaved(newest);
        }
        deleted += known;
        if (known > 0) continue;
      }
      const steps = yield* read(page.map((row) => row.id));
      yield* save(thread.thread_id, "steps", steps);
      const removed = yield* deleteSaved(steps);
      // The thread woke or somebody opened it. A later pass finds these steps on disk.
      if (removed === 0) return deleted;
      deleted += removed;
    }
  });

  const deleteIdleSteps = Effect.fnUntraced(function* (
    now: DateTime.Utc,
    betweenPages: Effect.Effect<void>,
    keepCopy: boolean,
  ) {
    const idleSince = (days: number) => DateTime.formatIso(DateTime.subtract(now, { days }));
    let deleted = 0;
    for (let cursor = 0; ;) {
      const threads = yield* sql<{
        readonly row_id: number;
        readonly thread_id: string;
        readonly updated_at: string;
        readonly idle: number;
      }>`
        SELECT thread.rowid AS row_id, thread.thread_id, thread.updated_at,
          thread.deleted_at IS NULL
            AND thread.updated_at <= CASE
              WHEN CASE WHEN json_valid(thread.payload_json)
                THEN json_extract(thread.payload_json, '$.lineage.relationshipToParent') = 'subagent'
                  OR json_type(thread.payload_json, '$.delegatedFrom') = 'object' END
              THEN ${idleSince(SUBAGENT_IDLE_DAYS)} ELSE ${idleSince(THREAD_IDLE_DAYS)}
            END
            AND NOT ${protectedThread} AND NOT ${working}
            -- Most idle threads were emptied by an earlier pass; do not open a write for them.
            AND EXISTS (
              SELECT 1 FROM orchestration_v2_projection_turn_items
                INDEXED BY orchestration_v2_projection_turn_items_thread_type_idx
              WHERE thread_id = thread.thread_id AND type IN ${stepTypes} AND ${unread}
            ) AS idle
        FROM orchestration_v2_projection_threads AS thread
        WHERE thread.rowid > ${cursor}
        ORDER BY thread.rowid LIMIT ${THREAD_PAGE_SIZE}
      `.pipe(NodeSqliteClient.readOnly);
      yield* betweenPages;
      for (const thread of threads) {
        if (thread.idle !== 1) continue;
        if (archive !== null && keepCopy) {
          deleted += yield* archiveSteps(archive, thread, betweenPages);
          continue;
        }
        for (;;) {
          const removed = yield* deleteSteps(thread);
          deleted += removed;
          yield* Effect.yieldNow;
          yield* betweenPages;
          if (removed < STEP_BATCH_SIZE) break;
        }
      }
      const last = threads.at(-1);
      if (last === undefined || threads.length < THREAD_PAGE_SIZE) return deleted;
      cursor = last.row_id;
    }
  });

  const expireCompactedOutput = Effect.fnUntraced(function* (
    now: DateTime.Utc,
    betweenPages: Effect.Effect<void>,
    keepCopy: boolean,
  ) {
    const cutoff = DateTime.formatIso(DateTime.subtract(now, { days: COMPACTED_OUTPUT_DAYS }));
    const oldCompaction = sql`
      compaction.type = 'compaction' AND compaction.status = 'completed'
      AND compaction.updated_at <= ${cutoff}
      AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_runs AS run
        WHERE run.run_id = compaction.run_id AND run.status = 'rolled_back'
      )`;
    // A scheduled task or another provider compacts only its own conversation.
    const compactedPast = sql`EXISTS (
      SELECT 1 FROM orchestration_v2_projection_turn_items AS compaction
        INDEXED BY orchestration_v2_projection_turn_items_thread_type_idx
      WHERE compaction.thread_id = item.thread_id AND ${oldCompaction}
        AND compaction.provider_thread_id IS item.provider_thread_id
        AND compaction.ordinal > item.ordinal
        -- A command can start before a compaction and print its result after it.
        AND compaction.updated_at >= item.updated_at
    )`;
    const threads = yield* sql<{
      readonly thread_id: string;
      readonly after: number;
      readonly before: number;
    }>`
      SELECT * FROM (
        SELECT thread.thread_id,
          COALESCE((
            SELECT last_sequence FROM orchestration_v2_projection_metadata
            WHERE projection_name = ${expiredOutputMark("")} || thread.thread_id
          ), -1) AS after,
          (
            SELECT MAX(compaction.ordinal) FROM orchestration_v2_projection_turn_items AS compaction
              INDEXED BY orchestration_v2_projection_turn_items_thread_type_idx
            WHERE compaction.thread_id = thread.thread_id AND ${oldCompaction}
          ) AS before
        FROM orchestration_v2_projection_threads AS thread
        WHERE thread.deleted_at IS NULL AND NOT ${protectedThread}
      ) WHERE before > after
    `.pipe(NodeSqliteClient.readOnly);
    let expired = 0;
    for (const { thread_id: threadId, after, before } of threads) {
      yield* betweenPages;
      const mark = (ordinal: number) => sql`
        INSERT INTO orchestration_v2_projection_metadata (
          projection_name, schema_version, last_sequence, updated_at
        ) VALUES (
          ${expiredOutputMark(threadId)}, ${ORCHESTRATION_V2_PROJECTION_SCHEMA_VERSION},
          ${ordinal}, ${DateTime.formatIso(now)}
        )
        ON CONFLICT (projection_name) DO UPDATE SET
          last_sequence = excluded.last_sequence, updated_at = excluded.updated_at
      `;
      for (let cursor = after; ;) {
        const rows = yield* sql<{
          readonly row_id: number;
          readonly turn_item_id: string;
          readonly ordinal: number;
          readonly payload_json: string;
        }>`
          SELECT rowid AS row_id, turn_item_id, ordinal, payload_json
          FROM orchestration_v2_projection_turn_items AS item
            INDEXED BY orchestration_v2_projection_turn_items_window_ordinal_idx
          WHERE thread_id = ${threadId} AND ordinal > ${cursor} AND ordinal < ${before}
            AND inline_work_output >= 0
            AND type IN ('command_execution', 'dynamic_tool')
            AND octet_length(payload_json) > ${MIN_EXPIRED_ITEM_BYTES} AND ${unread}
            AND ${compactedPast}
          ORDER BY ordinal LIMIT ${OUTPUT_PAGE_SIZE}
        `.pipe(NodeSqliteClient.readOnly);
        let shortened = rows.flatMap((row) => {
          // CLI restore compares the entire stub. Binary block markers trim the final newline.
          if (row.payload_json.includes("[t3-archive:")) {
            const end = `turn-item-archive.cjs view --thread ${threadId} --item ${row.turn_item_id}`;
            if (row.payload_json.includes(end + "\\n") || row.payload_json.includes(end + '"'))
              return [];
          }
          const item = decodeItem(row.payload_json);
          if (item._tag === "None") return [];
          if (item.value.type !== "command_execution" && item.value.type !== "dynamic_tool")
            return [];
          return [{ row, payload: encodeItem(expireToolItemOutput(item.value)) }];
        });
        if (archive !== null && keepCopy && shortened.length > 0) {
          const steps = yield* archive.read(shortened.map(({ row }) => row.turn_item_id));
          yield* archive.save(threadId, "output", steps);
          // A step that changed between the two reads is not the one that was saved.
          const saved = new Set(steps.map(({ item }) => item.payload_json));
          shortened = shortened.filter(({ row }) => saved.has(row.payload_json));
        }
        const updates = shortened.map(
          ({ row, payload }) => sql`
            UPDATE orchestration_v2_projection_turn_items AS item SET payload_json = ${payload}
            WHERE item.rowid = ${row.row_id} AND item.thread_id = ${threadId}
              AND item.payload_json = ${row.payload_json} AND ${compactedPast}
              AND EXISTS (
                SELECT 1 FROM orchestration_v2_projection_threads AS thread
                WHERE thread.thread_id = item.thread_id AND NOT ${protectedThread}
              )
          `,
        );
        const done = rows.length < OUTPUT_PAGE_SIZE;
        cursor = rows.at(-1)?.ordinal ?? cursor;
        yield* sql.batch([...updates, mark(done ? before : cursor)]).pipe(sql.withTransaction);
        expired += updates.length;
        yield* Effect.yieldNow;
        yield* betweenPages;
        if (done) break;
      }
    }
    return expired;
  });

  /**
   * `withStepNodes` in ProjectionStore rebuilds a run's finished steps as direct children of the
   * last attempt's root. Wait until the run is over because a steer can still start another attempt.
   */
  const deleteStepNodes = Effect.fnUntraced(function* (betweenPages: Effect.Effect<void>) {
    const rebuilt = sql`
      node.kind IN ('tool_call', 'assistant_message', 'reasoning')
      AND node.status IN ('completed', 'interrupted', 'failed', 'cancelled', 'rolled_back')
      AND EXISTS (
        SELECT 1 FROM orchestration_v2_projection_turn_items AS item
          INDEXED BY orchestration_v2_projection_turn_items_node_ordinal_idx
        WHERE item.node_id = node.node_id AND item.run_id IS node.run_id
          AND item.status = node.status
          AND item.type IN ${sql.in(STEP_NODE_ITEM_TYPES)}
      )
      AND (node.run_id IS NULL OR (
        EXISTS (
          SELECT 1 FROM orchestration_v2_projection_runs AS run
          WHERE run.run_id = node.run_id
            AND run.status IN ('completed', 'interrupted', 'failed', 'cancelled', 'rolled_back')
        )
        AND node.parent_node_id = node.root_node_id
        AND node.root_node_id = (
          SELECT root_node_id FROM orchestration_v2_projection_run_attempts AS attempt
          WHERE attempt.run_id = node.run_id
          ORDER BY attempt.attempt_ordinal DESC LIMIT 1
        )
      ))`;
    let deleted = 0;
    for (let cursor = Number.MAX_SAFE_INTEGER; ;) {
      const nodes = yield* sql<{
        readonly row_id: number;
        readonly node_id: string;
        readonly rebuilt: number;
      }>`
        SELECT node.rowid AS row_id, node.node_id, ${rebuilt} AS rebuilt
        FROM orchestration_v2_projection_nodes AS node
        WHERE node.rowid < ${cursor}
        ORDER BY node.rowid DESC LIMIT ${NODE_PAGE_SIZE}
      `.pipe(NodeSqliteClient.readOnly);
      const nodeIds = nodes.filter((node) => node.rebuilt === 1).map((node) => node.node_id);
      yield* Effect.yieldNow;
      if (nodeIds.length > 0) {
        // Other writes ran since the read, and a new node can hold a deleted one's rowid.
        const rows = yield* sql`
          DELETE FROM orchestration_v2_projection_nodes AS node
          WHERE node.node_id IN ${sql.in(nodeIds)} AND ${rebuilt}
          RETURNING 1
        `;
        deleted += rows.length;
        yield* Effect.yieldNow;
      }
      yield* betweenPages;
      const last = nodes.at(-1);
      if (last === undefined || nodes.length < NODE_PAGE_SIZE) return deleted;
      cursor = last.row_id;
    }
  });

  return { deleteIdleSteps, expireCompactedOutput, deleteStepNodes };
};
