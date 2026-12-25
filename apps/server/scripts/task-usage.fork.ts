#!/usr/bin/env node
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { TurnTokenUsage } from "@t3tools/contracts/providerRuntime";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import * as Command from "effect/cli/Command";
import * as Flag from "effect/cli/Flag";
import * as NodeSqlite from "node:sqlite";

const id = Schema.NonEmptyString;
const Target = Schema.Struct({ ownerThreadId: id, parentRunId: id, taskId: id, runId: id });
const Manifest = Schema.Struct({
  targets: Schema.Array(Target).check(Schema.isMinLength(1), Schema.isMaxLength(100)),
  window: Schema.optional(Schema.Struct({ fromMs: Schema.Int, untilMs: Schema.Int })),
});
const decodeManifest = Schema.decodeUnknownSync(Manifest);
const decodeUsage = Schema.decodeUnknownSync(Schema.fromJsonString(TurnTokenUsage));
const Turn = Schema.Struct({
  attemptId: id,
  attemptOrdinal: Schema.Int,
  attemptStatus: id,
  reason: Schema.String,
  providerInstanceId: id,
  turnId: Schema.NullOr(id),
  root: Schema.NullOr(Schema.Int),
  nativeThread: Schema.NullOr(id),
  nativeTurn: Schema.NullOr(id),
  startedAt: Schema.NullOr(Schema.String),
  completedAt: Schema.NullOr(Schema.String),
  usage: Schema.NullOr(Schema.String),
});
const decodeTurns = Schema.decodeUnknownSync(Schema.Array(Turn));

function queries(db: NodeSqlite.DatabaseSync) {
  return {
    task: db.prepare(`SELECT thread_id, run_id, child_thread_id, origin
      FROM orchestration_v2_projection_subagents WHERE subagent_id = ?`),
    run: db.prepare(`SELECT json_extract(payload_json,'$.delegatedTaskId') AS task,
        json_extract(payload_json,'$.userMessageId') AS prompt,
        json_array_length(payload_json,'$.queuedReportMessageIds') AS reports
      FROM orchestration_v2_projection_runs WHERE thread_id = ? AND run_id = ?`),
    ownerItem: db.prepare(`SELECT turn_item_id FROM orchestration_v2_projection_turn_items
      INDEXED BY orchestration_v2_projection_turn_items_node_ordinal_idx
      WHERE node_id=? AND thread_id=? AND run_id=? AND type='subagent'
        AND json_extract(payload_json,'$.subagentId')=node_id
        AND json_extract(payload_json,'$.childThreadId')=? LIMIT 2`),
    spawn: db.prepare(`SELECT json_extract(payload_json,'$.sourcePoint.turnItemId') AS item
      FROM orchestration_v2_projection_context_transfers
      INDEXED BY orchestration_v2_projection_context_transfers_target_run_idx
      WHERE target_run_id=? AND target_thread_id=? AND source_thread_id=?
        AND json_extract(payload_json,'$.sourcePoint.runId')=?
        AND type='subagent_spawn' AND status='consumed' LIMIT 2`),
    inputs:
      db.prepare(`SELECT message_id FROM orchestration_v2_projection_messages INDEXED BY orchestration_v2_projection_messages_run_idx
      WHERE run_id=? AND thread_id=? AND role='user' LIMIT 2`),
    // Projection upserts replace repeated checkpoints and late terminal receipts.
    // Do not sum the event stream or tokenUsage (context occupancy).
    turns:
      db.prepare(`SELECT a.attempt_id AS attemptId,a.attempt_ordinal AS attemptOrdinal,a.status AS attemptStatus,
        json_extract(a.payload_json,'$.reason') AS reason,COALESCE(a.provider_instance_id,a.provider) AS providerInstanceId,
        t.provider_turn_id AS turnId, t.started_at AS startedAt,t.completed_at AS completedAt,
        (t.node_id=a.root_node_id AND t.provider_thread_id=a.provider_thread_id) AS root,
        COALESCE(CASE WHEN json_extract(t.payload_json,'$.nativeThreadRef.strength')='strong'
          THEN json_extract(t.payload_json,'$.nativeThreadRef.nativeId') END,
          json_extract(a.payload_json,'$.nativeThreadId')) AS nativeThread,
        CASE WHEN json_extract(t.payload_json,'$.nativeTurnRef.strength')='strong'
          THEN json_extract(t.payload_json,'$.nativeTurnRef.nativeId') END AS nativeTurn,
        json_extract(t.payload_json,'$.turnTokenUsage') AS usage
      FROM orchestration_v2_projection_run_attempts a
      LEFT JOIN orchestration_v2_projection_provider_turns t INDEXED BY orchestration_v2_projection_provider_turns_attempt_idx
        ON t.run_attempt_id=a.attempt_id AND t.thread_id=a.thread_id
      WHERE a.run_id=? AND a.thread_id=? LIMIT 1001`),
  };
}

function readTarget(q: ReturnType<typeof queries>, target: typeof Target.Type) {
  const { ownerThreadId, parentRunId, taskId, runId } = target;
  const task = q.task.get(taskId);
  const missing = (reason: string) => ({ ...target, reason, turns: [] });
  if (!task || task.origin !== "app_owned") return missing("missing_task");
  if (task.thread_id !== ownerThreadId || task.run_id !== parentRunId)
    return missing("owner_mismatch");
  const child = task.child_thread_id;
  if (typeof child !== "string") return missing("remote_or_missing_child");
  const run = q.run.get(child, runId);
  if (!run) return missing("missing_run");
  // A transfer of ownership cannot relabel a previous owner's attempts.
  const items = q.ownerItem.all(taskId, ownerThreadId, parentRunId, child);
  if (items.length !== 1) return missing("unverified_owner");
  if (run.task !== taskId) {
    const spawn = q.spawn.all(runId, child, ownerThreadId, parentRunId);
    if (run.task !== null || spawn.length !== 1 || spawn[0]?.item !== items[0]?.turn_item_id)
      return missing("unverified_lineage");
  }
  const inputs = q.inputs.all(runId, child);
  const rows = [...decodeTurns(q.turns.all(runId, child))];
  if (rows.length > 1000) return missing("turn_limit");
  rows.sort(
    (a, b) => a.attemptOrdinal - b.attemptOrdinal || (a.turnId ?? "").localeCompare(b.turnId ?? ""),
  );
  const reason =
    rows.length === 0
      ? "missing_attempt"
      : inputs.length === 0
        ? "missing_input"
        : inputs.length !== 1 || inputs[0]?.message_id !== run.prompt || run.reports
          ? "shared_input"
          : null;
  return { ...target, childThreadId: child, reason, turns: rows };
}

function identity(turn: Omit<typeof Turn.Type, "usage">) {
  return turn.nativeThread && turn.nativeTurn
    ? JSON.stringify([turn.providerInstanceId, turn.nativeThread, turn.nativeTurn])
    : null;
}

function report(db: NodeSqlite.DatabaseSync, input: unknown) {
  const { targets, window } = decodeManifest(input);
  if (window && window.fromMs >= window.untilMs) throw new Error("Expected fromMs < untilMs");
  const q = queries(db);
  const unique = new Map(
    targets.map((t) => [JSON.stringify([t.ownerThreadId, t.parentRunId, t.taskId, t.runId]), t]),
  );
  const rows = Array.from(unique.values(), (t) => readTarget(q, t));
  // Conflicting strong identities are unsafe even when only one lies in the window.
  const seen = new Set<string>();
  const conflicts = new Set<string>();
  for (const row of rows)
    for (const turn of row.turns) {
      const key = identity(turn);
      if (!key) continue;
      if (seen.has(key)) conflicts.add(key);
      seen.add(key);
    }
  const total = { allocatedTurns: 0, inputTokens: 0, outputTokens: 0 };
  const tasks = rows.map((row) => {
    const allocated = { allocatedTurns: 0, inputTokens: 0, outputTokens: 0 };
    const turns = row.turns.map(({ usage, ...turn }) => {
      const measured = usage === null ? null : decodeUsage(usage);
      const start = Date.parse(turn.startedAt ?? "");
      const end = Date.parse(turn.completedAt ?? "");
      const elapsedMs = end >= start ? end - start : null;
      const key = identity(turn);
      let reason = row.reason;
      if (!reason) {
        if (!turn.turnId) reason = "missing_turn";
        else if (!turn.root) reason = "native_or_other";
        else if (key && conflicts.has(key)) reason = "conflicting_identity";
        else if (
          window &&
          (elapsedMs === null ||
            start < window.fromMs ||
            start >= window.untilMs ||
            end > window.untilMs)
        )
          reason = "outside_or_crossing_window";
        else if (measured?.localCommand) reason = "local_command";
        else if (measured?.usageStatus !== "complete") reason = "incomplete_usage";
        else {
          for (const counter of [allocated, total]) {
            counter.allocatedTurns++;
            counter.inputTokens += measured.inputTokens;
            counter.outputTokens += measured.outputTokens;
          }
        }
      }
      return { ...turn, elapsedMs, usage: measured, unallocatedReason: reason };
    });
    return { ...row, turns, allocated: allocated.allocatedTurns ? allocated : null };
  });
  return {
    version: 1,
    scope: "requested_local_main_agent_turns",
    window: window ?? null,
    tasks,
    allocated: total.allocatedTurns ? total : null,
    providerQuota: null,
    credits: null,
  };
}

export function taskUsage(path: string, input: unknown) {
  const db = new NodeSqlite.DatabaseSync(path, { readOnly: true });
  try {
    db.exec("BEGIN");
    return report(db, input);
  } finally {
    db.close();
  }
}

class TaskUsageError extends Schema.TaggedError<TaskUsageError>()("TaskUsageError", {
  cause: Schema.Defect(),
}) {}
const jsonCodec = Schema.fromJsonString(Schema.Unknown);
const command = Command.make(
  "task-usage",
  { db: Flag.String("db"), manifest: Flag.String("manifest") },
  ({ db, manifest }) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const json = yield* fs.readFileString(manifest);
      const input = yield* Schema.decodeEffect(jsonCodec)(json);
      const result = yield* Effect.try({
        try: () => taskUsage(db, input),
        catch: (cause) => new TaskUsageError({ cause }),
      });
      yield* Console.log(yield* Schema.encodeEffect(jsonCodec)(result));
    }),
);
if (import.meta.main)
  Command.run(command, { version: "1" }).pipe(
    Effect.provide(NodeServices.layer),
    NodeRuntime.runMain,
  );
