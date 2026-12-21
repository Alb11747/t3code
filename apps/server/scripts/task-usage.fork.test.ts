import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as NodeSqlite from "node:sqlite";
import { runMigrations } from "../src/persistence/Migrations.ts";
import { taskUsage } from "./task-usage.fork.ts";

const parent = { ownerThreadId: "owner", parentRunId: "start", taskId: "one", runId: "child" };
const child = { ownerThreadId: "worker", parentRunId: "child", taskId: "two", runId: "leaf" };
const manifest = { targets: [parent, child, parent], window: { fromMs: 0, untilMs: 10000 } };
const counts = {
  usageScope: "main_agent",
  usageStatus: "complete",
  hasSubagents: true,
  inputTokens: 10,
  outputTokens: 4,
  cachedInputTokens: 6,
  reasoningTokens: 2,
  otherUsage: { inputTokens: 11, outputTokens: 7 },
};

function seed(db: NodeSqlite.DatabaseSync) {
  db.exec(`
    INSERT INTO orchestration_v2_projection_subagents
    (subagent_id,thread_id,run_id,parent_node_id,provider,child_thread_id,origin,status,updated_at,payload_json) VALUES
    ('one','owner','start','p','codex','worker','app_owned','completed','now','{}'),
    ('two','worker','child','p','codex','other','app_owned','completed','now','{}');
    INSERT INTO orchestration_v2_projection_runs(run_id,thread_id,ordinal,provider,status,requested_at,payload_json) VALUES
    ('child','worker',1,'codex','completed','now','{"userMessageId":"m1"}'),
    ('leaf','other',1,'codex','completed','now','{"userMessageId":"m2","delegatedTaskId":"two"}');
    INSERT INTO orchestration_v2_projection_turn_items(turn_item_id,node_id,thread_id,run_id,ordinal,type,status,updated_at,payload_json)
    VALUES ('spawn','one','owner','start',1,'subagent','completed','now','{"subagentId":"one","childThreadId":"worker"}'),
    ('follow','two','worker','child',1,'subagent','completed','now','{"subagentId":"two","childThreadId":"other"}');
    INSERT INTO orchestration_v2_projection_context_transfers
    (context_transfer_id,source_thread_id,target_thread_id,target_run_id,type,status,updated_at,payload_json)
    VALUES ('x','owner','worker','child','subagent_spawn','consumed','now','{"sourcePoint":{"runId":"start","turnItemId":"spawn"}}');
    INSERT INTO orchestration_v2_projection_messages(message_id,thread_id,run_id,role,streaming,created_at,updated_at,payload_json)
    VALUES ('m1','worker','child','user',0,'now','now','{}'),('m2','other','leaf','user',0,'now','now','{}');
    INSERT INTO orchestration_v2_projection_run_attempts
    (attempt_id,thread_id,run_id,attempt_ordinal,root_node_id,provider,provider_thread_id,status,payload_json)
    VALUES ('a','worker','child',1,'root','codex','pt','failed','{"reason":"initial","nativeThreadId":"native"}'),
    ('b','worker','child',2,'root','codex','pt','completed','{"reason":"retry","nativeThreadId":"native"}'),
    ('c','other','leaf',1,'root','codex','pt2','completed','{"reason":"initial"}');
  `);
  const turn = db.prepare(`INSERT INTO orchestration_v2_projection_provider_turns
    (provider_turn_id,thread_id,provider_thread_id,node_id,run_attempt_id,ordinal,status,started_at,completed_at,payload_json)
    VALUES (?,?,?,?,?,?,'completed',?,?,?)`);
  const rows = [
    ["a", 0, 2],
    ["b", 2, 4],
    ["c", 4, 10],
    ["b", 9, 11],
    ["b", 10, 12],
    ["b", 5, 6],
  ] as const;
  for (const [i, [attempt, start, end]] of rows.entries()) {
    turn.run(
      "t" + i,
      attempt === "c" ? "other" : "worker",
      attempt === "c" ? "pt2" : "pt",
      i === 5 ? "native-child" : "root",
      attempt,
      i + 1,
      DateTime.formatIso(DateTime.makeUnsafe(start * 1000)),
      DateTime.formatIso(DateTime.makeUnsafe(end * 1000)),
      JSON.stringify({
        tokenUsage: { usedTokens: 50000 },
        nativeTurnRef: { strength: "strong", nativeId: "ref" + i },
        turnTokenUsage: i === 2 ? { ...counts, usageStatus: "partial" } : counts,
      }),
    );
  }
}

it.effect(
  "attributes a known tree by attempt across resets, late receipts and ownership changes",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const file = path.join(yield* fs.makeTempDirectoryScoped(), "fixture.sqlite");
      yield* runMigrations().pipe(Effect.provide(NodeSqliteClient.layer({ filename: file })));
      using db = new NodeSqlite.DatabaseSync(file);
      seed(db);
      const read = () => taskUsage(file, manifest);
      const initial = read();
      assert.lengthOf(initial.tasks, 2);
      assert.deepEqual(initial.allocated, { allocatedTurns: 2, inputTokens: 20, outputTokens: 8 });
      assert.deepEqual(initial.tasks[0]?.allocated, initial.allocated);
      assert.isNull(initial.tasks[1]?.allocated);
      assert.equal(initial.tasks[0]?.turns.find((t) => t.turnId === "t1")?.reason, "retry");
      assert.equal(
        initial.tasks[0]?.turns.find((t) => t.turnId === "t5")?.unallocatedReason,
        "native_or_other",
      );
      assert.isNull(initial.credits);
      assert.isNull(initial.providerQuota);
      assert.equal(initial.tasks[0]?.turns.find((t) => t.turnId === "t1")?.elapsedMs, 2000);
      assert.equal(initial.tasks[1]?.turns[0]?.unallocatedReason, "incomplete_usage");
      const late = db.prepare(
        "UPDATE orchestration_v2_projection_provider_turns SET payload_json=? WHERE provider_turn_id='t2'",
      );
      for (let i = 0; i < 2; i++) late.run(JSON.stringify({ turnTokenUsage: counts }));
      assert.equal(read().allocated?.inputTokens, 30);
      db.exec(
        "INSERT INTO orchestration_v2_projection_messages(message_id,thread_id,run_id,role,streaming,created_at,updated_at,payload_json) VALUES ('steer','other','leaf','user',0,'now','now','{}')",
      );
      assert.equal(read().tasks[1]?.reason, "shared_input");
      assert.equal(read().allocated?.inputTokens, 20);
      db.exec("DELETE FROM orchestration_v2_projection_messages WHERE message_id='steer'");
      assert.equal(
        taskUsage(file, { ...manifest, window: { fromMs: 10000, untilMs: 20000 } }).allocated
          ?.inputTokens,
        10,
      );
      db.exec(
        "UPDATE orchestration_v2_projection_provider_turns SET payload_json=json_set(payload_json,'$.nativeTurnRef.nativeId','ref0') WHERE provider_turn_id='t1'",
      );
      assert.equal(read().allocated?.inputTokens, 10);
      db.exec(
        "UPDATE orchestration_v2_projection_subagents SET thread_id='new-owner' WHERE subagent_id='two'",
      );
      assert.equal(read().tasks[1]?.reason, "owner_mismatch");
      assert.isNull(read().allocated);
      assert.equal(
        taskUsage(file, { targets: [{ ...child, ownerThreadId: "new-owner" }] }).tasks[0]?.reason,
        "unverified_owner",
      );
      db.exec("UPDATE orchestration_v2_projection_context_transfers SET type='fork'");
      assert.equal(read().tasks[0]?.reason, "unverified_lineage");
      db.exec(
        "UPDATE orchestration_v2_projection_subagents SET thread_id='worker',child_thread_id=NULL WHERE subagent_id='two'",
      );
      assert.equal(read().tasks[1]?.reason, "remote_or_missing_child");
    }).pipe(Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layerDigest))),
);
