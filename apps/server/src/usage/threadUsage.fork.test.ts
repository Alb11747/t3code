import { expect, it } from "@effect/vitest";
import { AuthOrchestrationReadScope } from "@t3tools/contracts/auth";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { WS_METHODS, WsRpcGroup } from "@t3tools/contracts/rpc";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as RpcTest from "effect/rpc/RpcTest";
import * as SqlClient from "effect/sql/SqlClient";
import * as RpcAuthorization from "../auth/RpcAuthorization.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import { parseRateTable } from "./usagePricing.ts";
import { accumulator, makeThreadUsageReader, subtree } from "./threadUsage.fork.ts";

const member = (id: string, parent: string | null, relationship = "subagent") => ({
  id,
  parent,
  relationship,
  title: id,
});
const rates = parseRateTable({
  "gpt-6.3-astra": {
    input_cost_per_token: 8e-6,
    output_cost_per_token: 40e-6,
    cache_read_input_token_cost: 4e-7,
  },
});
const usage = {
  usageScope: "main_agent",
  usageStatus: "complete",
  hasSubagents: false,
  inputTokens: 100,
  cachedInputTokens: 20,
  outputTokens: 10,
  reasoningTokens: 3,
  models: ["gpt-6.3-astra"],
};
const row = (id: string, fields: object = {}) => ({
  id,
  instance: "codex",
  driver: "codex",
  nativeThread: "session",
  nativeTurn: id,
  requested: null,
  cursor: 1,
  usage: JSON.stringify({ ...usage, ...fields }),
});

it("sums only the selected subtree, preserving retries and native work without pricing compaction", () => {
  const root = member("selected", "parent");
  const members = subtree(root, [
    member("parent", null),
    member("sibling", "parent"),
    member("fork", "selected", "fork"),
    member("child", "selected"),
    member("native", "child"),
  ]);
  expect([...members.keys()]).toEqual(["selected", "child", "native"]);
  const a = accumulator(root.id, rates);
  a.add(root.id, row("first", { usageStatus: "partial" }));
  a.add(root.id, { ...row("first"), id: "replacement" });
  a.add(root.id, row("retry", { usageStatus: "partial" }));
  a.add(root.id, row("skip", { localCommand: true }));
  a.add("child", {
    ...row("claude", { models: ["unknown"], otherUsage: { inputTokens: 5, outputTokens: 7 } }),
    instance: "other",
    driver: "claudeAgent",
  });
  a.add("native", row("native"));
  a.add("native", { ...row("missing"), usage: null });
  const report = a.finish(members, 1, true);
  expect(report.self).toMatchObject({ input: 200, partial: 1, measured: 2 });
  expect(report.descendants).toMatchObject({
    input: 200,
    otherInput: 5,
    otherOutput: 7,
    missing: 1,
  });
  expect(report.total).toMatchObject({
    input: 400,
    output: 40,
    cached: 80,
    reasoning: 12,
    priced: 330,
    calibrated: 330,
  });
  expect(report.total.usd).toBeCloseTo((3 * (80 * 8 + 20 * 0.4 + 10 * 40)) / 1e6, 10);
  expect(report.total.points).toBeCloseTo((report.total.usd * 0.5) / 11.3, 10);
});

it.effect("reads native turns without attempts on the migrated indexed tables", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const read = makeThreadUsageReader(sql, Effect.succeed(null));
    yield* sql`INSERT INTO orchestration_v2_projection_threads
 (thread_id,project_id,title,default_provider,runtime_mode,interaction_mode,created_at,updated_at,payload_json)
 VALUES ('root','project','Root','codex','default','default','','','{"lineage":{"rootThreadId":"root"}}')`;
    yield* sql`INSERT INTO orchestration_v2_projection_provider_turns
 (provider_turn_id,thread_id,provider_thread_id,node_id,ordinal,status,payload_json)
 VALUES ('turn','root','provider','node',1,'completed',${JSON.stringify({ turnTokenUsage: usage })})`;
    expect((yield* read("root")).total).toMatchObject({
      measured: 1,
      input: 100,
      priced: 0,
      calibrated: 0,
    });
    yield* sql`INSERT INTO orchestration_v2_projection_threads
      (thread_id,project_id,title,default_provider,runtime_mode,interaction_mode,created_at,updated_at,deleted_at,payload_json)
      VALUES ('removed','project','Hidden title','codex','default','default','','','deleted','{"lineage":{"rootThreadId":"root","parentThreadId":"root","relationshipToParent":"subagent"}}'),
      ('empty','project','Also hidden','codex','default','default','','','deleted','{"lineage":{"rootThreadId":"root","parentThreadId":"root","relationshipToParent":"subagent"}}'),
      ('nested','project','Nested','codex','default','default','','',null,'{"lineage":{"rootThreadId":"root","parentThreadId":"removed","relationshipToParent":"subagent"}}')`;
    yield* sql`INSERT INTO orchestration_v2_projection_provider_turns
      (provider_turn_id,thread_id,provider_thread_id,node_id,ordinal,status,payload_json)
      VALUES ('old','removed','old','node',1,'completed',${JSON.stringify({ turnTokenUsage: usage })}),
      ('new','nested','new','node',1,'completed',${JSON.stringify({ turnTokenUsage: usage })})`;
    yield* sql`INSERT INTO orchestration_v2_projection_subagents
      (subagent_id,thread_id,parent_node_id,provider,origin,status,updated_at,payload_json)
      VALUES ('remote','root','node','codex','app_owned','completed','','{"remoteChild":{}}'),
      ('malformed','root','node','codex','app_owned','completed','','{')`;
    const report = yield* read("root");
    expect(report).toMatchObject({
      childCount: 3,
      deletedWithoutReceipts: 1,
      remote: 1,
      total: { input: 300 },
      descendants: { input: 200 },
    });
    expect(report.children.map((child) => child.label).sort()).toEqual([
      "Deleted subagent",
      "Deleted subagent",
      "Nested",
    ]);
    expect(yield* Effect.flip(read("removed"))).toMatchObject({ _tag: "UsageReadError" });
    expect(yield* Effect.flip(read("absent"))).toMatchObject({ _tag: "UsageReadError" });
  }).pipe(Effect.provide(Sqlite.layerMemory)),
);

it.effect("refuses a usage read without thread permission", () =>
  Effect.gen(function* () {
    const tag = WS_METHODS.serverGetThreadUsage;
    const group = WsRpcGroup.omit(
      ...[...WsRpcGroup.requests.keys()].filter(
        (key): key is Exclude<keyof typeof RpcAuthorization.RPC_REQUIRED_SCOPES, typeof tag> =>
          key !== tag,
      ),
    );
    const handlers = group.toLayer({ [tag]: () => Effect.die("unauthorized") });
    const client = yield* RpcTest.makeClient(group).pipe(
      Effect.provide(Layer.merge(handlers, RpcAuthorization.layer([]))),
    );
    expect(yield* Effect.flip(client[tag]({ threadId: ThreadId.make("root") }))).toMatchObject({
      _tag: "EnvironmentAuthorizationError",
      requiredPermission: AuthOrchestrationReadScope,
    });
  }),
);

it("withholds Pro points for changed prices, missing cache counts or mixed models", () => {
  const changed = parseRateTable({
    "gpt-6.3-astra": {
      input_cost_per_token: 8e-6,
      output_cost_per_token: 41e-6,
      cache_read_input_token_cost: 4e-7,
    },
  });
  const a = accumulator("root", changed);
  a.add("root", row("changed"));
  a.add("root", row("mixed", { models: ["gpt-6.3-astra", "other"] }));
  a.add(
    "root",
    row("unknown", {
      cachedInputTokens: undefined,
      usageStatus: "partial",
      outputTokens: undefined,
    }),
  );
  expect(a.finish(new Map(), 0, false).total).toMatchObject({
    priced: 110,
    calibrated: 0,
    unknownCache: true,
    unknownOutput: true,
    partial: 1,
  });
});

it("prices cache writes at their API premium but treats them as standard input for Pro points", () => {
  const premium = parseRateTable({
    "gpt-6.3-astra": {
      input_cost_per_token: 8e-6,
      output_cost_per_token: 40e-6,
      cache_read_input_token_cost: 4e-7,
      cache_creation_input_token_cost: 16e-6,
    },
  });
  const a = accumulator("root", premium);
  a.add("root", row("write", { cacheCreationTokens: 40 }));
  const c = a.finish(new Map(), 0, false).total;
  expect(c.usd).toBeCloseTo((40 * 8 + 40 * 16 + 20 * 0.4 + 10 * 40) / 1e6, 10);
  expect(c.points).toBeCloseTo((((80 * 8 + 20 * 0.4 + 10 * 40) / 1e6) * 0.5) / 11.3, 10);
});
