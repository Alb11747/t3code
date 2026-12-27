import { TurnTokenUsage } from "@t3tools/contracts/providerRuntime";
import type { ThreadUsage } from "@t3tools/contracts/threadUsage.fork";
import { UsageReadError } from "@t3tools/contracts/usage";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";
import { REMOTE_DELEGATED_TASK_CONDITION } from "../orchestration-v2/remoteDelegatedTask.ts";
import { lookupRate, type RateTable, type TokenRates } from "./usagePricing.ts";
import { priceStoredTurn } from "./threadPricing.fork.ts";

const decode = Schema.decodeUnknownOption(Schema.fromJsonString(TurnTokenUsage));
const empty = () => ({
  input: 0,
  output: 0,
  cached: 0,
  written: 0,
  reasoning: 0,
  measured: 0,
  missing: 0,
  partial: 0,
  usd: 0,
  priced: 0,
  points: 0,
  calibrated: 0,
  otherInput: 0,
  otherOutput: 0,
  unknownInput: false,
  unknownOutput: false,
  unknownOther: false,
  unknownCache: false,
});
type Counts = ReturnType<typeof empty>;
type Member = {
  id: string;
  parent: string | null;
  title: string | null;
  relationship: string | null;
};
type Receipt = {
  id: string;
  driver: string;
  instance: string;
  nativeThread: string | null;
  nativeTurn: string | null;
  requested: string | null;
  usage: string | null;
  cursor: number;
};

// CLIProxyQuotaRouter proxy_accounting.price and usage_cost.api_charge, Dec 27 2026.
// USD per million at standard speed. The Pro fit is $11.30 per weekly percentage point.
// Never extrapolate the fit to new prices, other models or actual account debits.
function weeklyPoints(model: string, rate: TokenRates, usd: number) {
  const astra = model === "gpt-6.3-astra";
  if (!astra && model !== "gpt-6.2-sol") return null;
  if (
    rate.inputCostPerToken !== (astra ? 8 : 2) / 1e6 ||
    rate.cacheReadCostPerToken !== (astra ? 4e-7 : 1e-7) ||
    rate.outputCostPerToken !== (astra ? 40 : 10) / 1e6
  )
    return null;
  return (usd * (astra ? 0.5 : 1)) / 11.3;
}

export function subtree(root: Member, family: readonly Member[]) {
  const byParent = new Map<string, Member[]>();
  for (const member of family) {
    if (member.relationship !== "subagent" || !member.parent) continue;
    const list = byParent.get(member.parent) ?? [];
    list.push(member);
    byParent.set(member.parent, list);
  }
  const selected = new Map([[root.id, root]]);
  for (const id of selected.keys()) {
    for (const child of byParent.get(id) ?? []) selected.set(child.id, child);
  }
  return selected;
}

export function accumulator(root: string, rates: RateTable | null) {
  const turns = new Map<
    string,
    { thread: string; row: Receipt; usage: TurnTokenUsage | undefined }
  >();
  function add(thread: string, row: Receipt) {
    const decoded = decode(row.usage);
    const usage = decoded._tag === "Some" ? decoded.value : undefined;
    if (usage?.localCommand) return;
    const key =
      row.nativeThread && row.nativeTurn
        ? JSON.stringify([row.instance, row.nativeThread, row.nativeTurn])
        : row.id;
    const previous = turns.get(key);
    if (
      previous &&
      (previous.usage?.usageStatus === "complete" ||
        (usage?.usageStatus !== "complete" && previous.usage?.usageStatus === "partial"))
    )
      return;
    turns.set(key, { thread, row, usage });
  }
  function finish(
    members: ReadonlyMap<string, Member>,
    remote: number,
    truncated: boolean,
  ): ThreadUsage {
    const self = empty(),
      descendants = empty(),
      total = empty();
    const models = new Map<string, Counts>();
    const children = new Map<string, Counts>();
    for (const id of members.keys()) if (id !== root) children.set(id, empty());
    for (const { thread, row, usage } of turns.values()) {
      const model = usage?.models?.length === 1 ? usage.models[0] : undefined;
      const name =
        model ??
        (usage?.models?.length
          ? "Mixed models"
          : row.requested
            ? row.requested + " (requested)"
            : "Unknown model");
      const label = row.instance + " · " + name;
      const group = models.get(label) ?? empty();
      models.set(label, group);
      const child = children.get(thread);
      const input = usage?.inputTokens ?? 0,
        output = usage?.outputTokens ?? 0;
      const rate = rates && model ? lookupRate(rates, model) : null;
      const usd =
        rate &&
        usage &&
        usage.cachedInputTokens !== undefined &&
        usage.inputTokens !== undefined &&
        usage.outputTokens !== undefined
          ? priceStoredTurn(rate, input, output, usage)
          : null;
      const points =
        row.driver === "codex" && rate && model && usd !== null
          ? weeklyPoints(
              model,
              rate,
              priceStoredTurn(rate, input, output, { cachedInputTokens: usage?.cachedInputTokens }),
            )
          : null;
      for (const counts of child ? [child, descendants, total, group] : [self, total, group]) {
        if (row.driver === "claudeAgent" && !usage?.otherUsage) counts.unknownOther = true;
        if (
          !usage ||
          usage.usageStatus === "unavailable" ||
          (usage.inputTokens === undefined && usage.outputTokens === undefined)
        ) {
          counts.missing++;
          continue;
        }
        counts.measured++;
        if (
          usage.usageStatus !== "complete" ||
          (usage.hasSubagents && row.driver !== "codex" && row.driver !== "claudeAgent")
        )
          counts.partial++;
        counts.unknownInput ||= usage.inputTokens === undefined;
        counts.unknownOutput ||= usage.outputTokens === undefined;
        counts.input += input;
        counts.output += output;
        counts.unknownCache ||= usage.cachedInputTokens === undefined;
        counts.cached += usage.cachedInputTokens ?? 0;
        counts.written += usage.cacheCreationTokens ?? 0;
        counts.reasoning += usage.reasoningTokens ?? 0;
        if (row.driver === "claudeAgent") {
          counts.otherInput += usage.otherUsage?.inputTokens ?? 0;
          counts.otherOutput += usage.otherUsage?.outputTokens ?? 0;
        }
        if (usd !== null) {
          counts.usd += usd;
          counts.priced += input + output;
        }
        if (points !== null) {
          counts.points += points;
          counts.calibrated += input + output;
        }
      }
    }
    const largest = (rows: Map<string, Counts>) =>
      [...rows]
        .sort(([, a], [, b]) => b.input + b.output - a.input - a.output)
        .slice(0, 20)
        .map(([id, counts]) => ({
          id,
          label: (rows === children ? (members.get(id)?.title ?? "Deleted subagent") : id).slice(
            0,
            160,
          ),
          counts,
        }));
    return {
      self,
      descendants,
      total,
      models: largest(models),
      children: largest(children),
      childCount: children.size,
      deletedWithoutReceipts: [...children].filter(
        ([id, c]) => members.get(id)?.title === null && !c.measured && !c.missing,
      ).length,
      remote,
      truncated,
    };
  }
  return { add, finish };
}

const failed = () =>
  new UsageReadError({ reason: "scanFailed", detail: "Thread usage unavailable." });

export function makeThreadUsageReader(
  sql: SqlClient.SqlClient,
  readRates: Effect.Effect<RateTable | null>,
) {
  const read = Effect.fn("ThreadUsage.read")(function* (thread: string) {
    const [root] = yield* sql<Member & { familyId: string | null }>`
      SELECT thread_id AS id,title,NULL AS parent,NULL AS relationship,json_extract(payload_json,'$.lineage.rootThreadId') AS familyId
      FROM orchestration_v2_projection_threads WHERE thread_id=${thread} AND deleted_at IS NULL`;
    if (!root) return yield* failed();
    const family = yield* sql<Member>`
      SELECT thread_id AS id,CASE WHEN deleted_at IS NULL THEN title END AS title,
        json_extract(payload_json,'$.lineage.parentThreadId') AS parent,
        json_extract(payload_json,'$.lineage.relationshipToParent') AS relationship
      FROM orchestration_v2_projection_threads INDEXED BY orchestration_v2_projection_threads_root_thread_idx
      WHERE CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.lineage.rootThreadId') END = ${root.familyId ?? thread}
      LIMIT 5001`;
    const members = subtree(root, family.slice(0, 5000));
    const summary = accumulator(thread, yield* readRates);
    let remote = 0,
      remaining = 50000,
      edges = 20000;
    let truncated = family.length > 5000;
    for (const id of members.keys()) {
      if (!remaining) {
        truncated = true;
        break;
      }
      if (edges) {
        const [tasks] = yield* sql<{ scanned: number; remote: number }>`
          SELECT count(*) AS scanned, count(*) FILTER (WHERE ${sql.literal(REMOTE_DELEGATED_TASK_CONDITION)}) AS remote
          FROM (SELECT origin,child_thread_id,payload_json FROM orchestration_v2_projection_subagents
            WHERE thread_id=${id} LIMIT ${edges})`;
        edges -= tasks?.scanned ?? 0;
        remote += tasks?.remote ?? 0;
        if (!edges) truncated = true;
      }
      // Page by indexed rowid. Dedupe across pages and threads before grouping so a late
      // complete receipt can replace a partial one even when the rows belong to different runs.
      let cursor = 0;
      while (remaining > 0) {
        const limit = Math.min(250, remaining);
        const rows = yield* sql<Receipt>`
          SELECT t.rowid AS cursor,t.provider_turn_id AS id,coalesce(p.driver,p.provider,'unknown') AS driver,
            coalesce(p.provider_instance_id,p.provider,'unknown') AS instance,
            coalesce(CASE WHEN json_valid(t.payload_json) AND json_extract(t.payload_json,'$.nativeThreadRef.strength')='strong'
              THEN json_extract(t.payload_json,'$.nativeThreadRef.nativeId') END,
              CASE WHEN json_valid(a.payload_json) THEN json_extract(a.payload_json,'$.nativeThreadId') END) AS nativeThread,
            CASE WHEN json_valid(t.payload_json) AND json_extract(t.payload_json,'$.nativeTurnRef.strength')='strong'
              THEN json_extract(t.payload_json,'$.nativeTurnRef.nativeId') END AS nativeTurn,
            CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json,'$.model') END AS requested,
            CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json,'$.turnTokenUsage') END AS usage
          FROM orchestration_v2_projection_provider_turns t INDEXED BY orchestration_v2_projection_provider_turns_thread_idx
          LEFT JOIN orchestration_v2_projection_provider_threads p ON p.provider_thread_id=t.provider_thread_id
          LEFT JOIN orchestration_v2_projection_run_attempts a ON a.attempt_id=t.run_attempt_id
          WHERE t.thread_id=${id} AND t.rowid>${cursor} ORDER BY t.rowid LIMIT ${limit}`;
        for (const row of rows) {
          summary.add(id, row);
          cursor = row.cursor;
        }
        remaining -= rows.length;
        yield* Effect.yieldNow;
        if (rows.length < limit) break;
        if (!remaining) truncated = true;
      }
    }
    return summary.finish(members, remote, truncated);
  });
  return (thread: string) => read(thread).pipe(Effect.mapError(failed));
}
