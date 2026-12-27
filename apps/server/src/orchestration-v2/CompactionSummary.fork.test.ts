import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ServerConfig from "../config.ts";
import * as ContextHandoffService from "./ContextHandoffService.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { expect, it } from "@effect/vitest";
import {
  MessageId,
  ProviderThreadId,
  ThreadId,
  RunId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { historyCost, selectHistory } from "@t3tools/provider-core/server/handoffBudget";
import * as DateTime from "effect/DateTime";
import {
  compactionPair,
  preparedSummary,
  summarizedHistory,
  withSummary,
} from "./CompactionSummary.fork.ts";

const now = DateTime.makeUnsafe(0);
const item = {
  type: "compaction",
  driver: ProviderDriverKind.make("claudeAgent"),
  threadId: ThreadId.make("thread"),
  id: TurnItemId.make("compact"),
  runId: RunId.make("run"),
  nodeId: null,
  providerThreadId: null,
  providerTurnId: null,
  nativeItemRef: null,
  parentItemId: null,
  ordinal: 4,
  status: "completed",
  title: null,
  startedAt: now,
  completedAt: now,
  updatedAt: now,
} as const;
const hook = {
  hook_event_name: "PostCompact",
  trigger: "manual",
  compact_summary: "earlier context",
  session_id: "main",
  transcript_path: "",
  cwd: "",
} as const;

it.each(["hook", "boundary"])("joins a main-thread compaction with %s first", (first) => {
  const pair = compactionPair();
  expect(pair.hook({ ...hook, agent_id: "child" }, "main")).toBeUndefined();
  expect(pair.hook(hook, "other")).toBeUndefined();
  if (first === "hook") pair.hook(hook, "main");
  const boundary = pair.boundary(item, false, "manual");
  const result = first === "hook" ? boundary : pair.hook(hook, "main")!;
  expect(summarizedHistory([result], "full_thread_summary")?.first.text).toContain(
    hook.compact_summary,
  );
  expect(JSON.stringify(result)).not.toContain(hook.compact_summary);
  expect(pair.hook(hook, "main")).toBeUndefined();
});

it("does not attach a late hook to the next compaction", () => {
  const pair = compactionPair();
  pair.boundary(item, false, "manual");
  pair.begin();
  pair.hook(hook, "main");
  const next = pair.boundary({ ...item, id: TurnItemId.make("second") }, false, "manual");
  expect(summarizedHistory([next], "full_thread_summary")).toBeUndefined();
});

it("only uses a successful private summary and respects a prepared cut", () => {
  const text = preparedSummary([
    { subtype: "compact_boundary" },
    { isCompactSummary: true, message: { content: "copy" } },
  ]);
  const copy = withSummary(item, text?.text, 2);
  expect(summarizedHistory([copy], "full_thread_summary")?.through).toBe(2);
  expect(summarizedHistory([copy], "delta_since_target_last_seen")).toBeUndefined();
  expect(
    summarizedHistory([{ ...copy, status: "failed", summary: "failed" }], "full_thread_summary"),
  ).toBeUndefined();
  expect(
    summarizedHistory([{ ...item, summary: "Nothing to compact yet" }], "full_thread_summary"),
  ).toBeUndefined();
});

it("keeps the summary marker and the latest instruction through a second trim", () => {
  const first = summarizedHistory(
    [withSummary(item, "界".repeat(20000))],
    "full_thread_summary",
  )!.first;
  const request = {
    ...first,
    itemId: TurnItemId.make("next"),
    role: "user" as const,
    kind: "user_message",
    text: "Keep working",
  };
  let messages = [first, request];
  for (const budget of [8000, 2000]) {
    const result = selectHistory({ messages, coverage: "History", budget });
    expect(historyCost(result.messages, result.context)).toBeLessThanOrEqual(budget);
    expect(result.messages[0]?.text).toContain("Claude summary");
    expect(result.messages[0]?.text).toContain("shortened");
    expect(result.messages[1]?.text).toBe(request.text);
    messages = result.messages;
  }
});

const layerTest = ContextHandoffService.layer.pipe(
  Layer.provide(IdAllocator.layer),
  Layer.provide(NodeCrypto.layerSecureRandom),
  Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-summary-" })),
  Layer.provide(NodeServices.layer),
);

it.effect(
  "keeps messages between preparation and adoption and excludes the private text from the timeline",
  () =>
    Effect.gen(function* () {
      const service = yield* ContextHandoffService.ContextHandoffServiceV2;
      const message = (ordinal: number) => ({
        ...item,
        id: TurnItemId.make("item:" + ordinal),
        ordinal,
        type: "assistant_message" as const,
        streaming: false,
        messageId: MessageId.make("message:" + ordinal),
        text: "answer " + ordinal,
      });
      const input = {
        threadId: item.threadId,
        targetRunId: RunId.make("next"),
        transferId: null,
        fromProviderThreadIds: [ProviderThreadId.make("source")],
        toProviderThreadId: ProviderThreadId.make("destination"),
        fromProviderInstanceId: ProviderInstanceId.make("claude"),
        toProviderInstanceId: ProviderInstanceId.make("codex"),
        coveredRunOrdinals: { from: 1, to: 3 },
        createdAt: now,
        strategy: "full_thread_summary" as const,
      };
      const marker = withSummary(item, "private context", 2);
      const handoff = yield* service.prepareProviderHandoff({
        ...input,
        items: [message(1), message(3), marker, message(5)],
      });
      expect(handoff.history?.messages.map((m) => m.text)).toEqual([
        "Claude summary of earlier conversation:\nprivate context",
        "answer 3",
        "answer 5",
      ]);
      expect(handoff.summaryText).not.toContain("private context");
      const delta = yield* service.prepareProviderHandoff({
        ...input,
        strategy: "delta_since_target_last_seen",
        items: [message(3), marker, message(5)],
      });
      expect(delta.history?.messages.map((m) => m.text)).toEqual(["answer 3", "answer 5"]);
    }).pipe(Effect.provide(layerTest)),
);
