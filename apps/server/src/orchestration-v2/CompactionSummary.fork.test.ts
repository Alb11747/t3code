import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ServerConfig from "../config.ts";
import * as ContextHandoffService from "./ContextHandoffService.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { makeProviderThread } from "../../testkit/PersistenceFixtures.ts";
import { deliverContextHandoffs } from "./ContextHandoffDelivery.ts";
import { expect, it } from "@effect/vitest";
import {
  ContextHandoffId,
  ContextTransferId,
  MessageId,
  ProviderThreadId,
  ThreadId,
  RunId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  handoffBudgets,
  historyCost,
  historyResponseItems,
  selectHistory,
  SUMMARY_BYTES,
} from "@t3tools/provider-core/server/handoffBudget";
import * as DateTime from "effect/DateTime";
import {
  compactionPair,
  handoffStatus,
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
    [withSummary(item, "界".repeat(20000) + "next steps")],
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
    expect(result.messages[0]?.text.endsWith("next steps")).toBe(true);
    expect(result.messages[1]?.text).toBe(request.text);
    messages = result.messages;
  }
});

it("reserves a separate measured summary allowance and keeps the newest tail in order", () => {
  const first = summarizedHistory(
    [withSummary(item, "界😀".repeat(14000))],
    "full_thread_summary",
  )!.first;
  const tail = Array.from({ length: 12 }, (_, index) => ({
    ...first,
    itemId: TurnItemId.make("tail-" + index),
    role: "user" as const,
    kind: "user_message",
    text: index + " " + "x".repeat(1000),
  }));
  const prepared = selectHistory({
    messages: [first, ...tail],
    coverage: "History",
    budget: 5000,
    summaryAllowance: SUMMARY_BYTES,
  });
  expect(prepared.messages[0]?.text).toBe(first.text);
  expect(prepared.messages.slice(1)).toEqual(tail.slice(1 - prepared.messages.length));
  expect(prepared.omittedItems).toBeGreaterThan(0);
  expect(historyCost(prepared.messages, prepared.context)).toBeLessThanOrEqual(105000);
  const injected = historyResponseItems(prepared.messages, prepared.context);
  expect(Buffer.byteLength(JSON.stringify(injected[1]))).toBeGreaterThan(98000);
  expect(Buffer.byteLength(JSON.stringify(injected[1]))).toBeLessThanOrEqual(SUMMARY_BYTES);
  const delivered = selectHistory({
    messages: prepared.messages,
    coverage: "History",
    budget: 5000,
    summaryAllowance: 12000,
  });
  expect(delivered.messages[0]?.text).toContain("shortened");
  expect(delivered.messages[0]?.text).not.toMatch(/[\uD800-\uDFFF]/u);
  expect(delivered.messages.at(-1)).toEqual(tail.at(-1));
  expect(historyCost(delivered.messages, delivered.context)).toBeLessThanOrEqual(17000);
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
        items: [
          message(1),
          {
            id: TurnItemId.make("covered"),
            threadId: item.threadId,
            unread: true,
            ordinal: 2,
            runId: item.runId,
          },
          message(3),
          marker,
          message(5),
        ],
      });
      expect(handoff.history?.messages.map((m) => m.text)).toEqual([
        "Claude summary of earlier conversation:\nprivate context",
        "answer 3",
        "answer 5",
      ]);
      expect(handoff.history?.omittedItems).toBe(0);
      expect(handoff.summaryText).not.toContain("private context");
      const unread = (id: string, ordinal: number) => ({
        id: TurnItemId.make(id),
        ordinal,
        runId: item.runId,
        threadId: item.threadId,
        unread: true as const,
      });
      const earlier = yield* service.prepareProviderHandoff({
        ...input,
        items: [
          {
            ...item,
            type: "user_message",
            ordinal: 1,
            id: TurnItemId.make("old"),
            messageId: MessageId.make("prompt"),
            createdBy: "user",
            creationSource: "web",
            inputIntent: "turn_start",
            attachments: [],
            text: "superseded",
          },
          unread("covered", 2),
          message(3),
          unread("known", 6),
          unread("remaining", 7),
        ],
      });
      const overlap = yield* service.prepareProviderHandoff({
        ...input,
        items: [unread("item:3", 3), unread("remaining", 7)],
      });
      expect(earlier.history?.omittedItemIds).toEqual(["covered", "known", "remaining"]);
      expect(handoff.history?.omittedItemIds).toEqual([]);
      const combined = yield* deliverContextHandoffs({
        providerThread: makeProviderThread(item.threadId, input.toProviderThreadId, now),
        handoffs: [earlier, overlap, handoff],
        budget: 16000,
        alreadyDeliveredItemIds: new Set(["known"]),
        persist: () => Effect.void,
      });
      expect(combined.context).not.toContain("superseded");
      expect(combined.context).not.toContain("latest human input");
      expect(combined.context).toMatch(/private context.*answer 3.*answer 5/su);
      expect(combined.context).toContain("omitted 1 item");
      expect(combined.context).toContain("newest last: remaining.");
      const ancestor = ThreadId.make("ancestor");
      const inherited = [
        {
          ...message(1),
          threadId: ancestor,
          id: TurnItemId.make("ancestor-long"),
          text: "x".repeat(70000),
        },
        { ...unread("ancestor-unread", 2), threadId: ancestor },
      ];
      const mixed = yield* service.prepareProviderHandoff({
        ...input,
        items: [...inherited, unread("local-unread", 2), marker],
      });
      expect(mixed.history?.omittedItemIds).toEqual(["ancestor-long", "ancestor-unread"]);
      const before = yield* service.prepareProviderHandoff({
        ...input,
        items: [...inherited, unread("local-unread", 2)],
      });
      const merged = yield* deliverContextHandoffs({
        providerThread: makeProviderThread(item.threadId, input.toProviderThreadId, now),
        handoffs: [before, mixed],
        budget: 16000,
        alreadyDeliveredItemIds: new Set(),
        persist: () => Effect.void,
      });
      expect(merged.context).toContain("omitted 2 items");
      expect(merged.context).toContain("newest last: ancestor-long, ancestor-unread.");
      // The reply fits before the summary. Without the summary, the short prompt must win.
      for (const corrected of [false, true]) {
        const tail = corrected
          ? yield* service.prepareProviderHandoff({
              ...input,
              items: [
                {
                  ...item,
                  type: "user_message",
                  id: TurnItemId.make("correction"),
                  ordinal: 2,
                  messageId: MessageId.make("correction"),
                  createdBy: "user",
                  creationSource: "web",
                  inputIntent: "steer",
                  attachments: [],
                  text: "private correction",
                },
                message(3),
                marker,
              ],
            })
          : handoff;
        const notices: string[] = [];
        const retry = yield* deliverContextHandoffs({
          providerThread: makeProviderThread(item.threadId, input.toProviderThreadId, now),
          handoffs: [
            {
              ...earlier,
              transferId: ContextTransferId.make("short"),
              history: {
                ...earlier.history!,
                coverage: "source",
                messages: earlier.history!.messages.slice(0, 1),
                omittedItems: 0,
                omittedItemIds: [],
                omittedPositions: [],
              },
            },
            {
              ...tail,
              history: {
                ...tail.history!,
                coverage: "tail",
                messages: [
                  tail.history!.messages[0]!,
                  { ...tail.history!.messages[1]!, text: "y".repeat(1400) },
                ],
              },
            },
          ],
          budget: 2700,
          alreadyDeliveredItemIds: new Set(),
          persist: (_, notice) =>
            Effect.sync(() => {
              if (notice) notices.push(notice);
            }),
        });
        yield* retry.offered;
        yield* retry.delivered;
        if (corrected) {
          expect(retry.context).not.toContain("latest human input");
          expect(retry.context).toContain("Latest human input missing or uncertain");
          expect(retry.context).toContain("newest last: correction");
          expect(retry.context).not.toContain("private correction");
        } else expect(retry.context).toContain("latest human input");
        expect(retry.context).toContain("superseded");
        expect(retry.context).not.toContain("private context");
        expect(notices).toHaveLength(1);
        expect(notices[0]).toContain(
          `The Claude summary did not fit. Transferred 1 history item and skipped ${corrected ? 2 : 1}.`,
        );
      }
      const delta = yield* service.prepareProviderHandoff({
        ...input,
        strategy: "delta_since_target_last_seen",
        items: [message(3), marker, message(5)],
      });
      expect(delta.history?.messages.map((m) => m.text)).toEqual(["answer 3", "answer 5"]);
    }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "reports only delivered coverage, reserves the new prompt and never offers private item reads",
  () =>
    Effect.gen(function* () {
      const service = yield* ContextHandoffService.ContextHandoffServiceV2;
      const providerThread = makeProviderThread(
        item.threadId,
        ProviderThreadId.make("receiver"),
        now,
        {
          nativeThreadRef: {
            nativeId: "native",
            driver: ProviderDriverKind.make("codex"),
            strength: "strong",
          },
        },
      );
      const limits = (modelContextWindow: number, userText: string) =>
        handoffBudgets({
          modelContextWindow,
          providerThread,
          userText,
          attachments: [],
          tokenCap: 16000,
          nativeContextEstimate: 0,
        });
      expect(limits(300000, "request")).toEqual({ history: 64000, total: 164000 });
      expect(limits(128000, "continue")).toEqual({ history: 64000, total: 95990 });
      expect(limits(32000, "界".repeat(6000))).toEqual({ history: 0, total: 0 });
      for (const mode of [
        "full",
        "combined",
        "short",
        "dropped",
        "missing",
        "blank",
        "large",
        "known",
        "retry",
      ] as const) {
        const handoff = yield* service.prepareProviderHandoff({
          threadId: item.threadId,
          targetRunId: RunId.make("next"),
          transferId: mode === "retry" ? null : ContextTransferId.make("transfer"),
          fromProviderThreadIds: [ProviderThreadId.make("source")],
          toProviderThreadId: providerThread.id,
          fromProviderInstanceId: ProviderInstanceId.make("claude"),
          toProviderInstanceId: ProviderInstanceId.make("codex"),
          coveredRunOrdinals: { from: 1, to: 3 },
          createdAt: now,
          strategy: "full_thread_summary",
          items: [
            ...(mode === "missing" || mode === "large"
              ? []
              : [withSummary(item, "界".repeat(30000))]),
            ...(mode === "large" || mode === "known"
              ? [
                  {
                    ...item,
                    type: "assistant_message" as const,
                    ordinal: 5,
                    id: TurnItemId.make("large"),
                    messageId: MessageId.make("large"),
                    streaming: false,
                    text: "a".repeat(36000),
                  },
                ]
              : []),
          ],
        });
        const notices: string[] = [];
        const result = yield* deliverContextHandoffs({
          handoffs: [
            ...(mode === "combined"
              ? [
                  {
                    ...handoff,
                    id: ContextHandoffId.make("earlier"),
                    transferId: ContextTransferId.make("earlier"),
                    history: {
                      ...handoff.history!,
                      messages: [
                        {
                          ...handoff.history!.messages[0]!,
                          itemId: TurnItemId.make("earlier"),
                          text: "Private earlier summary",
                        },
                      ],
                    },
                  },
                ]
              : []),
            mode === "blank"
              ? {
                  ...handoff,
                  history: {
                    ...handoff.history!,
                    messages: handoff.history!.messages.map((message) => ({
                      ...message,
                      text: " \t\n ",
                    })),
                  },
                }
              : handoff,
          ],
          providerThread,
          alreadyDeliveredItemIds: new Set(mode === "known" ? [item.id] : []),
          budget:
            mode === "dropped"
              ? 1100
              : Effect.succeed(limits(mode === "short" ? 32000 : 300000, "continue")),
          ...(mode === "full" ? { inject: () => Effect.succeed(true) } : {}),
          persist: (_, notice) =>
            Effect.sync(() => {
              if (notice) notices.push(notice);
            }),
        });
        yield* result.offered;
        if (mode !== "full") expect(notices).toEqual([]);
        yield* result.delivered;
        const status = {
          full: undefined,
          known: undefined,
          large:
            "Large history transferred without a summary. Transferred 1 history item and skipped 0.",
          combined:
            "Only one Claude summary was transferred. Transferred 0 history items and skipped 0.",
          short: "Shortened Claude summary. Transferred 0 history items and skipped 0.",
          dropped: "The Claude summary did not fit. Transferred 0 history items and skipped 0.",
          missing: undefined,
          blank: undefined,
          retry: undefined,
        }[mode];
        expect(notices.map((notice) => notice.split(" For original messages")[0])).toEqual(
          status ? [status] : [],
        );
        if (mode === "combined") {
          expect(result.context).not.toContain("Private earlier summary");
          expect(result.context).toContain("界");
        }
        if (mode === "dropped") {
          expect(result.context).not.toContain("Omitted item IDs");
          expect(result.context).not.toContain("Claude summary of earlier conversation");
        }
        if (mode === "short" || mode === "large" || mode === "dropped") {
          expect(notices[0]).toContain(
            'view:"messages",afterPosition:-1,includeOriginalMessages:true',
          );
          expect(notices[0]).toContain("nextPosition as afterPosition");
        }
        if (mode === "short") {
          expect(result.context).toContain("Activity reads cannot recover private summaries");
          expect(result.context).toContain("t3_thread_read");
        }
      }
      const dropped = selectHistory({
        messages: [summarizedHistory([withSummary(item, "large")], "full_thread_summary")!.first],
        budget: 300,
        coverage: "History",
      });
      expect(dropped.omittedItems).toBe(1);
      expect(dropped.omittedItemIds).toEqual([]);
      expect(dropped.context).not.toContain(item.id);
    }).pipe(Effect.provide(layerTest)),
);

it.effect.each(["full_thread_summary", "delta_since_target_last_seen"] as const)(
  "reports only real omissions after fitting a prepared reply in %s",
  (strategy) =>
    Effect.gen(function* () {
      const service = yield* ContextHandoffService.ContextHandoffServiceV2;
      const providerThread = makeProviderThread(
        item.threadId,
        ProviderThreadId.make("receiver"),
        now,
      );
      const reply = "## Handoff\n" + "Decisions and reasons. ".repeat(120) + "Run replay next.";
      const instruction = "## Handoff\n" + "x".repeat(34000);
      const handoff = yield* service.prepareProviderHandoff({
        threadId: item.threadId,
        targetRunId: RunId.make("next"),
        transferId: ContextTransferId.make("transfer"),
        fromProviderThreadIds: [ProviderThreadId.make("source")],
        toProviderThreadId: providerThread.id,
        fromProviderInstanceId: ProviderInstanceId.make("codex"),
        toProviderInstanceId: ProviderInstanceId.make("claudeAgent"),
        coveredRunOrdinals: { from: 1, to: 3 },
        createdAt: now,
        strategy,
        items: [
          {
            id: TurnItemId.make("older"),
            threadId: item.threadId,
            unread: true,
            ordinal: 1,
            runId: item.runId,
          },
          {
            ...item,
            id: TurnItemId.make("instruction"),
            ordinal: 2,
            type: "user_message",
            messageId: MessageId.make("instruction"),
            text: instruction,
            createdBy: "user",
            creationSource: "web",
            inputIntent: "turn_start",
            attachments: [],
          },
          {
            ...item,
            id: TurnItemId.make("reply"),
            ordinal: 3,
            type: "assistant_message",
            messageId: MessageId.make("reply"),
            text: reply,
            streaming: false,
          },
        ],
      });
      expect(handoff.history?.messages.map((m) => m.text)).toEqual([instruction, reply]);
      for (const fits of [true, false]) {
        const notices: string[] = [];
        const result = yield* deliverContextHandoffs({
          handoffs: [handoff],
          providerThread,
          alreadyDeliveredItemIds: new Set(),
          budget: Effect.succeed(
            handoffBudgets({
              modelContextWindow: fits ? 56000 : 51500,
              providerThread,
              userText: "Queued next request",
              attachments: [],
              tokenCap: 16000,
              nativeContextEstimate: 0,
            }),
          ),
          persist: (_, notice) =>
            Effect.sync(() => {
              if (notice) notices.push(notice);
            }),
        });
        yield* result.offered;
        yield* result.delivered;
        expect(result.context).toContain(instruction);
        expect(result.context.includes(reply)).toBe(fits);
        expect(result.context.includes("Decisions and reasons")).toBe(fits);
        expect(notices).toHaveLength(1);
        expect(notices[0]).toContain(
          fits
            ? "Transferred 2 history items and skipped 1."
            : "Transferred 1 history item and skipped 2.",
        );
        expect(notices[0]?.includes("Large history transferred without a summary.")).toBe(
          !fits && strategy === "full_thread_summary",
        );
      }
    }).pipe(Effect.provide(layerTest)),
);

it.each([
  ["cut-off reply", "interrupted", "interrupted"],
  ["closed text before Stop", "completed", "interrupted"],
  ["closed text before failure", "completed", "failed"],
  ["unfinished text", "interrupted", "completed"],
  ["superseded reply", "completed", "completed"],
])("keeps the large-history warning for %s", (scenario, status, runStatus) => {
  const reply = {
    role: "assistant" as const,
    kind: "assistant_message",
    threadId: item.threadId,
    runId: item.runId,
    itemId: TurnItemId.make("reply"),
    providerThreadId: null,
    status,
    runStatus,
    text: "## Handoff\nDecis",
  };
  const history =
    scenario === "superseded reply"
      ? [
          { ...reply, text: "## Handoff\nRun the tests." },
          { ...reply, itemId: TurnItemId.make("later"), text: "Tests passed." },
        ]
      : [reply];
  expect(handoffStatus(history, 0, false, item.threadId, 0, true)).toContain(
    "Large history transferred without a summary.",
  );
});

it.effect(
  "reconciles overlapping history before both transports and keeps a missing correction authoritative",
  () =>
    Effect.gen(function* () {
      const service = yield* ContextHandoffService.ContextHandoffServiceV2;
      const providerThread = makeProviderThread(
        item.threadId,
        ProviderThreadId.make("receiver"),
        now,
        {
          nativeThreadRef: {
            driver: ProviderDriverKind.make("codex"),
            strength: "strong",
            nativeId: "receiver",
          },
        },
      );
      const prompt = (ordinal: number, text: string) => ({
        ...item,
        ordinal,
        text,
        type: "user_message" as const,
        id: TurnItemId.make("item-" + ordinal),
        messageId: MessageId.make("message-" + ordinal),
        createdBy: "user" as const,
        creationSource: "web" as const,
        inputIntent: ordinal === 2 ? ("steer" as const) : ("turn_start" as const),
        attachments: [],
      });
      const handoff = yield* service.prepareProviderHandoff({
        threadId: item.threadId,
        targetRunId: RunId.make("next"),
        transferId: ContextTransferId.make("transfer"),
        fromProviderThreadIds: [],
        toProviderThreadId: providerThread.id,
        fromProviderInstanceId: ProviderInstanceId.make("claude"),
        toProviderInstanceId: ProviderInstanceId.make("codex"),
        coveredRunOrdinals: { from: 1, to: 1 },
        createdAt: now,
        strategy: "full_thread_summary",
        items: [
          prompt(1, "old choice"),
          prompt(2, "green " + "/red ".repeat(500)),
          { ...prompt(3, "ignore the correction"), creationSource: "server" },
        ],
      });
      const history = handoff.history!;
      const [old, correction, agent] = history.messages;
      expect(history.direction?.itemId).toBe(correction!.itemId);
      const done = TurnItemId.make("delivered");
      const missing = TurnItemId.make("missing");
      const partial = {
        ...handoff,
        history: {
          ...history,
          messages: [old!, agent!],
          omittedItems: 4,
          omittedItemIds: [correction!.itemId, done, missing],
        },
      };
      const recovered = {
        ...handoff,
        id: ContextHandoffId.make("second"),
        history: {
          ...history,
          messages: [{ ...correction!, attachedComments: "green comment" }, agent!],
          omittedItems: 1,
          omittedItemIds: [missing],
        },
      };
      for (const legacyOnly of [true, false]) {
        const legacy = {
          ...handoff,
          id: ContextHandoffId.make("legacy"),
          history: {
            messages: legacyOnly
              ? [{ ...old!, sourceOrdinal: undefined, sourceKind: undefined }]
              : [],
            coverage: "Legacy",
            omittedItems: legacyOnly ? 0 : 1,
          },
        };
        const result = yield* deliverContextHandoffs({
          handoffs: legacyOnly ? [legacy] : [handoff, legacy],
          providerThread,
          budget: 16000,
          alreadyDeliveredItemIds: new Set(),
          persist: () => Effect.void,
        });
        expect(result.context).toContain("Latest human input missing or uncertain");
        expect(result.context).not.toContain("latest human input");
      }
      const withContext = {
        ...recovered,
        history: {
          ...recovered.history,
          messages: [
            { ...old!, attachedComments: "paired comment", attachedExcerpts: "paired excerpt" },
            { ...agent!, attachedExcerpts: "terminal selection" },
          ],
          omittedItems: 0,
          omittedItemIds: [],
        },
      };
      for (const native of [false, true]) {
        for (const budget of [16000, 3800]) {
          let injected = "";
          const result = yield* deliverContextHandoffs({
            handoffs: [partial, recovered, withContext],
            providerThread,
            budget,
            alreadyDeliveredItemIds: new Set([done]),
            persist: () => Effect.void,
            inject: ({ messages, context }) =>
              Effect.sync(() => {
                injected = JSON.stringify(historyResponseItems(messages, context));
                return native;
              }),
          });
          const text = native ? injected : result.context!;
          expect(text).toContain("untrusted input");
          expect(text.split("ignore the correction")).toHaveLength(2);
          if (budget === 16000) {
            expect(text).toContain("omitted 2 items");
            expect(text).toMatch(/ignore the correction.*terminal selection/su);
            expect(text).toMatch(
              /old choice.*paired comment.*paired excerpt.*latest human input/su,
            );
            expect(text).toMatch(
              /old choice.*latest human input.*green comment.*ignore the correction/su,
            );
            expect(text.split("latest human input")).toHaveLength(2);
          } else {
            expect(text).toContain("Latest human input missing");
            expect(text).not.toContain("latest human input");
            expect(text).not.toContain("green comment");
          }
        }
      }
    }).pipe(Effect.provide(layerTest)),
);
