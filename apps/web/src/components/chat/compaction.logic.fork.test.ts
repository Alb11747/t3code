import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ProviderThreadId, ThreadId, NodeId, RunId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ProviderThread } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";
import { shouldOfferResumeCompaction } from "@t3tools/client-runtime/state/context-window";
import {
  resolveResumeCompactionProviderThread,
  resumeCompactionTokensForSelection,
} from "./compaction.logic";

describe("resume compaction", () => {
  const instanceId = ProviderInstanceId.make("claude-primary");
  const providerThreadId = ProviderThreadId.make("claude-conversation");
  const recommendation = {
    usedTokens: 120_000,
    providerInstanceId: instanceId,
    providerThreadId,
    sourceUpdatedAt: 0,
  };
  const selection = {
    resumeCompaction: recommendation,
    selectedProvider: ProviderDriverKind.make("claudeAgent"),
    selectedInstanceId: instanceId,
  };

  it("uses the latest root conversation belonging to the destination instance", () => {
    const threadId = ThreadId.make("thread");
    const at = DateTime.makeUnsafe("2026-10-26T17:00:00.000Z");
    const source: OrchestrationV2ProviderThread = {
      id: providerThreadId,
      driver: ProviderDriverKind.make("claudeAgent"),
      providerInstanceId: instanceId,
      providerSessionId: null,
      appThreadId: threadId,
      ownerNodeId: null,
      nativeThreadRef: null,
      nativeConversationHeadRef: null,
      status: "idle",
      firstRunOrdinal: 1,
      lastRunOrdinal: 1,
      handoffIds: [],
      forkedFrom: null,
      pendingBackgroundTasks: [],
      contextUsage: { usedTokens: 250_000 },
      nativeMetadata: null,
      goal: null,
      createdAt: at,
      updatedAt: at,
    };
    const newest = DateTime.makeUnsafe("2026-10-26T19:00:00.000Z");
    const replacement = {
      ...source,
      id: ProviderThreadId.make("replacement"),
      updatedAt: DateTime.makeUnsafe("2026-10-26T18:00:00.000Z"),
    };
    const providerThreads = [
      source,
      replacement,
      {
        ...source,
        id: ProviderThreadId.make("codex"),
        driver: ProviderDriverKind.make("codex"),
        providerInstanceId: ProviderInstanceId.make("codex"),
        firstRunOrdinal: 2,
        lastRunOrdinal: 2,
        updatedAt: newest,
      },
      {
        ...source,
        id: ProviderThreadId.make("child"),
        ownerNodeId: NodeId.make("child-node"),
        updatedAt: newest,
      },
      {
        ...source,
        id: ProviderThreadId.make("other-app-thread"),
        appThreadId: ThreadId.make("other-thread"),
        updatedAt: newest,
      },
    ];
    expect(
      resolveResumeCompactionProviderThread({ providerThreads, runs: [], threadId, instanceId }),
    ).toEqual(replacement);
    const mostRecentlyRun = { ...source, lastRunOrdinal: 2 };
    expect(
      resolveResumeCompactionProviderThread({
        providerThreads: providerThreads.map((thread) =>
          thread === source ? mostRecentlyRun : thread,
        ),
        runs: [],
        threadId,
        instanceId,
      }),
    ).toEqual(mostRecentlyRun);
    expect(
      resolveResumeCompactionProviderThread({
        providerThreads,
        runs: [],
        threadId,
        instanceId: ProviderInstanceId.make("claude-new"),
      }),
    ).toBeNull();
    expect(
      resolveResumeCompactionProviderThread({
        providerThreads,
        runs: [
          {
            ordinal: 2,
            freshContext: true,
            status: "completed",
            startedAt: newest,
          },
        ],
        threadId,
        instanceId,
      }),
    ).toBeNull();
    for (const { expected, ...run } of [
      { status: "queued", startedAt: null, expected: replacement },
      { status: "cancelled", startedAt: null, expected: replacement },
      { status: "cancelled", startedAt: newest, expected: null },
      {
        status: "cancelled",
        startedAt: null,
        restartContinuationOfRunId: RunId.make("continued-run"),
        expected: null,
      },
    ] as const) {
      expect(
        resolveResumeCompactionProviderThread({
          providerThreads,
          runs: [{ ordinal: 2, freshContext: true, ...run }],
          threadId,
          instanceId,
        }),
      ).toEqual(expected);
    }
    const freshClaude = {
      ...replacement,
      id: ProviderThreadId.make("claude-after-clear"),
      firstRunOrdinal: 2,
      lastRunOrdinal: 2,
    };
    expect(
      resolveResumeCompactionProviderThread({
        providerThreads: [
          ...providerThreads,
          { ...replacement, firstRunOrdinal: null },
          freshClaude,
        ],
        runs: [
          { ordinal: 2, freshContext: true, status: "completed", startedAt: newest },
          { ordinal: 3, freshContext: true, status: "queued", startedAt: null },
        ],
        threadId,
        instanceId,
      }),
    ).toEqual(freshClaude);
  });

  it("shows the suggestion only for the matching Claude destination", () => {
    expect(resumeCompactionTokensForSelection(selection)).toBe(120_000);
    for (const override of [
      { selectedProvider: ProviderDriverKind.make("codex") },
      { selectedInstanceId: ProviderInstanceId.make("claude-work") },
      { resumeCompaction: null },
    ]) {
      expect(resumeCompactionTokensForSelection({ ...selection, ...override })).toBeNull();
    }
  });

  it("offers compaction after the cache TTL, preserving warm and small contexts", () => {
    const usage = {
      provider: "claudeAgent",
      usedTokens: 250_000,
      updatedAt: "2026-10-26T17:00:00.000Z",
      promptCacheTtlMs: 5 * 60_000,
      now: "2026-10-26T17:05:00.000Z",
    };
    expect(shouldOfferResumeCompaction(usage)).toBe(true);
    expect(shouldOfferResumeCompaction({ ...usage, now: "2026-10-26T17:04:59.000Z" })).toBe(false);
    expect(shouldOfferResumeCompaction({ ...usage, usedTokens: 1_000 })).toBe(false);
    expect(shouldOfferResumeCompaction({ ...usage, provider: "codex" })).toBe(false);
  });
});
