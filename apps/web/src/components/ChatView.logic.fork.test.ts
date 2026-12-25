import { planComposerTurn } from "./ChatView.logic";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { deriveProviderInstanceEntries } from "../providerInstances";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ProviderThreadId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "vite-plus/test";
import { resolveComposerProviderSelection } from "./ChatView.logic";
const now = "2026-03-29T00:00:00.000Z";

const base = {
  messageText: "hello",
  sendQueuesBehindSetup: false,
  isServerThread: false,
  activeMessageCount: 0,
  sendEnvMode: "worktree" as const,
  worktreePath: null,
  activeThreadBranch: "main",
  resumeCompaction: null,
  destinationProviderThreadId: ProviderThreadId.make("claude-conversation"),
  selectedProvider: ProviderDriverKind.make("claudeAgent"),
  selectedModelSelection: {
    instanceId: ProviderInstanceId.make("claudeAgent"),
    model: "claude-opus-4-6",
  },
  projectIsGitRepo: true,
  isScratchProject: false,
  keepFullHistory: false,
  compactRequested: false,
  compactFirstSupported: true,
  phase: "ready" as const,
  dispatchMode: "auto" as const,
  freshContext: false,
};

describe("planComposerTurn", () => {
  it("compacts first on Compact and send, even with a warm cache or while running", () => {
    const requested = {
      ...base,
      isServerThread: true,
      activeMessageCount: 3,
      keepFullHistory: true,
      compactRequested: true,
    };
    for (const phase of ["ready", "running"] as const) {
      expect(planComposerTurn({ ...requested, phase, dispatchMode: "steer" })).toMatchObject({
        compactBeforeSend: true,
        turnDispatchMode: "queue",
        shouldQueueBehindActiveRun: true,
      });
    }
    for (const override of [
      { freshContext: true },
      { messageText: "/compact" },
      // An older server drops `compactFirst`, so the message would start uncompacted.
      { compactFirstSupported: false },
    ]) {
      expect(planComposerTurn({ ...requested, ...override })).toMatchObject({
        compactBeforeSend: false,
      });
    }
  });

  it("sends directly when the live composer selects Codex with a stale Claude recommendation", () => {
    const entries = deriveProviderInstanceEntries(
      ["claudeAgent", "codex"].map((driver) => ({
        driver: ProviderDriverKind.make(driver),
        instanceId: ProviderInstanceId.make(driver),
        enabled: true,
        installed: true,
        status: "ready",
        auth: { status: "authenticated" },
        version: null,
        checkedAt: now,
        models: [],
        slashCommands: [],
        skills: [],
      })),
    );
    const selection = {
      entries,
      candidateInstanceIds: [
        ProviderInstanceId.make("codex"),
        base.selectedModelSelection.instanceId,
      ],
      lockedInstanceId: base.selectedModelSelection.instanceId,
    };
    // ChatView keeps the conversation lock; the composer unlocks it for provider handoff.
    const parent = resolveComposerProviderSelection({
      ...selection,
      lockedProvider: base.selectedProvider,
    });
    const composer = resolveComposerProviderSelection({ ...selection, lockedProvider: null });
    const staleParent = {
      ...base,
      resumeCompaction: {
        usedTokens: 120_000,
        sourceUpdatedAt: 0,
        providerInstanceId: parent.selectedProviderEntry!.instanceId,
        providerThreadId: ProviderThreadId.make("claude-conversation"),
      },
      destinationProviderThreadId: ProviderThreadId.make("claude-conversation"),
    };
    const liveSendContext = {
      selectedProvider: composer.selectedProviderEntry!.driverKind,
      selectedModelSelection: {
        instanceId: composer.selectedProviderEntry!.instanceId,
        model: "gpt-6.1-sol",
      },
    };

    expect(planComposerTurn({ ...staleParent, ...liveSendContext })).toMatchObject({
      compactBeforeSend: false,
      turnDispatchMode: "auto",
      shouldQueueBehindActiveRun: false,
    });
  });

  it("does not reuse eligibility for another Claude instance or conversation", () => {
    const stale = {
      ...base,
      resumeCompaction: {
        usedTokens: 120_000,
        sourceUpdatedAt: 0,
        providerInstanceId: base.selectedModelSelection.instanceId,
        providerThreadId: base.destinationProviderThreadId,
      },
    };
    for (const override of [
      {
        selectedModelSelection: {
          ...base.selectedModelSelection,
          instanceId: ProviderInstanceId.make("claude-work"),
        },
      },
      { destinationProviderThreadId: ProviderThreadId.make("new-claude-conversation") },
      { destinationProviderThreadId: null },
      { keepFullHistory: true },
    ]) {
      expect(planComposerTurn({ ...stale, ...override })).toMatchObject({
        compactBeforeSend: false,
        turnDispatchMode: "auto",
        shouldQueueBehindActiveRun: false,
      });
    }
  });

  it("compacts a cold Claude destination when returning from Codex", () => {
    const returning = {
      ...base,
      activeProviderThreadId: ProviderThreadId.make("codex-conversation"),
      destinationProviderThreadId: base.destinationProviderThreadId,
      resumeCompaction: {
        usedTokens: 250_000,
        sourceUpdatedAt: 0,
        providerInstanceId: base.selectedModelSelection.instanceId,
        providerThreadId: base.destinationProviderThreadId,
      },
    };
    expect(planComposerTurn(returning)).toMatchObject({
      compactBeforeSend: true,
      turnDispatchMode: "queue",
      shouldQueueBehindActiveRun: true,
    });
  });
});
