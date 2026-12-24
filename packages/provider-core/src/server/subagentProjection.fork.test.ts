import { describe, expect, it } from "vite-plus/test";

import * as DateTime from "effect/DateTime";

import { makeSubagentChildThread } from "./subagentProjection.ts";

describe("makeSubagentChildThread", () => {
  // Exclusivity belongs only to threads that asked: a native subagent keeps its parent's choice but
  // never waits for it, and a new conversation has no moved thinking to drop.
  it.each([
    { name: "on the parent's instance", instanceId: "codex", suggested: true },
    { name: "on another instance", instanceId: "claude", suggested: false },
  ])(
    "projects a native subagent's account affinity for prompt-cache reuse $name",
    ({ instanceId, suggested }) => {
      const choice = { sourceId: "hub", account: "account-1111111111111111", stall: true };
      const child = makeSubagentChildThread({
        parentThread: {
          id: "parent",
          lineage: { rootThreadId: "parent" },
          accountChoice: { ...choice, instanceId: "codex" },
          accountMovedAt: "2026-11-14T00:00:00.000Z",
        } as never,
        childThreadId: "child" as never,
        parentNodeId: "node" as never,
        activeProviderThreadId: null,
        providerInstanceId: instanceId as never,
        modelSelection: { instanceId, model: "model" } as never,
        title: "Child",
        now: DateTime.makeUnsafe(0),
        createdBy: "agent",
        creationSource: "mcp",
      });
      expect(child.accountChoice).toEqual(
        suggested ? { ...choice, stall: false, instanceId: "codex" } : null,
      );
      expect(child.accountMovedAt).toBeNull();
    },
  );

  it("cannot inherit permission to spend credits", () => {
    const child = makeSubagentChildThread({
      parentThread: {
        id: "parent",
        lineage: { rootThreadId: "parent" },
        codexFunding: "allow-credits",
      } as never,
      childThreadId: "child" as never,
      parentNodeId: "node" as never,
      activeProviderThreadId: null,
      providerInstanceId: "codex" as never,
      modelSelection: { instanceId: "codex", model: "model" } as never,
      title: "Child",
      now: DateTime.makeUnsafe(0),
      createdBy: "agent",
      creationSource: "mcp",
    });
    expect(child.codexFunding).toBe("inherit");
  });

  it("starts a subagent without the parent's reporting relationship or Needs you mark", () => {
    const child = makeSubagentChildThread({
      parentThread: {
        id: "parent",
        lineage: { rootThreadId: "parent" },
        reportTo: { threadId: "grandparent", on: "turn" },
        reportToClearedAt: "2026-12-01T00:00:00.000Z",
        needsAttention: { reason: "Approve the plan", at: "2026-12-24T06:20:45.177Z" },
      } as never,
      childThreadId: "child" as never,
      parentNodeId: "node" as never,
      activeProviderThreadId: null,
      providerInstanceId: "codex" as never,
      modelSelection: { instanceId: "codex", model: "model" } as never,
      title: "Child",
      now: DateTime.makeUnsafe(0),
      createdBy: "agent",
      creationSource: "mcp",
    });
    expect(child.reportTo).toBeUndefined();
    expect(child.reportToClearedAt).toBeUndefined();
    expect(child.needsAttention).toBeNull();
    expect(child.lineage.parentThreadId).toBe("parent");
  });
});
