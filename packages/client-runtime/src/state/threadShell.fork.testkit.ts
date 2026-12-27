import { EnvironmentId, RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ShellSnapshot } from "@t3tools/contracts/orchestrationV2";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { expect, it } from "vite-plus/test";
import { v2Now, v2ShellSnapshot, v2ThreadShell } from "./orchestrationV2TestFixtures.ts";
import {
  createEnvironmentThreadShellAtoms,
  pendingSubagentRequestsByThread,
} from "./threadShell.ts";

export function runThreadShellForkSuite({
  makeHarness,
  environmentId,
}: {
  environmentId: EnvironmentId;
  makeHarness: () => {
    registry: AtomRegistry.AtomRegistry;
    threads: ReturnType<typeof createEnvironmentThreadShellAtoms>;
    snapshotAtom: (id: EnvironmentId) => Atom.Writable<OrchestrationV2ShellSnapshot | null>;
  };
}) {
  it("stops flagging the parent when a prompt helper continues without an answer", () => {
    const helper = {
      ...v2ThreadShell,
      id: ThreadId.make("helper"),
      lineage: {
        ...v2ThreadShell.lineage,
        parentThreadId: v2ThreadShell.id,
        relationshipToParent: "fork" as const,
        sideChat: true,
        promptHelper: true,
      },
    };
    const request = {
      id: RuntimeRequestId.make("ask"),
      createdAt: v2Now,
      kind: "user_input" as const,
    };
    const parentRequest = (status: "running" | "completed", blocking: boolean) =>
      pendingSubagentRequestsByThread([
        v2ThreadShell,
        { ...helper, status, pendingRuntimeRequest: { ...request, blocking } },
      ]).get(v2ThreadShell.id);
    expect(parentRequest("running", true)).toBe("user_input");
    expect(parentRequest("running", false)).toBeUndefined();
    expect(parentRequest("completed", false)).toBeUndefined();
  });

  it("rolls a held subagent up its parent chain, but not a held side chat", () => {
    const { registry, threads, snapshotAtom } = makeHarness();
    const child = {
      ...v2ThreadShell,
      id: ThreadId.make("review"),
      status: "running" as const,
      activityRunStatus: "running" as const,
      lineage: {
        ...v2ThreadShell.lineage,
        parentThreadId: v2ThreadShell.id,
        relationshipToParent: "subagent" as const,
      },
    };
    const grandchild = {
      ...child,
      id: ThreadId.make("review-helper"),
      lineage: { ...child.lineage, parentThreadId: child.id },
    };
    const sideChat = {
      ...child,
      id: ThreadId.make("side-chat"),
      keepWarmStalled: true,
      lineage: { ...child.lineage, relationshipToParent: "fork" as const, sideChat: true },
    };
    const root = threads.threadShellAtom({ environmentId, threadId: v2ThreadShell.id });
    const middle = threads.threadShellAtom({ environmentId, threadId: child.id });
    const disposeRoot = registry.mount(root);
    const disposeMiddle = registry.mount(middle);
    registry.set(snapshotAtom(environmentId), {
      ...v2ShellSnapshot,
      threads: [v2ThreadShell, child, { ...grandchild, keepWarmStalled: true }, sideChat],
    });
    expect(registry.get(root)?.stalledSubagentThreadIds).toEqual([child.id]);
    expect(registry.get(middle)?.stalledSubagentThreadIds).toEqual([grandchild.id]);

    registry.set(snapshotAtom(environmentId), {
      ...v2ShellSnapshot,
      threads: [v2ThreadShell, child, grandchild, sideChat],
    });
    expect(registry.get(root)?.stalledSubagentThreadIds).toEqual([]);
    expect(registry.get(middle)?.stalledSubagentThreadIds).toEqual([]);
    disposeMiddle();
    disposeRoot();
    registry.dispose();
  });
}
