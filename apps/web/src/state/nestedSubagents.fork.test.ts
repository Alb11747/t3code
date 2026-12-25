import { EventId, RunId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { describe, expect, it } from "vite-plus/test";

import { deriveNestedSubagentTree, descendantRunStatus } from "./nestedSubagents.fork";

const shell = (
  id: string,
  parentThreadId: string | null,
  options: {
    readonly status?: string;
    readonly relationship?: "fork" | "subagent";
    readonly sideChat?: boolean;
    readonly held?: boolean;
    readonly backgroundTasks?: number;
  } = {},
) =>
  ({
    id,
    title: id,
    status: options.status ?? "running",
    activityRunStatus: null,
    activityRunStartedAt: null,
    keepWarmStalled: options.held,
    pendingBackgroundTasks: Array.from({ length: options.backgroundTasks ?? 0 }, () => ({})),
    lineage: {
      parentThreadId,
      relationshipToParent: options.relationship ?? "subagent",
      sideChat: options.sideChat,
    },
  }) as unknown as OrchestrationV2ThreadShell;

const root = "root" as OrchestrationV2ThreadShell["id"];

const rowsOf = (tree: ReturnType<typeof deriveNestedSubagentTree>) =>
  Object.fromEntries(
    [...tree.rowsByChild].map(([childId, rows]) => [
      childId,
      rows.map((row) => `${row.threadId}@${row.depth}:${row.status}`),
    ]),
  );

describe("deriveNestedSubagentTree", () => {
  it("counts and lists live work below direct subagents, as direct rows show it", () => {
    const tree = deriveNestedSubagentTree(root, [
      shell("root", null),
      shell("child", "root"),
      shell("done-child", "root", { status: "completed" }),
      shell("idle-child", "root", { status: "completed" }),
      shell("grandchild", "child"),
      shell("great-grandchild", "grandchild"),
      // Waiting on a held leaf reads as stalled, like the child's own panel shows it.
      shell("waiting", "child"),
      shell("held-leaf", "waiting", { held: true }),
      shell("idle-grandchild", "child", { status: "completed" }),
      shell("idle-under-idle", "idle-child", { status: "completed" }),
      shell("fork-grandchild", "child", { relationship: "fork" }),
      shell("side-chat", "child", { sideChat: true }),
      // A turn that ended still runs, as its parent's task does, while its own work goes on.
      shell("under-done", "done-child", { status: "completed" }),
      shell("under-under-done", "under-done"),
      shell("backgrounded", "done-child", { status: "completed", backgroundTasks: 1 }),
    ]);

    expect(tree.runningCount).toBe(5);
    expect(rowsOf(tree)).toEqual({
      child: [
        "grandchild@1:running",
        "great-grandchild@2:running",
        "waiting@1:stalled",
        "held-leaf@2:stalled",
      ],
      "done-child": [
        "under-done@1:running",
        "under-under-done@2:running",
        "backgrounded@1:running",
      ],
    });
    // A direct subagent whose own turn ended reads as running while its subagents run.
    expect(descendantRunStatus(tree.rowsByChild.get("done-child" as typeof root))).toBe("running");
    expect(descendantRunStatus(tree.rowsByChild.get("idle-child" as typeof root))).toBeUndefined();
  });

  it("keeps the root out of its own tree when lineage loops", () => {
    const tree = deriveNestedSubagentTree(root, [
      shell("root", "grandchild"),
      shell("child", "root"),
      shell("grandchild", "child"),
    ]);

    expect(rowsOf(tree)).toEqual({ child: ["grandchild@1:running"] });
  });

  it("shows quota-held Codex grandchildren as stalled rather than running", () => {
    const tree = deriveNestedSubagentTree(root, [
      shell("root", null),
      shell("child", "root"),
      {
        ...shell("quota-grandchild", "child", { status: "waiting" }),
        codexUsageHold: { token: EventId.make("quota-hold"), reason: "usage-limit", resetAt: null },
      },
    ]);

    expect(tree.runningCount).toBe(0);
    expect(rowsOf(tree)).toEqual({ child: ["quota-grandchild@1:stalled"] });
  });

  it("lists subagents waiting for a usage limit without counting them as running", () => {
    const limited = (id: string, parent: string, resetAt: string) => ({
      ...shell(id, parent, { status: "failed" }),
      latestRunId: RunId.make(id),
      limitRecovery: { runId: RunId.make(id), resetAt, autoResume: true },
    });
    const late = "2026-12-26T22:15:14.000Z";
    const early = "2026-12-25T10:00:00.000Z";
    const tree = deriveNestedSubagentTree(root, [
      shell("root", null),
      shell("child", "root", { status: "completed" }),
      shell("waits-below", "child", { status: "completed" }),
      limited("late", "waits-below", late),
      limited("early", "waits-below", early),
      shell("busy-child", "root"),
      limited("limited-parent", "busy-child", late),
      shell("busy-grandchild", "limited-parent"),
    ]);

    expect(tree.runningCount).toBe(2);
    expect(rowsOf(tree)).toEqual({
      child: ["waits-below@1:limited", "late@2:limited", "early@2:limited"],
      "busy-child": ["limited-parent@1:running", "busy-grandchild@2:running"],
    });
    const rows = tree.rowsByChild.get("child" as typeof root);
    expect(rows?.[0]?.limitUntil).toBe(early);
    expect(descendantRunStatus(rows)).toBe("limited");
  });

  it("shows a native subagent as stalled when only its parent's hold names it", () => {
    const tree = deriveNestedSubagentTree(root, [
      shell("root", null),
      {
        ...shell("child", "root", { status: "completed", held: true }),
        keepWarmHold: {
          releaseAt: "2026-12-22T14:00:00.000Z",
          resetAt: "2026-12-22T15:00:00.000Z",
          subagentThreadId: "native" as typeof root,
        },
      },
      shell("native", "child"),
    ]);

    expect(rowsOf(tree)).toEqual({ child: ["native@1:stalled"] });
  });
});
