import type {
  OrchestrationV2Subagent,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import {
  deriveThreadTurnSubagents,
  resolveSubagentPillSegment,
  deriveThreadSubagentsOverview,
} from "./threadSubagents.ts";
import { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "vite-plus/test";
import { childWaitsByThread } from "./childWait.fork.ts";
import { subagentRowWaitLabel } from "./claudeKeepWarm.fork.ts";

describe("mobile child waits", () => {
  const id = ThreadId.make("child");
  const runId = RunId.make("limited");
  const limitRecovery = {
    runId,
    autoResume: true,
    resetAt: "2026-12-26T04:00:00Z",
    nextCheckAt: "2026-12-26T03:10:00Z",
  };
  const shell = {
    id,
    latestRunId: runId,
    activeRunId: null,
    archivedAt: null,
    settledOverride: null,
    status: "queued" as const,
    limitRecovery,
  };
  const waiting = childWaitsByThread([shell], new Map());
  const row = { childThreadId: id, status: "running" as const };
  it.each(["pending", "running"] as const)(
    "uses the child's retry for a %s parent task",
    (status) => {
      expect(waiting.get(id)).toEqual({ kind: "limit", until: limitRecovery.nextCheckAt });
      expect(
        subagentRowWaitLabel({ ...row, status }, new Map(), undefined, waiting.get(id)),
      ).toMatch(/^Waiting for limit · .+/);
      expect(
        subagentRowWaitLabel(
          { ...row, status: "completed" },
          new Map(),
          undefined,
          waiting.get(id),
        ),
      ).toBeNull();
    },
  );
  it("shows a queue without an armed retry and ignores a previous run's recovery", () => {
    const queued = childWaitsByThread([{ ...shell, latestRunId: RunId.make("later") }], waiting);
    expect(subagentRowWaitLabel(row, new Map(), undefined, queued.get(id))).toBe("Queued");
    expect(childWaitsByThread([{ ...shell, limitRecovery: null }], queued)).toBe(queued);
  });
  it("drops the wait as soon as the child runs or resumes", () => {
    expect(childWaitsByThread([shell], waiting)).toBe(waiting);
    for (const child of [
      { ...shell, activeRunId: RunId.make("resumed") },
      { ...shell, activityRunStatus: "running" as const },
    ]) {
      const live = childWaitsByThread([child], waiting);
      expect(live.size).toBe(0);
      expect(subagentRowWaitLabel(row, new Map(), undefined, live.get(id))).toBeNull();
    }
  });

  it("counts only working children in the Agents header and restores the count on resume", () => {
    const parent = ThreadId.make("parent");
    const createdAt = DateTime.makeUnsafe(0);
    const children = [
      shell,
      { ...shell, id: ThreadId.make("retry") },
      { ...shell, id: ThreadId.make("queued"), limitRecovery: null },
      { ...shell, id: ThreadId.make("working"), activeRunId: runId },
    ];
    const overview = (resume: boolean) =>
      deriveThreadSubagentsOverview({
        currentThreadId: parent,
        projection: { runs: [], subagents: [] },
        shells: children.map((child, i) => ({
          ...child,
          activityRunStatus: i === 3 || (resume && i < 2) ? "running" : null,
          createdAt,
          updatedAt: createdAt,
          lineage: {
            rootThreadId: parent,
            parentThreadId: parent,
            relationshipToParent: "subagent",
          },
        })) as unknown as ReadonlyArray<OrchestrationV2ThreadShell>,
      });
    expect(overview(false)).toMatchObject({ totalCount: 4, liveCount: 1, settledCount: 0 });
    expect(overview(true)).toMatchObject({ totalCount: 4, liveCount: 3, settledCount: 0 });
  });

  it("keeps a waiting task reachable without calling it working or done", () => {
    const task = {
      id: "item",
      childThreadId: id,
      status: "running",
      runId: null,
      updatedAt: DateTime.makeUnsafe(0),
    } as unknown as OrchestrationV2Subagent;
    const pill = (resumed: boolean) =>
      resolveSubagentPillSegment(
        deriveThreadTurnSubagents(
          { runs: [], subagents: [task] },
          {
            shells: [
              {
                ...shell,
                activeRunId: resumed ? runId : null,
              } as unknown as OrchestrationV2ThreadShell,
            ],
          },
        ),
      );
    expect(pill(false)?.label).toBe("0/1");
    expect(pill(true)?.label).toBe("1/1");
  });
});
