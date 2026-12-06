import { describe, expect, it } from "vite-plus/test";

import {
  summarizeT3ToolCalls,
  t3ToolOutcomeLabel,
  type T3ToolSummaryCall,
} from "./t3ToolSummary.ts";

function completed(input: unknown, output?: unknown): T3ToolSummaryCall {
  return { input, output, outcome: "completed" };
}

describe("summarizeT3ToolCalls", () => {
  it("says a queued message started only when it left the queue", () => {
    const start = (queuedRunId: string, status: string, reason?: string) =>
      completed(
        { action: "start", queuedRunId },
        {
          queuedRunId,
          status,
          ...(reason === undefined ? {} : { startOutcome: { state: "held", reason } }),
        },
      );
    const waiting = "The turn is waiting for its prerequisite compaction.";
    expect(summarizeT3ToolCalls("queue-start", [start("run:a", "starting")]).label).toBe(
      "Started 1 queued message",
    );
    expect(summarizeT3ToolCalls("queue-start", [start("run:a", "queued", waiting)]).label).toBe(
      `Queued message still queued: ${waiting}`,
    );
    expect(
      summarizeT3ToolCalls("queue-start", [
        start("run:a", "running"),
        start("run:b", "queued", waiting),
        start("run:c", "queued", waiting),
      ]).label,
    ).toBe("Started 1 queued message; 2 queued messages still queued");
    expect(t3ToolOutcomeLabel("queue-start", start("run:a", "starting"))).toBeUndefined();
    expect(t3ToolOutcomeLabel("queue-start", start("run:a", "queued", waiting))).toBe(
      `Queued message still queued: ${waiting}`,
    );
  });

  it("excludes failed and unfinished sends even if the provider reports completed", () => {
    const calls: T3ToolSummaryCall[] = [
      completed({ threadId: "success" }, { messageId: "ok", threadId: "success" }),
      completed(
        { threadId: "failed" },
        { isError: true, structuredContent: { threadId: "failed" } },
      ),
      completed({ threadId: "failed" }, [
        { type: "text", text: JSON.stringify({ _tag: "OrchestratorMcpFailure" }) },
      ]),
      { input: { threadId: "cancelled" }, output: undefined, outcome: "unfinished" },
    ];
    expect(summarizeT3ToolCalls("thread-send", calls)).toEqual({
      label: "Sent 1 message to 1 thread",
      failedCount: 2,
    });
    expect(summarizeT3ToolCalls("thread-send", [calls[1]!])).toEqual({
      label: "Tried to send 1 message to 1 thread",
      failedCount: 1,
    });
  });

  it("does not confuse a child's failure or wait timeout with failure of the orchestration call", () => {
    const failedChild = { taskId: "task-1", status: "failed", summary: "command not found" };
    expect(
      summarizeT3ToolCalls("delegate", [completed({}, failedChild), completed({}, failedChild)]),
    ).toEqual({
      label: "Delegated 1 task",
      failedCount: 0,
    });
    expect(
      summarizeT3ToolCalls(
        "task-status",
        Array.from({ length: 4 }, () => completed({ taskId: "task-1" }, failedChild)),
      ).label,
    ).toBe("Checked task status 4 times");
    expect(
      summarizeT3ToolCalls("thread-wait", [
        completed({ threadId: "thread-1" }, { threadId: "thread-1", timedOut: true }),
      ]),
    ).toEqual({
      label: "Waited on 1 thread",
      failedCount: 0,
    });
  });
});
