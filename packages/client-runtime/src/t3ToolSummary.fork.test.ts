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
});
