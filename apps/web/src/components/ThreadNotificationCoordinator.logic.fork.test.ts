import { describe, expect, it } from "vite-plus/test";
import { RunId } from "@t3tools/contracts/baseSchemas";
import {
  createThreadNotificationGate,
  observeThreadCompletion,
  type ThreadNotificationObservation,
} from "./ThreadNotificationCoordinator.logic";
const working: ThreadNotificationObservation = {
  attention: null,
  requestId: null,
  settled: false,
  completedAt: null,
  backgroundWake: false,
};
const completed = (at: number): ThreadNotificationObservation => ({
  attention: null,
  requestId: null,
  settled: true,
  completedAt: at,
  backgroundWake: false,
});

const visible = { archived: false, quiet: false, snoozed: false };

describe("createThreadNotificationGate", () => {
  it("remembers the completion when first seen during a held compaction", () => {
    const calls: string[][] = [];
    const gate = createThreadNotificationGate<string>((key, kind) => calls.push([key, kind]));
    let prior: ThreadNotificationObservation | undefined;
    const observe = (next: ThreadNotificationObservation) => {
      gate.observe("thread", prior, next, visible);
      prior = next;
    };

    const latestRun = {
      runId: RunId.make("completed"),
      status: "completed" as const,
      completedAt: "2026-12-03T17:00:00Z",
    };
    observe({
      ...working,
      ...observeThreadCompletion(
        {
          activeRunId: RunId.make("compact"),
          keepWarmHold: { resetAt: "2026-12-03T18:00:00Z", releaseAt: "2026-12-03T17:10:00Z" },
        },
        latestRun,
        false,
      ),
    });
    observe({
      ...working,
      ...observeThreadCompletion({ activeRunId: null }, latestRun, true),
    });
    expect(calls).toEqual([]);
    observe(completed(Date.parse(latestRun.completedAt) + 1));
    expect(calls).toEqual([["thread", "completion"]]);
  });
});
