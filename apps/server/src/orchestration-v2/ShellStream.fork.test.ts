import { describe, expect, it } from "@effect/vitest";
import type { ApplicationStoredEvent } from "@t3tools/contracts/applicationEvent";
import { shouldPublishShellApplicationEvent } from "./ShellStream.ts";

describe("subagent shell events", () => {
  const stored = (threadId: string, type: string, itemType = "command_execution") =>
    ({ event: { threadId, type, payload: { type: itemType } } }) as ApplicationStoredEvent;

  it("refreshes unopened subagent shells when a quota hold starts or ends", () => {
    const subagents = new Set(["child"]);
    const keepWarm = { resetAt: "2026-11-03T16:00:00Z", releaseAt: "2026-11-03T15:59:00Z" };
    for (const hold of [keepWarm, { ...keepWarm, kind: "pin" as const }]) {
      for (const status of ["running", "completed"]) {
        const notice = {
          event: {
            threadId: "child",
            type: "turn-item.updated",
            payload: { type: "system_notice", status, keepWarm: hold },
          },
        } as ApplicationStoredEvent;
        expect(shouldPublishShellApplicationEvent(notice, subagents)).toBe(true);
      }
    }
    // The subagent thread's own native subagent waits, then runs on.
    for (const routerHold of [keepWarm, null, undefined]) {
      const item = {
        event: {
          threadId: "child",
          type: "turn-item.updated",
          payload: { type: "subagent", status: "running", routerHold },
        },
      } as ApplicationStoredEvent;
      expect(shouldPublishShellApplicationEvent(item, subagents)).toBe(routerHold !== undefined);
    }
    expect(
      shouldPublishShellApplicationEvent(
        stored("child", "turn-item.updated", "system_notice"),
        subagents,
      ),
    ).toBe(false);
  });
});
