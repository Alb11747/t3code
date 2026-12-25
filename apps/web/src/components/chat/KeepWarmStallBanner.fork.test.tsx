import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ClaudeKeepWarmHold } from "@t3tools/contracts/claudeKeepWarm.fork";
import { isValidElement } from "react";
import { describe, expect, it, vi } from "vite-plus/test";

import { keepWarmStallBannerItem } from "./KeepWarmStallBanner.fork";

function bannerItem(hold: ClaudeKeepWarmHold) {
  return keepWarmStallBannerItem({
    environmentId: EnvironmentId.make("environment-1"),
    threadId: ThreadId.make("thread-1"),
    hold,
    snoozedUntil: null,
    timestampFormat: "24-hour",
    contextTokens: null,
    heldCompaction: false,
  });
}

const pinHold = {
  kind: "pin",
  account: "work@example.com",
  releaseAt: "2026-11-25T05:18:00.000Z",
  resetAt: "2026-11-25T08:00:00.000Z",
} as const;

describe("keepWarmStallBannerItem", () => {
  it("says a pin hold waits for the thread's chosen account", () => {
    const item = bannerItem({ ...pinHold, waitingForAccount: true });
    expect(item.title).toBe("Held");
    expect(item.description).toContain("This thread is set to wait for work@example.com");
  });

  it("names a reserve hold even when the pin allows fallback", () => {
    const item = bannerItem({ ...pinHold, protectedReserve: true });
    expect(item.description).toContain("protecting the usage reserve on work@example.com");
    expect(item.description).not.toContain("set to wait");
  });

  it("shows the next check for a reserve hold whose reset is unknown", () => {
    using _now = vi.spyOn(Date, "now").mockReturnValue(new Date(2026, 10, 24, 15).getTime());
    const item = bannerItem({
      ...pinHold,
      protectedReserve: true,
      resetUnknown: true,
      releaseAt: new Date(2026, 10, 25, 15).toISOString(),
    });
    expect(item.description).toContain("checks again tomorrow at");
    expect(item.description).not.toContain("usage window resets");
  });

  // With no known reset, `resetAt` repeats the router's next check, about every minute. A key made
  // from it remounted the actions and closed the open Run now menu.
  it("keeps its actions mounted when the router's next check moves", () => {
    const keyAt = (resetAt: string) => {
      const { actions } = bannerItem({
        ...pinHold,
        resetUnknown: true,
        releaseAt: resetAt,
        resetAt,
      });
      return isValidElement(actions) ? actions.key : undefined;
    };
    expect(keyAt("2026-11-25T05:19:00.000Z")).toBe(keyAt("2026-11-25T05:18:00.000Z"));
    expect(keyAt("2026-11-25T05:18:00.000Z")).toBeNull();
  });

  // The router holds any shorter thread on a capped account, so no pin is implied.
  it("names a short-session cap hold without claiming the thread waits for the account", () => {
    const item = bannerItem({ ...pinHold, reason: "short_cap" });
    expect(item.title).toBe("Held · short-session cap");
    expect(item.description).toContain("work@example.com reached its short-session cap");
    expect(item.description).toContain("is kept for long-running threads");
    expect(`${item.title} ${item.description}`).not.toContain("set to wait");
  });
});
