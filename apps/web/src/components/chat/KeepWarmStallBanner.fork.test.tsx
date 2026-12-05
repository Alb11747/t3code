import { EnvironmentId, ThreadId, type ClaudeKeepWarmHold } from "@t3tools/contracts";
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
    expect(item.title).toBe("Held waiting for work@example.com");
    expect(item.description).toContain("This thread is set to wait for work@example.com");
  });

  it("names a reserve hold even when the pin allows fallback", () => {
    const item = bannerItem({ ...pinHold, protectedReserve: true });
    expect(item.description).toContain("protecting the usage reserve on work@example.com");
    expect(item.description).not.toContain("set to wait");
  });

  it.each([
    [{ ...pinHold, protectedReserve: true }, "by the router’s usage reserve"],
    [{ ...pinHold, waitingForAccount: true }, "waiting for work@example.com"],
    [{ ...pinHold, reason: "short_cap" }, "at work@example.com’s short-session cap"],
    [{ ...pinHold, paced: true }, "while work@example.com is ahead of pace"],
  ] as const)("uses reported cache state for %o", (hold, reason) => {
    expect(bannerItem({ ...hold, cache: "warm" }).title).toBe(`Stalled ${reason}`);
    expect(bannerItem({ ...hold, cache: "cold" }).title).toBe(`Held ${reason}`);
  });

  it("calls a router keep-warm wait held after the cache goes cold", () => {
    const { kind: _kind, ...hold } = pinHold;
    expect(bannerItem({ ...hold, cache: "cold" }).title).toBe("Held by the router");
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

  // The router holds any shorter thread on a capped account, so no pin is implied.
  it("names a short-session cap hold without claiming the thread waits for the account", () => {
    const item = bannerItem({ ...pinHold, reason: "short_cap" });
    expect(item.title).toBe("Held at work@example.com’s short-session cap");
    expect(item.description).toContain("is kept for long-running threads");
    expect(`${item.title} ${item.description}`).not.toContain("set to wait");
  });

  // Router pacing holds a thread on an account with quota left, until it is back on pace.
  it("says a paced hold waits for the account's pace, not its reset", () => {
    const item = bannerItem({ ...pinHold, paced: true });
    expect(item.title).toBe("Held while work@example.com is ahead of pace");
    expect(item.description).toContain("is ahead of its usage pace");
    expect(`${item.title} ${item.description}`).not.toContain("set to wait");
  });

  it("says a paced keep-warm stall is ahead of pace, not nearly out", () => {
    const { kind: _kind, ...stall } = pinHold;
    const item = bannerItem({ ...stall, paced: true, window: "7d" });
    expect(item.description).toContain("is ahead of its usage pace");
    expect(item.description).not.toContain("nearly out");
  });
});
