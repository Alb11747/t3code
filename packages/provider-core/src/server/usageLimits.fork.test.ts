import { describe, expect, it } from "vite-plus/test";
import { applyUsageLimitsUpdate, resolveUsageLimitsAfterProbe } from "./usageLimits.ts";
const checkedAt = "2026-09-03T12:00:00.000Z";
const session = {
  id: "five_hour",
  kind: "session",
  label: "Session",
  usedPercent: 40,
  windowDurationMins: 300,
  resetsAt: "2026-09-03T14:00:00.000Z",
} as const;
const weekly = {
  id: "seven_day",
  kind: "weekly",
  label: "Weekly",
  usedPercent: 20,
  windowDurationMins: 10_080,
} as const;
const published = { checkedAt, windows: [session, weekly] };

describe("applyUsageLimitsUpdate", () => {
  it("keeps display-only flag state through a sparse update and accepts explicit false", () => {
    const previous = { ...published, rateLimitReached: true } as const;
    const update = { windows: [{ ...weekly, usedPercent: 99 }] };
    const fresh = applyUsageLimitsUpdate({ previous, checkedAt, update });
    expect(fresh?.rateLimitReached).toBe(true);
    expect(
      applyUsageLimitsUpdate({
        previous: fresh,
        checkedAt,
        update: { windows: [], rateLimitReached: false },
      })?.rateLimitReached,
    ).toBeUndefined();
  });

  it("leaves an unsupported account and an empty update alone", () => {
    const unsupported = { checkedAt, windows: [], unavailable: { reason: "unsupported" as const } };
    expect(
      applyUsageLimitsUpdate({ previous: unsupported, checkedAt, update: { windows: [session] } }),
    ).toBe(unsupported);
    expect(
      applyUsageLimitsUpdate({ previous: published, checkedAt, update: { windows: [] } }),
    ).toBe(published);
  });

  it("shows the first sparse Codex display update", () => {
    expect(
      applyUsageLimitsUpdate({ previous: undefined, checkedAt, update: { windows: [weekly] } }),
    ).toEqual({ checkedAt, windows: [weekly] });
  });

  it("preserves reset credits and a $0 cap when a streamed window update changes usage", () => {
    const resetCredits = { availableCount: 2, nextExpiresAt: "2026-10-01T00:00:00.000Z" };
    const next = applyUsageLimitsUpdate({
      previous: { ...published, resetCredits, zeroSpendCap: true },
      checkedAt: "2026-09-03T12:00:05.000Z",
      update: { windows: [{ ...session, usedPercent: 55 }] },
    });

    expect(next).toEqual({
      checkedAt: "2026-09-03T12:00:05.000Z",
      windows: [{ ...session, usedPercent: 55 }, weekly],
      resetCredits,
      zeroSpendCap: true,
    });
  });
});
describe("resolveUsageLimitsAfterProbe", () => {
  it("publishes a newer Codex probe's raw reset", () => {
    const current = { ...weekly, usedPercent: 0, resetsAt: "2026-09-17T12:00:00.000Z" };
    const previous = applyUsageLimitsUpdate({
      previous: undefined,
      checkedAt,
      update: { windows: [current] },
    });
    const probe = {
      checkedAt: "2026-09-03T12:00:05.000Z",
      windows: [{ ...weekly, usedPercent: 100, resetsAt: "2026-09-10T12:00:00.000Z" }],
      rateLimitReached: true,
    } as const;
    expect(resolveUsageLimitsAfterProbe({ published: previous, probed: probe })).toBe(probe);
  });
});
