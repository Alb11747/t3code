import {
  applyUsageLimitsUpdate,
  resolveUsageLimitsAfterProbe,
} from "@t3tools/provider-core/server/usageLimits";
import { describe, expect, it } from "vite-plus/test";
import {
  codexRateLimitsToLimits,
  codexRateLimitsToUpdate,
  mergeCodexRateLimits,
} from "./codexUsageLimits.ts";
const checkedAt = "2026-07-18T10:00:00.000Z";

describe("codexRateLimitsToLimits", () => {
  it("shows an Enterprise monthly credit allowance in reads and notifications without a duration", () => {
    const snapshot = {
      limitId: "codex",
      planType: "enterprise_cbp_usage_based",
      primary: null,
      secondary: null,
      individualLimit: { remainingPercent: 99, resetsAt: 1_784_500_000 },
    };
    const windows = [
      {
        id: "individual",
        kind: "monthly",
        label: "Monthly credit limit",
        usedPercent: 1,
        resetsAt: "2026-07-19T22:26:40.000Z",
      },
    ];

    expect(
      codexRateLimitsToLimits({
        checkedAt,
        snapshot: { limitId: "spark" },
        rateLimitsByLimitId: { codex: snapshot },
      }),
    ).toEqual({ checkedAt, windows, planType: snapshot.planType });
    expect(codexRateLimitsToUpdate(snapshot)).toEqual({ windows, planType: snapshot.planType });
  });
});
describe("codexRateLimitsToUpdate", () => {
  it("publishes the raw reset even when it moves backwards within a minute", () => {
    const reset = Date.parse(checkedAt) / 1000 + 3_600;
    const snapshot = { planType: "plus", primary: { usedPercent: 0, resetsAt: reset } };
    const read = codexRateLimitsToLimits({ snapshot, checkedAt });
    const changed = { primary: { usedPercent: 100, resetsAt: reset - 45 } };
    expect(mergeCodexRateLimits(snapshot, changed)).toMatchObject(changed);
    const update = codexRateLimitsToUpdate(changed, snapshot)!;
    const latest = applyUsageLimitsUpdate({
      previous: read,
      update,
      checkedAt: "2026-07-18T10:00:01.000Z",
    });
    expect(latest?.windows[0]?.resetsAt).toBe("2026-07-18T10:59:15.000Z");
    expect(resolveUsageLimitsAfterProbe({ published: latest, probed: read })).toBe(latest);
  });

  it("does not republish cached windows over a newer account probe", () => {
    const cached = {
      primary: { usedPercent: 0, resetsAt: 1_784_000_000, windowDurationMins: 300 },
      secondary: { usedPercent: 20, resetsAt: 1_784_500_000, windowDurationMins: 10080 },
    };
    expect(codexRateLimitsToUpdate(cached)?.windows).toHaveLength(2);
    expect(codexRateLimitsToUpdate(structuredClone(cached), cached)).toBeUndefined();

    const changed = { ...cached, secondary: { ...cached.secondary, usedPercent: 21 } };
    expect(codexRateLimitsToUpdate(changed, cached)?.windows.map((window) => window.id)).toEqual([
      "secondary",
    ]);
    expect(codexRateLimitsToUpdate({ primary: cached.primary }, cached)).toBeUndefined();
    expect(
      codexRateLimitsToUpdate({ primary: { ...cached.primary, resetsAt: 1_784_001_000 } }, cached)
        ?.windows,
    ).toHaveLength(1);
    expect(
      codexRateLimitsToUpdate({ primary: { ...cached.primary, usedPercent: 76 } }, cached)
        ?.windows[0]?.usedPercent,
    ).toBe(76);
  });
});
