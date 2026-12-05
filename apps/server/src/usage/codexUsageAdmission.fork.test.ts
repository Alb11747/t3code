import { describe, expect, it } from "@effect/vitest";
import { codexUsageAdmission, usesCodexPlanQuota } from "./codexUsageAdmission.fork.ts";

const now = Date.parse("2026-12-02T12:00:00Z");
const full = { status: "limited", resetAt: "2026-12-04T12:00:00Z" } as const;

describe("Codex quota admission", () => {
  it("uses subscription quota by default, and only explicit permission grants credits", () => {
    expect(usesCodexPlanQuota({ defaultPlanOnly: true, legacyPlanOnly: false })).toBe(true);
    expect(usesCodexPlanQuota({ defaultPlanOnly: true, funding: "allow-credits" })).toBe(false);
    expect(
      usesCodexPlanQuota({ defaultPlanOnly: true, funding: "plan-only", creditGrant: true }),
    ).toBe(false);
  });

  it("holds a paused Codex request even when quota is available", () => {
    expect(
      codexUsageAdmission({
        now,
        paused: true,
        wait: "return-error",
        quota: { status: "available" },
      }),
    ).toMatchObject({ kind: "hold", hold: { reason: "paused" } });
  });

  it("holds a legacy explicit plan-only request until reset unless asked to return the error", () => {
    const request = { now, paused: false, quota: full, legacyPlanOnly: true };
    expect(codexUsageAdmission(request)).toMatchObject({
      kind: "hold",
      hold: { resetAt: full.resetAt },
    });
    expect(codexUsageAdmission({ ...request, wait: "return-error" })).toEqual({
      kind: "limit",
      resetAt: full.resetAt,
    });
  });

  it("holds for an expected reset through the end of its band and keeps the reported reset", () => {
    const expectedResetAt = "2026-12-02T14:00:00Z";
    const expiresAt = "2026-12-03T15:00:00Z";
    const quota = { ...full, expectation: { at: expectedResetAt, expiresAt } };
    const request = { now, paused: false, quota };
    expect(codexUsageAdmission({ ...request, quota: full })).toEqual({
      kind: "limit",
      resetAt: full.resetAt,
    });
    expect(codexUsageAdmission(request)).toMatchObject({
      kind: "hold",
      hold: { resetAt: expectedResetAt, reportedResetAt: full.resetAt },
    });
    expect(codexUsageAdmission({ ...request, wait: "return-error" })).toEqual({
      kind: "limit",
      resetAt: full.resetAt,
    });
    const expires = Date.parse(expiresAt);
    expect(codexUsageAdmission({ ...request, now: expires - 1 })).toMatchObject({
      kind: "hold",
      nextCheckAt: "2026-12-03T15:00:00.000Z",
    });
    expect(codexUsageAdmission({ ...request, now: expires })).toEqual({
      kind: "limit",
      resetAt: full.resetAt,
    });
    expect(codexUsageAdmission({ ...request, quota: { status: "available" } })).toEqual({
      kind: "allow",
    });
  });

  it("waits for a nearby reported reset and allows unknown usage", () => {
    expect(
      codexUsageAdmission({
        now,
        paused: false,
        quota: { status: "limited", resetAt: "2026-12-02T12:20:00Z" },
      }),
    ).toMatchObject({ kind: "hold", hold: { reason: "usage-limit" } });
    expect(codexUsageAdmission({ now, paused: false, quota: full })).toEqual({
      kind: "limit",
      resetAt: full.resetAt,
    });
    expect(
      codexUsageAdmission({
        now,
        paused: false,
        wait: "until-reset",
        quota: { status: "unknown" },
      }),
    ).toEqual({ kind: "allow" });
  });
});
