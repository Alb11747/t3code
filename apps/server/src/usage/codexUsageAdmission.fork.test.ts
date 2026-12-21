import { describe, expect, it } from "@effect/vitest";
import {
  codexFundingPolicy,
  codexUsageAdmission,
  usesCodexPlanQuota,
} from "./codexUsageAdmission.fork.ts";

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

  it("allows credits for every saved choice while the block is off, and restores them after", () => {
    const requests = [
      {},
      { legacyPlanOnly: true },
      { funding: "inherit" },
      { funding: "plan-only" },
      { funding: "allow-credits" },
    ] as const;
    const policies = (codexCreditBlockDisabled?: boolean) =>
      requests.map((request) =>
        codexFundingPolicy(
          {
            codexPlanUsageOnly: true,
            ...(codexCreditBlockDisabled === undefined ? {} : { codexCreditBlockDisabled }),
          },
          request,
        ),
      );
    const plan = { planUsageOnly: true, allowCodexCredits: false };
    const credits = { planUsageOnly: false, allowCodexCredits: true };
    expect(policies(true)).toEqual([credits, credits, credits, credits, credits]);
    expect(policies(false)).toEqual([plan, plan, plan, plan, credits]);
    expect(policies()).toEqual(policies(false));
    // Off, a credit-enabled default still lets only a grant or an explicit choice mark requests.
    const byDefault = (request: Parameters<typeof codexFundingPolicy>[1]) =>
      codexFundingPolicy({ codexPlanUsageOnly: false, codexCreditBlockDisabled: false }, request);
    const unmarked = { planUsageOnly: false, allowCodexCredits: false };
    expect(requests.map(byDefault)).toEqual([unmarked, plan, unmarked, plan, credits]);
    expect(byDefault({ funding: "plan-only", creditGrant: true })).toEqual(credits);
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
