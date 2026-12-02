import type { CodexFunding, CodexQuotaWait, CodexUsageHold } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

const HOUR_MS = 60 * 60_000;
const RECHECK_MS = 15 * 60_000;

export function usesCodexPlanQuota(input: {
  readonly funding?: CodexFunding | undefined;
  readonly legacyPlanOnly?: boolean | undefined;
  readonly defaultPlanOnly: boolean;
  readonly creditGrant?: boolean | undefined;
}) {
  if (input.creditGrant || input.funding === "allow-credits") return false;
  if (input.funding === "plan-only") return true;
  return input.defaultPlanOnly || (input.funding === undefined && input.legacyPlanOnly === true);
}

export function codexUsageAdmission(input: {
  readonly now: number;
  readonly paused: boolean;
  readonly wait?: CodexQuotaWait | undefined;
  readonly legacyPlanOnly?: boolean | undefined;
  readonly quota:
    | { readonly status: "unknown" | "available" }
    | { readonly status: "limited"; readonly resetAt: string | null };
  readonly expectedResetAt?: string | undefined;
  readonly priorQuotaHold?: boolean | undefined;
}):
  | { readonly kind: "allow" }
  | { readonly kind: "limit"; readonly resetAt: string | null }
  | { readonly kind: "hold"; readonly hold: Omit<CodexUsageHold, "token"> } {
  const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
  if (input.paused)
    return {
      kind: "hold",
      hold: { reason: "paused", resetAt: null, nextCheckAt: iso(input.now + RECHECK_MS) },
    };
  if (input.quota.status !== "limited") return { kind: "allow" };

  const resetAt = input.quota.resetAt;
  const reported = resetAt === null ? NaN : Date.parse(resetAt);
  const expected = input.expectedResetAt === undefined ? NaN : Date.parse(input.expectedResetAt);
  const expectingReset = input.now >= expected - 2 * HOUR_MS && input.now < expected + 24 * HOUR_MS;
  const normalResetNear = reported > input.now && reported - input.now < HOUR_MS;
  const wait = input.wait ?? (input.legacyPlanOnly ? "until-reset" : "default");
  if (
    wait === "return-error" ||
    (wait === "default" && !expectingReset && !normalResetNear && !input.priorQuotaHold)
  )
    return { kind: "limit", resetAt };

  const nextCheckAt = Math.min(
    input.now + RECHECK_MS,
    reported > input.now ? reported : Infinity,
    expectingReset && expected > input.now ? expected : Infinity,
    expectingReset ? expected + 24 * HOUR_MS : Infinity,
  );
  return {
    kind: "hold",
    hold: {
      reason: "usage-limit",
      resetAt: expectingReset ? iso(expected) : resetAt,
      nextCheckAt: iso(nextCheckAt),
    },
  };
}
