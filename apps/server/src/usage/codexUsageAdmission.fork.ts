import type { CodexFunding, CodexQuotaWait, CodexUsageHold } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

const HOUR_MS = 60 * 60_000;
const RECHECK_MS = 15 * 60_000;
export const CODEX_PAUSED_DETAIL = "Codex is paused.";
export const CODEX_PLAN_QUOTA_DETAIL = "Codex plan usage limit reached.";
export const CODEX_ROUTING_UNAVAILABLE_DETAIL =
  "Could not verify Codex routing for plan-only text generation.";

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
    | {
        readonly status: "limited";
        readonly resetAt: string | null;
        readonly expectation?: { readonly at: string; readonly expiresAt: string };
      };
  readonly priorQuotaHold?: boolean | undefined;
}):
  | { readonly kind: "allow" }
  | { readonly kind: "limit"; readonly resetAt: string | null }
  | {
      readonly kind: "hold";
      readonly hold: Omit<CodexUsageHold, "token">;
      readonly nextCheckAt: string;
    } {
  const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
  const quota = input.quota.status === "limited" ? input.quota : null;
  const expectation = quota?.expectation;
  const expiresAt = expectation === undefined ? NaN : Date.parse(expectation.expiresAt);
  const holdExpected = expectation !== undefined && input.now < expiresAt;
  const holdReset = holdExpected
    ? {
        resetAt: expectation.at,
        expectedResetAt: expectation.at,
        expectedResetExpiresAt: expectation.expiresAt,
        reportedResetAt: quota?.resetAt ?? null,
      }
    : { resetAt: quota?.resetAt ?? null };
  if (input.paused)
    return {
      kind: "hold",
      hold: {
        reason: "paused",
        ...holdReset,
        ...(input.quota.status === "limited" ? { quotaLimited: true } : {}),
      },
      nextCheckAt: "9999-12-31T00:00:00.000Z",
    };
  if (input.quota.status !== "limited") return { kind: "allow" };

  const resetAt = input.quota.resetAt;
  const reported = resetAt === null ? NaN : Date.parse(resetAt);
  const normalResetNear = reported > input.now && reported - input.now < HOUR_MS;
  const wait = input.wait ?? (input.legacyPlanOnly ? "until-reset" : "default");
  if (
    wait === "return-error" ||
    (wait === "default" && !holdExpected && !normalResetNear && !input.priorQuotaHold)
  )
    return { kind: "limit", resetAt };

  const nextCheckAt = Math.min(
    input.now + RECHECK_MS,
    reported > input.now ? reported : Infinity,
    holdExpected ? expiresAt : Infinity,
  );
  return {
    kind: "hold",
    hold: {
      reason: "usage-limit",
      ...holdReset,
    },
    nextCheckAt: iso(nextCheckAt),
  };
}
