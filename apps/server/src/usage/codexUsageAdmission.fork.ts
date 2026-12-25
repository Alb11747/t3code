import { codexCreditBlockDisabledOf, type ServerSettings } from "@t3tools/contracts/settings";
import type { CodexAdmissionContext } from "@t3tools/contracts/providerUsageLimits";
import type {
  CodexFunding,
  CodexQuotaWait,
  CodexUsageHold,
} from "@t3tools/contracts/orchestrationV2";
import { CODEX_USAGE_RECHECK_MS } from "@t3tools/shared/usageLimits";
import * as DateTime from "effect/DateTime";

const HOUR_MS = 60 * 60_000;
export const CODEX_PAUSED_DETAIL = "Codex is paused.";
export const CODEX_QUOTA_DETAIL = "Codex usage limit reached.";
/**
 * How long text generation waits on Codex admission's launch read, which can otherwise run to a
 * session's whole launch bound; a slower read counts as unknown.
 */
export const CODEX_TEXT_ADMISSION_TIMEOUT = "15 seconds";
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

/** The funding a Codex request goes out with. Saved preferences stay as they are while the block is off. */
export function codexFundingPolicy(
  settings: Pick<ServerSettings, "codexPlanUsageOnly" | "codexCreditBlockDisabled">,
  input: {
    readonly funding?: CodexFunding | undefined;
    readonly legacyPlanOnly?: boolean | undefined;
    readonly creditGrant?: boolean | undefined;
  } = {},
) {
  if (codexCreditBlockDisabledOf(settings))
    return { planUsageOnly: false, allowCodexCredits: true };
  return {
    planUsageOnly: usesCodexPlanQuota({ ...input, defaultPlanOnly: settings.codexPlanUsageOnly }),
    allowCodexCredits: input.creditGrant === true || input.funding === "allow-credits",
  };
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
        readonly evidenceExpiresAt?: string;
        readonly context?: CodexAdmissionContext | undefined;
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
  const evidenceExpiry =
    input.quota.status === "limited" && input.quota.evidenceExpiresAt !== undefined
      ? Date.parse(input.quota.evidenceExpiresAt)
      : Infinity;
  const quota = input.quota.status === "limited" && input.now < evidenceExpiry ? input.quota : null;
  const evidence = {
    ...(quota?.evidenceExpiresAt ? { evidenceExpiresAt: quota.evidenceExpiresAt } : {}),
    ...(quota?.context ? { admissionContext: quota.context } : {}),
  };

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
        ...evidence,
        ...(quota ? { quotaLimited: true } : {}),
      },
      nextCheckAt: "9999-12-31T00:00:00.000Z",
    };
  if (!quota) return { kind: "allow" };

  const resetAt = quota.resetAt;
  const reported = resetAt === null ? NaN : Date.parse(resetAt);
  const normalResetNear = reported > input.now && reported - input.now < HOUR_MS;
  const wait = input.wait ?? (input.legacyPlanOnly ? "until-reset" : "default");
  if (
    wait === "return-error" ||
    (wait === "default" && !holdExpected && !normalResetNear && !input.priorQuotaHold)
  )
    return { kind: "limit", resetAt };

  const earliest = Math.min(
    quota.context ? Infinity : input.now + CODEX_USAGE_RECHECK_MS,
    evidenceExpiry,
    reported > input.now ? reported : Infinity,
    holdExpected ? expiresAt : Infinity,
  );
  // Evidence with a context but no deadline still rechecks; an Infinity date would throw.
  const nextCheckAt = Number.isFinite(earliest) ? earliest : input.now + CODEX_USAGE_RECHECK_MS;
  return {
    kind: "hold",
    hold: {
      reason: "usage-limit",
      ...holdReset,
      ...evidence,
    },
    nextCheckAt: iso(nextCheckAt),
  };
}

/** Whether a Codex session's reported route and login are the ones admission checked. */
export function codexRouteMatches(
  admitted: {
    readonly route: string;
    readonly credential?: { readonly key: string; readonly login?: string | undefined };
  },
  reported:
    | {
        readonly route: string;
        readonly credential?: { readonly key: string; readonly login?: string | undefined };
      }
    | undefined,
): boolean {
  return (
    reported !== undefined &&
    reported.route === admitted.route &&
    (admitted.credential === undefined ||
      (reported.credential?.key === admitted.credential.key &&
        (admitted.credential.login === undefined ||
          reported.credential.login === admitted.credential.login)))
  );
}
