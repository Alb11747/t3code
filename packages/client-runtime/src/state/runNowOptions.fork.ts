import type {
  ClaudeKeepWarmActionInput,
  ClaudeKeepWarmHold,
} from "@t3tools/contracts/claudeKeepWarm.fork";
import type { UsageLimitSourceAccount } from "@t3tools/contracts/providerUsageLimits";
import * as DateTime from "effect/DateTime";

const HOUR_MS = 60 * 60_000;
/** The router refuses a release that ends more than a week ahead. */
export const MAX_RELEASE_MS = 7 * 24 * HOUR_MS;

export type RunNowOptions = Pick<
  ClaudeKeepWarmActionInput,
  "untilReset" | "expiresAt" | "permanent" | "tier" | "maxUsedPercent" | "scope"
>;

export type RunNowUntil = "reset" | "hour" | "time" | "forever";

export interface RunNowDraft {
  readonly until: RunNowUntil;
  /** The chosen end in epoch ms, used only for `time`. */
  readonly endsAt: number;
  /** 100 is the account's own limit, so it sends no ceiling. */
  readonly percent: number;
  readonly scope: "account" | "overall";
  readonly priorityFirst: boolean;
  /** Changes a Run now that is on, instead of starting one. */
  readonly changesRunning: boolean;
}

/** The first choices of the form: the usual ones, or those of the `running` Run now it changes. */
export const initialRunNowDraft = (
  resetKnown: boolean,
  now: number,
  running?: Pick<
    ClaudeKeepWarmHold,
    "permanent" | "overrideUntil" | "maxUsedPercent" | "scope" | "tier"
  >,
): RunNowDraft => ({
  until: running?.permanent
    ? "forever"
    : running?.overrideUntil
      ? "time"
      : resetKnown
        ? "reset"
        : "hour",
  endsAt: running?.overrideUntil ? Date.parse(running.overrideUntil) : now + 4 * HOUR_MS,
  percent: running?.maxUsedPercent ?? 100,
  scope: running?.scope ?? "account",
  priorityFirst: running?.tier === "priority",
  changesRunning: running !== undefined,
});

/** The account's 5-hour and weekly use, and the fuller of the two, which the router compares. */
export function runNowAccountUsage(account: UsageLimitSourceAccount | undefined): {
  readonly session: number | undefined;
  readonly weekly: number | undefined;
  readonly used: number;
} {
  const usedOf = (kind: "session" | "weekly") =>
    account?.usageLimits.windows.find((window) => window.kind === kind)?.usedPercent;
  const session = usedOf("session");
  const weekly = usedOf("weekly");
  return { session, weekly, used: Math.max(session ?? 0, weekly ?? 0) };
}

/** Why a draft can't be sent: its end is not in the next 7 days, or its ceiling is passed. */
export function runNowDraftProblems(
  draft: RunNowDraft,
  account: UsageLimitSourceAccount | undefined,
  now: number,
): { readonly badTime: boolean; readonly alreadyAbove: boolean } {
  return {
    badTime:
      draft.until === "time" && !(draft.endsAt > now && draft.endsAt <= now + MAX_RELEASE_MS),
    alreadyAbove:
      draft.percent < 100 &&
      draft.scope === "account" &&
      runNowAccountUsage(account).used > draft.percent,
  };
}

/** The `release` options a draft stands for. */
export function runNowOptions(draft: RunNowDraft, now: number): RunNowOptions {
  return {
    ...(draft.until === "reset"
      ? { untilReset: true }
      : draft.until === "forever"
        ? { permanent: true }
        : {
            expiresAt: DateTime.formatIso(
              DateTime.makeUnsafe(draft.until === "hour" ? now + HOUR_MS : draft.endsAt),
            ),
          }),
    ...(draft.priorityFirst
      ? { tier: "priority" as const }
      : draft.changesRunning
        ? { tier: "full" as const }
        : {}),
    ...(draft.percent >= 100 ? {} : { maxUsedPercent: draft.percent, scope: draft.scope }),
  };
}
