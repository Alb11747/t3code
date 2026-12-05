import * as Schema from "effect/Schema";

import { IsoDateTime, ThreadId } from "./baseSchemas.ts";
import { claudeWindowApplies } from "./providerUsageLimits.ts";
import type { ThreadAccountState } from "./threadAccount.fork.ts";

export const RouterHoldCache = Schema.Struct({
  /** The router’s current cache evidence on the held account. Absent on older routers. */
  cache: Schema.optionalKey(Schema.Literals(["warm", "cold"])),
  refresh: Schema.optionalKey(Schema.Literals(["scheduled", "none"])),
  cacheExpiresAt: Schema.optionalKey(IsoDateTime),
  accountSpent: Schema.optionalKey(Schema.Literal(true)),
  releaseBlocked: Schema.optionalKey(Schema.Literal(true)),
});

/** A router usage wait. The kind determines which controls can change it. */
export const ClaudeKeepWarmHold = Schema.Struct({
  kind: Schema.optionalKey(Schema.Literal("pin")),
  ...RouterHoldCache.fields,
  /**
   * The account reached its short-session cap, which can hold pinned and unpinned threads.
   */
  reason: Schema.optionalKey(Schema.Literal("short_cap")),
  /** Separate from the reason enum so older clients can still decode the hold. */
  protectedReserve: Schema.optionalKey(Schema.Literal(true)),
  /** The active router pin was configured to wait for this account. */
  waitingForAccount: Schema.optionalKey(Schema.Literal(true)),
  /** The router can bypass all usage policies without changing the account pin. */
  usageHoldOverride: Schema.optionalKey(Schema.Literal(true)),
  /**
   * The router paces this thread because its account is ahead of its usage pace, not out of
   * quota; `resetAt` is then when the account is back on pace. A flag rather than a `reason`, so
   * clients that only know `short_cap` still decode it.
   */
  paced: Schema.optionalKey(Schema.Literal(true)),
  /**
   * When the hold's cause ends: the account's blocking window resets, or for a `paced` hold it is
   * back on pace. A pin hold with no known reset repeats `releaseAt`.
   */
  resetAt: IsoDateTime,
  /** Set when the router knows no reset, such as for an account the hub cannot use right now. */
  resetUnknown: Schema.optionalKey(Schema.Boolean),
  /** The hold's blocking window is the weekly one; absent means the 5-hour window. */
  window: Schema.optionalKey(Schema.Literal("7d")),
  /** A router before 0.27.0 keeps a held request on its old pin, so a change must restart it. */
  staysOnPinChange: Schema.optionalKey(Schema.Boolean),
  /** When the proxy forwards the held request, or for a pin hold checks the account again. */
  releaseAt: IsoDateTime,
  /**
   * Start of a router wait. A warm-origin row can retain its timestamp even when the router
   * cannot distinguish the root request from one of its native children's requests.
   */
  quotaWaitSince: Schema.optionalKey(IsoDateTime),
  /** The router reports the conversation's wait without identifying its root request. */
  quotaWaitSessionOnly: Schema.optionalKey(Schema.Literal(true)),
  /** The held account: its email, or the proxy's alias for it when the email is unknown. */
  account: Schema.optionalKey(Schema.String),
  /** Set on the ended notice of a hold the user released, while holds stay off (until `resetAt`). */
  released: Schema.optionalKey(Schema.Boolean),
  /** Explicit expiration of a usage-policy override. Legacy warm releases expire at resetAt. */
  overrideUntil: Schema.optionalKey(IsoDateTime),
  /** A pending wait was interrupted by server runtime recovery. */
  interruptedByRestart: Schema.optionalKey(Schema.Literal(true)),
});
export type ClaudeKeepWarmHold = typeof ClaudeKeepWarmHold.Type;

type HoldCacheEvidence = typeof RouterHoldCache.Type & { readonly kind?: string };

export function isWarmClaudeHold(hold: HoldCacheEvidence): boolean {
  return hold.cache === undefined
    ? hold.kind === undefined || hold.kind === "keep_warm"
    : hold.cache === "warm";
}

export const ClaudeQuotaWaitStatus = Schema.Literals(["held", "stalled", "waiting"]);
export type ClaudeQuotaWaitStatus = typeof ClaudeQuotaWaitStatus.Type;

export function claudeHoldWaitStatus(hold: HoldCacheEvidence): ClaudeQuotaWaitStatus {
  if (!isWarmClaudeHold(hold)) return "held";
  const refreshes =
    hold.refresh === undefined
      ? (hold.kind === undefined || hold.kind === "keep_warm") && hold.releaseBlocked !== true
      : hold.refresh === "scheduled";
  return refreshes && hold.accountSpent !== true ? "stalled" : "waiting";
}

export function isStalledClaudeHold(hold: HoldCacheEvidence): boolean {
  return claudeHoldWaitStatus(hold) === "stalled";
}

/** A manual switch can pick an account even when its usage reading is unavailable. */
export function hasHoldAccountChoice(
  state: ThreadAccountState | undefined,
  heldAccount: string | undefined,
): boolean {
  return heldAccount === undefined
    ? (state?.accounts.length ?? 0) > 1
    : (state?.accounts.some(
        (account) =>
          account.routerAlias !== heldAccount &&
          account.email?.toLowerCase() !== heldAccount.toLowerCase(),
      ) ?? false);
}

/** Automatic fallback needs known headroom. Actual admission remains the router's decision. */
export function hasHoldAccountAlternative(
  state: ThreadAccountState | undefined,
  heldAccount: string | undefined,
  model: string,
  now: number,
): boolean {
  if (!heldAccount) return false;
  return (
    state?.accounts.some((account) => {
      const windows = account.usageLimits.windows.filter(
        (window) =>
          claudeWindowApplies(window, model) &&
          (window.modelIds === undefined || window.modelIds.includes(model)),
      );
      return (
        account.routerAlias !== heldAccount &&
        account.email?.toLowerCase() !== heldAccount.toLowerCase() &&
        (account.models === undefined || account.models.includes(model)) &&
        (account.subscriptionEndsAt === undefined ||
          Date.parse(account.subscriptionEndsAt) > now) &&
        account.usageLimits.unavailable === undefined &&
        windows.length > 0 &&
        windows.every((window) => window.usedPercent < 99)
      );
    }) ?? false
  );
}

/** The quota router is waiting with a warm prompt cache. The reason may be a routing policy. */
export const OrchestratorMcpThreadStall = Schema.Struct({
  kind: Schema.Literal("keep_warm"),
  ...RouterHoldCache.fields,
  account: Schema.optional(Schema.String),
  /** The request is blocked by the router’s pin mechanism. */
  pinHold: Schema.optional(Schema.Literal(true)),
  waitingForAccount: Schema.optional(Schema.Literal(true)),
  resetUnknown: Schema.optional(Schema.Literal(true)),
  reason: Schema.optional(Schema.Literal("short_cap")),
  protectedReserve: Schema.optional(Schema.Literal(true)),
  usageHoldOverride: Schema.optional(Schema.Literal(true)),
  /**
   * The account is ahead of its usage pace, not nearly out; `resetAt` is when it is back on pace.
   * Not `paced`, which thread summaries use for the thread's own pacing.
   */
  aheadOfPace: Schema.optional(Schema.Literal(true)),
  /** When the usage limit resets and the thread runs at full speed again. */
  resetAt: IsoDateTime,
  /** When the next held request is sent. */
  releaseAt: IsoDateTime,
});

/** A router wait with no prompt cache refresh. */
export const OrchestratorMcpThreadAccountHold = Schema.Struct({
  waitStatus: Schema.optional(Schema.Literals(["held", "waiting"])),
  /** The router exposes its legacy release control for this request. */
  legacyRelease: Schema.optional(Schema.Literal(true)),
  ...RouterHoldCache.fields,
  reason: Schema.optional(Schema.Literal("short_cap")),
  protectedReserve: Schema.optional(Schema.Literal(true)),
  waitingForAccount: Schema.optional(Schema.Literal(true)),
  usageHoldOverride: Schema.optional(Schema.Literal(true)),
  /**
   * The router holds the thread because its account is ahead of its usage pace; `resetAt` is
   * when it is back on pace. Not `paced`, which thread summaries use for the thread's own pacing.
   */
  aheadOfPace: Schema.optional(Schema.Literal(true)),
  /** The account's email, or its alias when the email is unknown; absent when the router omits it. */
  account: Schema.optional(Schema.String),
  /** When the account gets quota back; null when the router does not know. */
  resetAt: Schema.NullOr(IsoDateTime),
  /** When the router checks the account again. */
  releaseAt: IsoDateTime,
});

/**
 * `release` lifts a hold (`restore` undoes it); `pause` ends the turn and resumes it at the reset.
 * `allow_fallback` lets a waiting pin use another account until the reset. Clients send its older
 * name `stop_waiting`, which older servers accept.
 */
export const ClaudeKeepWarmAction = Schema.Literals([
  "release",
  "restore",
  "switch",
  "compact",
  "pause",
  "stop_waiting",
  "allow_fallback",
]);
export type ClaudeKeepWarmAction = typeof ClaudeKeepWarmAction.Type;

export const DEFAULT_CLAUDE_HOLD_OVERRIDE_MINUTES = 30;

export const ClaudeKeepWarmActionInput = Schema.Struct({
  threadId: ThreadId,
  action: ClaudeKeepWarmAction,
  forMinutes: Schema.optional(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 10080 }))),
  untilReset: Schema.optional(Schema.Boolean),
});
export type ClaudeKeepWarmActionInput = typeof ClaudeKeepWarmActionInput.Type;

export class ClaudeKeepWarmActionError extends Schema.TaggedError<ClaudeKeepWarmActionError>()(
  "ClaudeKeepWarmActionError",
  {
    threadId: ThreadId,
    detail: Schema.String,
  },
) {
  override get message(): string {
    return this.detail;
  }
}
