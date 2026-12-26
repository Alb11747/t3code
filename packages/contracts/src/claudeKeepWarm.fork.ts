import * as Schema from "effect/Schema";

import { IsoDateTime, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";
import { claudeWindowApplies, type UsageLimitSourceAccount } from "./providerUsageLimits.ts";
import type { ThreadAccountState } from "./threadAccount.fork.ts";

/**
 * A CLIProxyAPI quota router holding a Claude turn's requests. The router reports the kind: its
 * `keep_warm` rows (no `kind` here) are stalls, which refresh the prompt cache periodically; its
 * `pin` rows are holds, which block the request until placement changes or the account admits it.
 */
export const ClaudeKeepWarmHold = Schema.Struct({
  kind: Schema.optionalKey(Schema.Literal("pin")),
  /**
   * The router's own reason for the wait, verbatim (for example `protected_reserve`, `short_cap`,
   * `worker_pace`, `account_bound`). Absent on older servers and when the router names none.
   */
  routerReason: Schema.optionalKey(Schema.String),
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
   * The held account has nothing left, by the router's own live reading. A release lifts the
   * router's reserves, not that limit, and lets the router move the thread to another account at
   * once, which rewrites a warm cache. A compaction could not run either.
   */
  accountSpent: Schema.optionalKey(Schema.Literal(true)),
  /**
   * Whether a pin's prompt cache still lives, as the router reports it. A pin only says that no
   * refresh is allowed, which on a spent account does not end the cache. Absent when unknown.
   */
  cache: Schema.optionalKey(Schema.Literals(["warm", "cold"])),
  /** When a pin's warm cache expires, if the router knows. */
  cacheExpiresAt: Schema.optionalKey(IsoDateTime),
  /**
   * When the hold's cause ends: the account's blocking window resets. A pin hold with no known
   * reset repeats `releaseAt`.
   */
  resetAt: IsoDateTime,
  /** Set when the router knows no reset, such as for an account the hub cannot use right now. */
  resetUnknown: Schema.optionalKey(Schema.Boolean),
  /** The hold's blocking window is the weekly one; absent means the 5-hour window. */
  window: Schema.optionalKey(Schema.Literal("7d")),
  /** When the proxy forwards the held request, or for a pin hold checks the account again. */
  releaseAt: IsoDateTime,
  /**
   * Start of the held request: for a pin hold, a direct root request on this pin; for a keep-warm
   * hold, any request of the session (a subagent's reports its root session).
   */
  quotaWaitSince: Schema.optionalKey(IsoDateTime),
  /** The held account: its email, or the proxy's alias for it when the email is unknown. */
  account: Schema.optionalKey(Schema.String),
  /** The provider-native subagent whose request waits, when it is known not to be the thread's own. */
  subagentThreadId: Schema.optionalKey(ThreadId),
  /** Set on the ended notice of a hold the user released, while holds stay off (until `resetAt`). */
  released: Schema.optionalKey(Schema.Boolean),
  /** A release still exists but its tier or usage ceiling permits a live wait. */
  activeRelease: Schema.optionalKey(Schema.Literal(true)),
  /** Explicit expiration of a usage-policy override. Legacy warm releases expire at resetAt. */
  overrideUntil: Schema.optionalKey(IsoDateTime),
  permanent: Schema.optionalKey(Schema.Literal(true)),
  tier: Schema.optionalKey(Schema.Literals(["priority", "full"])),
  maxUsedPercent: Schema.optionalKey(
    Schema.Number.check(Schema.isBetween({ minimum: 0, maximum: 100 })),
  ),
  scope: Schema.optionalKey(Schema.Literals(["account", "overall"])),
  /** For a reserve or cap: the used share of the blocking window, and the share where it starts. */
  usedPercent: Schema.optionalKey(Schema.Number),
  limitPercent: Schema.optionalKey(Schema.Number),
});
export type ClaudeKeepWarmHold = typeof ClaudeKeepWarmHold.Type;

/** Router rule `stall-or-hold`: a warm wait is stalled, a cold one held. */
export type ClaudeWaitKind = "stalled" | "held";

export interface ClaudeWaitState {
  /** Taken verbatim from the router's report (`keep_warm` → stalled, `pin` → held). */
  readonly kind: ClaudeWaitKind;
  /** The router's reason, or null when it gave none. */
  readonly reason: string | null;
}

/**
 * Fork: the one place that names a Claude router wait. The kind comes only from the router's
 * report; no reason flag, cache time or other T3-side signal changes it. A `released` hold runs
 * under an override, so it is not a wait.
 */
export function classifyWait(hold: ClaudeKeepWarmHold | null | undefined): ClaudeWaitState | null {
  return hold == null || hold.released === true ? null : claudeWaitOf(hold);
}

/** `classifyWait` for a hold known to be a wait, such as the one an ended or released notice had. */
export function claudeWaitOf(hold: ClaudeKeepWarmHold): ClaudeWaitState {
  const kind: ClaudeWaitKind = hold.kind === "pin" ? "held" : "stalled";
  // Holds persisted before `routerReason` carry only the two reasons T3 used to keep.
  const reason =
    hold.routerReason ||
    (hold.protectedReserve
      ? "protected_reserve"
      : hold.reason === "short_cap"
        ? "short_cap"
        : null);
  return { kind, reason };
}

/** Router reasons that keep part of a usage window back, rather than limit how much runs at once. */
export const RESERVE_REASONS: ReadonlySet<string> = new Set([
  "protected_reserve",
  "worker_cap",
  "short_cap",
]);

/** What a reserve hold has left and keeps back, in percent of the window's limit, when known. */
export function holdReserve(
  hold: ClaudeKeepWarmHold,
): { readonly left: number; readonly kept: number } | null {
  return hold.usedPercent === undefined || hold.limitPercent === undefined
    ? null
    : { left: 100 - hold.usedPercent, kept: 100 - hold.limitPercent };
}

/**
 * A pin waiting for its spent account. An override sends the request to that account anyway, so
 * Run now would only hit its limit; allowing fallback is the way out. A reserve or cap holds an
 * account that still has quota, so there Run now helps.
 */
export const waitsForPinnedAccount = (hold: ClaudeKeepWarmHold): boolean =>
  hold.kind === "pin" &&
  hold.waitingForAccount === true &&
  (hold.accountSpent === true || !RESERVE_REASONS.has(claudeWaitOf(hold).reason ?? ""));

/** Whether Run now can send this hold's requests on the account it waits for. */
export const canRunNow = (hold: ClaudeKeepWarmHold): boolean =>
  hold.accountSpent !== true &&
  !waitsForPinnedAccount(hold) &&
  (hold.kind !== "pin" || hold.usageHoldOverride === true);

/** The failure code of a delegate's turn the quota router refused instead of holding. */
export const ROUTER_WORK_QUOTA_PAUSE = "router_work_quota_pause";

/**
 * Whether Run now can continue a refused turn. The router starts a refusal by its own policy with
 * "Quota admission deferred" and one by a used-up account with "Usage limit reached".
 */
export const canRunRefusedNow = (
  code: string | null | undefined,
  message: string | null | undefined,
): boolean =>
  code === ROUTER_WORK_QUOTA_PAUSE && message?.startsWith("Quota admission deferred") === true;

const ROUTER_REASON_TEXT: ReadonlyMap<string, string> = new Map([
  ["protected_reserve", "usage reserve"],
  ["worker_cap", "worker usage reserve"],
  ["dispatch_limit", "usage reserve"],
  ["short_cap", "short-session cap"],
  ["reserve", "cache refresh reserve"],
  ["keep_alive_room", "cache refresh reserve"],
  ["worker_pace", "worker pace"],
  ["paced_session", "session pace"],
  ["account_bound", "bound to its account"],
  // The router says no_room for any refused admission, such as a warm thread that must stay on its
  // account, so it never means that every account is out.
  ["no_room", "waiting for room"],
  ["admission", "waiting for room"],
  ["capped", "account near its limit"],
  ["quota_margin", "account near its limit"],
  ["quota_unknown", "account usage unknown"],
  ["excluded", "account unavailable"],
  ["proxy_excluded", "account unavailable"],
  ["near_reset", "near its reset"],
]);

/** Server text for a router reason; a reason this version doesn't know shows as the router wrote it. */
export const routerReasonText = (reason: string): string =>
  ROUTER_REASON_TEXT.get(reason) ?? reason.replaceAll("_", " ");

/** Whether `account` is the one a hold names, by email or by the router's alias. */
export const isHoldAccount = (
  account: UsageLimitSourceAccount,
  heldAccount: string | undefined,
): boolean =>
  heldAccount !== undefined &&
  (account.routerAlias === heldAccount ||
    account.email?.toLowerCase() === heldAccount.toLowerCase());

/** A manual switch can pick an account even when its usage reading is unavailable. */
export function hasHoldAccountChoice(
  state: ThreadAccountState | undefined,
  heldAccount: string | undefined,
): boolean {
  return heldAccount === undefined
    ? (state?.accounts.length ?? 0) > 1
    : (state?.accounts.some((account) => !isHoldAccount(account, heldAccount)) ?? false);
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
        !isHoldAccount(account, heldAccount) &&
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

/**
 * What MCP thread summaries report while a running thread is stalled (the router's `keep_warm`
 * kind): the turn waits on a usage limit with its prompt cache kept warm, not hung.
 */
export const OrchestratorMcpThreadStall = Schema.Struct({
  kind: Schema.Literal("keep_warm"),
  reason: Schema.optional(Schema.Literal("short_cap")),
  /** The router's reason for the stall, verbatim. */
  routerReason: Schema.optional(Schema.String),
  /** The router knows no reset; `resetAt` repeats `releaseAt`. */
  resetUnknown: Schema.optional(Schema.Literal(true)),
  /** The thread's built-in subagent that waits, when known; the thread itself may be idle. */
  subagentThreadId: Schema.optional(ThreadId),
  protectedReserve: Schema.optional(Schema.Literal(true)),
  usageHoldOverride: Schema.optional(Schema.Literal(true)),
  /** The used share of the limit, and the share at which the router's reserve starts. */
  usedPercent: Schema.optional(Schema.Number),
  limitPercent: Schema.optional(Schema.Number),
  /** When the usage limit resets and the thread runs at full speed again. */
  resetAt: IsoDateTime,
  /** When the next held request is sent. */
  releaseAt: IsoDateTime,
});

/**
 * What MCP thread summaries report while a thread is held (the router's `pin` kind): the router
 * blocks the request without refreshing any remaining warm cache. Sent as `held` and, for older
 * environments, as `accountHold`.
 */
export const OrchestratorMcpThreadAccountHold = Schema.Struct({
  cache: ClaudeKeepWarmHold.fields.cache,
  cacheExpiresAt: ClaudeKeepWarmHold.fields.cacheExpiresAt,
  reason: Schema.optional(Schema.Literal("short_cap")),
  /** The router's reason for the hold, verbatim. */
  routerReason: Schema.optional(Schema.String),
  /** The thread's built-in subagent that waits, when known; the thread itself may be idle. */
  subagentThreadId: Schema.optional(ThreadId),
  protectedReserve: Schema.optional(Schema.Literal(true)),
  waitingForAccount: Schema.optional(Schema.Literal(true)),
  usageHoldOverride: Schema.optional(Schema.Literal(true)),
  usedPercent: Schema.optional(Schema.Number),
  limitPercent: Schema.optional(Schema.Number),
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

export const ClaudeKeepWarmActionInput = Schema.Struct({
  threadId: ThreadId,
  action: ClaudeKeepWarmAction,
  forMinutes: Schema.optional(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 10080 }))),
  untilReset: Schema.optional(Schema.Boolean),
  expiresAt: Schema.optional(IsoDateTime),
  permanent: Schema.optional(Schema.Boolean),
  requestId: Schema.optional(Schema.String.check(Schema.isUUID())),
  tier: Schema.optional(Schema.Literals(["priority", "full"])),
  maxUsedPercent: Schema.optional(
    Schema.Finite.check(Schema.isBetween({ minimum: 0, maximum: 100 })),
  ),
  scope: Schema.optional(Schema.Literals(["account", "overall"])),
});
export type ClaudeKeepWarmActionInput = typeof ClaudeKeepWarmActionInput.Type;

/** The client RPC's input: older clients expect no result, so only a flagged call gets warnings. */
export const ClaudeKeepWarmActionRpcInput = Schema.Struct({
  ...ClaudeKeepWarmActionInput.fields,
  reportPinWarning: Schema.optional(Schema.Literal(true)),
  reportBackgroundWork: Schema.optional(Schema.Literal(true)),
});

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

/**
 * Run now for one account: releases every live held turn the hub reports on that router alias,
 * one by one with `release`'s own options and checks. Skips what Run now does not offer per thread.
 */
export const ClaudeKeepWarmAccountReleaseInput = Schema.Struct({
  /** The usage-limit source (hub) that reports the holds. */
  sourceId: TrimmedNonEmptyString,
  /** The account's email, or the router's alias for it as the hub's routing lists it. */
  account: TrimmedNonEmptyString,
  forMinutes: ClaudeKeepWarmActionInput.fields.forMinutes,
  expiresAt: ClaudeKeepWarmActionInput.fields.expiresAt,
  permanent: ClaudeKeepWarmActionInput.fields.permanent,
  tier: ClaudeKeepWarmActionInput.fields.tier,
  maxUsedPercent: ClaudeKeepWarmActionInput.fields.maxUsedPercent,
  scope: ClaudeKeepWarmActionInput.fields.scope,
});
export type ClaudeKeepWarmAccountReleaseInput = typeof ClaudeKeepWarmAccountReleaseInput.Type;

export const ClaudeKeepWarmAccountReleaseResult = Schema.Struct({
  sourceId: Schema.String,
  account: Schema.String,
  released: Schema.Array(ThreadId),
  skipped: Schema.Array(Schema.Struct({ threadId: ThreadId, reason: Schema.String })),
  failed: Schema.Array(Schema.Struct({ threadId: ThreadId, detail: Schema.String })),
});
export type ClaudeKeepWarmAccountReleaseResult = typeof ClaudeKeepWarmAccountReleaseResult.Type;

export class ClaudeKeepWarmAccountReleaseError extends Schema.TaggedError<ClaudeKeepWarmAccountReleaseError>()(
  "ClaudeKeepWarmAccountReleaseError",
  { detail: Schema.String },
) {
  override get message(): string {
    return this.detail;
  }
}
