import * as Schema from "effect/Schema";

import { IsoDateTime, ThreadId } from "./baseSchemas.ts";
import { claudeWindowApplies } from "./providerUsageLimits.ts";
import type { ThreadAccountState } from "./threadAccount.fork.ts";

/**
 * A CLIProxyAPI quota router holding a Claude turn's requests. Warm stalls refresh the
 * prompt cache periodically. A `kind: "pin"` hold blocks the request until placement changes
 * or the account admits it. The cause can be a waiting pin or a router policy.
 */
export const ClaudeKeepWarmHold = Schema.Struct({
  kind: Schema.optionalKey(Schema.Literal("pin")),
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
   * When the hold's cause ends: the account's blocking window resets. A pin hold with no known
   * reset repeats `releaseAt`.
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
   * Start of the held request: for a pin hold, a direct root request on this pin; for a keep-warm
   * hold, any request of the session (a subagent's reports its root session).
   */
  quotaWaitSince: Schema.optionalKey(IsoDateTime),
  /** The held account: its email, or the proxy's alias for it when the email is unknown. */
  account: Schema.optionalKey(Schema.String),
  /** Set on the ended notice of a hold the user released, while holds stay off (until `resetAt`). */
  released: Schema.optionalKey(Schema.Boolean),
  /** Explicit expiration of a usage-policy override. Legacy warm releases expire at resetAt. */
  overrideUntil: Schema.optionalKey(IsoDateTime),
  /**
   * Quota router 0.72: only a native subagent of the turn waits, while the root sits in its Agent
   * call. The root's own cache is not refreshed, so this is not a root wait (rule 1.7).
   */
  subagentWait: Schema.optionalKey(
    Schema.Struct({
      kind: Schema.Literals(["stall", "hold"]),
      account: Schema.optionalKey(Schema.String),
      reason: Schema.optionalKey(Schema.String),
      since: Schema.optionalKey(IsoDateTime),
    }),
  ),
});
export type ClaudeKeepWarmHold = typeof ClaudeKeepWarmHold.Type;

/**
 * T3 moved (or could not move) a held native subagent off its blocked root turn before the root's
 * prompt cache expired (router rule 1.7). The server tells the parent through a message.
 */
export const ClaudeHeldSubagentMove = Schema.Struct({
  outcome: Schema.Literals(["moved", "failed"]),
  toolUseId: Schema.String,
  description: Schema.optionalKey(Schema.String),
  kind: Schema.Literals(["stall", "hold"]),
  account: Schema.optionalKey(Schema.String),
  reason: Schema.optionalKey(Schema.String),
  resetAt: Schema.optionalKey(IsoDateTime),
});
export type ClaudeHeldSubagentMove = typeof ClaudeHeldSubagentMove.Type;

/**
 * The router's current warm entry for a conversation (quota router 0.72 `control/cache?session=`):
 * `cold` is the router's answer that nothing is warm; `unsupported` is a router without the lookup.
 */
export type RouterSessionCache =
  | { readonly kind: "entry"; readonly expiresAt: string; readonly ttlMs: number }
  | { readonly kind: "cold" }
  | { readonly kind: "unsupported" };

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

/**
 * What MCP thread summaries report while a running thread's requests are held: the turn is
 * waiting on the provider's usage limit, not hung. About one model step still runs per hour.
 */
export const OrchestratorMcpThreadStall = Schema.Struct({
  kind: Schema.Literal("keep_warm"),
  reason: Schema.optional(Schema.Literal("short_cap")),
  protectedReserve: Schema.optional(Schema.Literal(true)),
  usageHoldOverride: Schema.optional(Schema.Literal(true)),
  /** When the usage limit resets and the thread runs at full speed again. */
  resetAt: IsoDateTime,
  /** When the next held request is sent. */
  releaseAt: IsoDateTime,
});

/**
 * What MCP thread summaries report while a router blocks the current request, whether because
 * of a waiting pin or a router policy. Older environments decode this separately from `stalled`.
 */
export const OrchestratorMcpThreadAccountHold = Schema.Struct({
  reason: Schema.optional(Schema.Literal("short_cap")),
  protectedReserve: Schema.optional(Schema.Literal(true)),
  waitingForAccount: Schema.optional(Schema.Literal(true)),
  usageHoldOverride: Schema.optional(Schema.Literal(true)),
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

/** The client RPC's input: older clients expect no result, so only a flagged call gets warnings. */
export const ClaudeKeepWarmActionRpcInput = Schema.Struct({
  ...ClaudeKeepWarmActionInput.fields,
  reportPinWarning: Schema.optional(Schema.Literal(true)),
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
