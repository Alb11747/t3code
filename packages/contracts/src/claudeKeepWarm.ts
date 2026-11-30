import * as Schema from "effect/Schema";

import { IsoDateTime, ThreadId } from "./baseSchemas.ts";

/**
 * A CLIProxyAPI quota router holding a Claude turn's requests: by default to keep a nearly
 * exhausted account's prompt cache warm, or (`kind: "pin"`) because the thread's pin waits for its
 * account when it runs out. Clients without `kind` read every hold as keep-warm.
 */
export const ClaudeKeepWarmHold = Schema.Struct({
  kind: Schema.optionalKey(Schema.Literal("pin")),
  /**
   * With `kind: "pin"`: the account reached its short-session cap, which the router enforces on
   * pinned and unpinned threads alike, so stopping a pin's wait cannot end it.
   */
  reason: Schema.optionalKey(Schema.Literal("short_cap")),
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
   * Start of the held request: for a pin hold, a direct root request on this pin; for a keep-warm
   * hold, any request of the session (a subagent's reports its root session).
   */
  quotaWaitSince: Schema.optionalKey(IsoDateTime),
  /** The held account: its email, or the proxy's alias for it when the email is unknown. */
  account: Schema.optionalKey(Schema.String),
  /** Set on the ended notice of a hold the user released, while holds stay off (until `resetAt`). */
  released: Schema.optionalKey(Schema.Boolean),
});
export type ClaudeKeepWarmHold = typeof ClaudeKeepWarmHold.Type;

/**
 * What MCP thread summaries report while a running thread's requests are held: the turn is
 * waiting on the provider's usage limit, not hung. About one model step still runs per hour.
 */
export const OrchestratorMcpThreadStall = Schema.Struct({
  kind: Schema.Literal("keep_warm"),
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

/**
 * What MCP thread summaries report while a running thread waits for the account its pin names, or
 * (`reason: "short_cap"`) for an account at its short-session cap: a sibling of `stalled`, so
 * linked environments on older versions still decode the summary.
 */
export const OrchestratorMcpThreadAccountHold = Schema.Struct({
  reason: Schema.optional(Schema.Literal("short_cap")),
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
 * Keep-warm: `release` stops holding until the reset (`restore` undoes it), `switch` moves to
 * another account, `compact` compacts on the warm account and continues, `pause` ends the turn as
 * a usage limit. Pin hold: `stop_waiting` (or `release`, from older clients) keeps the account but
 * stops waiting for it until the hold's reset, when the thread waits again. Short-cap holds support `pause` and explicit account switches.
 */
export const ClaudeKeepWarmAction = Schema.Literals([
  "release",
  "restore",
  "switch",
  "compact",
  "pause",
  "stop_waiting",
]);
export type ClaudeKeepWarmAction = typeof ClaudeKeepWarmAction.Type;

export const ClaudeKeepWarmActionInput = Schema.Struct({
  threadId: ThreadId,
  action: ClaudeKeepWarmAction,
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
