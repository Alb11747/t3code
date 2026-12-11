import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";

/**
 * Fork: the quota router's account-choice control (router rule `account-choice`, built by the
 * router rewrite). T3 owns every thread's choice and sends it as request headers; a change reaches a
 * running provider process early through a temporary override that the router keeps in a file,
 * renews and lets lapse itself. T3 never renews or deletes overrides.
 */

/**
 * `GET control`'s capability: present on routers that take overrides, listing which optional parts
 * they honour. `move` moves a warm thread on a deliberate switch; `wait_after` reads
 * `X-T3-Account-Wait-After`.
 */
export const RouterAccountChoiceCapability = Schema.Struct({
  move: Schema.optional(Schema.Boolean),
  wait_after: Schema.optional(Schema.Boolean),
});
export type RouterAccountChoiceCapability = typeof RouterAccountChoiceCapability.Type;

/** One stored override, keyed by thread and native session; `version` is epoch ms. */
export const RouterAccountOverride = Schema.Struct({
  thread_id: Schema.String,
  session_id: Schema.String,
  account: Schema.NullOr(Schema.String),
  wait: Schema.Boolean,
  wait_after: Schema.optional(Schema.String),
  version: Schema.Number,
  expires_at: Schema.optional(Schema.String),
  actor: Schema.optional(Schema.String),
});
export type RouterAccountOverride = typeof RouterAccountOverride.Type;

/**
 * `PUT control/account-choice`'s answer: the stored override, or `ignored: "older"` when the router
 * already holds a newer version for that thread and session. `current`, when a router reports it,
 * is the account the conversation is on after the write.
 */
export const RouterAccountOverrideReply = Schema.Union([
  Schema.Struct({
    ignored: Schema.Literal("older"),
    version: Schema.Number,
    current: Schema.optional(Schema.NullOr(Schema.String)),
  }),
  Schema.Struct({
    ...RouterAccountOverride.fields,
    current: Schema.optional(Schema.NullOr(Schema.String)),
  }),
]);
export type RouterAccountOverrideReply = typeof RouterAccountOverrideReply.Type;

export const isIgnoredOverride = (
  reply: RouterAccountOverrideReply,
): reply is Extract<RouterAccountOverrideReply, { readonly ignored: "older" }> =>
  "ignored" in reply;

export interface RouterAccountOverrideInput {
  readonly threadId: string;
  /** The provider's native session id, as the router reads it from requests. */
  readonly session: string;
  /** Router alias; null returns the thread to automatic routing. */
  readonly account: string | null;
  readonly wait: boolean;
  /** Epoch ms after which a stopped wait waits again; only for routers listing `wait_after`. */
  readonly waitAfter?: number | undefined;
  /** The choice's version, epoch ms. */
  readonly version: number;
  /** A deliberate switch: the router moves the thread now, warm cache or cold. */
  readonly move?: boolean | undefined;
}

export const routerAccountOverrideBody = (input: RouterAccountOverrideInput) => ({
  thread_id: input.threadId,
  session_id: input.session,
  account: input.account,
  wait: input.wait,
  ...(input.waitAfter === undefined
    ? {}
    : { wait_after: DateTime.formatIso(DateTime.makeUnsafe(input.waitAfter)) }),
  version: input.version,
  ...(input.move === true ? { move: true } : {}),
});
