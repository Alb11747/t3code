import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";

import { IsoDateTime, NonNegativeInt, ThreadId } from "./baseSchemas.ts";
import { ModelSelection } from "./modelSelection.ts";
import { ProviderInstanceId } from "./providerInstance.ts";
import {
  CodexCreditPolicy,
  CodexPrimedReset,
  RouterAccountAlias,
  ServerProviderUsageLimits,
  UsageLimitSourceAccount,
} from "./providerUsageLimits.ts";
import { ProviderDriverKind } from "./providerInstance.ts";
import type { ServerProvider } from "./server.ts";
import { UsageLimitSourceId } from "./usageLimitSourceId.ts";

/**
 * The router account a thread's requests go to. `stall` waits for that account when it runs out;
 * otherwise the router falls back to another account.
 */
export const ThreadAccountChoice = Schema.Struct({
  /** The hub whose router holds the pin. */
  sourceId: UsageLimitSourceId,
  account: RouterAccountAlias,
  stall: Schema.Boolean,
  /**
   * Fork: when `stall` is false only because the user stopped waiting on a held thread, the reset
   * after which it waits again. Read `stall` through `threadAccountChoiceStalls`.
   */
  stallResumesAt: Schema.optional(IsoDateTime),
  /** The provider instance the choice was made for; absent on choices stored before it was kept. */
  instanceId: Schema.optional(ProviderInstanceId),
});
export type ThreadAccountChoice = typeof ThreadAccountChoice.Type;

/** Fork: when a stopped wait ends (epoch milliseconds), or null when the choice has none. */
export const threadAccountChoiceResumesAt = (
  choice: ThreadAccountChoice | null | undefined,
): number | null =>
  choice && !choice.stall && choice.stallResumesAt !== undefined
    ? Date.parse(choice.stallResumesAt)
    : null;

/** Fork: whether the choice waits when its account runs out at `now` (epoch milliseconds). */
export const threadAccountChoiceStalls = (choice: ThreadAccountChoice, now: number): boolean => {
  const resumesAt = threadAccountChoiceResumesAt(choice);
  return choice.stall || (resumesAt !== null && resumesAt <= now);
};

/**
 * Fork: the version a changed choice stores (`accountChoiceAt`): now, but always above the previous
 * version and above `above` (a router version another client set), so versions only increase even
 * when the clock steps back or another client's clock runs ahead. Epoch milliseconds in, ISO out.
 */
export const nextAccountChoiceVersion = (
  previous: string | null | undefined,
  now: number,
  above?: number,
): string => {
  const prior = previous == null ? Number.NaN : Date.parse(previous);
  const floor = Math.max(
    Number.isFinite(prior) ? prior + 1 : 0,
    above === undefined ? 0 : above + 1,
  );
  return DateTime.formatIso(DateTime.makeUnsafe(Math.max(now, floor)));
};

/** Fork: a stored choice's version as the router reads it (epoch ms); 0 for a choice without one. */
export const accountChoiceVersionMs = (accountChoiceAt: string | null | undefined): number => {
  const parsed = accountChoiceAt == null ? Number.NaN : Date.parse(accountChoiceAt);
  return Number.isFinite(parsed) ? parsed : 0;
};

/**
 * Fork: whether two stored choices route the same. Aliases compare as stored: an alias rename keeps
 * its version through `keepVersion`, not through this check.
 */
export const threadAccountChoiceSame = (
  a: ThreadAccountChoice | null | undefined,
  b: ThreadAccountChoice | null | undefined,
): boolean =>
  a == null || b == null
    ? (a ?? null) === (b ?? null)
    : a.sourceId === b.sourceId &&
      a.account === b.account &&
      a.stall === b.stall &&
      a.stallResumesAt === b.stallResumesAt &&
      a.instanceId === b.instanceId;

/** Fork: a usage window by its router name: the 5-hour or the weekly one. */
export const UsageWindowKey = Schema.Literals(["5h", "7d"]);
export type UsageWindowKey = typeof UsageWindowKey.Type;

/** Fork: whether the provider's requests go through a CLI Proxy hub. */
export const providerBehindHub = (provider: Pick<ServerProvider, "auth" | "usageLimits">) =>
  provider.auth.type === "customEndpoint" ||
  (provider.usageLimits?.unavailable?.reason === "unsupported" && provider.auth.type !== "apiKey");

/** Fork: whether the quota router routes this provider's requests: Claude or Codex behind a hub. */
export const providerBehindRouter = (
  provider: Pick<ServerProvider, "driver" | "auth" | "usageLimits">,
): boolean =>
  (provider.driver === "codex" || provider.driver === "claudeAgent") && providerBehindHub(provider);

/**
 * Fork: the Coordinator mark as menus offer it: undefined (hidden) off a hub, where nothing reads
 * it, unless it is already set, so it can still be cleared, or the server does not support it.
 */
export const coordinatorForMenu = (
  coordinator: boolean | undefined,
  provider: Pick<ServerProvider, "driver" | "auth" | "usageLimits"> | undefined,
): boolean | undefined =>
  coordinator === true ||
  (coordinator === false && provider !== undefined && providerBehindRouter(provider))
    ? coordinator
    : undefined;

/** The choice when it applies to `instanceId`; a provider or model switch leaves it stale. */
export const threadAccountChoiceFor = (
  choice: ThreadAccountChoice | null | undefined,
  instanceId: string,
): ThreadAccountChoice | null =>
  choice && (choice.instanceId === undefined || choice.instanceId === instanceId) ? choice : null;

/**
 * A Claude conversation at least this large with a warm cache can compact on its account before a
 * move (`compactFirst`), so the new account writes only the compacted context. A compaction leaves
 * about 20-45K tokens, so compacting a smaller one saves little and loses detail.
 */
export const THREAD_ACCOUNT_MOVE_COMPACTION_MIN_TOKENS = 60_000;

/** Shown before, and returned instead of, moving a conversation its account owns. */
export const THREAD_ACCOUNT_MOVE_WARNING =
  "This conversation is bound to its current account, so switching drops its earlier thinking (it is tied to that account; messages, tool results and files stay) and re-sends the context as a cold cache write.";

/**
 * Fork: a deliberate switch still pending: the thread chose `to`, but the router keeps the
 * conversation on `current` (a warm stay or a hold, not a fallback because `to` is out).
 */
export const ThreadAccountSwitchPending = Schema.Struct({
  to: Schema.String,
  current: Schema.String,
});
export type ThreadAccountSwitchPending = typeof ThreadAccountSwitchPending.Type;

/**
 * `modelSelection` is what the thread's next message would use: the composer's unsent choice, else
 * the thread's. A draft with no server thread yet omits `threadId`.
 */
export const ThreadAccountStateInput = Schema.Struct({
  threadId: Schema.optional(ThreadId),
  modelSelection: ModelSelection,
});
export type ThreadAccountStateInput = typeof ThreadAccountStateInput.Type;

/** Null when the provider instance does not route through one quota-router hub with two or more accounts. */
export const ThreadAccountState = Schema.NullOr(
  Schema.Struct({
    sourceId: UsageLimitSourceId,
    instanceId: ProviderInstanceId,
    /** The hub's accounts for the provider, each with its `routerAlias`. */
    accounts: Schema.Array(UsageLimitSourceAccount),
    /** The account the router would use for this thread's next request, when it can tell. */
    next: Schema.NullOr(RouterAccountAlias),
    /** Retired router steer; always null. Remove after one release (batch 3 = 2026-12-10). */
    steer: Schema.optional(Schema.NullOr(RouterAccountAlias)),
    /** The account an account-bound conversation is tied to; only an explicit move changes it. */
    owner: Schema.NullOr(RouterAccountAlias),
    /** The host takes `compactFirst` on a set; older hosts omit it and would switch at once. */
    compactFirst: Schema.optional(Schema.Boolean),
    /** `compactFirst` also stops a warm stall's held turn and compacts it before the move. */
    compactsHeld: Schema.optional(Schema.Boolean),
    /** Fork: a deliberate switch the router has not carried out yet; older hosts omit it. */
    switchPending: Schema.optional(Schema.NullOr(ThreadAccountSwitchPending)),
  }),
);
export type ThreadAccountState = typeof ThreadAccountState.Type;

/** `compaction`: the first request after a compaction, which starts a new cache and can move. */
export const ThreadAccountRequestKind = Schema.Literals(["next", "compaction"]);
export type ThreadAccountRequestKind = typeof ThreadAccountRequestKind.Type;

export const ThreadAccountPreviewInput = Schema.Struct({
  ...ThreadAccountStateInput.fields,
  kind: ThreadAccountRequestKind,
  /** Skips the server's few-second shared read, for the check just before a send. */
  fresh: Schema.optional(Schema.Boolean),
});
export type ThreadAccountPreviewInput = typeof ThreadAccountPreviewInput.Type;

/**
 * Where the router would send the thread's request of that kind. Null when the provider does not
 * route through one hub with two or more accounts, or the router cannot preview picks.
 */
export const ThreadAccountPreview = Schema.NullOr(
  Schema.Struct({
    account: Schema.NullOr(RouterAccountAlias),
    /** The account the conversation is on now, when the router knows it. */
    current: Schema.NullOr(RouterAccountAlias),
    /** The router's reason, such as `warm`, `pinned` or `placed`. */
    basis: Schema.NullOr(Schema.String),
    /** An older router answered for the next ordinary request instead of this kind. */
    approximate: Schema.Boolean,
    /** The pick can change when the thread's context size crosses this many tokens. */
    switchBelowContextTokens: Schema.NullOr(Schema.Number),
  }),
);
export type ThreadAccountPreview = typeof ThreadAccountPreview.Type;

/** Agent-facing; web and mobile show their own translated copy of this text. */
export const ROUTER_PIN_MAY_LINGER =
  "The thread’s choice was saved, but the router has not confirmed it yet. Requests already running may still use the previous account until the next turn.";

/** Agent-facing, for a deliberate switch the router has not carried out yet. */
export const ROUTER_SWITCH_PENDING =
  "The thread’s account switch was saved, but the router still has the conversation on its previous account. The switch shows as pending until the router reports the new account; there is nothing to retry.";

/** `account: null` returns the thread to automatic routing. */
export const ThreadAccountSetInput = Schema.Struct({
  threadId: ThreadId,
  account: Schema.NullOr(RouterAccountAlias),
  stall: Schema.optional(Schema.Boolean),
  reportPinWarning: Schema.optional(Schema.Literal(true)),
  /** Fork: with `stall: false`, the reset after which the thread waits when out again. */
  stallResumesAt: Schema.optional(IsoDateTime),
  /** Acknowledges THREAD_ACCOUNT_MOVE_WARNING; required to move an owned conversation. */
  dropThinking: Schema.optional(Schema.Boolean),
  /**
   * Opt in to compacting a large warm Claude conversation before the move. A queued compaction
   * returns "pending" and applies the move after it finishes.
   */
  compactFirst: Schema.optional(Schema.Boolean),
  /** With `compactFirst`: refuse instead of moving at once when the move cannot compact first. */
  requireCompaction: Schema.optional(Schema.Literal(true)),
});
export type ThreadAccountSetInput = typeof ThreadAccountSetInput.Type;

/** The quota router's provider names. */
export const RouterProvider = Schema.Literals(["claude", "codex"]);
export type RouterProvider = typeof RouterProvider.Type;

export const ThreadAccountRoutingInput = Schema.Struct({ sourceId: UsageLimitSourceId });
export type ThreadAccountRoutingInput = typeof ThreadAccountRoutingInput.Type;

const RoutedThread = Schema.NullOr(Schema.Struct({ id: ThreadId, title: Schema.String }));

/**
 * A hub's controls as its router lists them (`GET control`), joined to T3 threads by native
 * session. `active: false` marks a choice T3 stores that the router does not list, such as an
 * expired pin that the thread's next turn re-applies. `thread` is null for a session T3 does not
 * know, which `session` (a native session id prefix) names. Null when the hub is disabled or keyless.
 */
const routingNaming = <Account extends Schema.Top>(account: Account) =>
  Schema.NullOr(
    Schema.Struct({
      /** Retired router steers; always empty. Remove after one release (batch 3 = 2026-12-10). */
      steers: Schema.optional(
        Schema.Array(
          Schema.Struct({
            provider: RouterProvider,
            account,
            active: Schema.Boolean,
            expiresAt: Schema.optional(IsoDateTime),
          }),
        ),
      ),
      pins: Schema.Array(
        Schema.Struct({
          account,
          stall: Schema.Boolean,
          active: Schema.Boolean,
          /** Absent on a stored choice the router does not list. */
          expiresAt: Schema.optional(IsoDateTime),
          thread: RoutedThread,
          session: Schema.NullOr(Schema.String),
        }),
      ),
      /**
       * Fork: the router's temporary account-choice overrides (routers with `account_choice`) for
       * this environment's threads; `matchesT3` is false when another client set a newer one.
       */
      overrides: Schema.optional(
        Schema.Array(
          Schema.Struct({
            account: Schema.NullOr(account),
            wait: Schema.Boolean,
            waitAfter: Schema.optional(IsoDateTime),
            version: IsoDateTime,
            expiresAt: Schema.optional(IsoDateTime),
            actor: Schema.optional(Schema.String),
            thread: RoutedThread,
            session: Schema.NullOr(Schema.String),
            matchesT3: Schema.Boolean,
          }),
        ),
      ),
      /** Requests the router is holding now: `pin` for a stall pin, `keep_warm` for a warm cache. */
      held: Schema.optional(
        Schema.Array(
          Schema.Struct({
            account: Schema.NullOr(account),
            kind: Schema.String,
            releaseAt: IsoDateTime,
            resetAt: Schema.NullOr(IsoDateTime),
            thread: RoutedThread,
            session: Schema.NullOr(Schema.String),
          }),
        ),
      ),
      /** Timed safety-margin overrides: `headroomScale` 0 drops the router's spare headroom. */
      margins: Schema.optional(
        Schema.Array(
          Schema.Struct({
            headroomScale: Schema.Number,
            expiresAt: IsoDateTime,
            actor: Schema.NullOr(Schema.String),
            thread: RoutedThread,
            session: Schema.NullOr(Schema.String),
          }),
        ),
      ),
      /** Declared subscription ends; they stay until removed, also once passed. */
      ends: Schema.optional(Schema.Array(Schema.Struct({ account, endsAt: IsoDateTime }))),
    }),
  );
export const ThreadAccountRouting = routingNaming(RouterAccountAlias);
export type ThreadAccountRouting = typeof ThreadAccountRouting.Type;

/** `headroomScale: null` clears the thread's override; `until` defaults to one hour from now. */
export const ThreadAccountMarginInput = Schema.Struct({
  threadId: ThreadId,
  headroomScale: Schema.NullOr(Schema.Finite.check(Schema.isBetween({ minimum: 0, maximum: 1 }))),
  until: Schema.optional(IsoDateTime),
});
export type ThreadAccountMarginInput = typeof ThreadAccountMarginInput.Type;

/** `endsAt: null` removes the declaration. */
export const ThreadAccountEndInput = Schema.Struct({
  account: RouterAccountAlias,
  endsAt: Schema.NullOr(IsoDateTime),
});
export type ThreadAccountEndInput = typeof ThreadAccountEndInput.Type;

const UsageWindowSummary = Schema.Struct({
  label: Schema.String,
  usedPercent: Schema.Number,
  resetsAt: Schema.optional(IsoDateTime),
});

/**
 * An account as agents read it: its email and plan, such as `a@example.com (Max 5x)`. Only an
 * account without an email shows its router alias. Inputs accept this name, the email or the alias.
 */
export const AccountName = Schema.String;

/** One account's quota as the server last read it, without credential details. */
export const AccountUsageSummary = Schema.Struct({
  driver: ProviderDriverKind,
  /** A hub account's name, which pins and ends use; it stands in for `email` and `plan`. */
  account: Schema.optional(AccountName),
  email: Schema.optional(Schema.String),
  plan: Schema.optional(Schema.String),
  subscriptionEndsAt: Schema.optional(IsoDateTime),
  checkedAt: IsoDateTime,
  windows: Schema.Array(UsageWindowSummary),
  usageCredits: ServerProviderUsageLimits.fields.usageCredits,
  codexPrimedResets: Schema.optional(Schema.Array(CodexPrimedReset)),
  /** Banked rate-limit resets the account could redeem. */
  resetCredits: Schema.optional(Schema.Number),
  /** Present when resets differ in what they refill; redeem one by its `creditId`. */
  resetCreditOptions: Schema.optional(
    Schema.Array(
      Schema.Struct({
        creditId: Schema.String,
        label: Schema.String,
        availableCount: Schema.Number,
      }),
    ),
  ),
  unavailable: Schema.optional(Schema.String),
});
export type AccountUsageSummary = typeof AccountUsageSummary.Type;

export const ThreadAccountUsageInput = Schema.Struct({
  threadId: Schema.optional(ThreadId),
  sourceId: Schema.optional(UsageLimitSourceId),
  detail: Schema.optional(Schema.Boolean),
});
export type ThreadAccountUsageInput = typeof ThreadAccountUsageInput.Type;

/**
 * Fork: an account an HTTP quota source reads, such as Antigravity, which the source may read only
 * every few hours. `ageMinutes` is how old the reading was when this answer was built.
 */
export const HttpQuotaUsageSummary = Schema.Struct({
  id: Schema.String,
  label: Schema.String,
  readAt: Schema.optional(IsoDateTime),
  ageMinutes: Schema.optional(Schema.Number),
  /** Whether `t3_usage` `refresh` can ask the source to read it again. */
  refreshable: Schema.optional(Schema.Boolean),
  /** The source refuses refreshes until then. */
  refreshAfter: Schema.optional(IsoDateTime),
  windows: Schema.Array(UsageWindowSummary),
});

/** Every account's usage and each hub's routing; `thread` only when one was asked about. */
export const ThreadAccountUsage = Schema.Struct({
  /** Whether the user lets agents redeem reset credits. */
  agentsCanRedeemResetCredits: Schema.Boolean,
  /** Active reset times reported by failed Antigravity runs, grouped by their requested model. */
  observedQuotaResets: Schema.optional(
    Schema.Array(
      Schema.Struct({
        instanceId: ProviderInstanceId,
        model: Schema.String,
        observedAt: IsoDateTime,
        resetsAt: IsoDateTime,
      }),
    ),
  ),
  native: Schema.Array(
    Schema.Struct({ instanceId: ProviderInstanceId, ...AccountUsageSummary.fields }),
  ),
  hubs: Schema.Array(
    Schema.Struct({
      sourceId: UsageLimitSourceId,
      label: Schema.String,
      codexCreditPolicy: Schema.optional(CodexCreditPolicy),
      error: Schema.optional(Schema.String),
      accounts: Schema.Array(AccountUsageSummary),
      /** Fork: an HTTP quota source's readings, which it keeps apart from `accounts`. */
      quotaAccounts: Schema.optional(Schema.Array(HttpQuotaUsageSummary)),
      /** Present on detailed reads. Null when the hub has no quota router to read. */
      routing: Schema.optional(routingNaming(AccountName)),
      routingCounts: Schema.optional(
        Schema.Struct({
          /** Retired; always 0. Remove after one release (batch 3 = 2026-12-10). */
          steers: Schema.optional(NonNegativeInt),
          pins: NonNegativeInt,
          held: NonNegativeInt,
          margins: NonNegativeInt,
          ends: NonNegativeInt,
          /** Retired; always 0. Remove after one release (batch 3 = 2026-12-10). */
          pace: Schema.optional(NonNegativeInt),
        }),
      ),
    }),
  ),
  thread: Schema.optional(
    Schema.Struct({
      threadId: ThreadId,
      /** The account its prompt cache is warm on, which served its recent requests; null once cold. */
      current: Schema.NullOr(AccountName),
      /** The account the router would send the thread's next request to. */
      next: Schema.NullOr(AccountName),
      /** Why the router picks `next`, such as `pinned`, `warm` or `placed`. */
      basis: Schema.NullOr(Schema.String),
      /** The account it would continue on after a compaction; absent when the router cannot tell. */
      afterCompaction: Schema.optional(AccountName),
      /** The account an account-bound conversation is tied to. */
      owner: Schema.NullOr(AccountName),
      /** The account the thread is pinned to; null for automatic routing. */
      chosen: Schema.NullOr(Schema.Struct({ account: AccountName, waitWhenOut: Schema.Boolean })),
      /** Fork: a deliberate switch the router has not carried out yet. */
      switchPending: Schema.optional(
        Schema.NullOr(Schema.Struct({ to: AccountName, current: AccountName })),
      ),
    }),
  ),
});
export type ThreadAccountUsage = typeof ThreadAccountUsage.Type;

export class ThreadAccountError extends Schema.TaggedError<ThreadAccountError>()(
  "ThreadAccountError",
  {
    detail: Schema.String,
    /** Set when the request needs `dropThinking: true` to move an owned conversation. */
    requiresDropThinking: Schema.optional(Schema.Boolean),
  },
) {
  override get message(): string {
    return this.detail;
  }
}
