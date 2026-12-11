import {
  type AccountUsageSummary,
  accountChoiceVersionMs,
  agentsCanRedeemResetCreditsOf,
  CommandId,
  IDLE_COMPACTION_TEXT,
  isCompactionCommandMessage,
  THREAD_ACCOUNT_MOVE_COMPACTION_MIN_TOKENS,
  MessageId,
  type UsageWindowKey,
  THREAD_ACCOUNT_MOVE_WARNING,
  ThreadAccountError,
  type ModelSelection,
  type ProviderConsumeResetCreditInput,
  type ProviderConsumeResetCreditResult,
  type ProviderInstanceId,
  type ProviderThreadId,
  ProviderSetupError,
  RouterAccountAlias,
  RouterProvider,
  type RunId,
  type ServerProviderUsageLimits,
  type ThreadAccountChoice,
  type ThreadAccountEndInput,
  type ThreadAccountMarginInput,
  type ThreadAccountPreview,
  type ThreadAccountPreviewInput,
  type ThreadAccountRouting,
  type ThreadAccountRoutingInput,
  type ThreadAccountSetInput,
  type ThreadAccountState,
  type ThreadAccountStateInput,
  type ThreadAccountUsage,
  type ThreadAccountUsageInput,
  type ThreadId,
  type UsageLimitSourceAccount,
  UsageLimitSourceError,
  type UsageLimitSourceId,
  type UsageLimitSourceSnapshot,
  providerBehindHub,
  threadAccountChoiceFor,
  threadAccountChoiceStalls,
} from "@t3tools/contracts";
import {
  codexHubUsage,
  compareUsageWindowKinds,
  instanceAccountHub as hubSourceOf,
} from "@t3tools/shared/usageLimits";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import {
  isAutomaticCompletionRun,
  queuedRunsInDeliveryOrder,
  queuedSteeringRunIds,
} from "../orchestration-v2/QueuedRunOrder.ts";
import { isTerminalRunStatus } from "../orchestration-v2/ThreadManagementService.ts";
import * as ClaudeKeepWarm from "../provider/ClaudeKeepWarm.fork.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as AccountRouting from "../provider/ThreadAccountRouting.fork.ts";
import {
  accountMoveCommandId,
  accountMoveCompactionMessageId,
  controlExpiry,
} from "../provider/ThreadAccountRouting.fork.ts";
import * as Settings from "../serverSettings.ts";
import { routerProviderOf } from "./cliproxyApi.ts";
import { makeAntigravityUsageFreshener } from "./antigravityUsageFreshness.fork.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";
import * as UsageResetSnoozeService from "./UsageResetSnoozeService.fork.ts";
import { usageResetAtFor } from "./usageResetSnooze.fork.ts";

const fail = (detail: string) => new ThreadAccountError({ detail });
const isThreadAccountError = Schema.is(ThreadAccountError);
const isRouterAccountAlias = Schema.is(RouterAccountAlias);
const NOT_ROUTED =
  "This thread's provider does not route through one CLI Proxy quota router with several accounts.";
const unsupportedWait = (instanceId: ProviderInstanceId) =>
  fail(
    `waitWhenOut works only for Claude threads; ${instanceId} would look hung while it waits. Omit waitWhenOut.`,
  );
const MARGIN_ACTOR = "T3 Code";
// The router's pick bases that keep a conversation on its account against a deliberate switch: a
// warm-cache stay, a bound conversation (`conversation`, control_next.go) or a hold. Fallbacks
// (the chosen account is out) never count. Recheck against the router rewrite's names at cutover.
const SWITCH_HOLDING_BASES = new Set(["warm", "conversation", "owner", "held", "keep_warm"]);
const MAX_CONTROL_MS = 7 * 24 * 60 * 60 * 1000;
// Composers poll the preview while visible and check it before each send; one read per hub,
// session, model and kind serves every client and the picker for this long.
const PREVIEW_SHARE_MS = 5_000;
// Like turn-start pins: a dead hub must not hold a send's account check or the chip.
const PREVIEW_TIMEOUT = "3 seconds";
const REDEEM_OFF =
  "The user has not let agents redeem reset credits. They can turn on Settings → Threads → Usage limits → Let agents redeem reset credits.";

/** An agent's redemption: a native instance, or a hub account by its name (see `named`). */
export type ThreadAccountRedeemInput = (
  | { readonly instanceId: ProviderInstanceId }
  | { readonly account: RouterAccountAlias }
) & { readonly creditId?: string };

/**
 * What agents and users read for a hub account: its email and plan. Router aliases are internal
 * ids that tell a reader nothing, so one shows only for an account without an email.
 */
const accountName = (
  account: Pick<UsageLimitSourceAccount, "email" | "plan" | "routerAlias">,
): string | undefined =>
  account.email === undefined
    ? account.routerAlias
    : account.plan === undefined
      ? account.email
      : `${account.email} (${account.plan})`;

type NamedAccount = Pick<UsageLimitSourceAccount, "email" | "plan" | "routerAlias" | "driver">;

const accountNameWithProvider = (account: NamedAccount) => {
  const provider = routerProviderOf(account.driver);
  return account.email === undefined || provider === undefined
    ? accountName(account)
    : `${account.email} (${[account.plan, provider === "codex" ? "Codex" : "Claude"]
        .filter((part) => part !== undefined)
        .join(", ")})`;
};

/**
 * Names for a hub's accounts that tell them apart: a Claude and a Codex account with the same
 * email and plan also name their provider, and only accounts that still match show their alias.
 */
export const accountNamesIn = (accounts: ReadonlyArray<NamedAccount>) => {
  const key = (name: string | undefined) => name?.toLowerCase();
  const clashes = (name: (account: NamedAccount) => string | undefined, account: NamedAccount) =>
    accounts.some((other) => other !== account && key(name(other)) === key(name(account)));
  return (account: NamedAccount): string | undefined =>
    !clashes(accountName, account)
      ? accountName(account)
      : !clashes(accountNameWithProvider, account)
        ? accountNameWithProvider(account)
        : account.routerAlias;
};

// An alias the listing does not know stays as it is: nothing better names it.
const namer = (accounts: ReadonlyArray<UsageLimitSourceAccount>) => {
  const nameOf = accountNamesIn(accounts);
  return (alias: string): string => {
    const account = accounts.find((entry) => entry.routerAlias === alias);
    return (account && nameOf(account)) ?? alias;
  };
};

const namedRouting = (
  routes: NonNullable<ThreadAccountRouting>,
  name: (alias: string) => string,
): NonNullable<ThreadAccountUsage["hubs"][number]["routing"]> => ({
  pins: routes.pins.map((pin) => ({ ...pin, account: name(pin.account) })),
  ...(routes.overrides && {
    overrides: routes.overrides.map((override) => ({
      ...override,
      account: override.account === null ? null : name(override.account),
    })),
  }),
  ...(routes.held && {
    held: routes.held.map((hold) => ({
      ...hold,
      account: hold.account === null ? null : name(hold.account),
    })),
  }),
  ...(routes.margins && { margins: routes.margins }),
  ...(routes.ends && {
    ends: routes.ends.map((end) => ({ ...end, account: name(end.account) })),
  }),
});

// Agents name an account by its name, router alias, email (any case) or the part before the `@`
// when only one account has it; the router itself only ever sees the alias.
const named = <T>(
  candidates: ReadonlyArray<T>,
  name: string,
  accountOf: (candidate: T) => UsageLimitSourceAccount,
  where: string,
): Effect.Effect<T, ThreadAccountError> => {
  const lower = name.toLowerCase();
  // A name shown for the whole hub can carry the provider even where candidates have one.
  const exact = candidates.filter(
    (candidate) =>
      accountOf(candidate).routerAlias === name ||
      accountName(accountOf(candidate))?.toLowerCase() === lower ||
      accountNameWithProvider(accountOf(candidate))?.toLowerCase() === lower,
  );
  const byEmail = candidates.filter(
    (candidate) => accountOf(candidate).email?.toLowerCase() === lower,
  );
  const matches =
    exact.length > 0
      ? exact
      : byEmail.length > 0
        ? byEmail
        : candidates.filter(
            (candidate) => accountOf(candidate).email?.toLowerCase().split("@")[0] === lower,
          );
  if (matches.length === 1) return Effect.succeed(matches[0]!);
  const list = (entries: ReadonlyArray<T>) => {
    const listed = accountNamesIn(entries.map(accountOf));
    return entries.map((entry) => listed(accountOf(entry))).join(", ");
  };
  return Effect.fail(
    matches.length === 0
      ? fail(`No account ${where} is named "${name}". Choose one of: ${list(candidates)}.`)
      : fail(`"${name}" matches several accounts: ${list(matches)}. Use one of those names.`),
  );
};

const isoOf = (value: string | null | undefined) =>
  value ? Option.getOrUndefined(Option.map(DateTime.make(value), DateTime.formatIso)) : undefined;
// The router accepts provider-prefixed session ids; T3 knows the bare native id.
const bareSession = (session: string) => session.replace(/^(claude|codex):/, "");

// Claude marks a gateway as a custom endpoint; Codex marks native usage unsupported for custom
// providers (not for direct API keys). Such a provider's own windows describe whichever hub
// account served its last turn.
export const behindHub = providerBehindHub;

export { hubSourceOf };

// Fork: an HTTP quota reading with its age, since its source may read it only every few hours.
const quotaSummary = (
  account: NonNullable<UsageLimitSourceSnapshot["quotaAccounts"]>[number],
  now: number,
) => {
  const readAt = account.readAt === undefined ? Number.NaN : Date.parse(account.readAt);
  // A reading from the future (a skewed clock) has no age an agent could trust.
  return {
    id: account.id,
    label: account.label,
    ...(Number.isNaN(readAt) ? {} : { readAt: account.readAt }),
    ...(Number.isNaN(readAt) || readAt > now
      ? {}
      : { ageMinutes: Math.floor((now - readAt) / 60_000) }),
    ...(account.refreshable === undefined ? {} : { refreshable: account.refreshable }),
    ...(account.refreshAfter === undefined ? {} : { refreshAfter: account.refreshAfter }),
    windows: account.windows.toSorted(compareUsageWindowKinds).map((window) => ({
      label: window.label,
      usedPercent: window.usedPercent,
      ...(window.resetsAt ? { resetsAt: window.resetsAt } : {}),
    })),
  };
};

const usageSummary = (limits: ServerProviderUsageLimits) => ({
  checkedAt: limits.checkedAt,
  windows: limits.windows.map((window) => ({
    label: window.label,
    usedPercent: window.usedPercent,
    ...(window.resetsAt ? { resetsAt: window.resetsAt } : {}),
  })),
  ...(limits.usageCredits ? { usageCredits: limits.usageCredits } : {}),
  ...(limits.resetCredits ? { resetCredits: limits.resetCredits.availableCount } : {}),
  ...(limits.resetCredits?.options?.length
    ? {
        resetCreditOptions: limits.resetCredits.options.map((option) => ({
          creditId: option.creditId,
          label: option.label,
          availableCount: option.availableCount,
        })),
      }
    : {}),
  ...(limits.unavailable
    ? { unavailable: limits.unavailable.message ?? limits.unavailable.reason }
    : {}),
});

/** Fork: which quota-router account a thread, or new threads of a provider, use. */
export class ThreadAccounts extends Context.Reference<{
  readonly forkSourceOwner: (
    modelSelection: ModelSelection,
    nativeSession: string,
  ) => Effect.Effect<RouterAccountAlias | null, ThreadAccountError>;
  readonly state: (
    input: ThreadAccountStateInput,
  ) => Effect.Effect<ThreadAccountState, ThreadAccountError>;
  /** Where the thread's next request, or the one after a compaction, would go. */
  readonly preview: (
    input: ThreadAccountPreviewInput,
  ) => Effect.Effect<ThreadAccountPreview, ThreadAccountError>;
  /** "pending": a deliberate switch the router has not carried out yet (see `switchPending`). */
  readonly set: (
    input: ThreadAccountSetInput,
  ) => Effect.Effect<"pin-may-linger" | "pending" | undefined, ThreadAccountError>;
  /**
   * Opt-in compact and switch (stall action `compact` with `account`, the picker's "compact
   * first"): a move off the account that holds a large warm Claude conversation compacts it there
   * first and applies when the compaction finishes ("pending"), so the new account writes only the
   * compacted context. Other changes apply at once, as `set` always does.
   */
  readonly move: (
    input: ThreadAccountSetInput,
  ) => Effect.Effect<"applied" | "pending", ThreadAccountError>;
  /** The account a pending `move` applies after the thread's next compaction. */
  readonly pendingMove: (
    threadId: ThreadId,
  ) => Effect.Effect<{ readonly account: string; readonly waitWhenOut: boolean } | null>;
  /**
   * The choice a new thread on `instanceId` stores at launch, its turn start pinning it; `account`
   * is an email or alias on that instance's hub.
   */
  readonly launchChoice: (input: {
    readonly instanceId: ProviderInstanceId;
    readonly account: string;
    readonly stall: boolean;
  }) => Effect.Effect<ThreadAccountChoice, ThreadAccountError>;
  readonly routing: (
    input: ThreadAccountRoutingInput,
  ) => Effect.Effect<ThreadAccountRouting, ThreadAccountError>;
  /** Every account's usage and each hub's routing, from the readings the server already has. */
  readonly usage: (
    input: ThreadAccountUsageInput,
  ) => Effect.Effect<ThreadAccountUsage, ThreadAccountError>;
  readonly margin: (input: ThreadAccountMarginInput) => Effect.Effect<void, ThreadAccountError>;
  readonly end: (input: ThreadAccountEndInput) => Effect.Effect<void, ThreadAccountError>;
  /** Redeems a banked reset for the user, as the Usage page does. */
  readonly consumeResetCredit: (
    input: ProviderConsumeResetCreditInput,
  ) => Effect.Effect<ProviderConsumeResetCreditResult, ProviderSetupError | UsageLimitSourceError>;
  /** An agent's redemption, refused unless the user turned it on in settings. */
  readonly redeem: (
    input: ThreadAccountRedeemInput,
  ) => Effect.Effect<ProviderConsumeResetCreditResult, ThreadAccountError>;
  /** When the account the thread's next message would use gets quota back, or resets `window`. */
  readonly usageResetAt: (
    threadId: ThreadId,
    window?: UsageWindowKey,
  ) => Effect.Effect<{ readonly resetsAt: string }, ThreadAccountError>;
  /** A stored choice's account as its hub's router names it now, with its name for agents. */
  readonly describeChoice: (
    choice: ThreadAccountChoice,
  ) => Effect.Effect<{ readonly account: RouterAccountAlias; readonly name: string }>;
}>("t3/usage/ThreadAccounts", {
  defaultValue: () => ({
    forkSourceOwner: () => Effect.succeed(null),
    state: () => Effect.succeed(null),
    preview: () => Effect.succeed(null),
    routing: () => Effect.succeed(null),
    usage: () => Effect.succeed({ agentsCanRedeemResetCredits: false, native: [], hubs: [] }),
    set: () => Effect.fail(fail("Account choice is unavailable.")),
    move: () => Effect.fail(fail("Account choice is unavailable.")),
    pendingMove: () => Effect.succeed(null),
    launchChoice: () => Effect.fail(fail("Account choice is unavailable.")),
    margin: () => Effect.fail(fail("Account choice is unavailable.")),
    end: () => Effect.fail(fail("Account choice is unavailable.")),
    consumeResetCredit: () =>
      Effect.fail(new UsageLimitSourceError({ detail: "Reset credits are unavailable." })),
    redeem: () => Effect.fail(fail("Reset credits are unavailable.")),
    usageResetAt: () => Effect.fail(fail("Usage resets are unavailable.")),
    describeChoice: (choice) => Effect.succeed({ account: choice.account, name: choice.account }),
  }),
}) {}

/** @public */
export const make = Effect.gen(function* () {
  const providers = yield* ProviderRegistry.ProviderRegistry;
  const freshenAntigravityUsage = makeAntigravityUsageFreshener(providers);
  const providerInstances = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
  const sources = yield* UsageLimitSources.UsageLimitSources;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
  const settingsService = yield* Settings.ServerSettingsService;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const accountRouting = yield* AccountRouting.ThreadAccountRouting;
  const usageResetSnooze = yield* UsageResetSnoozeService.make;
  const api = sources;

  // A snapshot keeps the aliases of its last refresh, which can trail the router's listing.
  const accountsOf = Effect.fn("ThreadAccounts.accountsOf")(function* (
    source: UsageLimitSourceSnapshot,
  ) {
    const rename = yield* sources.routerAlias(source.id);
    return source.accounts.map((account) =>
      account.routerAlias === undefined
        ? account
        : { ...account, routerAlias: rename(account.routerAlias) as RouterAccountAlias },
    );
  });

  const resolveTarget = Effect.fn("ThreadAccounts.resolveTarget")(function* (
    instanceId: ProviderInstanceId,
  ) {
    const provider = (yield* providers.getProviders).find(
      (candidate) => candidate.instanceId === instanceId,
    );
    const routerProvider = provider ? routerProviderOf(provider.driver) : undefined;
    if (!provider || !routerProvider) return null;
    const source = hubSourceOf(provider, yield* sources.current);
    const accounts = (source ? yield* accountsOf(source) : []).filter(
      (account) => account.driver === provider.driver && account.routerAlias !== undefined,
    );
    if (!source || accounts.length < 2) return null;
    const hub = yield* sources.hub(source.id);
    return hub === null ? null : { source, accounts, routerProvider, hub, instanceId };
  });

  const threadOf = (threadId: ThreadId) =>
    orchestrator.getThreadRecords(threadId, []).pipe(
      Effect.map((records) => records.thread),
      Effect.mapError(() => fail("That thread was not found.")),
    );

  // An account alias names its hub, unless two hubs share a management key.
  const locate = Effect.fn("ThreadAccounts.locate")(function* (
    name: string,
    sourceId?: UsageLimitSourceId,
    provider?: RouterProvider,
  ) {
    const searched = (yield* sources.current).filter(
      (source) => sourceId === undefined || source.id === sourceId,
    );
    const candidates = (yield* Effect.forEach(searched, (source) =>
      accountsOf(source).pipe(
        Effect.map((accounts) =>
          accounts
            .filter(
              (account) =>
                account.routerAlias !== undefined &&
                (provider === undefined || routerProviderOf(account.driver) === provider),
            )
            .map((account) => ({ source, account })),
        ),
      ),
    )).flat();
    // Only the hub whose router renamed a legacy alias knows it.
    const renamed = new Set(
      (yield* Effect.forEach(searched, (source) => sources.routerAlias(source.id)))
        .map((rename) => rename(name))
        .filter((alias) => alias !== name),
    );
    const alias = renamed.size === 1 ? [...renamed][0]! : name;
    if (candidates.filter((entry) => entry.account.routerAlias === alias).length > 1) {
      return yield* fail("Several CLI Proxy hubs list that account.");
    }
    const found = yield* named(candidates, alias, (entry) => entry.account, "on a CLI Proxy hub");
    const hub = yield* sources.hub(found.source.id);
    if (hub === null) return yield* fail("That CLI Proxy hub is disabled or has no key.");
    return { ...found, alias: found.account.routerAlias as RouterAccountAlias, hub };
  });

  const providerThreadOf = (threadId: ThreadId, modelSelection: ModelSelection) =>
    orchestrator
      .resolveMessageProviderThread(threadId, modelSelection)
      .pipe(Effect.orElseSucceed(() => undefined));
  const sessionOf = (threadId: ThreadId, modelSelection: ModelSelection) =>
    providerThreadOf(threadId, modelSelection).pipe(
      Effect.map((providerThread) => providerThread?.nativeThreadRef?.nativeId ?? undefined),
    );

  type Target = NonNullable<Effect.Success<ReturnType<typeof resolveTarget>>>;
  type Pick = Effect.Success<ReturnType<typeof api.nextPick>>;
  const pickReads = new Map<string, { readonly at: number; readonly read: Effect.Effect<Pick> }>();
  // Shares one router read per hub, session, model and kind; `fresh` reads again and shares that.
  const sharedPick = Effect.fn("ThreadAccounts.sharedPick")(function* (
    target: Target,
    input: { readonly session: string | undefined; readonly model: string },
    kind: ThreadAccountPreviewInput["kind"],
    fresh: boolean,
  ) {
    // None of these hold a newline.
    const key = [
      target.hub.url,
      target.routerProvider,
      input.session ?? "",
      input.model,
      kind,
    ].join("\n");
    const now = yield* Clock.currentTimeMillis;
    for (const [entryKey, entry] of pickReads) {
      if (now - entry.at >= PREVIEW_SHARE_MS) pickReads.delete(entryKey);
    }
    const shared = pickReads.get(key);
    if (shared !== undefined && !fresh) return yield* shared.read;
    const read = yield* Effect.cached(
      api
        .nextPick(target.hub, {
          provider: target.routerProvider,
          model: input.model,
          ...(input.session ? { session: input.session } : {}),
          ...(kind === "compaction" ? { kind } : {}),
          // T3's Claude processes mark every request for the router's keep-warm holds.
          ...(target.routerProvider === "claude" ? { keepWarm: true } : {}),
        })
        .pipe(
          Effect.timeout(PREVIEW_TIMEOUT),
          Effect.catchCause((cause) =>
            Effect.logDebug("quota router pick preview failed", { cause }).pipe(Effect.as(null)),
          ),
        ),
    );
    pickReads.set(key, { at: now, read });
    return yield* read;
  });

  const forgetPicks = Effect.sync(() => pickReads.clear());

  // Router answers can still use an alias it renamed, until it lists its accounts.
  const aliasIn = Effect.fn("ThreadAccounts.aliasIn")(function* (target: Target) {
    const rename = yield* sources.routerAlias(target.source.id);
    const known = new Set(target.accounts.map((account) => account.routerAlias));
    return (value: string | null | undefined) =>
      value && known.has(rename(value)) ? (rename(value) as RouterAccountAlias) : null;
  });

  const forkSourceOwner = Effect.fn("ThreadAccounts.forkSourceOwner")(function* (
    modelSelection: ModelSelection,
    nativeSession: string,
  ) {
    const target = yield* resolveTarget(modelSelection.instanceId);
    if (target === null) return null;
    const pick = yield* sharedPick(
      target,
      { session: nativeSession, model: modelSelection.model },
      "next",
      true,
    );
    const alias = yield* aliasIn(target);
    return alias(pick?.owner);
  });

  const preview = Effect.fn("ThreadAccounts.preview")(function* (
    input: ThreadAccountPreviewInput,
  ): Effect.fn.Return<ThreadAccountPreview> {
    const target = yield* resolveTarget(input.modelSelection.instanceId);
    if (target === null) return null;
    const session = input.threadId
      ? yield* sessionOf(input.threadId, input.modelSelection)
      : undefined;
    const pick = yield* sharedPick(
      target,
      { session, model: input.modelSelection.model },
      input.kind,
      input.fresh === true,
    );
    if (pick === null) return null;
    const alias = yield* aliasIn(target);
    return {
      account: alias(pick.account),
      current: alias(pick.current),
      basis: pick.basis,
      // Routers that ignore `kind` answer for the next ordinary request.
      approximate: input.kind === "compaction" && pick.kind !== "compaction",
      switchBelowContextTokens: pick.switchBelowContextTokens,
    };
  });

  const state = Effect.fn("ThreadAccounts.state")(function* (
    input: ThreadAccountStateInput,
  ): Effect.fn.Return<ThreadAccountState> {
    const target = yield* resolveTarget(input.modelSelection.instanceId);
    if (target === null) {
      const thread =
        input.threadId === undefined
          ? undefined
          : yield* threadOf(input.threadId).pipe(Effect.orElseSucceed(() => undefined));
      const choice = threadAccountChoiceFor(thread?.accountChoice, input.modelSelection.instanceId);
      return choice === null
        ? null
        : {
            sourceId: choice.sourceId,
            instanceId: input.modelSelection.instanceId,
            accounts: [],
            next: null,
            // Older clients require it; remove after one release (batch 3 = 2026-12-10).
            steer: null,
            owner: null,
          };
    }
    const session = input.threadId
      ? yield* sessionOf(input.threadId, input.modelSelection)
      : undefined;
    const pick = yield* sharedPick(
      target,
      { session, model: input.modelSelection.model },
      "next",
      false,
    );
    const alias = yield* aliasIn(target);
    const thread =
      input.threadId === undefined
        ? undefined
        : yield* threadOf(input.threadId).pipe(Effect.orElseSucceed(() => undefined));
    const chosen = threadAccountChoiceFor(thread?.accountChoice, target.instanceId);
    const to = chosen?.sourceId === target.source.id ? alias(chosen.account) : null;
    const current = alias(pick?.current);
    // The router still keeps the conversation where it was: a warm stay or a hold, not a fallback
    // because the chosen account is out. Clears by itself once the router reports `to`.
    const switchPending =
      to !== null &&
      current !== null &&
      current !== to &&
      alias(pick?.account) !== to &&
      SWITCH_HOLDING_BASES.has(pick?.basis ?? "")
        ? { to, current }
        : null;
    return {
      sourceId: target.source.id,
      instanceId: target.instanceId,
      accounts: target.accounts,
      next: alias(pick?.account),
      // Older clients require it; remove after one release (batch 3 = 2026-12-10).
      steer: null,
      owner: alias(pick?.owner),
      compactFirst: true,
      compactsHeld: true,
      switchPending,
    } as ThreadAccountState;
  });

  // A pin listed for an older provider thread still names this thread.
  const threadSessions = (
    threadId: ThreadId,
    current: string | undefined,
    instanceId?: ProviderInstanceId,
  ) =>
    orchestrator.getThreadRecords(threadId, ["providerThreads"]).pipe(
      Effect.map((records) => records.providerThreads),
      Effect.map((providerThreads) => [
        ...new Set([
          ...(current ? [current] : []),
          ...providerThreads.flatMap((providerThread) =>
            providerThread.nativeThreadRef?.nativeId &&
            (instanceId === undefined || providerThread.providerInstanceId === instanceId)
              ? [providerThread.nativeThreadRef.nativeId]
              : [],
          ),
        ]),
      ]),
    );

  const unpinSource = Effect.fn("ThreadAccounts.unpinSource")(function* (
    sourceId: UsageLimitSourceId,
    sessions: ReadonlyArray<string>,
    threadId: ThreadId,
  ) {
    if (sessions.length === 0) return true;
    const hub = yield* sources.hub(sourceId);
    if (hub === null) return false;
    yield* api.unpin(hub, sessions, threadId);
    return true;
  });

  const restartHeldForMove = Effect.fn("ThreadAccounts.restartHeldForMove")(function* (
    threadId: ThreadId,
    runId: RunId,
  ) {
    // The pending request contains thinking from the previous account.
    const continueId = `thread-account-continue:${runId}`;
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(continueId),
      messageId: MessageId.make(continueId),
      threadId,
      text: "Continue where you left off.",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "server",
    });
    yield* orchestrator
      .dispatch({
        type: "run.interrupt",
        commandId: CommandId.make(`${continueId}:stop`),
        threadId,
        runId,
        preserveDelegatedTasks: true,
        reason: "Stopped to continue on the chosen account.",
      })
      .pipe(
        Effect.catch((error) =>
          Effect.gen(function* () {
            // The router may have rejected the old payload before we interrupted it.
            const terminal = yield* orchestrator.getThreadRecords(threadId, ["runs"]).pipe(
              Effect.map(({ runs }) =>
                runs.some((run) => run.id === runId && isTerminalRunStatus(run.status)),
              ),
              Effect.orElseSucceed(() => false),
            );
            if (!terminal) return yield* error;
          }),
        ),
      );
  });

  // Stops a warm stall's held request only while the move's compaction is next in the queue, so
  // nothing queued meanwhile reaches the held account first; then continues after the compaction.
  // False when the queue changed and the request was left held.
  const stopHeldForCompaction = Effect.fn("ThreadAccounts.stopHeldForCompaction")(function* (
    threadId: ThreadId,
    runId: RunId,
    compactionMessageId: MessageId,
  ) {
    const continueId = `thread-account-continue:${runId}`;
    const stopped = yield* orchestrator
      .dispatch({
        type: "run.interrupt",
        commandId: CommandId.make(`${continueId}:stop`),
        threadId,
        runId,
        preserveDelegatedTasks: true,
        onlyIfNextMessageId: compactionMessageId,
        reason: "Stopped to compact before moving to the chosen account.",
      })
      .pipe(
        Effect.as(true),
        // The router may have returned the held request on its own meanwhile.
        Effect.catch(() =>
          orchestrator.getThreadRecords(threadId, ["runs"]).pipe(
            Effect.map(({ runs }) =>
              runs.some((run) => run.id === runId && isTerminalRunStatus(run.status)),
            ),
            Effect.orElseSucceed(() => false),
          ),
        ),
      );
    if (!stopped) return false;
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(continueId),
      messageId: MessageId.make(continueId),
      threadId,
      afterCompactionMessageId: compactionMessageId,
      text: "Continue where you left off.",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "server",
    });
    return true;
  });

  // Withdraws a move, and its own queued compaction, after its held request could not be stopped.
  const withdrawMove = Effect.fn("ThreadAccounts.withdrawMove")(function* (
    threadId: ThreadId,
    compactionMessageId: MessageId,
    ownCompaction: boolean,
  ) {
    yield* accountRouting.cancelMove(threadId, compactionMessageId);
    if (!ownCompaction) return;
    const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
    const run = runs.find(
      (candidate) =>
        candidate.userMessageId === compactionMessageId && candidate.status === "queued",
    );
    if (run === undefined) return;
    yield* orchestrator.dispatch({
      type: "queued-run.cancel",
      commandId: CommandId.make(`${compactionMessageId}:withdraw`),
      threadId,
      runId: run.id,
    });
  });

  // Messages queued while the request was held would run first on the held account and stall
  // again, so the move's compaction leads the queue. Automatic completion deliveries stay ahead:
  // the orchestrator keeps them first.
  const leadQueue = Effect.fn("ThreadAccounts.leadQueue")(function* (
    threadId: ThreadId,
    messageId: MessageId,
  ) {
    const projection = yield* orchestrator.getThreadRecords(threadId, ["runs", "messages"]);
    const queued = queuedRunsInDeliveryOrder(projection).filter(
      (run) => !isAutomaticCompletionRun(projection, run),
    );
    const compaction = queued.find((run) => run.userMessageId === messageId);
    const first = queued[0];
    if (compaction === undefined || first === undefined || first.id === compaction.id) return;
    yield* orchestrator.dispatch({
      type: "queued-run.reorder",
      commandId: CommandId.make(`${messageId}:lead`),
      threadId,
      runId: compaction.id,
      beforeRunId: first.id,
    });
  });

  // Steers, automatic completion deliveries and offered messages run before any reordered
  // message; with one queued, stopping the held request would only stall that one instead. A held
  // compaction (such as an earlier move's) is not stopped for another one.
  const queueYieldsToCompaction = Effect.fn("ThreadAccounts.queueYieldsToCompaction")(function* (
    threadId: ThreadId,
    heldRunId: RunId,
  ) {
    const projection = yield* orchestrator
      .getThreadRecords(threadId, ["runs", "messages"])
      .pipe(Effect.option);
    if (Option.isNone(projection)) return false;
    const heldRun = projection.value.runs.find((run) => run.id === heldRunId);
    const heldMessage = projection.value.messages.find(
      (message) => message.id === heldRun?.userMessageId,
    );
    if (heldMessage !== undefined && isCompactionCommandMessage(heldMessage)) return false;
    const steering = queuedSteeringRunIds(projection.value.runs);
    return !queuedRunsInDeliveryOrder(projection.value).some(
      (run) =>
        steering.has(run.id) ||
        run.boundaryOffer !== undefined ||
        isAutomaticCompletionRun(projection.value, run),
    );
  });

  // Undefined when unreadable or when the router lists no pins at all.
  const matchingPins = (
    target: Target,
    sessions: ReadonlyArray<string>,
    options?: { readonly noneListed: "empty" },
  ) =>
    api.control(target.source.id, target.hub).pipe(
      Effect.map(({ pins }) => {
        const prefix = `${target.routerProvider}:`;
        const bare = (session: string) =>
          session.startsWith(prefix) ? session.slice(prefix.length) : session;
        return (options?.noneListed === "empty" ? (pins ?? []) : pins)?.filter((pin) =>
          sessions.some((session) => bare(session) === bare(pin.session)),
        );
      }),
      Effect.timeout(PREVIEW_TIMEOUT),
      Effect.orElseSucceed(() => undefined),
    );

  // Whether a move compacts first: a large conversation whose cache is still warm on its account.
  // A cold cache costs a full write either way, so a cold conversation moves at once.
  const compactsBeforeMove = Effect.fn("ThreadAccounts.compactsBeforeMove")(function* (
    threadId: ThreadId,
    providerThreadId: string,
  ) {
    const { providerTurns, turnItems } = yield* orchestrator
      .getThreadRecords(threadId, ["providerTurns", "turnItems"], {
        turnItemTypes: ["compaction"],
      })
      .pipe(Effect.orElseSucceed(() => ({ providerTurns: [], turnItems: [] })));
    const usage = AccountRouting.latestTokenUsage(providerTurns, providerThreadId);
    if (usage === undefined || usage.usedTokens < THREAD_ACCOUNT_MOVE_COMPACTION_MIN_TOKENS)
      return false;
    // A compaction since that reading already shrank the context: another would only lose detail.
    const readAt = Date.parse(usage.updatedAt);
    if (
      turnItems.some(
        (item) =>
          item.type === "compaction" &&
          item.providerThreadId === providerThreadId &&
          item.status === "completed" &&
          item.completedAt !== null &&
          DateTime.toEpochMillis(item.completedAt) > readAt,
      )
    )
      return false;
    // The compaction runs warm-only, which needs the expiry Claude reported: without one it skips.
    if (usage.promptCacheExpiresAt === undefined) return false;
    return DateTime.toEpochMillis(yield* DateTime.now) < Date.parse(usage.promptCacheExpiresAt);
  });

  // Where a move's own compaction stands: only a completed compaction item of its run counts.
  // Where a move's own compaction stands: only a completed compaction of its run in the moved
  // conversation counts.
  const moveCompaction = Effect.fn("ThreadAccounts.moveCompaction")(
    function* (
      threadId: ThreadId,
      messageId: MessageId,
      providerThreadId: ProviderThreadId,
      session: string,
    ) {
      const { runs, attempts } = yield* orchestrator.getThreadRecords(threadId, [
        "runs",
        "attempts",
      ]);
      const run = runs.find((candidate) => candidate.userMessageId === messageId);
      if (run === undefined) return "ended" as const;
      if (!isTerminalRunStatus(run.status)) return "live" as const;
      if (run.status !== "completed") return "ended" as const;
      const { turnItems } = yield* orchestrator.getThreadRecords(threadId, ["turnItems"], {
        turnItemRunIds: [run.id],
        turnItemTypes: ["compaction"],
      });
      const sameConversation = attempts.some(
        (attempt) =>
          attempt.runId === run.id &&
          attempt.providerThreadId === providerThreadId &&
          attempt.nativeThreadId === session,
      );
      // Claude can finish /compact's run while reporting a failed or skipped compaction.
      return sameConversation &&
        turnItems.some(
          (item) =>
            item.type === "compaction" &&
            item.providerThreadId === providerThreadId &&
            item.status === "completed" &&
            item.skipped !== true,
        )
        ? ("compacted" as const)
        : ("ended" as const);
    },
    // Unreadable: keep the move waiting; the next turn start reads again.
    Effect.orElseSucceed(() => "live" as const),
  );

  // A move whose compaction ended without compacting still applies at the next turn start.
  const pendingMove = Effect.fn("ThreadAccounts.pendingMove")(function* (threadId: ThreadId) {
    const move = yield* accountRouting.pendingMove(threadId);
    if (move === undefined) return null;
    return { account: move.account, waitWhenOut: move.waitWhenOut };
  });

  // Drops the thread's pending move, and the compaction it queued if that has not started.
  const dropPendingMove = Effect.fn("ThreadAccounts.dropPendingMove")(function* (
    threadId: ThreadId,
  ) {
    const pending = yield* accountRouting.pendingMove(threadId);
    if (pending === undefined) return;
    yield* accountRouting.cancelMove(threadId, pending.compactionMessageId);
    yield* Effect.gen(function* () {
      const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
      const run = runs.find(
        (run) => run.userMessageId === pending.compactionMessageId && run.status === "queued",
      );
      if (run === undefined) return;
      yield* orchestrator.dispatch({
        type: "queued-run.cancel",
        commandId: CommandId.make(`${pending.compactionMessageId}:cancel`),
        threadId,
        runId: run.id,
      });
    }).pipe(
      // The compaction then runs on its own, which costs a little detail and nothing else.
      Effect.catchCause((cause) =>
        Effect.logWarning("Could not cancel a dropped account move's compaction.", {
          threadId,
          cause,
        }),
      ),
    );
  });

  // Assigned below: `set` defers moves that later call it again.
  let applyMove: (
    input: ThreadAccountSetInput,
  ) => Effect.Effect<boolean, ThreadAccountError | AccountRouting.AccountMoveRetryable> = () =>
    Effect.succeed(false);
  const set = Effect.fn("ThreadAccounts.set")(function* (
    input: ThreadAccountSetInput,
    options?: { readonly compactFirst?: boolean },
  ) {
    // This changes the router pin outside turn starts, so the next turn must not trust its memory.
    yield* accountRouting.forgetPin(input.threadId);
    const waiting = yield* accountRouting.pendingMove(input.threadId);
    const thread = yield* threadOf(input.threadId);
    const target = yield* resolveTarget(thread.modelSelection.instanceId);
    const providerThread = yield* providerThreadOf(input.threadId, thread.modelSelection);
    const session = providerThread?.nativeThreadRef?.nativeId ?? undefined;
    const storedChoice = thread.accountChoice;
    const storedSourceId = storedChoice?.sourceId;
    const previousSourceId = storedSourceId === target?.source.id ? undefined : storedSourceId;
    const now = yield* DateTime.now;
    const commandId = accountMoveCommandId(input.threadId, DateTime.toEpochMillis(now));
    if (input.requireCompaction === true && (input.account === null || !options?.compactFirst)) {
      return yield* fail("Compacting before a move needs an account to move to.");
    }
    const saveWithoutConfirmedPin = (error: unknown) =>
      Effect.logWarning("Could not update the router pin for this thread.", {
        threadId: input.threadId,
        error,
      }).pipe(Effect.as("pin-may-linger" as const));
    // Fork (account-choice): a hub whose router takes overrides gets no pins. T3 saves the choice,
    // then writes an override that a running process follows until its headers catch up.
    const overridesOn = (sourceId: UsageLimitSourceId | undefined) =>
      sourceId === undefined
        ? Effect.succeed(false)
        : sources.routerChoices(sourceId).pipe(Effect.map((state) => !!state?.capability));
    const overrides = yield* overridesOn(target?.source.id);
    // An explicit set wins over a newer override another client wrote: it stamps above it.
    const superseded =
      overrides && providerThread !== undefined
        ? yield* accountRouting.supersededVersion(thread, providerThread)
        : undefined;
    const restampAbove = superseded === undefined ? undefined : Math.trunc(superseded);
    const saveChoice = Effect.fn("ThreadAccounts.saveChoice")(function* (
      accountChoice: ThreadAccountChoice | null,
      move: boolean,
      accountMove?: {
        readonly providerThreadId: ProviderThreadId;
        readonly nativeThreadId: string;
        readonly movedAt: string;
      },
    ) {
      yield* orchestrator.dispatch({
        type: "thread.account-choice.set",
        commandId,
        threadId: input.threadId,
        accountChoice,
        ...(restampAbove === undefined ? {} : { restampAbove }),
        ...(accountMove === undefined ? {} : { accountMove }),
      });
      if (!overrides || providerThread === undefined) return "applied" as const;
      const send = threadOf(input.threadId).pipe(
        Effect.flatMap((saved) =>
          accountRouting.sendOverride({ appThread: saved, providerThread, move }),
        ),
      );
      let outcome = yield* send;
      if (outcome.kind === "superseded") {
        yield* orchestrator.dispatch({
          type: "thread.account-choice.set",
          commandId: CommandId.make(`${commandId}:restamp`),
          threadId: input.threadId,
          accountChoice,
          restampAbove: Math.trunc(outcome.version),
        });
        outcome = yield* send;
      }
      // A router that still answers older after the restamp keeps the other client's override.
      return outcome.kind === "owed" || outcome.kind === "superseded"
        ? ("pin-may-linger" as const)
        : outcome.kind === "sent" && !outcome.moved
          ? ("switch-pending" as const)
          : ("applied" as const);
    });
    if (input.account === null) {
      if (target === null && storedSourceId === undefined) return yield* fail(NOT_ROUTED);
      const sessions = yield* threadSessions(input.threadId, session);
      if (
        !storedChoice &&
        target !== null &&
        (overrides
          ? restampAbove === undefined
          : sessions.length === 0 || (yield* matchingPins(target, sessions))?.length === 0)
      )
        return "applied";
      const affectedSources = new Set([storedSourceId, target?.source.id]);
      const unconfirmed = yield* Effect.forEach(affectedSources, (id) =>
        Effect.gen(function* () {
          if (
            id === undefined ||
            (yield* overridesOn(id)) ||
            (yield* unpinSource(id, sessions, input.threadId))
          )
            return [];
          return yield* saveWithoutConfirmedPin("Router control is unavailable.");
        }).pipe(
          Effect.catch(saveWithoutConfirmedPin),
          Effect.map((result) => (result === "pin-may-linger" && id !== undefined ? [id] : [])),
        ),
      ).pipe(Effect.map((ids) => ids.flat()));
      const sent = yield* saveChoice(null, false);
      // The next turn retries what this could not unpin; a clean unpin clears an older debt.
      yield* accountRouting.oweUnpin(
        input.threadId,
        unconfirmed.map((sourceId) => ({ sourceId, sessions })),
      );
      yield* keepWarm.forget;
      return unconfirmed.length > 0 || sent === "pin-may-linger"
        ? ("pin-may-linger" as const)
        : ("applied" as const);
    }
    const saved = threadAccountChoiceFor(storedChoice, thread.modelSelection.instanceId);
    if (
      saved &&
      input.stall === false &&
      !options?.compactFirst &&
      threadAccountChoiceStalls(saved, DateTime.toEpochMillis(now))
    ) {
      const rename = yield* sources.routerAlias(saved.sourceId);
      if (rename(input.account) === rename(saved.account)) {
        const warning = overrides
          ? "applied"
          : session
            ? yield* Effect.gen(function* () {
                if (target?.source.id !== saved.sourceId) {
                  return yield* saveWithoutConfirmedPin(
                    "The saved router account could not be verified.",
                  );
                }
                yield* api.pin(target.hub, {
                  sessions: [session],
                  account: rename(saved.account),
                  stall: false,
                  expiresAt: controlExpiry(now),
                  threadId: input.threadId,
                });
                return "applied" as const;
              }).pipe(Effect.catch(saveWithoutConfirmedPin))
            : "applied";
        const { stallResumesAt: _oldReset, ...choice } = saved;
        // Stopping a wait on the same account is no switch, so it never moves the thread.
        const sent = yield* saveChoice(
          {
            ...choice,
            stall: false,
            ...(input.stallResumesAt === undefined ? {} : { stallResumesAt: input.stallResumesAt }),
          },
          false,
        );
        yield* keepWarm.forget;
        return sent === "pin-may-linger" ? sent : warning;
      }
    }
    if (target === null) return yield* fail(NOT_ROUTED);
    const canWait = target.routerProvider === "claude";
    if (input.stall === true && !canWait) return yield* unsupportedWait(target.instanceId);
    const rename = yield* sources.routerAlias(target.source.id);
    const account = (yield* named(
      target.accounts,
      rename(input.account),
      (entry) => entry,
      "on this thread's CLI Proxy hub",
    )).routerAlias as RouterAccountAlias;
    // Changing only the account keeps the stored wait-when-out setting.
    const current =
      storedChoice?.sourceId === target.source.id
        ? threadAccountChoiceFor(storedChoice, target.instanceId)
        : null;
    const sameAccount = current !== null && rename(current.account) === account;
    if (input.requireCompaction === true && sameAccount) {
      return yield* fail("The thread already uses that account.");
    }
    const stall =
      canWait &&
      (input.stall ??
        (sameAccount ? threadAccountChoiceStalls(current, DateTime.toEpochMillis(now)) : false));
    // Stopping the wait on a held thread lasts until the hold's reset; a later choice that leaves
    // the wait alone keeps that end.
    const stallResumesAt = stall
      ? undefined
      : (input.stallResumesAt ??
        (input.stall === undefined && sameAccount && current.stall === false
          ? current.stallResumesAt
          : undefined));
    if (
      current?.sourceId === target.source.id &&
      current.instanceId === target.instanceId &&
      sameAccount &&
      current.stall === stall &&
      current.stallResumesAt === stallResumesAt
    ) {
      if (!session || (overrides && restampAbove === undefined)) return "applied";
      const pins = yield* matchingPins(target, [session]);
      const pin = pins?.at(0);
      if (
        pins?.length === 1 &&
        pin &&
        rename(pin.account) === account &&
        (pin.stall ?? false) === stall
      )
        return "applied";
    }
    const pick = session
      ? yield* api.nextPick(target.hub, {
          provider: target.routerProvider,
          session,
          model: thread.modelSelection.model,
        })
      : null;
    // Without a pin the router never refuses, so an unanswered pick must not pass for "no owner":
    // the switch would then go through without dropping the old account's thinking.
    if (overrides && session && pick === null) {
      return yield* new UsageLimitSourceError({
        detail:
          "The quota router did not answer, so T3 cannot tell whether this conversation is bound to its account. Try again.",
      });
    }
    const owner = pick?.owner ?? null;
    const moved = owner !== null && rename(owner) !== account;
    // The router names an owner only for models whose thinking is bound to an account; any
    // other model's cache still sits warm on its current account (Opus, 2026-12-03).
    const cacheHolder = owner ?? pick?.current ?? null;
    const leavesCache = cacheHolder !== null && rename(cacheHolder) !== account;
    // The move wakes the router hold. Capture its run before the pin round-trip.
    const held = leavesCache ? yield* keepWarm.find(input.threadId) : null;
    // A warm stall's request stops and continues after the compaction, which the proxy sends
    // unheld to the warm account. Other holds need their account now: a compaction would wait too.
    const warmHeld =
      options?.compactFirst === true &&
      held !== null &&
      held.turn.hold.released !== true &&
      held.turn.hold.kind !== "pin" &&
      held.turn.hold.protectedReserve !== true &&
      held.turn.hold.reason !== "short_cap";
    const stopsHeld = warmHeld && (yield* queueYieldsToCompaction(input.threadId, held.turn.runId));
    if (
      leavesCache &&
      options?.compactFirst === true &&
      canWait &&
      session !== undefined &&
      providerThread !== undefined &&
      (held === null || held.turn.hold.released === true || stopsHeld) &&
      // The router skips a warm-only compaction pinned away from the warm account. Turn starts renew
      // the stored pin and keep a router-only one, so either pinned elsewhere could never compact;
      // an unreadable router cannot vouch for it either.
      (current === null || rename(current.account) === rename(cacheHolder)) &&
      (yield* matchingPins(target, [session], { noneListed: "empty" }))?.every(
        (pin) => rename(pin.account) === rename(cacheHolder),
      ) === true &&
      (yield* compactsBeforeMove(input.threadId, providerThread.id))
    ) {
      // A compaction an earlier move queued, still to run, serves this move too.
      const reuse =
        waiting !== undefined &&
        waiting.providerThreadId === providerThread.id &&
        waiting.session === session &&
        (!waiting.dispatched || (yield* waiting.compaction) === "live");
      const compactionMessageId = reuse
        ? waiting.compactionMessageId
        : accountMoveCompactionMessageId(input.threadId, DateTime.toEpochMillis(now));
      const choice = { sourceId: target.source.id, account, stall, instanceId: target.instanceId };
      // Registered before the dispatch, so the compaction's turn already runs warm-only.
      yield* accountRouting.deferMove({
        threadId: input.threadId,
        providerThreadId: providerThread.id,
        session,
        compactionMessageId,
        dispatched: reuse && waiting.dispatched,
        account: (yield* describeChoice(choice)).name,
        waitWhenOut: stall,
        compaction: moveCompaction(input.threadId, compactionMessageId, providerThread.id, session),
        // Only the pin: the strict request's guards were for this deferral, not the apply.
        apply: applyMove({
          threadId: input.threadId,
          account: input.account,
          stall,
          dropThinking: true,
          ...(input.stallResumesAt === undefined ? {} : { stallResumesAt: input.stallResumesAt }),
        }),
      });
      if (!reuse) {
        // Its own turn after the current one. An agent's message, so it never joins another
        // pending compaction: the move needs this run's compaction. Pinned to the Claude model it
        // compacts, so a queued switch to another provider cannot take it.
        yield* orchestrator
          .dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(compactionMessageId),
            messageId: compactionMessageId,
            threadId: input.threadId,
            modelSelection: thread.modelSelection,
            text: IDLE_COMPACTION_TEXT,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: "server",
          })
          .pipe(
            Effect.tapError(() => accountRouting.cancelMove(input.threadId, compactionMessageId)),
          );
        yield* accountRouting.markDispatched(input.threadId, compactionMessageId);
      }
      if (stopsHeld) {
        // A failed reorder leaves another message first, which the stop below then refuses.
        yield* leadQueue(input.threadId, compactionMessageId).pipe(
          Effect.catch((cause) =>
            Effect.logWarning("Could not move the account move's compaction ahead of the queue.", {
              threadId: input.threadId,
              cause,
            }),
          ),
        );
        if (!(yield* stopHeldForCompaction(input.threadId, held.turn.runId, compactionMessageId))) {
          // A reused compaction was queued by an earlier move, which this one replaced.
          yield* withdrawMove(input.threadId, compactionMessageId, !reuse);
          return yield* fail(
            "Another message was queued ahead of the compaction, so the thread stays held. Try again, or switch accounts instead.",
          );
        }
      }
      return "pending";
    }
    // An explicit compact and switch must not fall back to rewriting the whole context.
    if (options?.compactFirst === true && input.requireCompaction === true) {
      return yield* fail(
        "This thread can't compact before the move now: its cache is no longer warm, its context is small, a message queued during the stall would run first, or its request is held by a pin, reserve or cap. Switch accounts instead.",
      );
    }
    if (moved && input.dropThinking !== true) {
      return yield* new ThreadAccountError({
        detail: `${THREAD_ACCOUNT_MOVE_WARNING} Pass dropThinking: true to switch anyway, and say that its earlier thinking was dropped.`,
        requiresDropThinking: true,
      });
    }
    // Clean up while the stored choice still identifies the previous hub.
    if (previousSourceId !== undefined && !(yield* overridesOn(previousSourceId))) {
      const cleared = yield* unpinSource(
        previousSourceId,
        yield* threadSessions(input.threadId, session),
        input.threadId,
      );
      if (!cleared) {
        return yield* fail(
          "The previous CLI Proxy hub is unavailable. Clear the thread's account choice before picking an account on another hub.",
        );
      }
    } else if (!overrides && storedChoice && storedChoice.instanceId !== target.instanceId) {
      // Legacy choices applied to all instances. Always leave the destination session for pin().
      const sessions = (yield* threadSessions(
        input.threadId,
        undefined,
        storedChoice.instanceId,
      )).filter((id) => id !== session);
      if (sessions.length > 0) yield* api.unpin(target.hub, sessions, input.threadId);
    }
    if (session && !overrides) {
      yield* api.pin(target.hub, {
        sessions: [session],
        account: rename(account),
        stall,
        expiresAt: controlExpiry(now),
        move: moved,
        threadId: input.threadId,
      });
    }
    // A deliberate switch to another account: the router moves it whatever its cache, since the
    // user or agent asked. A same-account change reaching here only changes the wait (an
    // unchanged choice returned above), which is never a switch.
    const deliberate = !sameAccount;
    const sent = yield* saveChoice(
      {
        sourceId: target.source.id,
        account,
        stall,
        ...(stallResumesAt === undefined || !canWait ? {} : { stallResumesAt }),
        instanceId: target.instanceId,
      },
      deliberate,
      moved && session !== undefined && providerThread !== undefined
        ? {
            movedAt: DateTime.formatIso(now),
            providerThreadId: providerThread.id,
            nativeThreadId: session,
          }
        : undefined,
    );
    if (moved && held && held.turn.hold.released !== true) {
      yield* restartHeldForMove(input.threadId, held.turn.runId);
    }
    yield* keepWarm.forget;
    // "moved": applied, and the conversation's next turn drops the old account's thinking.
    if (sent === "pin-may-linger") return moved ? ("moved-pin-may-linger" as const) : sent;
    if (sent === "switch-pending") return moved ? ("moved-switch-pending" as const) : sent;
    return moved ? ("moved" as const) : ("applied" as const);
  });
  // A change that applied at once replaces a move still waiting for its compaction; a failed one
  // leaves that move in place.
  const change = (input: ThreadAccountSetInput, options?: { readonly compactFirst?: boolean }) =>
    set(input, options).pipe(
      Effect.tap((result) =>
        result === "pending" ? Effect.void : dropPendingMove(input.threadId),
      ),
    );
  // A refusal while the thread's enabled, keyed hub failed to list its accounts says nothing about
  // the move, so it is retried. A hub that is disabled, keyless or gone drops the move; so does a
  // refresh that briefly lists no sources (pending moves are in memory and end at restart anyway).
  const hubReadable = Effect.fn("ThreadAccounts.hubReadable")(function* (threadId: ThreadId) {
    const thread = yield* threadOf(threadId);
    const provider = (yield* providers.getProviders).find(
      (candidate) => candidate.instanceId === thread.modelSelection.instanceId,
    );
    const source = provider ? hubSourceOf(provider, yield* sources.current) : null;
    if (!source || (yield* sources.hub(source.id)) === null) return true;
    return source.error === undefined && source.accounts.length > 0;
  });
  // Refusals on a readable hub stay ThreadAccountError (the move no longer applies); anything
  // else is a hub or router failure the next turn start retries.
  applyMove = (input) =>
    change(input).pipe(
      Effect.catch((error) =>
        Effect.gen(function* () {
          if (!isThreadAccountError(error)) {
            return yield* new AccountRouting.AccountMoveRetryable({ cause: error });
          }
          const readable = yield* hubReadable(input.threadId).pipe(
            Effect.orElseSucceed(() => false),
          );
          return yield* readable
            ? Effect.fail(error)
            : Effect.fail(new AccountRouting.AccountMoveRetryable({ cause: error }));
        }),
      ),
      Effect.map((result) => result.startsWith("moved")),
      Effect.ensuring(forgetPicks),
    );

  const launchChoice = Effect.fn("ThreadAccounts.launchChoice")(function* (input: {
    readonly instanceId: ProviderInstanceId;
    readonly account: string;
    readonly stall: boolean;
  }) {
    const target = yield* resolveTarget(input.instanceId);
    if (target === null) {
      return yield* fail(
        `Provider instance ${input.instanceId} does not route through one CLI Proxy quota router with several accounts, so it takes no account.`,
      );
    }
    // Only Claude turns show the router's holds, so a waiting Codex thread would look hung.
    if (input.stall && target.routerProvider !== "claude") {
      return yield* unsupportedWait(input.instanceId);
    }
    const rename = yield* sources.routerAlias(target.source.id);
    const account = (yield* named(
      target.accounts,
      rename(input.account),
      (entry) => entry,
      `on the CLI Proxy hub of ${input.instanceId}`,
    )).routerAlias as RouterAccountAlias;
    return {
      sourceId: target.source.id,
      account,
      stall: input.stall,
      instanceId: target.instanceId,
    } satisfies ThreadAccountChoice;
  });

  // The router's list is the truth; T3's stored choices join it by native session id and fill in
  // what it does not list, such as an expired pin that the thread's next turn re-applies.
  const routing = Effect.fn("ThreadAccounts.routing")(function* (input: ThreadAccountRoutingInput) {
    const hub = yield* sources.hub(input.sourceId);
    if (hub === null) return null;
    const [control, threads] = yield* Effect.all(
      [
        api.control(input.sourceId, hub),
        projections
          .getThreadsWithAccountChoices(input.sourceId)
          .pipe(Effect.mapError(() => fail("Could not read the threads' account choices."))),
      ],
      { concurrency: "unbounded" },
    );
    const owned = new Map(
      // Each lookup reads the thread's provider records; one at a time, a busy database made
      // the routing read take seconds. The reader pool runs a few at once.
      yield* Effect.forEach(
        threads,
        (thread) =>
          sessionOf(thread.id, thread.modelSelection).pipe(
            Effect.map((session) => [session ?? `thread:${thread.id}`, thread] as const),
          ),
        { concurrency: 4 },
      ),
    );
    // Pins set outside T3, holds and margins can still name a T3 thread's session.
    const unowned = new Set(
      [...(control.pins ?? []), ...(control.held ?? []), ...(control.margins ?? [])]
        .map((entry) => bareSession(entry.session))
        .filter((session) => !owned.has(session)),
    );
    const known = new Map(
      (yield* projections
        .getThreadsByNativeIds([...unowned])
        .pipe(Effect.orElseSucceed(() => []))).map((row) => [
        row.nativeId,
        { id: row.id, title: row.title },
      ]),
    );
    const routed = (raw: string) => {
      const session = bareSession(raw);
      const stored = owned.get(session);
      const thread = stored ? { id: stored.id, title: stored.title } : (known.get(session) ?? null);
      return { thread, session: thread ? null : session.slice(0, 8) };
    };
    // Stored choices and a router's answers before it lists its accounts can
    // still name an account by an alias the router renamed.
    const rename = yield* sources.routerAlias(input.sourceId);
    const alias = (value: string | undefined) => {
      const renamed = value === undefined ? undefined : rename(value);
      return renamed !== undefined && isRouterAccountAlias(renamed) ? renamed : null;
    };

    const listed = new Set<string>();
    const pins: Array<NonNullable<ThreadAccountRouting>["pins"][number]> = [];
    // Fork (account-choice): a router with overrides keeps no pins; the stored choices travel as
    // headers, and only its overrides for this environment's threads are listed.
    const overrideHub = !!control.account_choice;
    const overrides: Array<NonNullable<NonNullable<ThreadAccountRouting>["overrides"]>[number]> =
      [];
    for (const override of overrideHub ? (control.overrides ?? []) : []) {
      const thread = yield* threadOf(override.thread_id as ThreadId).pipe(
        Effect.orElseSucceed(() => undefined),
      );
      const version = Option.getOrUndefined(
        Option.map(DateTime.make(override.version), DateTime.formatIso),
      );
      if (thread === undefined || version === undefined) continue;
      const expiresAt = isoOf(override.expires_at);
      const waitAfter = isoOf(override.wait_after);
      overrides.push({
        account: override.account === null ? null : (alias(override.account) ?? override.account),
        wait: override.wait,
        ...(waitAfter ? { waitAfter } : {}),
        version,
        ...(expiresAt ? { expiresAt } : {}),
        ...(override.actor === undefined ? {} : { actor: override.actor }),
        thread: { id: thread.id, title: thread.title },
        session: null,
        matchesT3: override.version <= accountChoiceVersionMs(thread.accountChoiceAt),
      });
    }
    for (const pin of control.pins ?? []) {
      const account = alias(pin.account);
      if (account === null) continue;
      listed.add(bareSession(pin.session));
      const expiresAt = isoOf(pin.expires_at);
      pins.push({
        account,
        stall: pin.stall ?? false,
        active: true,
        ...(expiresAt ? { expiresAt } : {}),
        ...routed(pin.session),
      });
    }
    for (const [session, thread] of overrideHub ? [] : owned) {
      const choice = threadAccountChoiceFor(thread.accountChoice, thread.modelSelection.instanceId);
      if (listed.has(session) || !choice) continue;
      pins.push({
        account: alias(choice.account) ?? choice.account,
        stall: threadAccountChoiceStalls(choice, DateTime.toEpochMillis(yield* DateTime.now)),
        active: false,
        thread: { id: thread.id, title: thread.title },
        session: null,
      });
    }
    // A conversation's subagents share its session, so one row per session, account and kind.
    const held = new Map<string, NonNullable<NonNullable<ThreadAccountRouting>["held"]>[number]>();
    for (const hold of control.held ?? []) {
      const releaseAt = isoOf(hold.release_at);
      const kind = hold.kind ?? "pin";
      const key = `${bareSession(hold.session)}\n${hold.account}\n${kind}`;
      if (releaseAt === undefined || held.has(key)) continue;
      held.set(key, {
        account: alias(hold.account),
        kind,
        releaseAt,
        resetAt: isoOf(hold.reset_at) ?? null,
        ...routed(hold.session),
      });
    }
    const margins = (control.margins ?? []).flatMap((margin) => {
      const expiresAt = isoOf(margin.expires_at);
      return expiresAt === undefined
        ? []
        : [
            {
              headroomScale: margin.headroom_scale,
              expiresAt,
              actor: margin.actor ?? null,
              ...routed(margin.session),
            },
          ];
    });
    const ends = (control.ends ?? []).flatMap((end) => {
      const endsAt = isoOf(end.ends_at);
      const account = alias(end.account);
      return endsAt === undefined || account === null ? [] : [{ account, endsAt }];
    });
    const result: ThreadAccountRouting = {
      // Older clients require it; remove after one release (batch 3 = 2026-12-10).
      steers: [],
      pins,
      ...(overrideHub ? { overrides } : {}),
      held: [...held.values()],
      margins,
      ends,
    };
    return result;
  });

  const readUsageSettings = settingsService.getSettings.pipe(
    Effect.mapError(() => fail("Could not read settings.")),
  );
  const agentsCanRedeem = readUsageSettings.pipe(Effect.map(agentsCanRedeemResetCreditsOf));

  const describeChoice = Effect.fn("ThreadAccounts.describeChoice")(function* (
    choice: ThreadAccountChoice,
  ) {
    const account = (yield* sources.routerAlias(choice.sourceId))(
      choice.account,
    ) as RouterAccountAlias;
    const source = (yield* sources.current).find((entry) => entry.id === choice.sourceId);
    return { account, name: namer(source ? yield* accountsOf(source) : [])(account) };
  });

  const usage = Effect.fn("ThreadAccounts.usage")(function* (input: ThreadAccountUsageInput) {
    yield* freshenAntigravityUsage();
    const [providerList, snapshots, settings] = yield* Effect.all([
      providers.getProviders,
      sources.current,
      readUsageSettings,
    ]);
    const agentsCanRedeemResetCredits = agentsCanRedeemResetCreditsOf(settings);
    const native = providerList.flatMap((provider) =>
      provider.enabled && provider.usageLimits && !behindHub(provider)
        ? [
            {
              instanceId: provider.instanceId,
              driver: provider.driver,
              ...(provider.auth.email ? { email: provider.auth.email } : {}),
              ...usageSummary(provider.usageLimits),
            },
          ]
        : [],
    );
    const now = yield* Clock.currentTimeMillis;
    const antigravityInstances = providerList
      .filter((provider) => provider.enabled && provider.driver === "antigravity")
      .map((provider) => provider.instanceId);
    const observedQuotaResets =
      antigravityInstances.length === 0
        ? []
        : yield* projections
            .getObservedQuotaResets(antigravityInstances, DateTime.makeUnsafe(now))
            .pipe(
              Effect.catch((cause) =>
                Effect.logWarning("Could not read observed Antigravity quota resets", cause).pipe(
                  Effect.as([]),
                ),
              ),
            );
    const hubs: ThreadAccountUsage["hubs"] = yield* Effect.forEach(
      snapshots.filter((source) => input.sourceId === undefined || source.id === input.sourceId),
      (source) =>
        routing({ sourceId: source.id }).pipe(
          // Stock hubs have no quota router to read.
          Effect.orElseSucceed(() => null),
          // After the routing read, which can bring a newer listing.
          Effect.flatMap((routes) =>
            accountsOf(source).pipe(Effect.map((accounts) => ({ routes, accounts }))),
          ),
          Effect.map(({ routes, accounts }) => {
            const nameOf = accountNamesIn(accounts);
            return {
              sourceId: source.id,
              label: source.label,
              ...(input.detail && source.codexCreditPolicy
                ? { codexCreditPolicy: source.codexCreditPolicy }
                : {}),
              ...(source.error ? { error: source.error } : {}),
              accounts: accounts.map((account): AccountUsageSummary => ({
                driver: account.driver,
                ...(nameOf(account) === undefined ? {} : { account: nameOf(account) }),
                ...(account.subscriptionEndsAt
                  ? { subscriptionEndsAt: account.subscriptionEndsAt }
                  : {}),
                ...usageSummary(account.usageLimits),
                ...(account.driver === "codex"
                  ? codexHubUsage(source.codexCreditPolicy, account.routerAlias)
                  : {}),
              })),
              ...(source.quotaAccounts
                ? {
                    quotaAccounts: source.quotaAccounts.map((account) =>
                      quotaSummary(account, now),
                    ),
                  }
                : {}),
              ...(input.detail
                ? { routing: routes && namedRouting(routes, namer(accounts)) }
                : routes && {
                    routingCounts: {
                      // Older clients require them; remove after one release (batch 3 = 2026-12-10).
                      steers: 0,
                      pins: routes.pins.length,
                      held: routes.held?.length ?? 0,
                      margins: routes.margins?.length ?? 0,
                      ends: routes.ends?.length ?? 0,
                      pace: 0,
                    },
                  }),
            };
          }),
        ),
      { concurrency: "unbounded" },
    );
    const summaries: ThreadAccountUsage = {
      agentsCanRedeemResetCredits,
      native,
      hubs,
      ...(observedQuotaResets.length === 0 ? {} : { observedQuotaResets }),
    };
    if (input.threadId === undefined) return summaries;
    const thread = yield* threadOf(input.threadId);
    const ask = { threadId: thread.id, modelSelection: thread.modelSelection };
    const picked = yield* state(ask);
    // Reuses the state's router read; adds the warm account and the pick's basis.
    const next = picked ? yield* preview({ ...ask, kind: "next" }) : null;
    const afterCompaction = picked ? yield* preview({ ...ask, kind: "compaction" }) : null;
    const chosen =
      picked !== null && thread.accountChoice?.sourceId === picked.sourceId
        ? threadAccountChoiceFor(thread.accountChoice, thread.modelSelection.instanceId)
        : null;
    const name = namer(picked?.accounts ?? []);
    const afterCompactionName =
      afterCompaction?.account && !afterCompaction.approximate
        ? name(afterCompaction.account)
        : null;
    return {
      ...summaries,
      thread: {
        threadId: thread.id,
        current: next?.current ? name(next.current) : null,
        next: picked?.next ? name(picked.next) : null,
        basis: next?.basis ?? null,
        ...(afterCompactionName ? { afterCompaction: afterCompactionName } : {}),
        owner: picked?.owner ? name(picked.owner) : null,
        switchPending: picked?.switchPending
          ? { to: name(picked.switchPending.to), current: name(picked.switchPending.current) }
          : null,
        chosen: chosen
          ? {
              account: (yield* describeChoice(chosen)).name,
              waitWhenOut: threadAccountChoiceStalls(
                chosen,
                DateTime.toEpochMillis(yield* DateTime.now),
              ),
            }
          : null,
      },
    };
  });

  const controlUntil = Effect.fn("ThreadAccounts.controlUntil")(function* (
    value: string | undefined,
  ) {
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const until = value === undefined ? now + 60 * 60 * 1000 : Date.parse(value);
    if (!(until > now && until <= now + MAX_CONTROL_MS)) {
      return yield* fail("`until` must be in the future and at most seven days ahead.");
    }
    return DateTime.formatIso(DateTime.makeUnsafe(until));
  });

  const margin = Effect.fn("ThreadAccounts.margin")(function* (input: ThreadAccountMarginInput) {
    const thread = yield* threadOf(input.threadId);
    const target = yield* resolveTarget(thread.modelSelection.instanceId);
    if (target === null) return yield* fail(NOT_ROUTED);
    if (target.routerProvider !== "claude") {
      return yield* fail("Safety-margin overrides apply to Claude threads only.");
    }
    const session = yield* sessionOf(thread.id, thread.modelSelection);
    if (!session) {
      return yield* fail(
        "This thread has no conversation yet; set its margin after its first turn.",
      );
    }
    yield* api.margin(target.hub, {
      sessions: [session],
      headroomScale: input.headroomScale,
      expiresAt: yield* controlUntil(input.until),
      actor: MARGIN_ACTOR,
    });
  });

  const end = Effect.fn("ThreadAccounts.end")(function* (input: ThreadAccountEndInput) {
    const endsAt = input.endsAt === null ? null : (isoOf(input.endsAt) ?? null);
    if (input.endsAt !== null && endsAt === null) {
      return yield* fail("`endsAt` must be an ISO date and time.");
    }
    const located = yield* locate(input.account);
    yield* api.subscriptionEnd(
      located.hub,
      endsAt === null
        ? yield* sources.removedEndAlias(located.source.id, located.hub, located.alias)
        : (yield* sources.routerAlias(located.source.id))(located.alias),
      endsAt,
    );
  });

  const consumeResetCredit = Effect.fn("ThreadAccounts.consumeResetCredit")(function* (
    input: ProviderConsumeResetCreditInput,
  ) {
    if ("sourceId" in input) return yield* sources.consumeResetCredit(input);
    const instance = yield* providerInstances.getInstance(input.instanceId);
    if (instance === undefined || !instance.enabled) {
      return yield* new ProviderSetupError({
        instanceId: input.instanceId,
        operation: "consume-reset-credit",
        detail: instance ? "This provider is disabled." : "Provider instance not found.",
      });
    }
    if (instance.consumeResetCredit === undefined) {
      return yield* new ProviderSetupError({
        instanceId: input.instanceId,
        operation: "consume-reset-credit",
        detail: "This provider does not bank reset credits.",
      });
    }
    const outcome = yield* instance.consumeResetCredit(input.creditId).pipe(
      Effect.mapError(
        (error) =>
          new ProviderSetupError({
            instanceId: input.instanceId,
            operation: "consume-reset-credit",
            detail: error.detail,
            cause: error,
          }),
      ),
    );
    return { outcome };
  });

  const redeem = Effect.fn("ThreadAccounts.redeem")(function* (input: ThreadAccountRedeemInput) {
    if (!(yield* agentsCanRedeem)) return yield* fail(REDEEM_OFF);
    if ("instanceId" in input) {
      const provider = (yield* providers.getProviders).find(
        (candidate) => candidate.instanceId === input.instanceId,
      );
      const options = provider?.usageLimits?.resetCredits?.options ?? [];
      if (input.creditId === undefined && options.length > 0) {
        return yield* fail(
          `Pass \`creditId\`, one of: ${options.map((option) => option.creditId).join(", ")}.`,
        );
      }
      return yield* consumeResetCredit(input);
    }
    const located = yield* locate(input.account);
    const creditId = input.creditId ?? located.account.usageLimits.resetCredits?.nextCreditId;
    if (creditId === undefined) return yield* fail("That account has no reset credit to redeem.");
    return yield* consumeResetCredit({
      sourceId: located.source.id,
      accountId: located.account.id,
      creditId,
    });
  });

  const usageResetAt = Effect.fn("ThreadAccounts.usageResetAt")(function* (
    threadId: ThreadId,
    window?: UsageWindowKey,
  ) {
    const thread = yield* threadOf(threadId);
    const answer = yield* usageResetSnooze.resolve({
      threadId,
      modelSelection: thread.modelSelection,
    });
    const resetsAt = usageResetAtFor(answer, window);
    if (resetsAt === undefined) {
      return yield* fail(
        window === undefined
          ? "The account this thread will use has not reported when its usage resets."
          : `The account this thread last used has not reported when its ${window === "5h" ? "5-hour" : "weekly"} window resets.`,
      );
    }
    return { resetsAt };
  });

  // Clients find a thread's choice among the hub's accounts by alias, so once a router renames
  // them (0.28.0 aliases, or a rollback), each stored choice on that hub takes the new alias.
  const renameChoices = Effect.fn("ThreadAccounts.renameChoices")(function* (
    sourceId: UsageLimitSourceId,
  ) {
    const rename = yield* sources.routerAlias(sourceId);
    const threads = yield* projections.getThreadsWithAccountChoices(sourceId);
    for (const thread of threads) {
      const choice = thread.accountChoice;
      if (!choice) continue;
      const account = rename(choice.account) as RouterAccountAlias;
      if (account === choice.account) continue;
      // A pick made since the read wins over the rename.
      const latest = yield* orchestrator.getThreadRecords(thread.id, []).pipe(Effect.option);
      const stored = Option.isSome(latest) ? latest.value.thread.accountChoice : undefined;
      if (stored?.sourceId !== sourceId || stored.account !== choice.account) continue;
      yield* orchestrator.dispatch({
        type: "thread.account-choice.set",
        commandId: CommandId.make(
          `thread-account-alias:${thread.id}:${DateTime.toEpochMillis(yield* DateTime.now)}`,
        ),
        threadId: thread.id,
        accountChoice: { ...stored, account },
        // The router names the same account either way, so the version and override stand.
        keepVersion: true,
      });
    }
  });
  yield* sources.streamChanges.pipe(
    Stream.map((snapshots) =>
      snapshots.map((source) => [source.id, source.accounts.map((account) => account.routerAlias)]),
    ),
    Stream.changes,
    Stream.runForEach((aliases) =>
      Effect.forEach(
        aliases,
        ([sourceId]) =>
          renameChoices(sourceId as UsageLimitSourceId).pipe(Effect.ignoreCause({ log: true })),
        { discard: true },
      ),
    ),
    Effect.forkScoped,
  );

  const asThreadAccountError = <A, E extends { readonly message: string }, R>(
    effect: Effect.Effect<A, E, R>,
  ) =>
    effect.pipe(
      Effect.mapError((error) => (isThreadAccountError(error) ? error : fail(error.message))),
    );

  return {
    forkSourceOwner: (modelSelection, nativeSession) =>
      asThreadAccountError(forkSourceOwner(modelSelection, nativeSession)),
    state: (input: ThreadAccountStateInput) => asThreadAccountError(state(input)),
    preview: (input: ThreadAccountPreviewInput) => asThreadAccountError(preview(input)),
    // Pins, steers and margins change the pick, so the next preview reads the router again.
    set: (input: ThreadAccountSetInput) =>
      asThreadAccountError(change(input)).pipe(
        Effect.map((result) =>
          result.endsWith("pin-may-linger")
            ? ("pin-may-linger" as const)
            : result.endsWith("switch-pending")
              ? ("pending" as const)
              : undefined,
        ),
        Effect.ensuring(forgetPicks),
      ),
    move: (input: ThreadAccountSetInput) =>
      asThreadAccountError(change(input, { compactFirst: true })).pipe(
        Effect.map((result) => (result === "pending" ? result : ("applied" as const))),
        Effect.ensuring(forgetPicks),
      ),
    pendingMove,
    launchChoice,
    routing: (input: ThreadAccountRoutingInput) => asThreadAccountError(routing(input)),
    usage: (input: ThreadAccountUsageInput) => asThreadAccountError(usage(input)),
    margin: (input: ThreadAccountMarginInput) =>
      asThreadAccountError(margin(input)).pipe(Effect.ensuring(forgetPicks)),
    end: (input: ThreadAccountEndInput) => asThreadAccountError(end(input)),
    consumeResetCredit,
    redeem: (input: ThreadAccountRedeemInput) => asThreadAccountError(redeem(input)),
    usageResetAt: (threadId: ThreadId, window?: UsageWindowKey) =>
      asThreadAccountError(usageResetAt(threadId, window)),
    describeChoice,
  } satisfies (typeof ThreadAccounts)["Service"];
});

export const layer = Layer.effect(ThreadAccounts, make);
