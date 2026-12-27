import {
  type AccountUsageSummary,
  THREAD_ACCOUNT_MOVE_COMPACTION_MIN_TOKENS,
  type UsageWindowKey,
  ThreadAccountError,
  RouterProvider,
  type ThreadAccountChoice,
  type ThreadAccountEndInput,
  type ThreadAccountLateMove,
  type ThreadAccountMarginClearInput,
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
  providerBehindHub,
  threadAccountChoiceFor,
  threadAccountMoveSent,
  threadAccountChoiceStalls,
} from "@t3tools/contracts/threadAccount.fork";
import { agentsCanRedeemResetCreditsOf } from "@t3tools/contracts/settings";
import { canRunNow, classifyWait } from "@t3tools/contracts/claudeKeepWarm.fork";
import {
  CommandId,
  MessageId,
  type ProviderThreadId,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import {
  IDLE_COMPACTION_TEXT,
  isCompactionCommandMessage,
  type OrchestrationV2AppThread,
  type OrchestrationV2ProviderThread,
} from "@t3tools/contracts/orchestrationV2";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  type ProviderConsumeResetCreditInput,
  type ProviderConsumeResetCreditResult,
  RouterAccountAlias,
  type ServerProviderUsageLimits,
  type UsageLimitSourceAccount,
  UsageLimitSourceError,
  type UsageLimitSourceSnapshot,
} from "@t3tools/contracts/providerUsageLimits";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ProviderSetupError } from "@t3tools/contracts/providerSetup";
import type { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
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
  type SaveAccountChoice,
} from "../provider/ThreadAccountRouting.fork.ts";
import * as Settings from "../serverSettings.ts";
import { routerHolds, routerProviderOf } from "./cliproxyApi.ts";
import { makeAntigravityUsageFreshener } from "./antigravityUsageFreshness.fork.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";
import * as UsageResetSnoozeService from "./UsageResetSnoozeService.fork.ts";
import { duplicateUsageReadings } from "./turnUsageReminder.fork.ts";
import { usageResetAtFor } from "./usageResetSnooze.fork.ts";

const fail = (detail: string) => new ThreadAccountError({ detail });
const isThreadAccountError = Schema.is(ThreadAccountError);
const isRouterAccountAlias = Schema.is(RouterAccountAlias);
const NOT_ROUTED =
  "This thread's provider does not route through one CLI Proxy quota router with several accounts.";
const COORDINATOR_WAIT =
  "A priority thread never waits for an account. Omit waitWhenOut to start it there and leave it free to move.";
const unsupportedWait = (instanceId: ProviderInstanceId) =>
  fail(
    `waitWhenOut works only for Claude threads; ${instanceId} would look hung while it waits. Omit waitWhenOut.`,
  );
const MARGIN_ACTOR = "T3 Code";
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

const accountEmail = (name: string) => name.split(" (")[0]!.toLowerCase();

/**
 * Whether the account shown as `name` is the one a caller called `asked`: its name, email or the
 * part before the `@`. A plan label can change, so an email decides unless `asked` is still
 * listed, where two accounts share one.
 */
export const isAskedAccount = (asked: string, name: string, listed: ReadonlyArray<string>) => {
  const wanted = asked.toLowerCase();
  if (name.toLowerCase() === wanted) return true;
  if (listed.some((entry) => entry.toLowerCase() === wanted)) return false;
  const email = accountEmail(name);
  return email === accountEmail(asked) || email.split("@")[0] === wanted;
};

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

/**
 * What T3 may take as proof of a new thread's account. `none`: its request may not be placed yet,
 * so only a provider's sole account is certain. `started`: output arrived, so the owner the router
 * bound before sending the request is final. `response`: the account of the latest completed
 * response, which a thread old or urgent enough for the router to manage has from its placement.
 */
export type ServingEvidence = "none" | "started" | "response";

export interface ServingAccount {
  /** Null until the router confirms it. */
  readonly serving: string | null;
  readonly requested?: string | undefined;
  readonly waitingFor?: string | undefined;
  /** `waitingFor` is the router's forecast, not a hold; `until` says when it expects room. */
  readonly forecast?: true | undefined;
  readonly until?: string | undefined;
  /** The account it runs on, or waits for, is not the one asked for. */
  readonly other?: true | undefined;
  /** The router keeps no record of the account for this provider's conversations. */
  readonly untracked?: true;
}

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
  readonly set: (
    input: ThreadAccountSetInput,
  ) => Effect.Effect<"pin-may-linger" | undefined, ThreadAccountError>;
  /**
   * Opt-in compact and switch (stall action `compact` with `account`, the picker's "compact
   * first"): a move off the account that holds a large warm Claude conversation compacts it there
   * first and applies when the compaction finishes ("pending"), so the new account writes only the
   * compacted context. Other changes apply at once, as `set` always does.
   */
  readonly move: (
    input: ThreadAccountSetInput,
  ) => Effect.Effect<"applied" | "pending", ThreadAccountError>;
  /** The background work that keeps the thread's changed account waiting; empty when it doesn't. */
  readonly workBlockingMove: (threadId: ThreadId) => Effect.Effect<ReadonlyArray<string>>;
  /** The account a pending `move` applies after the thread's next compaction. */
  readonly pendingMove: (
    threadId: ThreadId,
  ) => Effect.Effect<{ readonly account: string; readonly waitWhenOut: boolean } | null>;
  /**
   * The choice a new thread on `instanceId` stores at launch, its turn start pinning it; `account`
   * is an email or alias on that instance's hub. Without `stall`, a Claude thread waits for the
   * account unless it is a coordinator.
   */
  readonly launchChoice: (input: {
    readonly instanceId: ProviderInstanceId;
    readonly account: string;
    readonly stall?: boolean | undefined;
    readonly coordinator?: boolean | undefined;
  }) => Effect.Effect<ThreadAccountChoice, ThreadAccountError>;
  readonly routing: (
    input: ThreadAccountRoutingInput,
  ) => Effect.Effect<ThreadAccountRouting, ThreadAccountError>;
  /** Every account's usage and each hub's routing, from the readings the server already has. */
  readonly usage: (
    input: ThreadAccountUsageInput,
  ) => Effect.Effect<ThreadAccountUsage, ThreadAccountError>;
  readonly margin: (input: ThreadAccountMarginInput) => Effect.Effect<void, ThreadAccountError>;
  readonly clearMargin: (
    input: ThreadAccountMarginClearInput,
  ) => Effect.Effect<void, ThreadAccountError>;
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
  /**
   * The account that serves a new thread, from the router's record and never from its prediction.
   * Null when nothing here names it. `requested` is the caller's name for the account it asked for,
   * `heldOn` the email or alias a router hold names.
   */
  readonly serving: (input: {
    readonly threadId: ThreadId;
    readonly evidence: ServingEvidence;
    readonly attempt?: {
      readonly modelSelection: ModelSelection;
      readonly session: string | undefined;
    };
    readonly requested?: string | undefined;
    readonly heldOn?: string | undefined;
  }) => Effect.Effect<ServingAccount | null, ThreadAccountError>;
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
    workBlockingMove: () => Effect.succeed([]),
    pendingMove: () => Effect.succeed(null),
    launchChoice: () => Effect.fail(fail("Account choice is unavailable.")),
    margin: () => Effect.fail(fail("Account choice is unavailable.")),
    clearMargin: () => Effect.fail(fail("Account choice is unavailable.")),
    end: () => Effect.fail(fail("Account choice is unavailable.")),
    consumeResetCredit: () =>
      Effect.fail(new UsageLimitSourceError({ detail: "Reset credits are unavailable." })),
    redeem: () => Effect.fail(fail("Reset credits are unavailable.")),
    usageResetAt: () => Effect.fail(fail("Usage resets are unavailable.")),
    serving: () => Effect.succeed(null),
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

  // A repeated command id would replay the old receipt instead of writing.
  let savedMoves = 0;
  const saveChoice = Effect.fn("ThreadAccounts.saveChoice")(
    function* (...[threadId, replaces, accountChoice, lateMove]: Parameters<SaveAccountChoice>) {
      const now = DateTime.toEpochMillis(yield* DateTime.now);
      const result = yield* orchestrator.dispatch({
        type: "thread.account-choice.set",
        commandId: CommandId.make(`thread-account-move:${threadId}:${now}:${savedMoves++}`),
        threadId,
        accountChoice,
        replaces,
        ...(lateMove === undefined ? {} : { lateMove }),
      });
      return result.storedEvents.length > 0;
    },
    (effect, threadId) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Could not store what became of a thread's one-time account move.", {
            threadId,
            cause,
          }).pipe(Effect.as(false)),
        ),
      ),
  );
  yield* accountRouting.saveChoicesWith(saveChoice);
  // The thread, with a choice whose one-time move is over already back on Automatic.
  const settledThread = Effect.fn("ThreadAccounts.settledThread")(function* (threadId: ThreadId) {
    const thread = yield* threadOf(threadId);
    return (yield* accountRouting.settleMove(thread)) ? yield* threadOf(threadId) : thread;
  });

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
    if (input.threadId !== undefined) yield* settledThread(input.threadId).pipe(Effect.ignore);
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
    return {
      sourceId: target.source.id,
      instanceId: target.instanceId,
      accounts: target.accounts,
      next: alias(pick?.account),
      owner: alias(pick?.owner),
      compactFirst: true,
      compactsHeld: true,
    } as ThreadAccountState;
  });

  const serving = Effect.fn("ThreadAccounts.serving")(function* (
    input: Parameters<(typeof ThreadAccounts)["Service"]["serving"]>[0],
    listed = false,
  ): Effect.fn.Return<ServingAccount | null, ThreadAccountError> {
    const { modelSelection } = input.attempt ?? (yield* settledThread(input.threadId));
    const provider = (yield* providers.getProviders).find(
      (candidate) => candidate.instanceId === modelSelection.instanceId,
    );
    if (provider === undefined) return null;
    if (!behindHub(provider)) {
      const { email, label } = provider.auth;
      if (email === undefined) return null;
      const own = accountName({ email, plan: label }) ?? email;
      return {
        serving: own,
        ...(input.requested !== undefined && !isAskedAccount(input.requested, own, [])
          ? { other: true }
          : {}),
      };
    }
    const source = hubSourceOf(provider, yield* sources.current);
    if (source === null) return null;
    const accounts = (yield* accountsOf(source)).filter(
      (account) => account.driver === provider.driver,
    );
    const listing = accountNamesIn(accounts);
    const nameOf = (account: UsageLimitSourceAccount) =>
      listing(account) ?? account.routerAlias ?? account.id;
    const rename = yield* sources.routerAlias(source.id);
    const { requested: call } = input;
    // An account that left the listing since the start is still told apart from another by email.
    const requested =
      call === undefined
        ? undefined
        : yield* named(
            accounts,
            rename(call),
            (entry) => entry,
            "on this thread's CLI Proxy hub",
          ).pipe(Effect.orElseSucceed(() => undefined));
    const asked = call === undefined ? {} : { requested: requested ? nameOf(requested) : call };
    const isOther = (account: UsageLimitSourceAccount) =>
      call !== undefined &&
      (requested === undefined
        ? !isAskedAccount(call, nameOf(account), accounts.map(nameOf))
        : account !== requested);
    const target = yield* resolveTarget(modelSelection.instanceId);
    if (target === null) {
      const [only] = accounts;
      // The one asked for may still hold the thread, so only output proves it runs on the other.
      if (
        only === undefined ||
        accounts.length > 1 ||
        (isOther(only) && input.evidence !== "started")
      )
        return call === undefined ? null : { serving: null, ...asked };
      return { serving: nameOf(only), ...asked, ...(isOther(only) ? { other: true } : {}) };
    }
    const readListing = api
      .control(target.source.id, target.hub)
      .pipe(Effect.timeout(PREVIEW_TIMEOUT), Effect.ignore);
    // The router binds and records accounts for Claude conversations only (router 0.73).
    if (target.routerProvider !== "claude") return { serving: null, ...asked, untracked: true };
    const heldOn =
      input.heldOn === undefined
        ? []
        : accounts.filter(
            (account) =>
              account.email === input.heldOn || account.routerAlias === rename(input.heldOn!),
          );
    if (input.heldOn !== undefined) {
      if (heldOn.length === 0 && !input.heldOn.includes("@")) {
        if (listed) return { serving: null, ...asked };
        yield* readListing;
        return yield* serving(input, true);
      }
      return {
        serving: null,
        ...asked,
        // Accounts can share the email a hold names, which then says all T3 knows.
        waitingFor: (heldOn.length === 1 && nameOf(heldOn[0]!)) || input.heldOn,
        ...(call !== undefined &&
        (heldOn.length === 0
          ? // A hold can name an account the listing drops, as a disabled one.
            !isAskedAccount(requested ? nameOf(requested) : call, input.heldOn, [])
          : heldOn.every(isOther))
          ? { other: true as const }
          : {}),
      };
    }
    if (input.attempt && !input.attempt.session) return null;
    const pick = yield* sharedPick(
      target,
      {
        session: input.attempt?.session ?? (yield* sessionOf(input.threadId, modelSelection)),
        model: modelSelection.model,
      },
      "next",
      !listed,
    );
    const alias = yield* aliasIn(target);
    const holder = pick?.owner ?? pick?.current ?? (pick?.blocked ? pick.account : null);
    if (holder != null && alias(holder) === null && !listed) {
      // T3 started while the router was restarting, so it computed the account aliases itself
      // (Dec 22: a router deploy). Reading the listing maps them to the router's.
      yield* readListing;
      return yield* serving(input, true);
    }
    const placed =
      input.evidence === "none"
        ? null
        : ((input.evidence === "started" ? alias(pick?.owner) : null) ?? alias(pick?.current));
    const account = accounts.find(
      (candidate) => placed !== null && candidate.routerAlias === placed,
    );
    if (account !== undefined) {
      return {
        serving: nameOf(account),
        ...asked,
        ...(isOther(account) ? { other: true as const } : {}),
      };
    }
    // Claude retries a request the router turns away for quota, which shows as no hold. `blocked`
    // is the router's forecast, which a running thread can meet too, so only one that has not
    // started may be waiting for it.
    const waits =
      input.evidence === "none" &&
      requested !== undefined &&
      pick?.blocked === true &&
      alias(pick.account) === requested.routerAlias;
    return {
      serving: null,
      ...asked,
      ...(waits
        ? { waitingFor: asked.requested, forecast: true, until: pick.resetsAt ?? undefined }
        : {}),
    };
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
        // Per attempt: a refused stop keeps its receipt, which would refuse every later one too.
        commandId: CommandId.make(`${continueId}:stop:${compactionMessageId}`),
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

  // Read fresh: right after a router update, the last refresh does not know its new moves yet.
  const movesOnce = Effect.fn("ThreadAccounts.movesOnce")(function* (target: Target) {
    if (target.routerProvider !== "claude") return false;
    yield* api
      .control(target.source.id, target.hub)
      .pipe(Effect.timeout(PREVIEW_TIMEOUT), Effect.ignore);
    return yield* api.movesOnce(target.source.id);
  });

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

  // A move whose compaction ended without compacting waits only for the next turn to drop it.
  const pendingMove = Effect.fn("ThreadAccounts.pendingMove")(function* (threadId: ThreadId) {
    const move = yield* accountRouting.pendingMove(threadId);
    if (move === undefined || (move.dispatched && (yield* move.compaction) === "ended"))
      return null;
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
  ) => Effect.Effect<boolean, ThreadAccountError> = () => Effect.succeed(false);
  /**
   * Per thread, the last account move if no turn has run since, and the move it replaced. The
   * conversation then holds only what it held on `owner`, so going back there undoes the move and
   * the live process can take the next message. In memory: a restart ends that process.
   */
  const unusedMoves = new Map<
    ThreadId,
    {
      readonly owner: string;
      readonly session: string;
      readonly movedAt: string;
      readonly replaced: string | undefined;
      readonly lastRunOrdinal: number | null;
    }
  >();
  const recordedMove = (
    thread: OrchestrationV2AppThread,
    providerThread: OrchestrationV2ProviderThread | undefined,
  ) =>
    providerThread === undefined
      ? undefined
      : thread.accountMovedAtByProviderThread?.[providerThread.id]?.[
          providerThread.nativeThreadRef?.nativeId ?? ""
        ];
  const unusedMoveOf = (
    thread: OrchestrationV2AppThread,
    providerThread: OrchestrationV2ProviderThread | undefined,
  ) => {
    const move = unusedMoves.get(thread.id);
    return move !== undefined &&
      move.session === providerThread?.nativeThreadRef?.nativeId &&
      move.movedAt === recordedMove(thread, providerThread) &&
      move.lastRunOrdinal === providerThread.lastRunOrdinal
      ? { ...move, providerThreadId: providerThread.id }
      : undefined;
  };
  const undoMove = (move: NonNullable<ReturnType<typeof unusedMoveOf>>) => ({
    accountMove: {
      movedAt: move.replaced ?? null,
      providerThreadId: move.providerThreadId,
      nativeThreadId: move.session,
    },
  });

  const workBlockingMove = Effect.fn("ThreadAccounts.workBlockingMove")(
    function* (threadId: ThreadId) {
      const thread = yield* threadOf(threadId);
      return yield* orchestrator.workHoldingAccountMove(
        thread,
        yield* providerThreadOf(threadId, thread.modelSelection),
      );
    },
    Effect.orElseSucceed((): ReadonlyArray<string> => []),
  );

  const set = Effect.fn("ThreadAccounts.set")(function* (
    input: ThreadAccountSetInput,
    options?: { readonly compactFirst?: boolean },
  ) {
    // Each path that changes the router pin outside turn starts first clears the turn start's memory
    // of it. A request that changes nothing keeps it, so a repeated same-account set does not make
    // the next turn re-pin, which labels the router's hold cold (Dec 9).
    const forgetPin = accountRouting.forgetPin(input.threadId);
    const waiting = yield* accountRouting.pendingMove(input.threadId);
    const thread = yield* settledThread(input.threadId);
    const target = yield* resolveTarget(thread.modelSelection.instanceId);
    const providerThread = yield* providerThreadOf(input.threadId, thread.modelSelection);
    const session = providerThread?.nativeThreadRef?.nativeId ?? undefined;
    const unusedMove = unusedMoveOf(thread, providerThread);
    const storedChoice = thread.accountChoice;
    const storedSourceId = storedChoice?.sourceId;
    const previousSourceId = storedSourceId === target?.source.id ? undefined : storedSourceId;
    const now = yield* DateTime.now;
    const commandId = accountMoveCommandId(input.threadId, DateTime.toEpochMillis(now));
    // Marks a one-time move as sent for the session, or as owed by the next turn.
    const movePin = (sent: string | undefined) => ({
      movePin: {
        threadId: input.threadId,
        sentAt: DateTime.formatIso(now),
        ...(sent === undefined ? {} : { session: sent }),
      },
    });
    // A move whose call failed can still arrive, so later turns look for it.
    const lateMove = (
      sourceId: UsageLimitSourceId,
      account: RouterAccountAlias,
      sent: string,
    ): ThreadAccountLateMove => ({
      threadId: input.threadId,
      sourceId,
      account,
      session: sent,
      sentAt: DateTime.formatIso(now),
      expiresAt: controlExpiry(now),
    });
    if (input.requireCompaction === true && (input.account === null || !options?.compactFirst)) {
      return yield* fail("Compacting before a move needs an account to move to.");
    }
    const saveWithoutConfirmedPin = (error: unknown) =>
      Effect.logWarning("Could not update the router pin for this thread.", {
        threadId: input.threadId,
        error,
      }).pipe(Effect.as("pin-may-linger" as const));
    if (input.account === null) {
      if (target === null && storedSourceId === undefined) return yield* fail(NOT_ROUTED);
      const sessions = yield* threadSessions(input.threadId, session);
      if (
        !storedChoice &&
        target !== null &&
        (sessions.length === 0 || (yield* matchingPins(target, sessions))?.length === 0)
      )
        return "applied";
      yield* forgetPin;
      const affectedSources = new Set([storedSourceId, target?.source.id]);
      const unconfirmed = yield* Effect.forEach(affectedSources, (id) =>
        Effect.gen(function* () {
          if (id === undefined || (yield* unpinSource(id, sessions, input.threadId))) return [];
          return yield* saveWithoutConfirmedPin("Router control is unavailable.");
        }).pipe(
          Effect.catch(saveWithoutConfirmedPin),
          Effect.map((result) => (result === "pin-may-linger" && id !== undefined ? [id] : [])),
        ),
      ).pipe(Effect.map((ids) => ids.flat()));
      const ownerNow =
        unusedMove === undefined || target === null
          ? null
          : yield* api
              .nextPick(target.hub, {
                provider: target.routerProvider,
                session: unusedMove.session,
                model: thread.modelSelection.model,
              })
              .pipe(
                Effect.map((pick) => pick?.owner ?? null),
                Effect.orElseSucceed(() => null),
              );
      yield* orchestrator.dispatch({
        type: "thread.account-choice.set",
        commandId,
        threadId: input.threadId,
        accountChoice: null,
        ...(unusedMove !== undefined &&
        target !== null &&
        ownerNow !== null &&
        (yield* sources.routerAlias(target.source.id))(ownerNow) === unusedMove.owner
          ? undoMove(unusedMove)
          : {}),
      });
      // The next turn retries what this could not unpin; a clean unpin clears an older debt.
      yield* accountRouting.oweUnpin(
        input.threadId,
        unconfirmed.map((sourceId) => ({ sourceId, sessions })),
      );
      yield* keepWarm.forget;
      return unconfirmed.length > 0 ? ("pin-may-linger" as const) : ("applied" as const);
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
        yield* forgetPin;
        const once =
          input.stallResumesAt === undefined &&
          target?.source.id === saved.sourceId &&
          (yield* movesOnce(target));
        const warning = session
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
                ...(once ? { move: true, once } : {}),
                threadId: input.threadId,
              });
              return "applied" as const;
            }).pipe(Effect.catch(saveWithoutConfirmedPin))
          : "applied";
        const { stallResumesAt: _oldReset, ...choice } = saved;
        yield* orchestrator.dispatch({
          type: "thread.account-choice.set",
          commandId,
          threadId: input.threadId,
          accountChoice: {
            ...choice,
            stall: false,
            ...(input.stallResumesAt === undefined ? {} : { stallResumesAt: input.stallResumesAt }),
            // Also after a failed call: it can have arrived, and the held request can use it.
            ...(once ? movePin(session) : {}),
          },
          ...(once && session !== undefined && warning === "pin-may-linger"
            ? { lateMove: lateMove(saved.sourceId, saved.account, session) }
            : {}),
        });
        yield* keepWarm.forget;
        return warning;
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
    const once = !stall && stallResumesAt === undefined && (yield* movesOnce(target));
    if (
      current?.sourceId === target.source.id &&
      current.instanceId === target.instanceId &&
      sameAccount &&
      current.stall === stall &&
      current.stallResumesAt === stallResumesAt
    ) {
      if (!session) return "applied";
      const pins = yield* matchingPins(target, [session]);
      const pin = pins?.at(0);
      if (
        pins?.length === 1 &&
        pin &&
        rename(pin.account) === account &&
        (pin.stall ?? false) === stall &&
        (!once || (pin.move === true && current.movePin !== undefined))
      )
        return "applied";
    }
    yield* forgetPin;
    const pick = session
      ? yield* api.nextPick(target.hub, {
          provider: target.routerProvider,
          session,
          model: thread.modelSelection.model,
        })
      : null;
    const owner = pick?.owner ?? null;
    const moved = owner !== null && rename(owner) !== account;
    // The router names an owner only for models whose thinking is bound to an account; any
    // other model's cache still sits warm on its current account (Opus, 2026-12-03).
    const cacheHolder = owner ?? pick?.current ?? null;
    const leavesCache = cacheHolder !== null && rename(cacheHolder) !== account;
    // The move wakes the router hold. Capture its run before the pin round-trip.
    const held = leavesCache ? yield* keepWarm.find(input.threadId) : null;
    // A warm stall's request stops and continues after the compaction, which the router sends to
    // the warm account past every reserve and cap (its rule cache-keeping). A cold hold keeps no
    // cache to compact on, and its compaction would wait too.
    const heldWait = classifyWait(held?.turn.hold);
    const warmHeld =
      options?.compactFirst === true && held !== null && heldWait?.kind === "stalled";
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
        dropsThinking: moved,
        account: (yield* describeChoice(choice)).name,
        waitWhenOut: stall,
        compaction: moveCompaction(input.threadId, compactionMessageId, providerThread.id, session),
        // Only the pin: the strict request's guards were for this deferral, not the apply.
        apply: applyMove({
          threadId: input.threadId,
          account: input.account,
          stall,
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
        "This thread can't compact before the move now: its cache is no longer warm, its context is small, a message queued during the stall would run first, or its request is held with a cold cache. Switch accounts instead.",
      );
    }
    // Clean up while the stored choice still identifies the previous hub.
    if (previousSourceId !== undefined) {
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
    } else if (storedChoice && storedChoice.instanceId !== target.instanceId) {
      // Legacy choices applied to all instances. Always leave the destination session for pin().
      const sessions = (yield* threadSessions(
        input.threadId,
        undefined,
        storedChoice.instanceId,
      )).filter((id) => id !== session);
      if (sessions.length > 0) yield* api.unpin(target.hub, sessions, input.threadId);
    }
    if (session) {
      const stored = storedChoice ?? null;
      yield* api
        .pin(target.hub, {
          sessions: [session],
          account: rename(account),
          stall,
          expiresAt: controlExpiry(now),
          move: moved || once,
          ...(once ? { once } : {}),
          threadId: input.threadId,
        })
        .pipe(
          // Also when a move after a compaction runs out of time.
          Effect.onError(() =>
            once
              ? saveChoice(
                  input.threadId,
                  stored,
                  stored,
                  lateMove(target.source.id, account, session),
                )
              : Effect.void,
          ),
        );
    }
    yield* orchestrator.dispatch({
      type: "thread.account-choice.set",
      commandId,
      threadId: input.threadId,
      accountChoice: {
        sourceId: target.source.id,
        account,
        stall,
        ...(stallResumesAt === undefined || !canWait ? {} : { stallResumesAt }),
        instanceId: target.instanceId,
        ...(once ? movePin(session) : {}),
      },
      ...(moved && session !== undefined && providerThread !== undefined
        ? {
            accountMove: {
              movedAt: DateTime.formatIso(now),
              providerThreadId: providerThread.id,
              nativeThreadId: session,
            },
          }
        : unusedMove !== undefined && owner !== null && rename(owner) === unusedMove.owner
          ? undoMove(unusedMove)
          : {}),
    });
    if (moved && session !== undefined && providerThread !== undefined) {
      const { runs } = yield* orchestrator.getThreadRecords(input.threadId, ["runs"], {
        runStatuses: ["preparing", "starting", "running", "waiting"],
      });
      // A turn that runs already can send its next request to the new account.
      if (runs.length === 0) {
        unusedMoves.set(input.threadId, {
          owner: rename(owner),
          session,
          movedAt: DateTime.formatIso(now),
          // The old process may have used the last move without a run T3 started.
          replaced:
            unusedMove?.owner === rename(owner)
              ? unusedMove.replaced
              : recordedMove(thread, providerThread),
          lastRunOrdinal: providerThread.lastRunOrdinal,
        });
      }
    }
    if (moved && held && held.turn.hold.released !== true) {
      yield* restartHeldForMove(input.threadId, held.turn.runId);
    }
    yield* keepWarm.forget;
    // "moved": applied, and the conversation's next turn drops the old account's thinking.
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
  applyMove = (input) =>
    asThreadAccountError(change(input)).pipe(
      Effect.map((result) => result === "moved"),
      Effect.ensuring(forgetPicks),
    );

  const launchChoice = Effect.fn("ThreadAccounts.launchChoice")(function* (input: {
    readonly instanceId: ProviderInstanceId;
    readonly account: string;
    readonly stall?: boolean | undefined;
    readonly coordinator?: boolean | undefined;
  }) {
    if (input.coordinator === true && input.stall === true) return yield* fail(COORDINATOR_WAIT);
    const target = yield* resolveTarget(input.instanceId);
    if (target === null) {
      return yield* fail(
        `Provider instance ${input.instanceId} does not route through one CLI Proxy quota router with several accounts, so it takes no account.`,
      );
    }
    // Only Claude turns show the router's holds, so a waiting Codex thread would look hung.
    const canWait = target.routerProvider === "claude";
    if (input.stall === true && !canWait) return yield* unsupportedWait(input.instanceId);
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
      stall: input.stall ?? (canWait && input.coordinator !== true),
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
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const liveReleases = (control.keep_warm_releases ?? []).filter(
      (release) =>
        release.switch !== true &&
        (release.permanent === true ||
          (release.expires_at !== undefined && Date.parse(release.expires_at) > now)),
    );
    // Pins set outside T3, holds and margins can still name a T3 thread's session.
    const unowned = new Set(
      [
        ...(control.pins ?? []),
        ...(control.held ?? []),
        ...(control.margins ?? []),
        ...liveReleases,
      ]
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
    for (const [session, thread] of owned) {
      const choice = threadAccountChoiceFor(thread.accountChoice, thread.modelSelection.instanceId);
      if (listed.has(session) || !choice || threadAccountMoveSent(choice)) continue;
      pins.push({
        account: alias(choice.account) ?? choice.account,
        stall: threadAccountChoiceStalls(choice, now),
        active: false,
        thread: { id: thread.id, title: thread.title },
        session: null,
      });
    }
    // A conversation's subagents share its session, so one row per session, account and kind.
    const held = new Map<string, NonNullable<NonNullable<ThreadAccountRouting>["held"]>[number]>();
    for (const hold of routerHolds(control).holds) {
      const kind = hold.kind ?? "keep_warm";
      const key = `${bareSession(hold.session)}\n${hold.account}\n${kind}`;
      if (held.has(key)) continue;
      held.set(key, {
        account: alias(hold.account),
        kind,
        ...(hold.routerReason ? { reason: hold.routerReason } : {}),
        ...(canRunNow(hold) ? { runNow: true as const } : {}),
        ...(hold.accountSpent ? { accountSpent: true as const } : {}),
        releaseAt: hold.releaseAt,
        resetAt: hold.resetUnknown ? null : hold.resetAt,
        ...routed(hold.session),
      });
    }
    // A thread's sessions each carry a copy of its release.
    const releases = new Map<
      string,
      NonNullable<NonNullable<ThreadAccountRouting>["releases"]>[number]
    >();
    for (const release of liveReleases) {
      const named = routed(release.session);
      const key = named.thread?.id ?? release.session;
      if (releases.has(key)) continue;
      const until = release.permanent === true ? undefined : isoOf(release.expires_at);
      releases.set(key, {
        ...(until === undefined ? {} : { until }),
        ...(release.max_used_percent === undefined
          ? {}
          : {
              maxUsedPercent: release.max_used_percent,
              scope: release.scope === "overall" ? "overall" : "account",
            }),
        ...named,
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
      pins,
      held: [...held.values()],
      releases: [...releases.values()],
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
    const now = yield* Clock.currentTimeMillis;
    const selected = snapshots.filter(
      (source) => input.sourceId === undefined || source.id === input.sourceId,
    );
    const direct = providerList.filter((provider) => provider.enabled && !behindHub(provider));
    const hidden = input.detail ? undefined : duplicateUsageReadings(direct, selected, now);
    const native = direct.flatMap((provider) =>
      provider.usageLimits && !hidden?.has(provider)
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
      selected,
      (source) =>
        routing({ sourceId: source.id }).pipe(
          // Stock hubs have no quota router to read.
          Effect.orElseSucceed(() => null),
          // After the routing read, which can bring a newer listing.
          Effect.zipWith(accountsOf(source), (routes, accounts) => ({ routes, accounts })),
          Effect.map(({ routes, accounts }) => {
            const nameOf = accountNamesIn(accounts);
            return {
              sourceId: source.id,
              label: source.label,
              ...(input.detail && source.codexCreditPolicy
                ? { codexCreditPolicy: source.codexCreditPolicy }
                : {}),
              ...(source.error ? { error: source.error } : {}),
              accounts: accounts
                .filter((_, i) => !hidden?.has(source.accounts[i]!))
                .map((account): AccountUsageSummary => ({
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
                      pins: routes.pins.length,
                      held: routes.held?.length ?? 0,
                      margins: routes.margins?.length ?? 0,
                      ends: routes.ends?.length ?? 0,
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
    const thread = yield* settledThread(input.threadId);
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

  // The router lists overrides by session, and an earlier session of the thread can still have one.
  const clearMargin = Effect.fn("ThreadAccounts.clearMargin")(function* (
    input: ThreadAccountMarginClearInput,
  ) {
    const hub = yield* sources.hub(input.sourceId);
    if (hub === null) return yield* fail("This usage limit source is not available.");
    const sessions = yield* threadSessions(input.threadId, undefined);
    if (sessions.length === 0) return;
    yield* api.margin(hub, {
      sessions,
      headroomScale: null,
      expiresAt: yield* controlUntil(undefined),
      actor: MARGIN_ACTOR,
    });
  });

  const margin = Effect.fn("ThreadAccounts.margin")(function* (input: ThreadAccountMarginInput) {
    const thread = yield* threadOf(input.threadId);
    const target = yield* resolveTarget(thread.modelSelection.instanceId);
    if (target === null) return yield* fail(NOT_ROUTED);
    if (target.routerProvider !== "claude") {
      return yield* fail("Safety-margin overrides apply to Claude threads only.");
    }
    if (input.headroomScale === null)
      return yield* clearMargin({ sourceId: target.source.id, threadId: thread.id });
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
        replaces: stored,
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
        Effect.map((result) => (result === "pin-may-linger" ? result : undefined)),
        Effect.ensuring(forgetPicks),
      ),
    move: (input: ThreadAccountSetInput) =>
      asThreadAccountError(change(input, { compactFirst: true })).pipe(
        Effect.map((result) => (result === "pending" ? result : ("applied" as const))),
        Effect.ensuring(forgetPicks),
      ),
    workBlockingMove,
    pendingMove,
    launchChoice,
    routing: (input: ThreadAccountRoutingInput) => asThreadAccountError(routing(input)),
    usage: (input: ThreadAccountUsageInput) => asThreadAccountError(usage(input)),
    margin: (input: ThreadAccountMarginInput) =>
      asThreadAccountError(margin(input)).pipe(Effect.ensuring(forgetPicks)),
    clearMargin: (input: ThreadAccountMarginClearInput) =>
      asThreadAccountError(clearMargin(input)).pipe(Effect.ensuring(forgetPicks)),
    end: (input: ThreadAccountEndInput) => asThreadAccountError(end(input)),
    consumeResetCredit,
    redeem: (input: ThreadAccountRedeemInput) => asThreadAccountError(redeem(input)),
    usageResetAt: (threadId: ThreadId, window?: UsageWindowKey) =>
      asThreadAccountError(usageResetAt(threadId, window)),
    serving: (input: Parameters<typeof serving>[0]) => asThreadAccountError(serving(input)),
    describeChoice,
  } satisfies (typeof ThreadAccounts)["Service"];
});

export const layer = Layer.effect(ThreadAccounts, make);
