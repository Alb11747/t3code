import {
  claudeHoldWaitStatus,
  UsageLimitSourceError,
  UsageLimitSourceConfig,
  settingsSecretLiteral,
  type ClaudeKeepWarmHold,
  type OrchestratorMcpRunStartOutcome,
  type ProviderTurnId,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import { HttpClient } from "effect/http";
import * as Layer from "effect/Layer";
import * as Semaphore from "effect/Semaphore";
import type * as Scope from "effect/Scope";

import * as Settings from "../serverSettings.ts";
import * as SecretResolverLayer from "../secrets/SecretResolver.ts";
import { resolveSettingsSecrets } from "../secrets/settingsSecretValue.ts";
import { makeCliproxyApi, type RouterListing } from "../usage/cliproxyApi.ts";

// A CLIProxyAPI quota router holds requests marked with this header when their Claude account is
// nearly out of its 5-hour window, forwarding each just before the prompt cache would expire.
const KEEP_WARM_HEADER = "X-T3-Keep-Warm: 1";
const POLL_INTERVAL = "30 seconds";
const READ_TTL_MS = 10_000;
// A poll can land between two router picks. Give the next poll time to see the retry.
export const QUOTA_PIN_HOLD_GRACE_MS = 45_000;
// The router re-places a switched conversation's held requests within milliseconds of the command.
const SWITCH_SETTLE = "1 second";

// Fork: `quotaWaitSince` comes from the router host's clock and the turn start from this one's;
// a T3 on another machine can run seconds ahead, which made a turn's own first hold look older.
const ROUTER_CLOCK_SKEW_MS = 10_000;

export function routerHoldFollowsTurn(hold: ClaudeKeepWarmHold, startedAt: number | undefined) {
  return (
    startedAt !== undefined &&
    hold.quotaWaitSessionOnly !== true &&
    hold.quotaWaitSince !== undefined &&
    Date.parse(hold.quotaWaitSince) >= startedAt
  );
}

/** End of the current request's known quota wait, rather than the whole quota window. */
function quotaPinHoldDeadline(
  hold: ClaudeKeepWarmHold | null | undefined,
  turnStartedAt: number | undefined,
): number | null {
  if (
    hold?.kind !== "pin" ||
    hold.released ||
    hold.quotaWaitSessionOnly ||
    hold.resetUnknown ||
    hold.quotaWaitSince === undefined
  )
    return null;
  if (
    turnStartedAt === undefined ||
    !(Date.parse(hold.quotaWaitSince) >= turnStartedAt - ROUTER_CLOCK_SKEW_MS)
  )
    return null;
  const release = Date.parse(hold.releaseAt);
  return Number.isFinite(release) && Number.isFinite(Date.parse(hold.resetAt)) ? release : null;
}

/**
 * When the router next forwards a held request of this turn: a valid pin hold's deadline, or a
 * keep-warm hold's `releaseAt`. Retry and stall watchdogs wait for it, since no response can come
 * sooner. A keep-warm hold that began before the turn is an earlier turn's background request.
 */
export function routerHoldDeadline(
  hold: ClaudeKeepWarmHold | null | undefined,
  turnStartedAt: number | undefined,
): number | null {
  if (hold?.kind === "pin") return quotaPinHoldDeadline(hold, turnStartedAt);
  if (
    hold == null ||
    hold.released ||
    hold.quotaWaitSessionOnly ||
    hold.quotaWaitSince === undefined
  )
    return null;
  if (
    turnStartedAt === undefined ||
    !(Date.parse(hold.quotaWaitSince) >= turnStartedAt - ROUTER_CLOCK_SKEW_MS)
  )
    return null;
  const release = Date.parse(hold.releaseAt);
  return Number.isFinite(release) ? release : null;
}

export function keepWarmClaudeEnvironment(environment: NodeJS.ProcessEnv): NodeJS.ProcessEnv {
  const customHeaders = environment.ANTHROPIC_CUSTOM_HEADERS?.trim();
  return {
    // Claude's event watchdog is separate from API_TIMEOUT_MS; proxy heartbeats cover byte idle.
    CLAUDE_STREAM_IDLE_TIMEOUT_MS: "3600000",
    ...environment,
    ANTHROPIC_CUSTOM_HEADERS: customHeaders
      ? `${customHeaders}\n${KEEP_WARM_HEADER}`
      : KEEP_WARM_HEADER,
  };
}

/** A Claude session's active turn; `session` is its native Claude Code session ID. */
export interface ClaudeKeepWarmTurn {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly providerTurnId: ProviderTurnId;
  readonly session: string;
  readonly startedAt?: number;
  /** The hold its stall notice shows, or the `released` hold the user ended, if any. */
  readonly hold: ClaudeKeepWarmHold | null;
}

/** One Claude provider session, as the adapter exposes it. */
export interface ClaudeKeepWarmSession {
  readonly turn: Effect.Effect<ClaudeKeepWarmTurn | null>;
  /** Opens, updates or (with null, or a `released` hold) completes the turn's stall notice. */
  readonly show: (turn: ClaudeKeepWarmTurn, hold: ClaudeKeepWarmHold | null) => Effect.Effect<void>;
  /** Ends an override, or reinstates the original notice if the release failed. */
  readonly restore: (turn: ClaudeKeepWarmTurn, rollback?: true) => Effect.Effect<void>;
  /** Stops the turn so it fails as a usage limit that resets with `hold`. */
  readonly pause: (
    turn: ClaudeKeepWarmTurn,
    hold: ClaudeKeepWarmHold,
  ) => Effect.Effect<void, Error>;
}

export class ClaudeKeepWarm extends Context.Reference<{
  readonly register: (session: ClaudeKeepWarmSession) => Effect.Effect<void, never, Scope.Scope>;
  readonly find: (threadId: ThreadId) => Effect.Effect<{
    readonly session: ClaudeKeepWarmSession;
    readonly turn: ClaudeKeepWarmTurn & { readonly hold: ClaudeKeepWarmHold };
  } | null>;
  /** Makes the next poll read the router again, after a change the hold may not survive. */
  readonly forget: Effect.Effect<void>;
  readonly checkStartupHold?: (threadId: ThreadId, runId: RunId) => Effect.Effect<boolean | void>;
  /** Overrides a hold on the router that reported it. Null removes that override. */
  readonly overrideUsageHold?: (
    turn: ClaudeKeepWarmTurn,
    expiresAt: string | null,
  ) => Effect.Effect<void, UsageLimitSourceError>;
  /** Whether the actual inference endpoint advertises warm-only idle compaction. */
  readonly idleCompactionSupport?: (baseUrl: string) => Effect.Effect<"deadline" | "marker" | null>;
  /**
   * Whether the inference endpoint's API route answers: a GET of its model list (no model call,
   * so outage recovery can poll it for free) that returns a status below 500 within 10 seconds.
   * A proxy that hangs or fails its routes counts as down, though its root may still answer.
   */
  readonly endpointReachable?: (baseUrl: string) => Effect.Effect<boolean>;
  /** Reads the router's proof for the exact response, if this launch uses a configured hub. */
  readonly readCacheExpiry?: (
    baseUrl: string,
    session: string,
    messageId: string,
  ) => Effect.Effect<{
    readonly promptCacheTtlMs: number;
    readonly promptCacheExpiresAt: string;
  } | null>;
  /**
   * Stops holding the session until `until`, or with `switchAccount` moves it to another account
   * instead, failing when none can take it; a null `until` lets the proxy hold it again.
   */
  readonly release: (
    session: string,
    until: string | null,
    switchAccount?: boolean,
  ) => Effect.Effect<void, UsageLimitSourceError>;
}>("t3/provider/ClaudeKeepWarm", {
  defaultValue: () => ({
    register: () => Effect.void,
    find: () => Effect.succeed(null),
    forget: Effect.void,
    release: () =>
      Effect.fail(new UsageLimitSourceError({ detail: "Keep-warm control is unavailable." })),
  }),
}) {}

/** @public */
export const make = Effect.gen(function* () {
  const api = yield* makeCliproxyApi;
  const httpClient = yield* HttpClient.HttpClient;
  const settingsService = yield* Settings.ServerSettingsService;
  const secrets = yield* SecretResolver.SecretResolver;
  const sessions = new Set<ClaudeKeepWarmSession>();
  // The router names accounts by alias only; emails come from the hub's account list. Keyed per
  // hub, since two hubs sharing a management key give different accounts the same alias.
  const accountNames = new Map<string, string>();
  type HubTarget = { readonly sourceId: string; readonly url: string };
  const reportedHubs = new WeakMap<ClaudeKeepWarmHold, HubTarget>();
  const overridden = new Map<string, HubTarget & { readonly expiresAt: string }>();
  const nameKey = (config: { readonly url: string }, alias: string) => `${config.url}\n${alias}`;
  let cached: {
    readonly at: number;
    readonly unavailableHubs: ReadonlyArray<HubTarget> | null;
    readonly holds: ReadonlyArray<
      { readonly session: string; readonly hub: HubTarget } & ClaudeKeepWarmHold
    >;
  } | null = null;

  const sources = settingsService.getSettings.pipe(
    Effect.map((settings) =>
      Object.entries(settings.usageLimitSources).filter(
        ([, config]) => config.enabled && config.kind === "cliproxy",
      ),
    ),
    Effect.flatMap((configs) =>
      Effect.forEach(configs, ([sourceId, config]) =>
        resolveSettingsSecrets(secrets, UsageLimitSourceConfig, config).pipe(
          Effect.map((resolved) => ({
            sourceId,
            url: resolved.url,
            managementKey: settingsSecretLiteral(resolved.managementKey),
          })),
        ),
      ),
    ),
    Effect.map((configs) => configs.filter((config) => config.managementKey.length > 0)),
  );

  // An alias without an email keeps naming itself.
  const nameAccounts = Effect.fn("ClaudeKeepWarm.nameAccounts")(function* (
    config: { readonly url: string; readonly managementKey: string },
    aliases: ReadonlyArray<string>,
    listing: RouterListing,
  ) {
    for (const file of yield* api.authFiles(config)) {
      const alias = yield* api.routerAliasOf(config, file, listing);
      if (alias === undefined || !file.email) continue;
      // Until the router has renamed its stored controls, a hold can name the legacy alias.
      const legacy = listing?.find((entry) => entry.account === alias)?.legacy_account;
      for (const name of legacy ? [alias, legacy] : [alias]) {
        accountNames.set(nameKey(config, name), file.email);
      }
    }
    for (const alias of aliases) {
      if (!accountNames.has(nameKey(config, alias)))
        accountNames.set(nameKey(config, alias), alias);
    }
  });

  const readSourceHolds = Effect.fn("ClaudeKeepWarm.readSourceHolds")(function* (config: {
    readonly sourceId: string;
    readonly url: string;
    readonly managementKey: string;
  }) {
    const { holds, listing } = yield* api.keepWarmHolds(config);
    const unnamed = holds.flatMap(({ account }) =>
      account === undefined || accountNames.has(nameKey(config, account)) ? [] : [account],
    );
    if (unnamed.length > 0) {
      yield* nameAccounts(config, unnamed, listing).pipe(
        Effect.catchCause((cause) =>
          Effect.logDebug("claude keep-warm account names unavailable", { cause }),
        ),
      );
    }
    return holds.map(({ account, ...hold }) => ({
      ...hold,
      hub: { sourceId: config.sourceId, url: config.url },
      ...(account === undefined
        ? {}
        : { account: accountNames.get(nameKey(config, account)) ?? account }),
    }));
  });

  const holdChecks = yield* Semaphore.make(1);
  const readHolds = Effect.fnUntraced(function* (maxAgeMs: number) {
    const now = yield* Clock.currentTimeMillis;
    for (const [session, override] of overridden) {
      if (Date.parse(override.expiresAt) <= now) overridden.delete(session);
    }
    if (cached !== null && now - cached.at < maxAgeMs) return cached;
    const configs = yield* sources.pipe(
      Effect.catchCause((cause) =>
        Effect.logDebug("claude keep-warm sources unavailable", { cause }).pipe(Effect.as(null)),
      ),
    );
    const perSource = yield* Effect.forEach(
      configs ?? [],
      (config) =>
        readSourceHolds(config).pipe(
          Effect.catchCause((cause) =>
            Effect.logDebug("claude keep-warm control read failed", { cause }).pipe(
              Effect.as(null),
            ),
          ),
        ),
      { concurrency: "unbounded" },
    );
    cached = {
      at: yield* Clock.currentTimeMillis,
      unavailableHubs: configs?.filter((_, index) => perSource[index] === null) ?? null,
      holds: perSource.flatMap((holds) => holds ?? []),
    };
    return cached;
  });

  const check = Effect.fnUntraced(function* (
    target: { threadId: ThreadId; runId: RunId } | undefined,
  ) {
    const active = (yield* Effect.forEach([...sessions], (session) =>
      session.turn.pipe(Effect.map((turn) => ({ session, turn }))),
    )).flatMap(({ session, turn }) =>
      turn === null ||
      (target !== undefined && (target.threadId !== turn.threadId || target.runId !== turn.runId))
        ? []
        : [{ session, turn }],
    );
    if (active.length === 0) return;
    // A startup receipt can expire before the next background poll. Share fresh reads across starts.
    const { holds, unavailableHubs } = yield* readHolds(target === undefined ? READ_TTL_MS : 2_000);
    let ambiguous = false;
    yield* Effect.forEach(
      active,
      ({ session, turn }) => {
        // A subagent's hold reports its root session (its pin's, for an inherited pin). A pin hold
        // blocks the turn outright, so it shows first; else the earliest release is the next send.
        const pinFirst = (candidate: ClaudeKeepWarmHold) => (candidate.kind === "pin" ? 0 : 1);
        const held = holds
          .filter((candidate) => candidate.session === turn.session)
          .toSorted(
            (left, right) =>
              Number(routerHoldFollowsTurn(right, turn.startedAt)) -
                Number(routerHoldFollowsTurn(left, turn.startedAt)) ||
              Number(quotaPinHoldDeadline(right, turn.startedAt) !== null) -
                Number(quotaPinHoldDeadline(left, turn.startedAt) !== null) ||
              pinFirst(left) - pinFirst(right) ||
              left.releaseAt.localeCompare(right.releaseAt),
          )[0];
        // An unavailable control endpoint is not evidence that the router released the wait.
        if (held === undefined) {
          const lastHub = turn.hold === null ? undefined : reportedHubs.get(turn.hold);
          const unavailable =
            unavailableHubs === null ||
            unavailableHubs.some(
              (hub) =>
                lastHub === undefined ||
                (hub.sourceId === lastHub.sourceId && hub.url === lastHub.url),
            );
          return unavailable && turn.hold !== null ? Effect.void : session.show(turn, null);
        }
        // Session-level evidence can belong to a prior request that outlived its turn.
        if (!routerHoldFollowsTurn(held, turn.startedAt)) {
          ambiguous = true;
          if (target !== undefined) return Effect.void;
          if (
            held.quotaWaitSince !== undefined &&
            turn.startedAt !== undefined &&
            (held.quotaWaitSessionOnly
              ? Date.parse(held.quotaWaitSince) < turn.startedAt
              : routerHoldDeadline(held, turn.startedAt) === null)
          )
            return session.show(turn, null);
        }
        const { session: _session, hub, ...hold } = held;
        reportedHubs.set(hold, hub);
        return session.show(turn, hold);
      },
      { discard: true },
    );
    return ambiguous;
  }, holdChecks.withPermit);
  yield* check(undefined).pipe(
    Effect.delay(POLL_INTERVAL),
    Effect.ignoreCause({ log: true }),
    Effect.forever,
    Effect.forkScoped,
  );

  const register = (session: ClaudeKeepWarmSession) =>
    Effect.acquireRelease(
      Effect.sync(() => sessions.add(session)),
      () => Effect.sync(() => sessions.delete(session)),
    ).pipe(Effect.asVoid);

  const find = Effect.fn("ClaudeKeepWarm.find")(function* (threadId: ThreadId) {
    for (const session of sessions) {
      const turn = yield* session.turn;
      if (turn?.threadId === threadId && turn.hold !== null) {
        return { session, turn: { ...turn, hold: turn.hold } };
      }
    }
    return null;
  });

  const overrideUsageHold = Effect.fn("ClaudeKeepWarm.overrideUsageHold")(function* (
    turn: ClaudeKeepWarmTurn,
    expiresAt: string | null,
  ) {
    const { session, hold } = turn;
    const override = overridden.get(session);
    if (expiresAt === null) {
      const currentExpiry = override?.expiresAt ?? hold?.overrideUntil;
      if (currentExpiry && Date.parse(currentExpiry) <= (yield* Clock.currentTimeMillis)) {
        overridden.delete(session);
        return;
      }
    }
    const target = expiresAt === null ? override : hold && reportedHubs.get(hold);
    const config = target
      ? (yield* sources.pipe(Effect.orElseSucceed(() => []))).find(
          (source) => source.sourceId === target.sourceId && source.url === target.url,
        )
      : undefined;
    if (config === undefined) {
      return yield* new UsageLimitSourceError({
        detail: "Could not identify the quota router for this usage hold.",
      });
    }
    yield* api.overrideUsageHold(config, session, expiresAt);
    if (expiresAt === null) overridden.delete(session);
    else overridden.set(session, { sourceId: config.sourceId, url: config.url, expiresAt });
    cached = null;
  });

  // The session's account is unknown here, so each hub records the release.
  const release = Effect.fn("ClaudeKeepWarm.release")(function* (
    session: string,
    until: string | null,
    switchAccount?: boolean,
  ) {
    const configs = yield* sources.pipe(Effect.orElseSucceed(() => []));
    if (configs.length === 0) {
      return yield* new UsageLimitSourceError({ detail: "No usage limit source is enabled." });
    }
    const results = yield* Effect.forEach(
      configs,
      (config) =>
        (until === null
          ? api.restoreKeepWarm(config, [session])
          : api.releaseKeepWarm(config, [session], until, switchAccount)
        ).pipe(Effect.result),
      { concurrency: "unbounded" },
    );
    cached = null;
    const failure = results.find((result) => result._tag === "Failure");
    if (failure !== undefined && results.every((result) => result._tag === "Failure")) {
      return yield* failure.failure;
    }
    if (until === null || !switchAccount) return;
    // The router accepts a switch before it knows whether an account can take the conversation,
    // so a request it still holds afterwards could not move.
    const accepted = configs.filter((_, index) => results[index]?._tag === "Success");
    yield* Effect.sleep(SWITCH_SETTLE);
    const held = yield* Effect.forEach(accepted, (config) => api.keepWarmHolds(config), {
      concurrency: "unbounded",
    }).pipe(
      Effect.map((perSource) =>
        perSource.some(({ holds }) =>
          holds.some((hold) => hold.session === session && hold.kind !== "pin"),
        ),
      ),
      Effect.result,
    );
    cached = null;
    if (held._tag === "Success" && !held.success) return;
    // Unmoved or unconfirmed: withdraw it, so the conversation cannot move later unasked.
    const withdrawals = yield* Effect.forEach(
      accepted,
      (config) => api.restoreKeepWarm(config, [session]).pipe(Effect.result),
      { concurrency: "unbounded" },
    );
    return yield* new UsageLimitSourceError({
      detail: [
        held._tag === "Success"
          ? "No other Claude account can take this conversation right now."
          : "Could not confirm that the conversation switched accounts.",
        ...(withdrawals.some((result) => result._tag === "Failure")
          ? ["The switch could not be cancelled, so the conversation may still move later."]
          : []),
      ].join(" "),
    });
  });

  const forget = Effect.sync(() => {
    cached = null;
  });

  const hubForEndpoint = Effect.fn("ClaudeKeepWarm.hubForEndpoint")(function* (baseUrl: string) {
    const inference = URL.parse(baseUrl.trim());
    if (inference === null || !["http:", "https:"].includes(inference.protocol)) return null;
    const matching = (yield* sources.pipe(Effect.orElseSucceed(() => []))).filter(
      (source) => URL.parse(source.url)?.origin === inference.origin,
    );
    return matching.length === 1 ? (matching[0] ?? null) : null;
  });

  const idleCompactionSupport = (baseUrl: string) =>
    hubForEndpoint(baseUrl).pipe(
      Effect.flatMap((config) =>
        config === null
          ? Effect.succeed(null)
          : api
              .control(config)
              .pipe(
                Effect.map((control) =>
                  control.idle_compaction !== true
                    ? null
                    : control.idle_compaction_without_deadline === true
                      ? ("marker" as const)
                      : ("deadline" as const),
                ),
              ),
      ),
      Effect.timeout("3 seconds"),
      Effect.orElseSucceed(() => null),
    );

  const endpointReachable = (baseUrl: string) => {
    const base = URL.parse(baseUrl.trim());
    if (base === null || !["http:", "https:"].includes(base.protocol)) {
      return Effect.succeed(false);
    }
    // Claude appends /v1/messages to the base URL; without a key the list answers 401.
    const models = `${base.href.replace(/\/+$/, "")}/v1/models`;
    return httpClient.get(models).pipe(
      // Reading the body frees the connection.
      Effect.tap((response) => Effect.ignore(response.text)),
      Effect.map((response) => response.status < 500),
      Effect.timeout("10 seconds"),
      Effect.orElseSucceed(() => false),
    );
  };

  const readCacheExpiry = Effect.fn("ClaudeKeepWarm.readCacheExpiry")(function* (
    baseUrl: string,
    session: string,
    messageId: string,
  ) {
    const config = yield* hubForEndpoint(baseUrl);
    return config === null ? null : yield* api.cacheExpiry(config, session, messageId);
  });

  return {
    checkStartupHold: (threadId, runId) => check({ threadId, runId }),
    register,
    find,
    forget,
    release,
    overrideUsageHold,
    idleCompactionSupport,
    endpointReachable,
    readCacheExpiry,
  } satisfies (typeof ClaudeKeepWarm)["Service"];
});

export const layer = Layer.effect(ClaudeKeepWarm, make).pipe(
  Layer.provide(SecretResolverLayer.layer),
);

function formatWait(ms: number): string {
  const totalMinutes = Math.max(1, Math.ceil(ms / 60_000));
  const hours = Math.floor(totalMinutes / 60);
  const minutes = totalMinutes % 60;
  if (hours === 0) return `${totalMinutes}m`;
  return minutes === 0 ? `${hours}h` : `${hours}h ${minutes}m`;
}

export function describeKeepWarmHold(hold: ClaudeKeepWarmHold): string {
  const account = hold.account ?? "the chosen account";
  const check = `The router checks again at ${hold.releaseAt}.`;
  const timing = hold.resetUnknown ? check : `The usage window resets at ${hold.resetAt}.`;
  const status = { stalled: "Stalled", held: "Held", waiting: "Waiting" }[
    claudeHoldWaitStatus(hold)
  ];
  const expires =
    hold.cacheExpiresAt === undefined ? "is still warm" : `expires at ${hold.cacheExpiresAt}`;
  const cache = status === "Waiting" ? ` The prompt cache ${expires}.` : "";
  if (hold.accountSpent || hold.releaseBlocked) {
    const reason = hold.accountSpent
      ? `${account} is out of quota`
      : `the router cannot admit this request on ${account} yet`;
    return `${status} because ${reason}.${cache} ${timing}`;
  }
  if (hold.protectedReserve) {
    return `${status} on ${account} to protect its usage reserve.${cache} ${timing}`;
  }
  if (hold.reason === "short_cap") {
    return `${status} because ${account} reached its short-session cap.${cache} ${timing}`;
  }
  if (hold.paced) {
    return `${status} while ${account} is ahead of its usage pace.${cache} Expected back on pace at ${hold.resetAt}.`;
  }
  if (hold.kind === "pin" || hold.waitingForAccount) {
    const why = hold.waitingForAccount
      ? `${status === "Waiting" ? "for" : "waiting for"} ${account}`
      : `on ${account}`;
    return `${status} ${why}.${cache} ${timing}`;
  }
  const window = hold.window === "7d" ? "weekly" : "5-hour";
  return `${status} because ${hold.account ?? "Claude"} is near its ${window} limit.${cache} ${timing}`;
}

export function routerHoldOutcome(
  threadId: ThreadId,
  hold: ClaudeKeepWarmHold,
): Required<Extract<OrchestratorMcpRunStartOutcome, { state: "held" }>> {
  const status = claudeHoldWaitStatus(hold);
  const [kind, reason] = hold.protectedReserve
    ? (["reserve", "Usage reserve"] as const)
    : hold.reason === "short_cap"
      ? (["short_cap", "Short-session cap"] as const)
      : hold.paced
        ? (["paced", "Account ahead of pace"] as const)
        : hold.kind === "pin" || hold.waitingForAccount || status !== "stalled"
          ? ([
              "account_hold",
              hold.waitingForAccount ? "Waiting for chosen account" : "Router account wait",
            ] as const)
          : (["keep_warm", "Keeping prompt cache warm"] as const);
  const releaseBlocked = hold.accountSpent || hold.releaseBlocked || status === "waiting";
  const action = releaseBlocked
    ? "switch"
    : hold.usageHoldOverride || hold.kind !== "pin"
      ? "release"
      : kind === "account_hold" && hold.waitingForAccount && hold.account !== undefined
        ? "stop_waiting"
        : "switch";
  const requirement = action === "switch" ? ", account: <available account>" : "";
  const fallback =
    action === "stop_waiting" ? " Fallback requires another account with quota." : "";
  return {
    state: "held",
    waitStatus: status,
    reason: describeKeepWarmHold(hold),
    until: hold.releaseAt,
    hold: {
      kind,
      ...(hold.account === undefined ? {} : { account: hold.account }),
      reason,
      resetAt: hold.resetUnknown ? null : hold.resetAt,
      releaseAt: hold.releaseAt,
      ...(hold.cache === undefined ? {} : { cache: hold.cache }),
      ...(hold.refresh === undefined ? {} : { refresh: hold.refresh }),
      ...(hold.cacheExpiresAt === undefined ? {} : { cacheExpiresAt: hold.cacheExpiresAt }),
      ...(hold.accountSpent === undefined ? {} : { accountSpent: hold.accountSpent }),
      action,
      ...(hold.releaseBlocked === undefined ? {} : { releaseBlocked: hold.releaseBlocked }),
    },
    next: releaseBlocked
      ? "Wait for the router to check again, or switch to another account if it has quota."
      : `The run is ${status}. To unblock it early, use t3_thread_stall_action { threadId: ${JSON.stringify(threadId)}, action: ${JSON.stringify(action)}${requirement} }.${fallback}`,
  };
}

export function describeKeepWarmHoldEnd(
  hold: ClaudeKeepWarmHold,
  startedAtMs: number,
  nowMs: number,
): string {
  const waited = formatWait(nowMs - startedAtMs);
  const status = { stalled: "Stalled", held: "Held", waiting: "Waiting" }[
    claudeHoldWaitStatus(hold)
  ];
  const account = hold.account ?? "the chosen account";
  if (hold.protectedReserve) return `${status} for ${waited} on ${account}'s usage reserve.`;
  if (hold.reason === "short_cap")
    return `${status} for ${waited} at ${account}'s short-session cap.`;
  if (hold.paced) return `${status} for ${waited} while ${account} was ahead of pace.`;
  return `${status} for ${waited} on ${account}.`;
}
