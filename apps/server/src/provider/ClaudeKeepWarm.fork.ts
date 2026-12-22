import {
  claudeWaitOf,
  holdReserve,
  routerReasonText,
  UsageLimitSourceError,
  UsageLimitSourceConfig,
  settingsSecretLiteral,
  type ClaudeKeepWarmHold,
  type OrchestrationV2RunAttempt,
  type OrchestrationV2ThreadProjection,
  type OrchestratorMcpRunStartOutcome,
  type ProviderTurnId,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as DateTime from "effect/DateTime";
import * as Clock from "effect/Clock";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import { HttpClient } from "effect/http";
import * as Layer from "effect/Layer";
import * as Semaphore from "effect/Semaphore";
import type * as Scope from "effect/Scope";

import * as Settings from "../serverSettings.ts";
import * as SecretResolverLayer from "../secrets/SecretResolver.ts";
import { resolveSettingsSecrets } from "../secrets/settingsSecretValue.ts";
import { bare, makeCliproxyApi, type RouterListing } from "../usage/cliproxyApi.ts";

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
  if (hold == null || hold.released || hold.quotaWaitSince === undefined) return null;
  if (
    turnStartedAt === undefined ||
    !(Date.parse(hold.quotaWaitSince) >= turnStartedAt - ROUTER_CLOCK_SKEW_MS)
  )
    return null;
  const release = Date.parse(hold.releaseAt);
  return Number.isFinite(release) ? release : null;
}

/** The native session of the thread's latest Claude attempt before `attemptId`. */
export function previousClaudeSession(
  projection: Pick<OrchestrationV2ThreadProjection, "attempts" | "providerThreads">,
  attemptId: OrchestrationV2RunAttempt["id"],
): string | undefined {
  const claudeThreads = new Set(
    projection.providerThreads.flatMap((thread) =>
      thread.driver === "claudeAgent" ? [thread.id] : [],
    ),
  );
  let latest: { readonly at: number; readonly session: string } | undefined;
  for (const attempt of projection.attempts) {
    if (
      attempt.id === attemptId ||
      attempt.nativeThreadId === undefined ||
      attempt.startedAt === null ||
      !claudeThreads.has(attempt.providerThreadId)
    )
      continue;
    const at = DateTime.toEpochMillis(attempt.startedAt);
    if (latest === undefined || at >= latest.at) latest = { at, session: attempt.nativeThreadId };
  }
  return latest?.session;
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

/** The hub that reported a hold, with the router's own alias for the held account. */
export interface ClaudeKeepWarmHub {
  readonly sourceId: string;
  readonly url: string;
  readonly alias?: string;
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

/** A router retry key for one release request. */
export const newRequestId = SecureRandom.SecureRandom.pipe(
  Effect.flatMap((random) => random.uuidV4()),
  Effect.provide(SecureRandom.layerWebCrypto),
  Effect.orDie,
);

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
  /**
   * Reads every router now and updates every live turn's hold, so callers act on fresh holds.
   * `read` lists the sources whose holds were read; `turns` the live held turns, with the hub
   * and router alias that reported each when known.
   */
  readonly refresh?: Effect.Effect<{
    readonly read: ReadonlyArray<string>;
    readonly turns: ReadonlyArray<{
      readonly threadId: ThreadId;
      readonly hold: ClaudeKeepWarmHold;
      readonly hub: ClaudeKeepWarmHub | undefined;
    }>;
  }>;
  /**
   * Overrides a hold on the router that reported it. Null removes that override, along with the
   * copies `carryRelease` left on the thread's other sessions.
   */
  readonly overrideUsageHold?: (
    turn: ClaudeKeepWarmTurn,
    expiresAt: string | null,
    release?: import("@t3tools/contracts").ClaudeKeepWarmActionInput,
    threadSessions?: ReadonlyArray<string>,
  ) => Effect.Effect<void | string, UsageLimitSourceError>;
  /**
   * Gives a thread's new session the live release of its previous one, with the same end and
   * limits, because the router knows sessions and not threads. A failure leaves it held as usual.
   */
  readonly carryRelease?: (input: {
    readonly threadId: ThreadId;
    readonly from: string;
    readonly to: string;
  }) => Effect.Effect<void>;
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
  // By session, not by hold object: Restore hold shows a copy of the hold it ends.
  const reportedHubs = new Map<string, ClaudeKeepWarmHub>();
  const overridden = new Map<string, HubTarget & { readonly expiresAt: string | null }>();
  const nameKey = (config: { readonly url: string }, alias: string) => `${config.url}\n${alias}`;
  let cached: {
    readonly at: number;
    readonly reporting: ReadonlyMap<string, string>;
    /** Sources whose holds were read; a failed source's holds are unknown, not absent. */
    readonly read: ReadonlyArray<string>;
    readonly holds: ReadonlyArray<
      {
        readonly session: string;
        readonly hub: HubTarget;
        readonly rootRequest?: true;
        readonly since?: string;
        readonly alias?: string;
      } & ClaudeKeepWarmHold
    >;
  } | null = null;

  const sources = settingsService.getSettings.pipe(
    Effect.map((settings) =>
      Object.entries(settings.usageLimitSources).filter(
        ([, config]) => config.enabled && config.kind === "cliproxy",
      ),
    ),
    Effect.orElseSucceed(() => []),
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
    const { holds, listing, releases, reportsReleases } = yield* api.keepWarmHolds(config);
    const now = yield* DateTime.now;
    const restored: Array<
      ClaudeKeepWarmHold & { session: string; hub: HubTarget; rootRequest?: true; since?: string }
    > = [];
    for (const release of releases) {
      if (
        release.switch ||
        (!release.permanent &&
          !(release.expires_at && Date.parse(release.expires_at) > DateTime.toEpochMillis(now)))
      )
        continue;
      // The older wire shape requires both dates even when a permanent release has no reset.
      const at = release.expires_at ?? DateTime.formatIso(now);
      restored.push({
        hub: { sourceId: config.sourceId, url: config.url },
        session: release.session.replace(/^claude:/, ""),
        released: true,
        releaseAt: at,
        resetAt: at,
        ...(release.override ? { usageHoldOverride: true } : {}),
        ...(release.current_reset ? {} : { resetUnknown: true }),
        ...(release.permanent
          ? { permanent: true }
          : release.expires_at
            ? { overrideUntil: release.expires_at }
            : {}),
        ...(release.tier === "priority" || release.tier === "full" ? { tier: release.tier } : {}),
        ...(release.max_used_percent === undefined
          ? {}
          : {
              maxUsedPercent: release.max_used_percent,
              scope: release.scope === "overall" ? "overall" : "account",
            }),
      });
    }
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
    return {
      reportsReleases,
      rows: [
        ...restored,
        ...holds.map(({ account, ...hold }) => ({
          ...hold,
          hub: { sourceId: config.sourceId, url: config.url },
          ...(account === undefined
            ? {}
            : {
                account: accountNames.get(nameKey(config, account)) ?? account,
                // Routing views name the current alias, even while the router reports a legacy one.
                alias:
                  listing?.find((entry) => entry.legacy_account === account)?.account ?? account,
              }),
        })),
      ],
    };
  });

  const holdChecks = yield* Semaphore.make(1);
  const readHolds = Effect.fnUntraced(function* (maxAgeMs: number) {
    const now = yield* Clock.currentTimeMillis;
    for (const [session, override] of overridden) {
      if (override.expiresAt && Date.parse(override.expiresAt) <= now) overridden.delete(session);
    }
    if (cached !== null && now - cached.at < maxAgeMs) return cached;
    const reporting = new Map<string, string>();
    const read: Array<string> = [];
    const holds = yield* Effect.forEach(
      yield* sources,
      (config) =>
        readSourceHolds(config).pipe(
          Effect.map(({ reportsReleases, rows }) => {
            if (reportsReleases) reporting.set(config.sourceId, config.url);
            read.push(config.sourceId);
            return rows;
          }),
          Effect.catchCause((cause) =>
            Effect.logDebug("claude keep-warm control read failed", { cause }).pipe(Effect.as([])),
          ),
        ),
      { concurrency: "unbounded" },
    ).pipe(Effect.map((perSource) => perSource.flat()));
    cached = { at: yield* Clock.currentTimeMillis, holds, reporting, read };
    return cached;
  });

  const checkHolds = Effect.fnUntraced(function* (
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
    if (target === undefined) {
      const live = new Set(active.map(({ turn }) => turn.session));
      for (const session of reportedHubs.keys()) {
        if (!live.has(session)) reportedHubs.delete(session);
      }
    }
    if (active.length === 0) return;
    // A startup receipt can expire before the next background poll. Share fresh reads across starts.
    const { holds, reporting } = yield* readHolds(target === undefined ? READ_TTL_MS : 2_000);
    let ambiguous = false;
    yield* Effect.forEach(
      active,
      ({ session, turn }) => {
        // A subagent's hold reports its root session (its pin's, for an inherited pin), so one
        // session can list several rows. The router's kind is never a tiebreak (router rule
        // stall-or-hold): this turn's rows first, then the router's verified root row, then the
        // newest. A subagent's fresh-prefix row must not relabel a stalled root turn as held.
        const held = holds
          .filter((candidate) => candidate.session === turn.session && !candidate.released)
          .toSorted(
            (left, right) =>
              Number(routerHoldFollowsTurn(right, turn.startedAt)) -
                Number(routerHoldFollowsTurn(left, turn.startedAt)) ||
              Number(right.rootRequest === true) - Number(left.rootRequest === true) ||
              (right.since ?? "").localeCompare(left.since ?? "") ||
              left.releaseAt.localeCompare(right.releaseAt),
          )[0];
        const previous = overridden.get(turn.session);
        const owner = held?.hub ?? previous;
        const releases = holds.filter(
          (candidate) =>
            candidate.session === turn.session &&
            candidate.released &&
            (!owner ||
              (candidate.hub.sourceId === owner.sourceId && candidate.hub.url === owner.url)),
        );
        if (releases.length > 1) {
          ambiguous = true;
          return Effect.void;
        }
        // Session-level evidence can belong to a prior request that outlived its turn.
        if (held && !routerHoldFollowsTurn(held, turn.startedAt)) {
          ambiguous = true;
          if (target !== undefined) return Effect.void;
          if (
            held.quotaWaitSince !== undefined &&
            turn.startedAt !== undefined &&
            routerHoldDeadline(held, turn.startedAt) === null
          )
            return session.show(turn, null);
        }
        const release = releases[0];
        const removed =
          !release &&
          previous !== undefined &&
          reporting.get(previous.sourceId) === previous.url &&
          (!held || (held.hub.sourceId === previous.sourceId && held.hub.url === previous.url));
        if (release) {
          overridden.set(turn.session, {
            ...release.hub,
            expiresAt: release.overrideUntil ?? null,
          });
        } else if (removed) {
          overridden.delete(turn.session);
          if (turn.hold?.released && !held) return session.restore(turn);
        } else if (previous && (turn.hold?.released || turn.hold?.activeRelease)) {
          // Missing or legacy control data cannot disprove a durable release.
          return Effect.void;
        }
        if (!held) {
          if (!release) return session.show(turn, null);
          const { hub: _hub, session: _session, ...hold } = release;
          return session.show(turn, hold);
        }
        const { session: _session, hub, rootRequest: _root, since: _since, alias, ...hold } = held;
        const wait = release
          ? {
              ...hold,
              activeRelease: true as const,
              ...(release.maxUsedPercent === undefined
                ? {}
                : { maxUsedPercent: release.maxUsedPercent, scope: release.scope ?? "account" }),
            }
          : hold;
        reportedHubs.set(turn.session, alias === undefined ? hub : { ...hub, alias });
        // An unchanged hold alone may be a stale poll. Only the releasing
        // hub's current release list can confirm removal before expiry.
        if (removed && turn.hold?.released) {
          return session.restore(turn).pipe(Effect.andThen(session.show(turn, wait)));
        }
        return session.show(turn, wait);
      },
      { discard: true },
    );
    return ambiguous;
  });
  const check = (target: { threadId: ThreadId; runId: RunId } | undefined) =>
    holdChecks.withPermit(checkHolds(target));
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
    release?: import("@t3tools/contracts").ClaudeKeepWarmActionInput,
    threadSessions: ReadonlyArray<string> = [],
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
    const target = expiresAt === null ? override : hold && reportedHubs.get(session);
    const config = target
      ? (yield* sources).find(
          (source) => source.sourceId === target.sourceId && source.url === target.url,
        )
      : undefined;
    if (config === undefined) {
      return yield* new UsageLimitSourceError({
        detail: "Could not identify the quota router for this usage hold.",
      });
    }
    if (expiresAt === null && threadSessions.length > 0) {
      // Before this session's own release, so a failure leaves the thread released and retryable.
      const known = new Set(threadSessions);
      const { releases } = yield* api.keepWarmHolds(config).pipe(
        Effect.catchTags({
          SchemaError: () =>
            Effect.fail(
              new UsageLimitSourceError({
                detail: "The hub returned an unexpected control response.",
              }),
            ),
        }),
      );
      const copies = releases
        .filter((entry) => !entry.switch)
        .map((entry) => bare(entry.session))
        .filter((other) => other !== session && known.has(other));
      if (copies.length > 0) yield* api.restoreKeepWarm(config, copies);
    }
    const confirmed = yield* api.overrideUsageHold(
      config,
      session,
      expiresAt,
      turn.threadId,
      release,
      !!hold?.usageHoldOverride,
    );
    if (expiresAt === null) overridden.delete(session);
    else
      overridden.set(session, {
        sourceId: config.sourceId,
        url: config.url,
        expiresAt: confirmed ?? null,
      });
    cached = null;
    return confirmed;
  }, holdChecks.withPermit);

  // Outside `holdChecks`: a poll waiting on another, dead hub must not use up a turn's start.
  const carryRelease = Effect.fn("ClaudeKeepWarm.carryRelease")(function* ({
    threadId,
    from,
    to,
  }: {
    readonly threadId: ThreadId;
    readonly from: string;
    readonly to: string;
  }) {
    const carry = Effect.fnUntraced(function* (config: HubTarget & { managementKey: string }) {
      const { releases } = yield* api.keepWarmHolds(config);
      const release = releases.find((entry) => bare(entry.session) === from);
      const now = yield* DateTime.now;
      if (
        release === undefined ||
        release.switch ||
        releases.some((entry) => bare(entry.session) === to) ||
        !(
          release.permanent ||
          (release.expires_at && Date.parse(release.expires_at) > DateTime.toEpochMillis(now))
        )
      )
        return;
      yield* api.overrideUsageHold(
        config,
        to,
        release.expires_at ?? DateTime.formatIso(now),
        threadId,
        {
          threadId,
          action: "release",
          requestId: yield* newRequestId,
          ...(release.permanent ? { permanent: true } : { expiresAt: release.expires_at }),
          ...(release.tier === "priority" || release.tier === "full" ? { tier: release.tier } : {}),
          ...(release.max_used_percent === undefined
            ? {}
            : {
                maxUsedPercent: release.max_used_percent,
                scope: release.scope === "overall" ? "overall" : "account",
              }),
        },
        release.override === true,
      );
      // A timed copy keeps covering work still running in the old session. A permanent one moves,
      // or a schedule with a fresh session per run would fill the router's release list.
      if (release.permanent) yield* api.restoreKeepWarm(config, [from]);
    });
    yield* Effect.forEach(
      yield* sources,
      (config) =>
        carry(config).pipe(
          Effect.timeout("3 seconds"),
          Effect.catchCause((cause) =>
            Effect.logWarning("claude hold release did not reach the thread's new session", {
              cause,
              threadId,
              sourceId: config.sourceId,
            }),
          ),
        ),
      { concurrency: "unbounded", discard: true },
    );
    cached = null;
  });

  // The session's account is unknown here, so each hub records the release.
  const release = Effect.fn("ClaudeKeepWarm.release")(function* (
    session: string,
    until: string | null,
    switchAccount?: boolean,
  ) {
    const configs = yield* sources;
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
    const matching = (yield* sources).filter(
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

  // One permit covers the forced read, the turn updates and the snapshot, so no poll or
  // concurrent cache reset can stand in for the read reported here.
  const refresh = holdChecks.withPermit(
    Effect.gen(function* () {
      const { read } = yield* readHolds(0);
      yield* checkHolds(undefined);
      const turns = yield* Effect.forEach([...sessions], (session) => session.turn);
      return {
        read,
        turns: turns.flatMap((turn) =>
          turn?.hold
            ? [{ threadId: turn.threadId, hold: turn.hold, hub: reportedHubs.get(turn.session) }]
            : [],
        ),
      };
    }),
  );

  return {
    checkStartupHold: (threadId, runId) => check({ threadId, runId }),
    refresh,
    register,
    find,
    forget,
    release,
    overrideUsageHold,
    carryRelease,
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

/** "stalled (usage reserve)": the router's kind, with its reason when it gave one. */
function describeClaudeWait(hold: ClaudeKeepWarmHold): string {
  const wait = claudeWaitOf(hold);
  return wait.reason === null ? wait.kind : `${wait.kind} (${routerReasonText(wait.reason)})`;
}

/** The numbers behind a reserve, and why a Run now with a usage ceiling is not running it. */
function describeHoldQuota(hold: ClaudeKeepWarmHold): string {
  const reserve = holdReserve(hold);
  const quota =
    reserve === null
      ? ""
      : ` ${reserve.left}% of the ${hold.window === "7d" ? "weekly" : "5-hour"} limit is left. The router keeps the last ${reserve.kept}% ${hold.routerReason === "worker_cap" ? "from agent-started work" : "in reserve"}.`;
  return hold.activeRelease && hold.maxUsedPercent !== undefined
    ? `${quota} Run now applies only up to ${hold.maxUsedPercent}% used${hold.scope === "overall" ? " across Claude accounts" : ""}.`
    : quota;
}

export function describeKeepWarmHold(hold: ClaudeKeepWarmHold): string {
  const account = hold.account ?? "the chosen account";
  const timing = hold.resetUnknown
    ? `The router checks again at ${hold.releaseAt}.`
    : `The ${hold.window === "7d" ? "weekly" : "5-hour"} usage window resets at ${hold.resetAt}.`;
  const wait = describeClaudeWait(hold);
  if (hold.kind !== "pin") {
    return `${capitalize(wait)} on ${account}, with the prompt cache kept warm. ${timing}${describeHoldQuota(hold)}`;
  }
  const pinned = hold.waitingForAccount ? " This thread is set to wait for that account." : "";
  return `${capitalize(wait)} on ${account}; its prompt cache is cold.${pinned} ${timing}${describeHoldQuota(hold)}`;
}

export function routerHoldOutcome(
  threadId: ThreadId,
  hold: ClaudeKeepWarmHold,
): Required<Omit<Extract<OrchestratorMcpRunStartOutcome, { state: "held" }>, "account">> {
  const wait = claudeWaitOf(hold);
  // Older environments decode `kind` as a closed literal set, so it keeps its old values.
  const kind =
    wait.reason === "protected_reserve"
      ? "reserve"
      : wait.reason === "short_cap"
        ? "short_cap"
        : wait.kind === "held"
          ? "account_hold"
          : "keep_warm";
  const action =
    hold.usageHoldOverride || hold.kind !== "pin"
      ? "release"
      : kind === "account_hold" && hold.waitingForAccount && hold.account !== undefined
        ? "stop_waiting"
        : "switch";
  const requirement = action === "switch" ? ", account: <available account>" : "";
  const fallback =
    action === "stop_waiting" ? " Fallback requires another account with quota." : "";
  return {
    state: "held",
    reason: describeKeepWarmHold(hold),
    until: hold.resetUnknown ? null : hold.releaseAt,
    hold: {
      kind,
      wait: wait.kind,
      ...(wait.reason === null ? {} : { routerReason: wait.reason }),
      ...(hold.account === undefined ? {} : { account: hold.account }),
      reason: capitalize(describeClaudeWait(hold)),
      resetAt: hold.resetUnknown ? null : hold.resetAt,
      releaseAt: hold.releaseAt,
      action,
    },
    next:
      wait.kind === "held"
        ? `The run is held. To unblock it early, use t3_thread_stall_action { threadId: ${JSON.stringify(threadId)}, action: ${JSON.stringify(action)}${requirement} }.${fallback}`
        : `The run is stalled with its prompt cache kept warm and resumes on its own; do not move it to another account, which rewrites its cache cold. To run it now anyway, use t3_thread_stall_action { threadId: ${JSON.stringify(threadId)}, action: ${JSON.stringify(action)} }.`,
  };
}

export function describeKeepWarmHoldEnd(
  hold: ClaudeKeepWarmHold,
  startedAtMs: number,
  nowMs: number,
): string {
  return `${capitalize(describeClaudeWait(hold))} for ${formatWait(nowMs - startedAtMs)} on ${hold.account ?? "the chosen account"}.`;
}

/** The message of a stall or hold the user (or an agent) paused until the reset. */
export function describeKeepWarmPause(hold: ClaudeKeepWarmHold): string {
  const account = hold.account ?? "the account";
  return `Paused until the usage window resets for ${account}; it was ${describeClaudeWait(hold)}.`;
}

const capitalize = (text: string) => text.charAt(0).toUpperCase() + text.slice(1);
