import type { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import {
  HttpQuotaResponse,
  UsageLimitSourceError,
  type UsageLimitSourceConsumeResetCreditInput,
  type ProviderConsumeResetCreditResult,
  UsageLimitSourceSnapshot,
  type HttpQuotaRefreshInput,
  type HttpQuotaRefreshResult,
} from "@t3tools/contracts/providerUsageLimits";
import {
  DEFAULT_PROVIDER_HEALTH_REFRESH_INTERVAL,
  UsageLimitSourceConfig,
  type ServerSettings,
} from "@t3tools/contracts/settings";
import { settingsSecretLiteral } from "@t3tools/contracts/settingsSecretValue";
import type { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { resolveServerBackgroundActivitySettings } from "@t3tools/shared/backgroundActivitySettings";
import { hubRoutes, windowLimitsModel } from "@t3tools/shared/usageLimits";
import * as Context from "effect/Context";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as HttpClientError from "effect/http/HttpClientError";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Option from "effect/Option";

import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as SecretResolverLayer from "../secrets/SecretResolver.ts";
import { resolveSettingsSecrets } from "../secrets/settingsSecretValue.ts";
import * as Settings from "../serverSettings.ts";
import {
  makeCliproxyApi,
  type CliproxyApi,
  type CliproxyHub,
  type RouterListing,
  routerMovesOnce,
} from "./cliproxyApi.ts";
import { keepsLapse } from "./lapsedAccount.fork.ts";
import {
  nextFailedReads,
  USAGE_SOURCE_RETRY_MS,
  usageSourcesRefreshDelay,
} from "./usageSourceRetry.fork.ts";

const isUsageLimitSourceError = Schema.is(UsageLimitSourceError);
const decodeHttpQuotaJson = Schema.decodeUnknownEffect(Schema.fromJsonString(HttpQuotaResponse));
export const quotaResponseText = Effect.fn("UsageLimitSources.quotaResponseText")(function* (
  response: HttpClientResponse.HttpClientResponse,
) {
  let bytes = 0;
  const text = yield* response.stream.pipe(
    Stream.mapEffect((chunk) => {
      bytes += chunk.byteLength;
      return bytes > 1024 * 1024
        ? Effect.fail(
            new HttpClientError.DecodeError({
              request: response.request,
              response,
              description: "HTTP quota response exceeds 1 MiB.",
            }),
          )
        : Effect.succeed(chunk);
    }),
    Stream.decodeText(),
    Stream.runFold(
      () => "",
      (text, chunk) => text + chunk,
    ),
  );
  return text;
});
const decodeHttpQuotaResponse = (response: HttpClientResponse.HttpClientResponse) =>
  quotaResponseText(response).pipe(Effect.flatMap(decodeHttpQuotaJson));

export class UsageLimitSources extends Context.Service<
  UsageLimitSources,
  {
    readonly current: Effect.Effect<ReadonlyArray<UsageLimitSourceSnapshot>>;
    /** Fork: completes when the startup refresh ends, whether or not it succeeded. */
    readonly firstRefreshDone: Effect.Effect<void>;
    readonly streamChanges: Stream.Stream<ReadonlyArray<UsageLimitSourceSnapshot>>;
    readonly refresh: Effect.Effect<void>;
    readonly refreshCodexCreditPolicies: Effect.Effect<void>;
    readonly updateCodexCreditPolicy: (
      sourceId: UsageLimitSourceId,
      change: NonNullable<Parameters<CliproxyApi["codexCreditPolicy"]>[1]>,
    ) => ReturnType<CliproxyApi["codexCreditPolicy"]>;
    readonly refreshHttpQuota: (
      input: HttpQuotaRefreshInput,
    ) => Effect.Effect<typeof HttpQuotaRefreshResult.Type, UsageLimitSourceError>;
    /**
     * Fork: re-reads only each hub's model aliases, at most once a minute, for an opened model
     * picker; the full refresh's per-account usage reads cost far more.
     */
    readonly refreshModelAliases: Effect.Effect<void>;
    readonly consumeResetCredit: (
      input: UsageLimitSourceConsumeResetCreditInput,
    ) => Effect.Effect<ProviderConsumeResetCreditResult, UsageLimitSourceError>;
    /** The source's quota-router pick preview; null when it is disabled or cannot preview picks. */
    readonly nextPickReset: (input: {
      readonly sourceId: UsageLimitSourceId;
      readonly provider: "claude" | "codex";
      readonly session?: string;
      readonly model?: string;
    }) => Effect.Effect<{ readonly resetsAt: string | null; readonly lastAccount: string } | null>;
    /** Fork: the enabled source's hub with its management key, or null. */
    readonly hub: (sourceId: UsageLimitSourceId) => Effect.Effect<CliproxyHub | null>;
    /** Fork: the router's controls; a changed account listing re-reads the source's accounts. */
    readonly control: (
      sourceId: UsageLimitSourceId,
      hub: CliproxyHub,
    ) => ReturnType<CliproxyApi["control"]>;
    /** Fork: whether the source's router ends a move after one request; reads it if unknown. */
    readonly movesOnce: (sourceId: UsageLimitSourceId) => Effect.Effect<boolean>;
    /**
     * Fork: maps an alias T3 stored, was given or read from the router to the one the source's
     * router uses now: legacy to current, or current to legacy after a rollback. Others pass.
     */
    readonly routerAlias: (
      sourceId: UsageLimitSourceId,
    ) => Effect.Effect<(alias: string) => string>;
    /**
     * Fork: `routerAlias` for an end to remove, except that a router rolled back from 0.28.0
     * deletes an end only by the alias it lists, so a listed end for the account keeps that alias.
     */
    readonly removedEndAlias: (
      sourceId: UsageLimitSourceId,
      hub: CliproxyHub,
      alias: string,
    ) => Effect.Effect<string>;
  } & Pick<
    CliproxyApi,
    "nextPick" | "pin" | "unpin" | "margin" | "subscriptionEnd" | "accountSwitches"
  > &
    Partial<Pick<CliproxyApi, "policyGeneration">>
>()("t3/usage/UsageLimitSources") {}

const LISTING_TIMEOUT = "3 seconds";
// The background refresh runs only for a foreground client on an unlocked host, but agents read
// accounts with nobody watching (a launch that names one resolves it here), so a snapshot this old
// refreshes regardless. Without it, a startup read whose router had not listed its aliases yet
// stayed for hours and refused every account-named launch.
const IDLE_REFRESH_MS = 15 * 60_000;
// Bounds a whole refresh, which holds the refresh lock; each hub call has its own shorter limit.
const REFRESH_TIMEOUT = "2 minutes";

/** A listing's account names, without fields that change on every read. */
const listingNames = (listing: RouterListing) =>
  JSON.stringify(
    listing?.map((entry) => [
      entry.account,
      entry.provider,
      entry.auth_index,
      entry.legacy_account,
    ]) ?? listing,
  );

function sourceLabel(id: string, config: UsageLimitSourceConfig): string {
  if (config.label) return config.label;
  const fallback = id.trim() || "Usage limit source";
  try {
    return new URL(config.url).host || fallback;
  } catch {
    return fallback;
  }
}

/**
 * A refused read of one account keeps its last good reading, as provider probes keep their bars
 * (see ServerProviderUsageLimits); a reading with none to keep stays listed as unreadable.
 */
function keepLastGoodReadings(
  previous: ReadonlyArray<UsageLimitSourceSnapshot>,
  next: ReadonlyArray<UsageLimitSourceSnapshot>,
): ReadonlyArray<UsageLimitSourceSnapshot> {
  return next.map((source) => {
    if (source.kind === "http") return source;
    // Auth file names can be reused, so only the same hub and login may lend a reading.
    const before = previous.find(
      (candidate) => candidate.id === source.id && candidate.endpoint === source.endpoint,
    );
    if (!before) return source;
    return {
      ...source,
      accounts: source.accounts.map((account) => {
        if (account.usageLimits.unavailable?.reason !== "probeFailed") return account;
        // Fork: the last reading of a lapsed account describes a plan that is gone.
        if (account.subscriptionLapsed) return account;
        // Without a listed login, a reused auth file name cannot be told apart from the old one.
        if (account.email === undefined && account.workspaceId === undefined) return account;
        const last = before.accounts.find(
          (candidate) =>
            candidate.id === account.id &&
            candidate.driver === account.driver &&
            // Fingerprinted Antigravity readings omit the listed identity, so they are never lent.
            candidate.usageLimits.credentialFingerprint === undefined &&
            candidate.email === account.email &&
            candidate.workspaceId === account.workspaceId,
        );
        if (keepsLapse(last, account)) return { ...account, subscriptionLapsed: true };
        if (!last || last.usageLimits.unavailable) return account;
        // Only the reading is lent; an unread model list stays unknown, and the plan is read apart.
        const { models, plan = last.plan, planObservedAt = last.planObservedAt } = account;
        return { ...last, models, plan, planObservedAt };
      }),
    };
  });
}

function samePlainValue(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (typeof left !== "object" || typeof right !== "object" || left === null || right === null) {
    return false;
  }
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) {
      return false;
    }
    for (let index = 0; index < left.length; index += 1) {
      if (!samePlainValue(left[index], right[index])) return false;
    }
    return true;
  }
  const before = left as Record<string, unknown>;
  const after = right as Record<string, unknown>;
  for (const key of Object.keys(before)) {
    if (!samePlainValue(before[key], Object.hasOwn(after, key) ? after[key] : undefined)) {
      return false;
    }
  }
  for (const key of Object.keys(after)) {
    if (!Object.hasOwn(before, key) && after[key] !== undefined) {
      return false;
    }
  }
  return true;
}

function watchedUsageLimitSettings(
  settings: Pick<ServerSettings, "usageLimitSources" | "secretProviders">,
) {
  const hasEnabledSecretSource = Object.values(settings.usageLimitSources).some(
    (config) => config.enabled && typeof config.managementKey !== "string",
  );
  return {
    usageLimitSources: settings.usageLimitSources,
    ...(hasEnabledSecretSource ? { secretProviders: settings.secretProviders } : {}),
  };
}

function missingManagementKey(config: UsageLimitSourceConfig): string {
  return typeof config.managementKey === "string"
    ? "No management key configured."
    : "Could not read the management key from its secret provider.";
}

// Each hub read makes management calls for every account, so minute-long health checks read it less often.
const HUB_AUTOMATIC_READ_INTERVAL_MS = 5 * 60_000;

/** @public */
export const make = Effect.gen(function* () {
  const api = yield* makeCliproxyApi;
  const http = yield* HttpClient.HttpClient;
  const settingsService = yield* Settings.ServerSettingsService;
  const secrets = yield* SecretResolver.SecretResolver;
  const backgroundPolicy = yield* BackgroundPolicy.BackgroundPolicy;
  const readManagementKey = Effect.fn("UsageLimitSources.readManagementKey")(function* (
    config: UsageLimitSourceConfig,
  ) {
    const resolved = yield* resolveSettingsSecrets(secrets, UsageLimitSourceConfig, config);
    return settingsSecretLiteral(resolved.managementKey);
  });
  const scope = yield* Scope.Scope;
  const stateRef = yield* Ref.make<ReadonlyArray<UsageLimitSourceSnapshot>>([]);
  const httpConfigs = new WeakMap<UsageLimitSourceSnapshot, UsageLimitSourceConfig>();
  // Fork: each source's last account listing from its router, and every current-to-legacy alias
  // pair it has published, so a router rolled back to before 0.28.0 still gets legacy aliases.
  // In memory: after a restart, a rolled-back router's stored new aliases are unknown to it.
  const routerNames = new Map<
    UsageLimitSourceId,
    { readonly listing: RouterListing; readonly legacyOf: ReadonlyMap<string, string> }
  >();
  // Whether the listing's account names changed from an earlier one.
  const observe = (sourceId: UsageLimitSourceId, listing: RouterListing) => {
    const previous = routerNames.get(sourceId);
    const legacyOf = new Map(previous?.legacyOf);
    for (const entry of listing ?? []) {
      if (entry.legacy_account) legacyOf.set(entry.account, entry.legacy_account);
    }
    routerNames.set(sourceId, { listing, legacyOf });
    return previous !== undefined && listingNames(previous.listing) !== listingNames(listing);
  };
  // A failed or slow read keeps the last listing; a hub never read (or without a router) computes
  // aliases. Bounded like other control reads, since every account read of the refresh waits on it.
  const codexCreditPolicies = new Map<
    UsageLimitSourceId,
    UsageLimitSourceSnapshot["codexCreditPolicy"]
  >();
  const oneTimeMovers = new Map<UsageLimitSourceId, boolean>();
  const listingOf = (sourceId: UsageLimitSourceId, hub: CliproxyHub) =>
    api.control(hub).pipe(
      Effect.timeout(LISTING_TIMEOUT),
      Effect.option,
      Effect.map((control) => {
        if (Option.isSome(control)) {
          observe(sourceId, control.value.accounts);
          codexCreditPolicies.set(sourceId, control.value.codex_credits);
          oneTimeMovers.set(sourceId, routerMovesOnce(control.value));
        }
        return routerNames.get(sourceId)?.listing;
      }),
    );
  const changes = yield* Effect.acquireRelease(
    PubSub.unbounded<ReadonlyArray<UsageLimitSourceSnapshot>>(),
    PubSub.shutdown,
  );

  // Fork: each hub's `oauth-model-alias` map, read like the router listing: bounded, and a failed
  // or slow read keeps the last map, so one bad read does not reshuffle model pickers.
  const modelAliasMaps = new Map<UsageLimitSourceId, UsageLimitSourceSnapshot["modelAliases"]>();
  const modelAliasesOf = (sourceId: UsageLimitSourceId, hub: CliproxyHub) =>
    api.modelAliases(hub).pipe(
      Effect.timeout(LISTING_TIMEOUT),
      Effect.option,
      Effect.map((read) => {
        if (Option.isSome(read)) modelAliasMaps.set(sourceId, read.value);
        return modelAliasMaps.get(sourceId);
      }),
    );

  const readHttpQuota = Effect.fn("UsageLimitSources.readHttpQuota")(function* (
    url: URL,
    managementKey: string,
  ) {
    const request = HttpClientRequest.get(url).pipe(
      HttpClientRequest.setHeader("Accept", "application/json"),
    );
    return yield* http
      .execute(
        managementKey
          ? request.pipe(HttpClientRequest.setHeader("Authorization", `Bearer ${managementKey}`))
          : request,
      )
      .pipe(
        Effect.flatMap(HttpClientResponse.filterStatusOk),
        Effect.flatMap(decodeHttpQuotaResponse),
        Effect.provideService(FetchHttpClient.RequestInit, { redirect: "error" }),
        Effect.timeout("10 seconds"),
      );
  });

  const readSource = Effect.fn("UsageLimitSources.readSource")(function* (
    id: UsageLimitSourceId,
    config: UsageLimitSourceConfig,
    allSources: ServerSettings["usageLimitSources"],
  ) {
    const checkedAt = DateTime.formatIso(yield* DateTime.now);
    const url = URL.parse(config.url);
    const base = {
      id,
      kind: config.kind,
      label: sourceLabel(id, config),
      ...(config.kind === "cliproxy" && url && /^https?:$/.test(url.protocol)
        ? {
            origin: url.origin,
            endpoint: `${url.origin}${url.pathname.replace(/(\/management\.html)?\/*$/i, "")}`,
          }
        : {}),
      // A token or query can scope the dataset, and neither may reach clients, so only an
      // anonymous bare URL names a source that environments share. Its path is kept as is.
      ...(config.kind === "http" &&
      url &&
      /^https?:$/.test(url.protocol) &&
      !url.search &&
      config.managementKey === ""
        ? { endpoint: `${url.origin}${url.pathname}` }
        : {}),
      checkedAt,
    } as const;
    const managementKey = yield* readManagementKey(config);
    if (config.kind === "http") {
      if (!url || !/^https?:$/.test(url.protocol) || url.username || url.password) {
        return { ...base, accounts: [], error: "Invalid HTTP quota source URL." };
      }
      if (typeof config.managementKey !== "string" && !managementKey) {
        return { ...base, accounts: [], error: "Could not resolve the quota source token." };
      }
      const result = yield* readHttpQuota(url, managementKey).pipe(Effect.result);
      if (result._tag !== "Success") {
        return { ...base, accounts: [], error: "Could not read the HTTP quota source." };
      }
      const snapshot = { ...base, accounts: [], quotaAccounts: result.success.accounts };
      httpConfigs.set(snapshot, config);
      return snapshot;
    }
    if (managementKey.length === 0) {
      return { ...base, accounts: [], error: missingManagementKey(config) };
    }
    const hub = { url: config.url, managementKey };
    const quotaUrl =
      base.endpoint && !url?.username && !url?.password
        ? new URL(`${base.endpoint}/v0/management/control/quota/t3`)
        : undefined;
    // This optional router endpoint only returns cached CLI readings. An explicitly configured
    // copy keeps refresh controls and takes precedence.
    const readHubQuota =
      quotaUrl &&
      !Object.values(allSources).some(
        (source) =>
          source.enabled &&
          source.kind === "http" &&
          URL.parse(source.url)?.href.split("#", 1)[0] === quotaUrl.href,
      )
        ? readHttpQuota(quotaUrl, managementKey).pipe(
            Effect.timeout(LISTING_TIMEOUT),
            Effect.option,
            Effect.map(Option.getOrUndefined),
          )
        : Effect.undefined;
    const [accounts, modelAliases, quota] = yield* Effect.all(
      [
        api.readAccounts(hub, listingOf(id, hub)).pipe(Effect.result),
        modelAliasesOf(id, hub),
        readHubQuota,
      ],
      { concurrency: 3 },
    );
    const codexCreditPolicy = codexCreditPolicies.get(id);
    const extras = {
      ...(codexCreditPolicy === undefined ? {} : { codexCreditPolicy }),
      ...(modelAliases === undefined ? {} : { modelAliases }),
      ...(quota?.accounts.length
        ? {
            quotaAccounts: quota.accounts.map(
              ({ refreshable: _refresh, refreshAfter: _after, ...account }) => account,
            ),
          }
        : {}),
    };
    if (accounts._tag === "Failure") {
      yield* Effect.logDebug("usage limit source read failed", { id, cause: accounts.failure });
      return { ...base, accounts: [], error: accounts.failure.detail, ...extras };
    }
    const { unreadProviders } = accounts.success;
    return {
      ...base,
      accounts: accounts.success.accounts,
      ...extras,
      ...(unreadProviders.length > 0 ? { unreadProviders } : {}),
    };
  });

  const isSourceSnapshot = Schema.is(UsageLimitSourceSnapshot);
  const publish = Effect.fn("UsageLimitSources.publish")(function* (
    next: ReadonlyArray<UsageLimitSourceSnapshot>,
  ) {
    const changed = yield* Ref.modify(stateRef, (previous) =>
      samePlainValue(previous, next) ? [false, previous] : [true, next],
    );
    if (changed) {
      // The forward-compatible config codec skips a source whose snapshot fails validation.
      for (const source of next) {
        const { id } = source;
        if (!isSourceSnapshot(source)) {
          yield* Effect.logWarning("Usage limit source failed snapshot validation", id);
        }
      }
      yield* PubSub.publish(changes, next);
    }
  });

  // Serialize refreshes so slow old-settings reads cannot resurrect removed sources after newer refreshes.
  const refreshLock = yield* Semaphore.make(1);
  // When a refresh last published, including sources that reported a handled error; the startup
  // refresh starts the clock, so the idle loop waits for its deadline rather than reading twice.
  let refreshedAt = yield* Clock.currentTimeMillis;
  // Fork: consecutive failed reads per source; a failing source shortens the idle wait.
  let failedReads: ReadonlyMap<string, number> = new Map();
  const refreshSources = Effect.fn("UsageLimitSources.refreshSources")(
    function* (automatic: boolean) {
      const settings = yield* settingsService.getSettings.pipe(
        Effect.orElseSucceed((): ServerSettings | null => null),
      );
      const allSources = settings?.usageLimitSources ?? {};
      const entries = Object.entries(allSources).filter(([, config]) => config.enabled);
      const previous = yield* Ref.get(stateRef);
      const now = DateTime.toEpochMillis(yield* DateTime.now);
      const snapshots = yield* Effect.forEach(
        entries,
        ([id, config]) => {
          const last =
            automatic && config.kind === "cliproxy"
              ? previous.find((source) => source.id === id)
              : undefined;
          return last && now - Date.parse(last.checkedAt) < HUB_AUTOMATIC_READ_INTERVAL_MS
            ? Effect.succeed(last)
            : readSource(id as UsageLimitSourceId, config, allSources);
        },
        { concurrency: "unbounded" },
      );
      yield* publish(keepLastGoodReadings(yield* Ref.get(stateRef), snapshots));
      refreshedAt = yield* Clock.currentTimeMillis;
      failedReads = nextFailedReads(failedReads, snapshots);
    },
    Effect.timeout(REFRESH_TIMEOUT),
    refreshLock.withPermits(1),
    Effect.ignoreCause({ log: "Warn", message: "Could not refresh usage limit sources." }),
  );
  const refresh = refreshSources(false);
  const automaticRefresh = refreshSources(true);

  const refreshHttpQuota = Effect.fn("UsageLimitSources.refreshHttpQuota")(function* ({
    sourceId,
    accountId,
  }: HttpQuotaRefreshInput) {
    const unavailable = new UsageLimitSourceError({
      detail: "Could not refresh the HTTP quota source.",
    });
    const settings = yield* settingsService.getSettings.pipe(Effect.mapError(() => unavailable));
    const config = settings.usageLimitSources[sourceId];
    const advertised = (yield* Ref.get(stateRef)).find((source) => source.id === sourceId);
    if (
      !config?.enabled ||
      config.kind !== "http" ||
      !advertised?.quotaAccounts?.some(
        (account) => account.id === accountId && account.refreshable,
      ) ||
      !Equal.equals(httpConfigs.get(advertised), config)
    ) {
      return yield* unavailable;
    }
    const url = URL.parse(config.url);
    if (!url || !/^https?:$/.test(url.protocol) || url.username || url.password) {
      return yield* unavailable;
    }
    const key = yield* readManagementKey(config);
    if (!key) return yield* unavailable;

    const response = yield* http
      .execute(
        HttpClientRequest.post(url).pipe(
          HttpClientRequest.setHeader("Accept", "application/json"),
          HttpClientRequest.setHeader("Authorization", `Bearer ${key}`),
          HttpClientRequest.bodyJsonUnsafe({ accountId }),
        ),
      )
      .pipe(
        Effect.flatMap((response) =>
          Effect.gen(function* () {
            const feed = response.status === 200 ? yield* decodeHttpQuotaResponse(response) : null;
            return { status: response.status, feed };
          }),
        ),
        Effect.provideService(FetchHttpClient.RequestInit, { redirect: "error" }),
        Effect.timeout("110 seconds"),
        Effect.option,
      );

    const result = Option.getOrUndefined(response);
    // An unsuccessful request can still have started the CLI, so re-read its cooldown.
    const snapshot = yield* Effect.gen(function* () {
      const latest = yield* settingsService.getSettings;
      if (!Equal.equals(latest.usageLimitSources[sourceId], config)) return;
      const next: UsageLimitSourceSnapshot = result?.feed
        ? {
            ...advertised,
            checkedAt: DateTime.formatIso(yield* DateTime.now),
            quotaAccounts: result.feed.accounts,
          }
        : yield* readSource(sourceId, config, latest.usageLimitSources);
      if (!next.quotaAccounts) return;
      httpConfigs.set(next, config);
      const previous = yield* Ref.get(stateRef);
      yield* publish(previous.map((source) => (source.id === sourceId ? next : source)));
      return next;
    }).pipe(
      refreshLock.withPermits(1),
      Effect.mapError(() => unavailable),
    );

    if (result?.status === 409) return { outcome: "busy" } as const;
    if (result?.status === 429) {
      const retryAt = snapshot?.quotaAccounts?.find(
        (account) => account.id === accountId,
      )?.refreshAfter;
      return { outcome: "rate-limited", ...(retryAt ? { retryAt } : {}) } as const;
    }
    if (
      !result?.feed?.accounts.some((account) => account.id === accountId && account.readAt) ||
      !snapshot
    ) {
      return yield* unavailable;
    }
    return { outcome: "refreshed" } as const;
  });

  // Shares the refresh lock so a stale in-flight read cannot overwrite a redemption.
  const consumeResetCredit = Effect.fn("UsageLimitSources.consumeResetCredit")(function* (
    input: UsageLimitSourceConsumeResetCreditInput,
  ) {
    const settings = yield* settingsService.getSettings.pipe(
      // oxlint-disable-next-line t3code/require-error-cause -- RPC wire error with no cause field; clients show only this detail
      Effect.mapError(() => new UsageLimitSourceError({ detail: "Could not read hub settings." })),
    );
    const config = settings.usageLimitSources[input.sourceId];
    if (!config?.enabled || config.kind !== "cliproxy") {
      return yield* new UsageLimitSourceError({
        detail: "The usage limit source is missing or disabled.",
      });
    }
    const managementKey = yield* readManagementKey(config);
    if (managementKey.length === 0) {
      return yield* new UsageLimitSourceError({ detail: missingManagementKey(config) });
    }
    const result = yield* api.consume(
      { url: config.url, managementKey },
      input.accountId,
      input.creditId,
    );
    // A redemption changes the reading, so a refused re-read must not bring back the one before it.
    const snapshot = yield* readSource(input.sourceId, config, settings.usageLimitSources);
    const previous = yield* Ref.get(stateRef);
    yield* publish(previous.map((source) => (source.id === input.sourceId ? snapshot : source)));
    return result;
  }, refreshLock.withPermits(1));

  let aliasesReadAt = Number.NEGATIVE_INFINITY;
  const refreshModelAliases = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    if (now - aliasesReadAt < 60_000) return;
    aliasesReadAt = now;
    const settings = yield* settingsService.getSettings.pipe(
      Effect.orElseSucceed((): ServerSettings | null => null),
    );
    const previous = yield* Ref.get(stateRef);
    const next = yield* Effect.forEach(
      previous,
      (source) =>
        Effect.gen(function* () {
          const config = settings?.usageLimitSources[source.id];
          if (!config?.enabled || config.kind !== "cliproxy") return source;
          const managementKey = yield* readManagementKey(config).pipe(
            Effect.orElseSucceed(() => ""),
          );
          if (managementKey.length === 0) return source;
          const modelAliases = yield* modelAliasesOf(source.id, {
            url: config.url,
            managementKey,
          });
          return modelAliases === undefined ? source : { ...source, modelAliases };
        }),
      { concurrency: 4 },
    );
    yield* publish(next);
  }).pipe(refreshLock.withPermits(1), Effect.ignoreCause({ log: true }));

  const hub = Effect.fn("UsageLimitSources.hub")(function* (sourceId: UsageLimitSourceId) {
    const settings = yield* settingsService.getSettings.pipe(
      Effect.orElseSucceed((): ServerSettings | null => null),
    );
    const config = settings?.usageLimitSources[sourceId];
    if (!config?.enabled || config.kind !== "cliproxy") return null;
    const managementKey = yield* readManagementKey(config).pipe(Effect.orElseSucceed(() => ""));
    if (managementKey.length === 0) return null;
    return { url: config.url, managementKey };
  });

  const refreshCodexCreditPolicies = Effect.fn("UsageLimitSources.refreshCodexCreditPolicies")(
    function* () {
      const current = yield* Ref.get(stateRef);
      const snapshots = yield* Effect.forEach(
        current,
        (source) =>
          Effect.gen(function* () {
            if (source.codexCreditPolicy === undefined) return source;
            const config = yield* hub(source.id);
            if (config === null) return source;
            const result = yield* api
              .codexCreditPolicy(config)
              .pipe(Effect.timeout(LISTING_TIMEOUT), Effect.option);
            if (
              Option.isNone(result) ||
              result.value.revision === source.codexCreditPolicy.revision
            ) {
              return source;
            }
            codexCreditPolicies.set(source.id, result.value);
            return { ...source, codexCreditPolicy: result.value };
          }),
        { concurrency: 3 },
      );
      yield* publish(snapshots);
    },
    refreshLock.withPermits(1),
  );

  const updateCodexCreditPolicy = Effect.fn("UsageLimitSources.updateCodexCreditPolicy")(
    function* (
      sourceId: UsageLimitSourceId,
      change: NonNullable<Parameters<CliproxyApi["codexCreditPolicy"]>[1]>,
    ) {
      const config = yield* hub(sourceId);
      if (config === null)
        return yield* new UsageLimitSourceError({ detail: "The selected hub is unavailable." });
      const codexCreditPolicy = yield* api.codexCreditPolicy(config, change);
      codexCreditPolicies.set(sourceId, codexCreditPolicy);
      yield* publish(
        (yield* Ref.get(stateRef)).map((source) =>
          source.id === sourceId ? { ...source, codexCreditPolicy } : source,
        ),
      );
      return codexCreditPolicy;
    },
    refreshLock.withPermits(1),
    Effect.mapError((error) =>
      isUsageLimitSourceError(error)
        ? error
        : new UsageLimitSourceError({ detail: "Could not update the Codex credit policy." }),
    ),
  );

  const control = Effect.fn("UsageLimitSources.control")(function* (
    sourceId: UsageLimitSourceId,
    config: CliproxyHub,
  ) {
    const value = yield* api.control(config);
    oneTimeMovers.set(sourceId, routerMovesOnce(value));
    if (observe(sourceId, value.accounts)) yield* Effect.forkIn(refresh, scope);
    return value;
  });

  const routerAlias = (sourceId: UsageLimitSourceId) =>
    Effect.sync(() => {
      const names = routerNames.get(sourceId);
      const listing = names?.listing;
      return (alias: string) =>
        listing === undefined
          ? (names?.legacyOf.get(alias) ?? alias)
          : (listing?.find((entry) => entry.legacy_account === alias)?.account ?? alias);
    });

  const removedEndAlias = Effect.fn("UsageLimitSources.removedEndAlias")(function* (
    sourceId: UsageLimitSourceId,
    config: CliproxyHub,
    alias: string,
  ) {
    const rename = yield* routerAlias(sourceId);
    const target = rename(alias);
    const names = routerNames.get(sourceId);
    if (names === undefined || names.listing !== undefined || names.legacyOf.size === 0) {
      return target;
    }
    const current = yield* control(sourceId, config).pipe(Effect.option);
    if (Option.isNone(current)) return target;
    const ends = current.value.ends ?? [];
    return ends.find((end) => rename(end.account) === target)?.account ?? target;
  });

  const nextPickReset = Effect.fn("UsageLimitSources.nextPickReset")(function* (
    input: Parameters<UsageLimitSources["Service"]["nextPickReset"]>[0],
  ) {
    const config = yield* hub(input.sourceId);
    if (config === null) return null;
    const { sourceId: _, ...pick } = input;
    return yield* api.nextPickReset(config, pick);
  });

  const emptyWatchedSettings = {
    usageLimitSources: {} as ServerSettings["usageLimitSources"],
  };
  const intervalOf = (settings: ServerSettings) =>
    Duration.toMillis(
      resolveServerBackgroundActivitySettings(settings).providerHealthRefreshInterval,
    );
  const intervalChanges = yield* Queue.sliding<void>(1);
  const lastInterval = yield* Ref.make<number | undefined>(undefined);
  const settingsChanges = (yield* settingsService.subscribeChanges).pipe(
    Stream.tap((settings) =>
      Ref.getAndSet(lastInterval, intervalOf(settings)).pipe(
        Effect.flatMap((previous) =>
          previous === intervalOf(settings)
            ? Effect.void
            : Queue.offer(intervalChanges, undefined).pipe(Effect.asVoid),
        ),
      ),
    ),
  );
  yield* Stream.concat(
    Stream.fromEffect(
      settingsService.getSettings.pipe(
        Effect.map(watchedUsageLimitSettings),
        Effect.orElseSucceed(() => emptyWatchedSettings),
      ),
    ),
    settingsChanges.pipe(Stream.map(watchedUsageLimitSettings)),
  ).pipe(
    Stream.changesWith((previous, next) => samePlainValue(previous, next)),
    Stream.drop(1),
    Stream.runForEach(() => refresh),
    Effect.forkScoped,
  );

  const interval = settingsService.getSettings.pipe(
    Effect.map(
      (settings) => resolveServerBackgroundActivitySettings(settings).providerHealthRefreshInterval,
    ),
    Effect.orElseSucceed(() => DEFAULT_PROVIDER_HEALTH_REFRESH_INTERVAL),
  );
  yield* Effect.forever(
    interval.pipe(
      Effect.tap((wait) => Ref.set(lastInterval, Duration.toMillis(wait))),
      Effect.flatMap((wait) =>
        // oxlint-disable-next-line effecttsgo/race-first-with-sleep-to-timeout -- races the interval against a settings-change signal, not a timeout
        Effect.raceFirst(
          Effect.sleep(Duration.isPositive(wait) ? wait : "60 seconds").pipe(Effect.as(true)),
          Queue.take(intervalChanges).pipe(Effect.as(false)),
        ),
      ),
      Effect.flatMap((elapsed) => (elapsed ? interval : Effect.succeed(Duration.zero))),
      Effect.flatMap((current) =>
        Duration.isPositive(current)
          ? backgroundPolicy.shouldRunScopeWork({ type: "provider-status" })
          : Effect.succeed(false),
      ),
      Effect.flatMap((shouldRun) => (shouldRun ? automaticRefresh : Effect.void)),
      Effect.ignoreCause({ log: true }),
    ),
  ).pipe(Effect.forkScoped);

  // Its own timer, so a long provider-health interval cannot delay it past the stale deadline.
  yield* Effect.forever(
    Effect.gen(function* () {
      const delay = usageSourcesRefreshDelay(failedReads, IDLE_REFRESH_MS);
      const wait = refreshedAt + delay - (yield* Clock.currentTimeMillis);
      if (wait > 0)
        return yield* Effect.sleep(Duration.millis(Math.min(wait, USAGE_SOURCE_RETRY_MS)));
      const before = refreshedAt;
      yield* refresh;
      // A refresh that timed out leaves refreshedAt behind; space out the retries.
      if (refreshedAt === before) yield* Effect.sleep("1 minute");
    }),
  ).pipe(Effect.forkScoped);

  const firstRefresh = yield* Deferred.make<void>();
  yield* refresh.pipe(
    Effect.ensuring(Deferred.succeed(firstRefresh, undefined)),
    Effect.forkScoped,
  );

  return {
    current: Ref.get(stateRef),
    firstRefreshDone: Deferred.await(firstRefresh),
    refreshHttpQuota,
    consumeResetCredit,
    nextPickReset,
    hub,
    refreshModelAliases,
    // Fork: the quota router's controls.
    nextPick: api.nextPick,
    policyGeneration: api.policyGeneration,
    control,
    movesOnce: Effect.fn("UsageLimitSources.movesOnce")(function* (sourceId) {
      if (!oneTimeMovers.has(sourceId)) {
        const config = yield* hub(sourceId);
        if (config !== null)
          yield* control(sourceId, config).pipe(Effect.timeout(LISTING_TIMEOUT), Effect.ignore);
      }
      return oneTimeMovers.get(sourceId) === true;
    }),
    routerAlias,
    removedEndAlias,
    pin: api.pin,
    unpin: api.unpin,
    margin: api.margin,
    subscriptionEnd: api.subscriptionEnd,
    accountSwitches: api.accountSwitches,
    refresh,
    refreshCodexCreditPolicies: refreshCodexCreditPolicies(),
    updateCodexCreditPolicy,
    get streamChanges() {
      return Stream.unwrap(
        Effect.gen(function* () {
          const subscription = yield* PubSub.subscribe(changes);
          const snapshot = yield* Ref.get(stateRef);
          return Stream.concat(Stream.make(snapshot), Stream.fromSubscription(subscription)).pipe(
            Stream.changesWith((previous, next) => samePlainValue(previous, next)),
          );
        }),
      );
    },
  } satisfies UsageLimitSources["Service"];
});

export const layer = Layer.effect(UsageLimitSources, make).pipe(
  Layer.provide(SecretResolverLayer.layer),
);

/** A hub returns a usage limit only when every account it routes the model to is spent. */
export function hubPoolResetAt(
  sources: ReadonlyArray<UsageLimitSourceSnapshot>,
  driver: ProviderDriverKind,
  model: string | null,
  now: number,
): string | null {
  let earliest: number | null = null;
  const routes = hubRoutes(sources, driver, model);
  for (const account of sources.flatMap((source) => source.accounts).filter(routes)) {
    // Fork: a lapsed account serves nothing, so it must not hide the others' refill.
    if (account.subscriptionLapsed) continue;
    // An unread account may be the one still blocked, so its refill is unknown.
    if (account.usageLimits.unavailable) return null;
    const spent = account.usageLimits.windows.filter(
      (window) => window.usedPercent >= 100 && windowLimitsModel(window, model),
    );
    if (spent.length === 0) return null;
    const resets = spent.map((window) => Date.parse(window.resetsAt ?? ""));
    if (resets.some((reset) => !Number.isFinite(reset))) return null;
    const recoversAt = Math.max(...resets);
    if (recoversAt <= now) return null;
    earliest = earliest === null ? recoversAt : Math.min(earliest, recoversAt);
  }
  return earliest === null ? null : DateTime.formatIso(DateTime.makeUnsafe(earliest));
}

export class UsageLimitResetFallback extends Context.Reference<{
  readonly resetAt: (
    driver: ProviderDriverKind,
    endpoint: string,
    model: string | null,
  ) => Effect.Effect<string | null>;
}>("t3/usage/UsageLimitResetFallback", {
  defaultValue: () => ({ resetAt: () => Effect.succeed(null) }),
}) {}

export const layerResetFallback = Layer.effect(
  UsageLimitResetFallback,
  Effect.gen(function* () {
    const sources = yield* UsageLimitSources;
    return {
      resetAt: Effect.fn("UsageLimitResetFallback.resetAt")(function* (driver, endpoint, model) {
        // Only the hub at the instance's endpoint serves its turns.
        const atEndpoint = Effect.map(sources.current, (current) =>
          current.filter((source) => source.origin === endpoint),
        );
        if ((yield* atEndpoint).length === 0) return null;
        // The pool usually ran out after the last poll, so the cached accounts still show room.
        yield* sources.refresh.pipe(Effect.timeout("5 seconds"), Effect.ignore);
        return hubPoolResetAt(
          yield* atEndpoint,
          driver,
          model,
          DateTime.toEpochMillis(yield* DateTime.now),
        );
      }),
    };
  }),
);
