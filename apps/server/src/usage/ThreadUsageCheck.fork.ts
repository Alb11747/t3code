import { hubSourceIdentity } from "./CodexRouteAdmission.fork.ts";
import { creditsCoverLaunch, freshDelegateWindows } from "./DelegateQuota.fork.ts";
import { codexRouteBaseUrl } from "../provider/CodexProvider.ts";
import {
  claudeWindowApplies,
  type CodexAdmissionContext,
  type ServerProviderUsageLimits,
} from "@t3tools/contracts/providerUsageLimits";
import {
  threadAccountChoiceFor,
  type ThreadAccountChoice,
} from "@t3tools/contracts/threadAccount.fork";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import {
  codexHubRouteIdentity,
  exhaustedUsageWindow,
  hubRoutes,
  instanceHubs,
  instanceAccountHub,
} from "@t3tools/shared/usageLimits";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import { CodexLaunchRoutes } from "./CodexLaunchRoutes.fork.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";
import { accountResetAtMs } from "./usageResetSnooze.fork.ts";

export type UsageVerdict = {
  /** Codex, for `recoverAfter`: the account whose plan has room again, or "credits". */
  readonly recovered?: string;
  /**
   * Codex: the workspace config admission read with the session's launch inputs; null when that
   * read failed, absent when the instance has no launch read (managed Codex) or no cwd was given.
   */
  readonly config?: Readonly<Record<string, unknown>> | null | undefined;
  /** Codex: where that config routes. Absent when the config couldn't be read. */
  readonly route?: "native" | "hub" | "other" | undefined;
  /** Codex: a direct login or API key with no router in between, which starts like upstream. */
  readonly nativeRoute?: boolean;
} & (
  | {
      readonly status: "unknown" | "available";
      readonly expiresAt?: string;
      readonly context?: CodexAdmissionContext | undefined;
    }
  | {
      readonly status: "limited";
      // Corroboration only. A blocked pick is not a typed denial of this run.
      readonly claudeSwitchAdvisory?: {
        readonly instanceId: ProviderInstanceId;
        readonly model: string;
        readonly nativeSession: string;
        readonly sourceId: string;
        readonly accountId: string;
        readonly checkedAt: number;
        readonly expiresAt: number;
        readonly retry: number;
        readonly coordinator: boolean;
        readonly worker: boolean;
      };
      readonly switchAdvisory?: {
        readonly checkedAt: number;
        readonly expiresAt: number;
        readonly retry: number;
        readonly coordinator: boolean;
        readonly worker: boolean;
      };
      readonly resetAt: string | null;
      readonly evidenceExpiresAt?: string;
      readonly context?: CodexAdmissionContext | undefined;
      readonly expectation?: { readonly at: string; readonly expiresAt: string };
    }
);

function normalizeBaseUrl(url: string | null): string | undefined {
  if (url === null) return undefined;
  const parsed = URL.parse(url);
  return parsed
    ? `${parsed.origin}${parsed.pathname.replace(/(?:\/v1)?\/+$/, "").replace(/\/v1$/, "")}`
    : undefined;
}

function isNativeOpenAi(url: string) {
  const parsed = URL.parse(url);
  return (
    parsed?.protocol === "https:" &&
    (parsed.hostname === "api.openai.com" || parsed.hostname === "chatgpt.com")
  );
}

export class ThreadUsageCheck extends Context.Reference<{
  readonly routerPolicy?: {
    sources: UsageLimitSources.UsageLimitSources["Service"];
  };
  readonly changes: Stream.Stream<void>;
  readonly codexChanges?: Stream.Stream<void>;
  /** Completes once hub sources first loaded or failed to; until then hub wakes are skipped. */
  readonly codexSourcesReady?: Effect.Effect<void>;
  readonly refreshCodexCreditPolicies: Effect.Effect<void>;
  /**
   * Whether a proxy vouches for a fresh plan reading with room on any Codex account. All held runs
   * share one read, so this only tells one when its own check is worth making.
   */
  readonly freshCodexPlan?: (instanceId: ProviderInstanceId) => Effect.Effect<boolean>;
  readonly check: (input: {
    readonly modelSelection: ModelSelection;
    readonly accountChoice?: ThreadAccountChoice | null | undefined;
    readonly planUsageOnly?: boolean | undefined;
    readonly allowCodexCredits?: boolean | undefined;
    readonly nativeSession?: string | undefined;
    /** Fork: an agent-started run, previewed as the router routes its requests. */
    readonly worker?: boolean | undefined;
    /** Fork: a coordinator thread's run, previewed in the router's top tier. */
    readonly coordinator?: boolean | undefined;
    readonly recoverAfter?: number;
    readonly after?: number | undefined;
    readonly refresh?: boolean | undefined;
    readonly switchAdvisory?: true;
    readonly retry?: boolean | undefined;
    /** Codex: the workspace to read the launch config for. Without it the route is unknown. */
    readonly cwd?: string | undefined;
  }) => Effect.Effect<UsageVerdict>;
}>("t3/usage/ThreadUsageCheck", {
  defaultValue: () => ({
    changes: Stream.never,
    refreshCodexCreditPolicies: Effect.void,
    check: () => Effect.succeed({ status: "unknown" }),
  }),
}) {}

function verdict(
  provider: ServerProvider,
  model: string,
  limits: ServerProviderUsageLimits | undefined,
  now: number,
  after: number,
  planOnly: boolean,
): UsageVerdict {
  if (limits === undefined || limits.unavailable || limits.needsUsageAccess)
    return { status: "unknown" };
  const fresh = Date.parse(limits.checkedAt) >= after;
  const windows = limits.windows.filter((window) => claudeWindowApplies(window, model));
  const scopedLimits = { ...limits, windows };
  const credits = limits.usageCredits;
  const hasPaidFallback =
    !planOnly &&
    (credits?.hasCredits ||
      credits?.unlimited ||
      limits.windows.some((window) => window.id === "monthly_spend" && window.usedPercent < 100));
  if (windows.length === 0 || !fresh) return { status: "unknown" };
  // Stale full bars may have reset, but only a new reading proves quota is available.
  if (exhaustedUsageWindow({ ...provider, usageLimits: scopedLimits }, now, model) === undefined) {
    return {
      status: windows.some((window) => window.usedPercent >= 100) ? "unknown" : "available",
    };
  }
  if (hasPaidFallback) return { status: "available" };
  const reset = accountResetAtMs(provider.driver, { ...limits, windows }, model, now);
  return {
    status: "limited",
    resetAt: reset === null ? null : DateTime.formatIso(DateTime.makeUnsafe(reset)),
  };
}

// Half the interval at which held runs look.
const FRESH_PLAN_SHARED_MS = 30_000;

export const layer = Layer.effect(
  ThreadUsageCheck,
  Effect.gen(function* () {
    const providers = yield* ProviderRegistry.ProviderRegistry;
    const sources = yield* UsageLimitSources.UsageLimitSources;
    const launchRoutes = yield* CodexLaunchRoutes;
    const changes = Stream.merge(
      providers.streamChanges.pipe(
        Stream.map((items) =>
          JSON.stringify(items.flatMap((p) => (p.driver === "claudeAgent" ? [p.usageLimits] : []))),
        ),
        Stream.changes,
      ),
      sources.streamChanges.pipe(
        Stream.map((items) =>
          JSON.stringify(
            items.flatMap((hub) =>
              hub.accounts
                .filter((account) => account.driver === "claudeAgent")
                .map((account) => account.usageLimits),
            ),
          ),
        ),
        Stream.changes,
      ),
    ).pipe(Stream.map(() => undefined));
    const codexChanges = sources.streamChanges.pipe(
      Stream.map((items) =>
        JSON.stringify(
          items.map((hub) => [hub.id, hub.codexCreditPolicy?.revision, codexHubRouteIdentity(hub)]),
        ),
      ),
      Stream.changes,
      Stream.map(() => undefined),
    );
    const scope = yield* Effect.scope;
    const readFreshPlan = Effect.gen(function* () {
      const hubs = (yield* sources.current).filter(
        (hub) =>
          hub.kind === "cliproxy" && hub.accounts.some((account) => account.driver === "codex"),
      );
      const fresh = yield* Effect.forEach(
        hubs,
        Effect.fnUntraced(function* ({ id }) {
          const hub = yield* sources.hub(id);
          if (hub === null) return false;
          const pick = yield* sources
            .nextPick(hub, { provider: "codex" })
            .pipe(Effect.timeoutOption("3 seconds"));
          const now = yield* Clock.currentTimeMillis;
          const quota = pick._tag === "Some" ? pick.value?.codexQuota : undefined;
          return quota?.protected === true && freshDelegateWindows(quota.fresh_windows, 0, now);
        }),
        { concurrency: "unbounded" },
      );
      return fresh.includes(true);
    });
    let freshPlan: { at: number; read: Fiber.Fiber<boolean> } | undefined;
    return {
      routerPolicy: { sources },
      changes,
      codexChanges,
      codexSourcesReady: sources.firstRefreshDone,
      refreshCodexCreditPolicies: sources.refreshCodexCreditPolicies,
      freshCodexPlan: Effect.fn("ThreadUsageCheck.freshCodexPlan")(function* (instanceId) {
        const provider = (yield* providers.getProviders).find((p) => p.instanceId === instanceId);
        if (provider?.driver !== "codex") return false;
        const now = yield* Clock.currentTimeMillis;
        // In the layer's scope, so a run that starts meanwhile does not end the others' read.
        if (!freshPlan || now - freshPlan.at >= FRESH_PLAN_SHARED_MS)
          freshPlan = { at: now, read: yield* Effect.forkIn(readFreshPlan, scope) };
        return yield* Fiber.join(freshPlan.read);
      }),
      check: Effect.fn("ThreadUsageCheck.check")(function* (input) {
        const { instanceId, model } = input.modelSelection;
        const getProvider = providers.getProviders.pipe(
          Effect.map((items) => items.find((item) => item.instanceId === instanceId)),
        );
        const provider = yield* getProvider;
        if (!provider || (provider.driver !== "codex" && provider.driver !== "claudeAgent"))
          return { status: "unknown" } as const;
        const savedChoice = threadAccountChoiceFor(input.accountChoice, instanceId);
        const planOnly = input.planUsageOnly === true && input.allowCodexCredits !== true;
        if (provider.driver === "codex") {
          const funding = planOnly ? ("plan-only" as const) : ("credit-enabled" as const);
          const common = { instanceId, model, funding };
          // Unregistered instances (managed Codex) and failed reads have no known route.
          const config =
            input.cwd === undefined ? undefined : yield* launchRoutes.read(instanceId, input.cwd);
          if (config == null)
            return { status: "unknown", ...(config === null ? { config } : {}) } as const;
          const baseUrl = codexRouteBaseUrl(config);
          if (baseUrl === undefined) return { status: "unknown", config, route: "other" } as const;
          const openAi = baseUrl === null || isNativeOpenAi(baseUrl);
          const routingProvider = {
            ...provider,
            auth: { ...provider.auth, endpoint: openAi ? undefined : normalizeBaseUrl(baseUrl) },
          };
          const hubs = instanceHubs(routingProvider, yield* sources.current).filter(
            (hub) => hub.kind === "cliproxy",
          );
          const choice = hubs.some((hub) => hub.id === savedChoice?.sourceId) ? savedChoice : null;
          const possible = hubs.filter((hub) => !choice || hub.id === choice.sourceId);
          const source = possible.length === 1 ? possible[0] : undefined;
          if (source) {
            const rename = yield* sources.routerAlias(source.id);
            const pin = choice ? rename(choice.account) : undefined;
            const defaultProtection = source.codexCreditPolicy?.enabled;
            const allowCredits = input.allowCodexCredits === true;
            const retry = input.retry === true;
            const hub = yield* sources.hub(source.id);
            const sourceIdentity = hubSourceIdentity(
              source.id,
              source.endpoint ?? source.origin ?? source.id,
              hub,
              codexHubRouteIdentity(source),
            );
            const pick =
              hub === null
                ? null
                : yield* sources
                    .nextPick(hub, {
                      provider: "codex",
                      ...(input.recoverAfter === undefined
                        ? {}
                        : { recoverAfter: input.recoverAfter }),
                      model,
                      ...(pin ? { account: pin } : {}),
                      ...(input.nativeSession ? { session: input.nativeSession } : {}),
                      ...(input.worker && hubs.length === 1 ? { worker: true } : {}),
                      ...(input.coordinator && hubs.length === 1 ? { coordinator: true } : {}),
                      codexAdmission: {
                        planOnly,
                        allowCredits,
                        defaultProtection: defaultProtection === true,
                        retry,
                      },
                    })
                    .pipe(
                      Effect.timeoutOption("3 seconds"),
                      Effect.map((value) => (value._tag === "Some" ? value.value : null)),
                    );
            const preview = pick?.codexAdmission;
            const context = {
              ...common,
              route: "hub" as const,
              // Hub holds match on route and source identity; the generation only labels evidence.
              generation: preview?.generation ?? "unverified",
              sourceId: source.id,
              ...(pin ? { pin } : {}),
              ...(sourceIdentity ? { sourceIdentity } : {}),
              ...(input.nativeSession ? { session: input.nativeSession } : {}),
              ...(retry ? { retry: true as const } : {}),
              ...(allowCredits ? { grant: true as const } : {}),
              ...(defaultProtection !== undefined ? { defaultProtection } : {}),
            };
            const routed = { config, route: "hub" as const, nativeRoute: false, context };
            const eligible = hubRoutes([source], provider.driver, model);
            const accounts = source.accounts.filter(
              (account) => account.driver === "codex" && eligible(account),
            );
            if (
              pick?.recovered &&
              sourceIdentity &&
              accounts.some((account) => account.routerAlias === pick.recovered)
            )
              return { ...routed, status: "available", recovered: pick.recovered } as const;
            const now = yield* Clock.currentTimeMillis;
            const expiresAt = preview?.expires_at;
            const expired = expiresAt !== undefined && now >= Date.parse(expiresAt);
            if (
              input.recoverAfter !== undefined &&
              allowCredits &&
              sourceIdentity &&
              (preview?.state !== "limited" || expired) &&
              creditsCoverLaunch(
                accounts.filter(
                  (account) =>
                    (!pin ||
                      account.email === pin ||
                      (account.routerAlias !== undefined && rename(account.routerAlias) === pin)) &&
                    (account.subscriptionEndsAt === undefined ||
                      Date.parse(account.subscriptionEndsAt) > now),
                ),
                now,
              )
            )
              return { ...routed, status: "available", recovered: "credits" } as const;
            if (!preview || preview.state === "unknown" || expired)
              return { ...routed, status: "unknown" } as const;
            // A limit needs its deadline; an available preview may omit one.
            if (preview.state === "available")
              return {
                ...routed,
                status: "available",
                ...(expiresAt === undefined ? {} : { expiresAt }),
              } as const;
            if (expiresAt === undefined) return { ...routed, status: "unknown" } as const;
            // Only an explicit fresh check for held work asks for this. Never
            // turn the admission expiry or a forecast into a reset time.
            const quota = input.switchAdvisory && input.refresh ? pick?.codexQuota : undefined;
            const resetMs = Date.parse(quota?.reset_at ?? "");
            const validUntil = Math.min(Date.parse(expiresAt), Date.parse(quota?.expires_at ?? ""));
            const advisory =
              quota?.state === "limited" &&
              quota.protected &&
              !quota.hold_for_expectation &&
              !quota.expected_at &&
              pick?.blocked &&
              !pin &&
              !choice &&
              planOnly &&
              !allowCredits &&
              hubs.length === 1 &&
              (!pick.resetsAt || Date.parse(pick.resetsAt) === resetMs) &&
              (!quota.account || !pick.account || quota.account === pick.account) &&
              resetMs > now &&
              validUntil > now
                ? {
                    checkedAt: now,
                    expiresAt: validUntil,
                    retry: resetMs,
                    coordinator: input.coordinator === true,
                    worker: input.worker === true,
                  }
                : undefined;
            return {
              ...routed,
              status: "limited",
              ...(advisory ? { switchAdvisory: advisory } : {}),
              resetAt: expiresAt,
              evidenceExpiresAt: expiresAt,
            } as const;
          }
          if (!openAi || hubs.length > 0)
            return { status: "unknown", config, route: openAi ? "native" : "other" } as const;
          // T3 judges no quota here: Codex itself refuses, and the turn fails like upstream's. The
          // fixed generation keeps a hold made on such a refusal, and matches no older evidence.
          return {
            status: "unknown",
            config,
            route: "native",
            nativeRoute: true,
            context: { ...common, route: "native", generation: "direct" },
          } as const;
        }
        const getHubs = sources.current.pipe(
          Effect.map((items) =>
            instanceHubs(provider, items).filter((hub) => hub.kind === "cliproxy"),
          ),
        );
        const initialHubs = yield* getHubs;
        const hubBacked =
          initialHubs.length > 0 ||
          provider.auth.type === "customEndpoint" ||
          provider.usageLimits?.unavailable?.reason === "unsupported";
        if (!hubBacked && provider.auth.type === "apiKey") return { status: "unknown" } as const;
        const startedAt = yield* Clock.currentTimeMillis;
        if (input.refresh) {
          if (hubBacked && initialHubs.length === 0) return { status: "unknown" } as const;
          const refreshed = yield* (
            hubBacked ? sources.refresh : providers.refreshUsageLimits(instanceId)
          ).pipe(Effect.timeoutOption("8 seconds"));
          if (refreshed._tag === "None") return { status: "unknown" } as const;
        }
        const hubs = hubBacked ? yield* getHubs : [];
        const choice = hubs.some((hub) => hub.id === savedChoice?.sourceId) ? savedChoice : null;
        const now = yield* Clock.currentTimeMillis;
        const after = input.refresh ? startedAt : (input.after ?? 0);
        const read = (limits: ServerProviderUsageLimits | undefined) =>
          verdict(provider, model, limits, now, after, planOnly);
        if (!hubBacked) return read((yield* getProvider)?.usageLimits);
        const routes = hubRoutes(hubs, provider.driver, model);
        // Only an explicit shadow check previews the exact warm route. Keep this
        // separate from ordinary admission, which may aggregate unbound accounts.
        if (input.switchAdvisory && input.refresh) {
          const unknown = { status: "unknown" } as const;
          const hub = instanceAccountHub(provider, hubs);
          if (
            !hub ||
            initialHubs.length !== 1 ||
            initialHubs[0]?.id !== hub.id ||
            hub.error ||
            hub.unreadProviders?.length ||
            !planOnly ||
            input.accountChoice ||
            !input.nativeSession ||
            provider.auth.status !== "authenticated"
          )
            return unknown;
          const config = yield* sources.hub(hub.id);
          if (!config) return unknown;
          const pick = yield* sources
            .nextPick(config, {
              provider: "claude",
              model,
              session: input.nativeSession,
              keepWarm: true,
              ...(input.worker ? { worker: true } : {}),
              ...(input.coordinator ? { coordinator: true } : {}),
            })
            .pipe(
              Effect.timeoutOption("3 seconds"),
              Effect.map((result) => (result._tag === "None" ? null : result.value)),
            );
          if (
            !pick?.blocked ||
            pick.basis !== "earliest" ||
            !pick.account ||
            pick.owner ||
            !pick.resetsAt
          )
            return unknown;
          const matches = hub.accounts.filter(
            (account) => account.driver === "claudeAgent" && account.routerAlias === pick.account,
          );
          const account = matches[0];
          if (!account || matches.length !== 1 || !routes(account) || account.subscriptionLapsed)
            return unknown;
          const limits = account.usageLimits;
          const checkedAt = Date.parse(limits.checkedAt);
          const retry = Date.parse(pick.resetsAt);
          const observed = yield* Clock.currentTimeMillis;
          const expiresAt = Math.min(checkedAt + 60_000, retry);
          const result = verdict(provider, model, limits, observed, startedAt, true);
          if (
            result.status !== "limited" ||
            !result.resetAt ||
            Date.parse(result.resetAt) !== retry ||
            !(startedAt <= checkedAt && checkedAt <= observed && observed < expiresAt) ||
            limits.spendControlReached ||
            (account.subscriptionEndsAt && !(Date.parse(account.subscriptionEndsAt) > retry))
          )
            return unknown;
          // Model-only windows can also produce a limited verdict. Require the
          // account-wide subscription itself to explain the router's retry.
          const plan = limits.windows.filter(
            (window) =>
              (window.id === "five_hour" || window.id === "seven_day") &&
              !window.modelIds &&
              !window.providerIds,
          );
          if (
            plan.length === 0 ||
            new Set(plan.map((window) => window.id)).size !== plan.length ||
            !plan.some(
              (window) =>
                window.usedPercent === 100 &&
                !window.overageAllowed &&
                Date.parse(window.resetsAt ?? "") === retry,
            )
          )
            return unknown;
          return {
            ...result,
            claudeSwitchAdvisory: {
              instanceId,
              model,
              nativeSession: input.nativeSession,
              sourceId: hub.id,
              accountId: account.id,
              checkedAt,
              expiresAt,
              retry,
              coordinator: input.coordinator === true,
              worker: input.worker === true,
            },
          } as const;
        }
        let bindingUnknown = false;
        const selected = (yield* Effect.forEach(
          hubs,
          Effect.fnUntraced(function* (hub) {
            if (choice && hub.id !== choice.sourceId) return [];
            const candidates = hub.accounts.filter(
              (account) =>
                account.driver === provider.driver &&
                routes(account) &&
                (account.subscriptionEndsAt === undefined ||
                  Date.parse(account.subscriptionEndsAt) > now),
            );
            if (
              candidates.length === 0 ||
              (candidates.length === 1 && !choice && input.nativeSession === undefined)
            ) {
              return candidates.map((account) => ({ account, sourceId: hub.id }));
            }
            const rename = yield* sources.routerAlias(hub.id);
            let bound = choice ? rename(choice.account) : null;
            if (bound === null) {
              const config = yield* sources.hub(hub.id);
              const pick =
                config === null
                  ? null
                  : yield* sources
                      .nextPick(config, {
                        provider: "claude",
                        model,
                        ...(input.nativeSession === undefined
                          ? {}
                          : { session: input.nativeSession }),
                        ...(input.worker && instanceAccountHub(provider, hubs)?.id === hub.id
                          ? { worker: true }
                          : {}),
                        ...(input.coordinator && instanceAccountHub(provider, hubs)?.id === hub.id
                          ? { coordinator: true }
                          : {}),
                      })
                      .pipe(
                        Effect.timeoutOption("3 seconds"),
                        Effect.map((result) => (result._tag === "None" ? null : result.value)),
                      );
              if (pick === null) bindingUnknown = true;
              bound =
                pick?.owner ??
                (pick?.basis === "pinned" ||
                pick?.basis === "steered" ||
                pick?.basis === "conversation"
                  ? pick.account
                  : null);
            }
            const matched =
              bound === null
                ? candidates
                : candidates.filter(
                    (account) =>
                      (account.routerAlias !== undefined &&
                        rename(account.routerAlias) === bound) ||
                      account.email === bound,
                  );
            return matched.map((account) => ({ account, sourceId: hub.id }));
          }),
        )).flat();
        if (bindingUnknown && input.nativeSession !== undefined) {
          return { status: "unknown" } as const;
        }
        const verdicts = selected.map(({ account }) => read(account.usageLimits));
        if (verdicts.some((entry) => entry.status === "available")) {
          return {
            status:
              bindingUnknown && !verdicts.every((entry) => entry.status === "available")
                ? "unknown"
                : "available",
          } as const;
        }
        if (
          verdicts.length === 0 ||
          verdicts.some((entry) => entry.status === "unknown") ||
          (!choice && hubs.some((hub) => hub.error || hub.unreadProviders?.length))
        ) {
          return { status: "unknown" } as const;
        }
        const resetAt =
          verdicts
            .flatMap((entry) =>
              entry.status === "limited" && entry.resetAt !== null ? [entry.resetAt] : [],
            )
            .sort()[0] ?? null;
        const evidenceExpiry = verdicts
          .flatMap((entry) =>
            entry.status === "limited" && entry.evidenceExpiresAt !== undefined
              ? [entry.evidenceExpiresAt]
              : [],
          )
          .sort()[0];
        return {
          status: "limited",
          resetAt,
          ...(evidenceExpiry === undefined
            ? {}
            : {
                evidenceExpiresAt:
                  resetAt !== null && resetAt < evidenceExpiry ? resetAt : evidenceExpiry,
              }),
        } as const;
      }),
    };
  }),
);
