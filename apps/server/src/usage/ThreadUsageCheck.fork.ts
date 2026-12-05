import {
  LEGACY_CODEX_ROUTER_EXHAUSTION_MODE,
  claudeWindowApplies,
  threadAccountChoiceFor,
  type ModelSelection,
  type CodexExhaustionMode,
  type ServerProvider,
  type ServerProviderUsageLimits,
  type ServerProviderUsageWindow,
  type ThreadAccountChoice,
} from "@t3tools/contracts";
import { exhaustedUsageWindow, hubRoutes } from "@t3tools/shared/usageLimits";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as Settings from "../serverSettings.ts";
import * as UsageLimitSources from "./UsageLimitSources.ts";
import { accountResetAtMs } from "./usageResetSnooze.fork.ts";

type UsageVerdict =
  | { readonly status: "unknown" | "available" }
  | {
      readonly status: "limited";
      readonly resetAt: string | null;
      readonly expectation?: { readonly at: string; readonly expiresAt: string };
    };

// CodexResets uses the same sample gap and allowance for reset timestamp drift.
const CREDIT_READING_MAX_GAP_MS = 120_000;
const RESET_TOLERANCE_MS = 60_000;
const MAX_CREDIT_WINDOWS = 2_000;

type CreditReading = {
  readonly checkedAt: number;
  readonly planType: string;
  readonly resetsAt: number;
  readonly balance: number | undefined;
  readonly credits: ServerProviderUsageLimits["usageCredits"];
  readonly draining: boolean;
};

function checkCreditWindow(
  readings: Map<string, CreditReading>,
  key: string,
  window: ServerProviderUsageWindow,
  limits: ServerProviderUsageLimits,
  planType: string,
  now: number,
): boolean {
  const resetsAt = Date.parse(window.resetsAt ?? "");
  if (!Number.isFinite(resetsAt) || resetsAt <= now) {
    readings.delete(key);
    return false;
  }
  const checkedAt = Date.parse(limits.checkedAt);
  const previous = readings.get(key);
  const full = window.usedPercent >= 100;
  const sameWindow =
    previous !== undefined &&
    previous.planType === planType &&
    previous.resetsAt > now &&
    Math.abs(previous.resetsAt - resetsAt) <= RESET_TOLERANCE_MS;
  if (previous && checkedAt <= previous.checkedAt) {
    return sameWindow && full && previous.draining;
  }
  if (previous && sameWindow && full && previous.credits === limits.usageCredits) {
    return previous.draining;
  }
  const balance = limits.usageCredits?.balance;
  const draining =
    previous !== undefined &&
    full &&
    sameWindow &&
    checkedAt - previous.checkedAt <= CREDIT_READING_MAX_GAP_MS &&
    previous.balance !== undefined &&
    balance !== undefined &&
    balance < previous.balance;
  readings.delete(key);
  readings.set(key, {
    checkedAt,
    planType,
    resetsAt,
    balance,
    credits: limits.usageCredits,
    draining,
  });
  if (readings.size > MAX_CREDIT_WINDOWS) {
    const oldest = readings.keys().next();
    if (!oldest.done) readings.delete(oldest.value);
  }
  return draining;
}

function codexDrainingWindows(
  readings: Map<string, CreditReading>,
  account: string | undefined,
  limits: ServerProviderUsageLimits,
  now: number,
) {
  const { planType } = limits;
  if (account === undefined || planType === undefined) return [];
  return limits.windows.filter(
    (window) =>
      (window.kind === "session" || window.kind === "weekly") &&
      checkCreditWindow(
        readings,
        JSON.stringify([account, window.kind, window.id]),
        window,
        limits,
        planType,
        now,
      ),
  );
}

const hubCreditKey = (sourceId: string, accountId: string) =>
  JSON.stringify(["hub", sourceId, accountId]);

export class ThreadUsageCheck extends Context.Reference<{
  readonly changes: Stream.Stream<void>;
  readonly codexChanges?: Stream.Stream<void>;
  readonly refreshCodexCreditPolicies: Effect.Effect<void>;
  readonly check: (input: {
    readonly modelSelection: ModelSelection;
    readonly accountChoice?: ThreadAccountChoice | null | undefined;
    readonly planUsageOnly?: boolean | undefined;
    readonly allowCodexCredits?: boolean | undefined;
    readonly nativeSession?: string | undefined;
    readonly after?: number | undefined;
    readonly refresh?: boolean | undefined;
    readonly retainCodexExhaustion?: boolean | undefined;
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
  retainCodexExhaustion: boolean,
  codexMode: CodexExhaustionMode,
  codexDraining: (limits: ServerProviderUsageLimits) => ReadonlyArray<ServerProviderUsageWindow>,
): UsageVerdict {
  if (
    limits === undefined ||
    limits.unavailable ||
    limits.needsUsageAccess ||
    (Date.parse(limits.checkedAt) < after && !retainCodexExhaustion)
  )
    return { status: "unknown" };
  const windows = limits.windows.filter((window) => {
    if (provider.driver === "claudeAgent") return claudeWindowApplies(window, model);
    return (
      window.id !== "individual" &&
      (window.modelIds === undefined || window.modelIds.includes(model))
    );
  });
  const scopedLimits = { ...limits, windows };
  const block = exhaustedUsageWindow({ ...provider, usageLimits: scopedLimits }, now, model);
  if (provider.driver === "codex" && planOnly) {
    const weeklyReset = windows.some(
      (window) =>
        window.kind === "weekly" &&
        window.usedPercent >= 100 &&
        window.resetsAt !== undefined &&
        Date.parse(window.resetsAt) <= now,
    );
    const draining = codexDraining(scopedLimits);
    const flagged =
      codexMode === "drain" &&
      limits.rateLimitReached === true &&
      block !== undefined &&
      !weeklyReset;
    const fullWindows =
      codexMode === "full"
        ? windows.filter((window) => window.kind === "session" || window.kind === "weekly")
        : [];
    const full =
      exhaustedUsageWindow(
        { ...provider, usageLimits: { ...scopedLimits, windows: fullWindows } },
        now,
        model,
      ) !== undefined;
    if (full || flagged || (codexMode === "drain" && draining.length > 0)) {
      const reset = accountResetAtMs(
        provider.driver,
        flagged ? scopedLimits : { ...scopedLimits, windows: full ? fullWindows : draining },
        model,
        now,
      );
      return {
        status: "limited",
        resetAt: reset === null ? null : DateTime.formatIso(DateTime.makeUnsafe(reset)),
      };
    }
    return windows.length === 0 || Date.parse(limits.checkedAt) < after
      ? { status: "unknown" }
      : { status: "available" };
  }
  if (windows.length === 0) return { status: "unknown" };
  // Stale full bars may have reset, but only a new reading proves quota is available.
  const hasFullWindow = windows.some((w) => w.usedPercent >= 100);
  if (block === undefined && !(retainCodexExhaustion && hasFullWindow)) {
    return windows.some((w) => w.usedPercent >= 100)
      ? { status: "unknown" }
      : { status: Date.parse(limits.checkedAt) < after ? "unknown" : "available" };
  }
  if (
    !planOnly &&
    (limits.usageCredits?.hasCredits ||
      limits.usageCredits?.unlimited ||
      limits.windows.some((window) => window.id === "monthly_spend" && window.usedPercent < 100))
  ) {
    return { status: "available" };
  }
  const reset = accountResetAtMs(provider.driver, { ...limits, windows }, model, now);
  return {
    status: "limited",
    resetAt: reset === null ? null : DateTime.formatIso(DateTime.makeUnsafe(reset)),
  };
}

export const layer = Layer.effect(
  ThreadUsageCheck,
  Effect.gen(function* () {
    const providers = yield* ProviderRegistry.ProviderRegistry;
    const sources = yield* UsageLimitSources.UsageLimitSources;
    const settings = yield* Settings.ServerSettingsService;
    // A restart has no prior sample. A full bar alone still allows the first turn.
    const codexCreditReadings = new Map<string, CreditReading>();
    const changes = Stream.merge(
      providers.streamChanges.pipe(
        Stream.map((items) =>
          JSON.stringify(
            items.flatMap((p) =>
              p.driver === "codex" || p.driver === "claudeAgent" ? [p.usageLimits] : [],
            ),
          ),
        ),
        Stream.changes,
      ),
      sources.streamChanges.pipe(
        Stream.map((items) =>
          JSON.stringify(
            items.flatMap((hub) => hub.accounts.map((account) => account.usageLimits)),
          ),
        ),
        Stream.changes,
      ),
    ).pipe(Stream.map(() => undefined));
    const codexWindows = (limits: ServerProviderUsageLimits | undefined) => ({
      windows: limits?.windows,
      unavailable: limits?.unavailable,
      usageCredits: limits?.usageCredits,
      planType: limits?.planType,
      rateLimitReached: limits?.rateLimitReached,
    });
    const codexChanges = Stream.merge(
      providers.streamChanges.pipe(
        Stream.map((items) =>
          JSON.stringify(
            items
              .filter((provider) => provider.driver === "codex")
              .map((provider) => [provider.instanceId, codexWindows(provider.usageLimits)]),
          ),
        ),
        Stream.changes,
      ),
      sources.streamChanges.pipe(
        Stream.map((items) =>
          JSON.stringify(
            items.flatMap((hub) => [
              hub.codexCreditPolicy?.revision,
              ...hub.accounts
                .filter((account) => account.driver === "codex")
                .map((account) => [hub.id, account.id, codexWindows(account.usageLimits)]),
            ]),
          ),
        ),
        Stream.changes,
      ),
    ).pipe(Stream.map(() => undefined));
    return {
      changes,
      codexChanges: Stream.merge(
        codexChanges,
        settings.streamChanges.pipe(
          Stream.map((settings) => settings.codexExhaustionMode),
          Stream.changes,
          Stream.map(() => undefined),
        ),
      ),
      refreshCodexCreditPolicies: sources.refreshCodexCreditPolicies,
      check: Effect.fn("ThreadUsageCheck.check")(function* (input) {
        const { instanceId, model } = input.modelSelection;
        const getProvider = providers.getProviders.pipe(
          Effect.map((items) => items.find((item) => item.instanceId === instanceId)),
        );
        const provider = yield* getProvider;
        if (!provider || (provider.driver !== "codex" && provider.driver !== "claudeAgent"))
          return { status: "unknown" } as const;
        const endpoint = provider.auth.endpoint;
        const getHubs = sources.current.pipe(
          Effect.map((items) =>
            items.filter(
              (hub) => hub.kind === "cliproxy" && endpoint !== undefined && hub.origin === endpoint,
            ),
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
        const choice = threadAccountChoiceFor(input.accountChoice, instanceId);
        const routerProtected =
          provider.driver === "codex" &&
          !input.allowCodexCredits &&
          hubs.some(
            (hub) =>
              (choice === undefined || choice === null || hub.id === choice.sourceId) &&
              hub.codexCreditPolicy?.enabled === true,
          );
        const planOnly = input.planUsageOnly === true || routerProtected;
        const now = yield* Clock.currentTimeMillis;
        const after = input.refresh ? startedAt : (input.after ?? 0);
        const nativeAccount = (record: ServerProvider) =>
          record.auth.email || record.auth.workspaceId
            ? JSON.stringify([
                "native",
                instanceId,
                record.auth.email?.toLowerCase(),
                record.auth.workspaceId,
              ])
            : undefined;
        const read = (
          limits: ServerProviderUsageLimits | undefined,
          account?: string,
          codexMode: CodexExhaustionMode = LEGACY_CODEX_ROUTER_EXHAUSTION_MODE,
        ) =>
          verdict(
            provider,
            model,
            limits,
            now,
            after,
            planOnly,
            provider.driver === "codex" &&
              (input.retainCodexExhaustion === true || routerProtected),
            codexMode,
            (current) => codexDrainingWindows(codexCreditReadings, account, current, now),
          );
        if (!hubBacked) {
          const current = yield* getProvider;
          if (
            provider.driver === "codex" &&
            planOnly &&
            input.refresh &&
            provider.usageLimits &&
            !provider.usageLimits.unavailable &&
            !provider.usageLimits.needsUsageAccess
          ) {
            codexDrainingWindows(
              codexCreditReadings,
              nativeAccount(provider),
              provider.usageLimits,
              now,
            );
          }
          if (current === undefined) return { status: "unknown" } as const;
          if (provider.driver !== "codex" || !planOnly) return read(current.usageLimits);
          const config = yield* settings.getSettings.pipe(
            Effect.catch((error) =>
              Effect.logWarning("Could not read Codex exhaustion mode", error).pipe(
                Effect.as(undefined),
              ),
            ),
          );
          return config === undefined
            ? ({ status: "unknown" } as const)
            : read(current.usageLimits, nativeAccount(current), config.codexExhaustionMode);
        }
        if (provider.driver === "codex" && planOnly && !input.allowCodexCredits) {
          const possible = hubs.filter(
            (hub) => hub.codexCreditPolicy !== undefined && (!choice || hub.id === choice.sourceId),
          );
          const source = possible.length === 1 ? possible[0] : undefined;
          if (
            source !== undefined &&
            (input.refresh || (source.codexCreditPolicy?.expected_resets.length ?? 0) > 0)
          ) {
            const config = yield* sources.hub(source.id);
            if (config !== null) {
              const rename = yield* sources.routerAlias(source.id);
              const pick = yield* sources
                .nextPick(config, {
                  provider: "codex",
                  model,
                  ...(choice ? { account: rename(choice.account) } : {}),
                  ...(input.nativeSession === undefined ? {} : { session: input.nativeSession }),
                })
                .pipe(
                  Effect.timeoutOption("3 seconds"),
                  Effect.map((value) => (value._tag === "Some" ? value.value : null)),
                );
              const quota = pick?.codexQuota;
              if (quota?.state === "limited") {
                return {
                  status: "limited",
                  resetAt: quota.reset_at ?? null,
                  ...(quota.hold_for_expectation && quota.expected_at && quota.expires_at
                    ? { expectation: { at: quota.expected_at, expiresAt: quota.expires_at } }
                    : {}),
                } as const;
              }
              if (quota?.state === "available") return { status: "available" } as const;
              if (quota?.state === "unknown") return { status: "unknown" } as const;
            }
          }
        }
        const routes = hubRoutes(hubs, provider.driver, model);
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
                        provider: provider.driver === "codex" ? "codex" : "claude",
                        model,
                        ...(input.nativeSession === undefined
                          ? {}
                          : { session: input.nativeSession }),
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
        const verdicts = yield* Effect.forEach(
          selected,
          Effect.fnUntraced(function* ({ account, sourceId }) {
            const key = hubCreditKey(sourceId, account.id);
            const previous =
              input.refresh && planOnly && provider.driver === "codex"
                ? initialHubs
                    .find((hub) => hub.id === sourceId)
                    ?.accounts.find((entry) => entry.id === account.id)?.usageLimits
                : undefined;
            if (previous && !previous.unavailable && !previous.needsUsageAccess) {
              codexDrainingWindows(codexCreditReadings, key, previous, now);
            }
            const effectiveModes = hubs.find((hub) => hub.id === sourceId)?.codexCreditPolicy
              ?.effective_modes;
            const alias = account.routerAlias;
            const mode =
              effectiveModes && alias
                ? effectiveModes[(yield* sources.routerAlias(sourceId))(alias)]
                : undefined;
            return read(account.usageLimits, key, mode);
          }),
        );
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
        return { status: "limited", resetAt } as const;
      }),
    };
  }),
);
