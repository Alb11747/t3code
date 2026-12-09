/**
 * Fork: one provider order for every usage surface (limits, charts, filters, routing), so they
 * cannot drift apart. These drivers lead in this order; every other provider keeps the order the
 * surface already had (upstream's), because the sorts here are stable.
 */
import { type EnvironmentId, ProviderDriverKind, type ServerProvider } from "@t3tools/contracts";

import type { LimitPool, LimitPresentations } from "./usageLimits.ts";

type Driver = ServerProvider["driver"];

export const USAGE_DRIVER_PRIORITY: readonly string[] = ["codex", "claudeAgent", "antigravity"];

export function usageDriverRank(driver: string): number {
  const rank = USAGE_DRIVER_PRIORITY.indexOf(driver);
  return rank < 0 ? USAGE_DRIVER_PRIORITY.length : rank;
}

export function orderByUsageDriver<T>(
  items: readonly T[],
  driverOf: (item: T) => string | null,
): T[] {
  const rank = (item: T) => {
    const driver = driverOf(item);
    return driver === null ? USAGE_DRIVER_PRIORITY.length : usageDriverRank(driver);
  };
  return [...items].sort((left, right) => rank(left) - rank(right));
}

/**
 * Which reading the Limits page shows for Antigravity when both exist: the quota router's HTTP
 * quota source ("router") or the provider's own `agy usage` pool ("provider"). They read the same
 * account, so showing both duplicated it. Flip this to show the other one instead. The hide
 * spans all selected environments, so it assumes a single Antigravity account.
 */
export const ANTIGRAVITY_LIMITS_FROM: "router" | "provider" = "router";

type QuotaSource = {
  readonly environmentId: EnvironmentId;
  readonly quotaAccounts?:
    | ReadonlyArray<{
        readonly providerInstanceId?: string | undefined;
        readonly windows: ReadonlyArray<unknown>;
      }>
    | undefined;
};

/** The driver an HTTP quota source reports for, from its accounts' provider instance. */
export function quotaSourceDriver(
  source: QuotaSource,
  presentations: LimitPresentations,
): Driver | null {
  const providers = presentations.get(source.environmentId)?.serverConfig?.providers ?? [];
  const drivers = new Set(
    (source.quotaAccounts ?? []).map(({ providerInstanceId }) => {
      if (!providerInstanceId) return null;
      const provider = providers.find((entry) => entry.instanceId === providerInstanceId);
      // The quota router names Antigravity's default instance even where it is not configured.
      if (provider) return provider.driver;
      return providerInstanceId === "antigravity" ? ProviderDriverKind.make("antigravity") : null;
    }),
  );
  // A source counts as one provider's only when every account resolves to that provider.
  return drivers.size === 1 ? ([...drivers][0] ?? null) : null;
}

/**
 * Orders the Limits page: pools and provider-tied quota sources share one priority order, and
 * Antigravity shows from one reading only. Quota sources tied to no single provider stay apart.
 */
export function arrangeUsageLimits<Source extends QuotaSource>(
  pools: readonly LimitPool[],
  quotaSources: readonly Source[],
  presentations: LimitPresentations,
) {
  const tied = quotaSources.map((source) => ({
    source,
    driver: quotaSourceDriver(source, presentations),
  }));
  // A router card with no readings yet must not hide the provider's own reading.
  const hasRouterAntigravity = tied.some(
    ({ source, driver }) =>
      driver === "antigravity" &&
      (source.quotaAccounts ?? []).some(({ windows }) => windows.length > 0),
  );
  const hasProviderAntigravity = pools.some(({ driver }) => driver === "antigravity");
  const shown = (driver: Driver | null, from: typeof ANTIGRAVITY_LIMITS_FROM) =>
    driver !== "antigravity" ||
    ANTIGRAVITY_LIMITS_FROM === from ||
    !(from === "router" ? hasProviderAntigravity : hasRouterAntigravity);
  return {
    pools: orderByUsageDriver(
      pools.filter(({ driver }) => shown(driver, "provider")),
      ({ driver }) => driver,
    ),
    providerQuotaSources: orderByUsageDriver(
      tied.flatMap(({ source, driver }) =>
        driver !== null && shown(driver, "router") ? [{ source, driver }] : [],
      ),
      ({ driver }) => driver,
    ),
    otherQuotaSources: tied.filter(({ driver }) => driver === null).map(({ source }) => source),
  };
}
