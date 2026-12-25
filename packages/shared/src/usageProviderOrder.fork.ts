/**
 * Fork: one provider order for every usage surface (limits, charts, filters, routing), so they
 * cannot drift apart. These drivers lead in this order; every other provider keeps the order the
 * surface already had (upstream's), because the sorts here are stable.
 */
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";

import type { LimitPool, LimitPresentations } from "./usageLimits.ts";

type Driver = ServerProvider["driver"];

const USAGE_DRIVER_PRIORITY: readonly string[] = ["codex", "claudeAgent", "antigravity"];

function usageDriverRank(driver: string): number {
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
 * Antigravity's Limits card: the provider's polled `agy usage` pool, or the quota router's copy of
 * the same account, which refreshes only on the router's schedule. Showing both duplicated it.
 * The hide spans all selected environments, so it assumes a single Antigravity account.
 */
export const ANTIGRAVITY_LIMITS_FROM: "router" | "provider" = "provider";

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
function quotaSourceDriver(source: QuotaSource, presentations: LimitPresentations): Driver | null {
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
  preferred: typeof ANTIGRAVITY_LIMITS_FROM = ANTIGRAVITY_LIMITS_FROM,
) {
  const tied = quotaSources.map((source) => ({
    source,
    driver: quotaSourceDriver(source, presentations),
  }));
  // When the router is preferred, a router card with no readings must not hide the provider's.
  const hasRouterAntigravity = tied.some(
    ({ source, driver }) =>
      driver === "antigravity" &&
      (source.quotaAccounts ?? []).some(({ windows }) => windows.length > 0),
  );
  const hasProviderAntigravity = pools.some(({ driver }) => driver === "antigravity");
  const shown = (driver: Driver | null, from: typeof ANTIGRAVITY_LIMITS_FROM) =>
    driver !== "antigravity" ||
    preferred === from ||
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
