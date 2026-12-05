import {
  providerBehindHub,
  type ServerProvider,
  type ServerProviderUsageLimits,
  type UsageLimitSourceSnapshot,
} from "@t3tools/contracts";
import { accountPlanTier } from "@t3tools/shared/hubAccountLabel";
import * as DateTime from "effect/DateTime";

type UsageProvider = Pick<
  ServerProvider,
  "instanceId" | "driver" | "auth" | "enabled" | "displayName" | "usageLimits"
>;

interface UsageAccount {
  readonly key: string;
  readonly driver: UsageProvider["driver"];
  readonly label: string;
  readonly disambiguatedLabel: string;
  readonly subscriptionEndsAt?: string;
  readonly limits: ServerProviderUsageLimits | undefined;
}

// The idle hub poll runs every 15 minutes. Allow time for the poll to finish.
const MAX_TURN_USAGE_AGE_MS = 20 * 60_000;

const utc = (time: number) =>
  DateTime.formatIso(DateTime.makeUnsafe(time)).replace(/(?::00)?\.\d{3}Z$/, "Z");

const labelOf = (alias: string | undefined, plan: string | undefined, fallback: string) =>
  (alias?.split("@")[0] || accountPlanTier({ plan }) || fallback)
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 24);

export interface UsageNoticeWindow {
  readonly usedPercent: number;
  readonly reset: number | undefined;
}

export interface UsageNoticeSnapshot {
  readonly text: string;
  readonly windows: ReadonlyMap<string, UsageNoticeWindow>;
}

function quotaWindows(limits: ServerProviderUsageLimits, now: number) {
  return (["session", "weekly"] as const).flatMap((kind) => {
    const window = limits.windows.find(
      (window) =>
        window.kind === kind &&
        window.modelIds === undefined &&
        window.providerIds === undefined &&
        !window.id.startsWith("seven_day_") &&
        (window.windowDurationMins === undefined ||
          window.windowDurationMins === (kind === "session" ? 300 : 10_080)),
    );
    if (!window) return [];
    const reset = Date.parse(window.resetsAt ?? "");
    if (reset <= now) return [];
    return [
      {
        kind,
        usedPercent: window.usedPercent,
        reset: Number.isFinite(reset) ? reset : undefined,
      },
    ];
  });
}

export function readTurnUsageSnapshot(
  providers: ReadonlyArray<UsageProvider>,
  sources: ReadonlyArray<UsageLimitSourceSnapshot>,
  now: number,
): UsageNoticeSnapshot | undefined {
  const enabled = providers.filter((provider) => provider.enabled);
  const accounts: UsageAccount[] = [
    ...enabled
      .filter((provider) => !providerBehindHub(provider) && !provider.auth.subscriptionSharing)
      .map((provider) => ({
        key: JSON.stringify(["native", provider.instanceId]),
        driver: provider.driver,
        label: labelOf(
          provider.displayName ?? provider.auth.email,
          provider.auth.label,
          provider.instanceId,
        ),
        disambiguatedLabel: provider.instanceId,
        limits: provider.usageLimits,
      })),
    ...sources.flatMap((source) => [
      ...source.accounts.map((account) => ({
        key: JSON.stringify(["hub", source.id, account.driver, account.id]),
        driver: account.driver,
        label:
          account.email?.split("@")[0] ??
          account.routerAlias ??
          labelOf(undefined, account.plan, account.id),
        disambiguatedLabel: account.routerAlias ?? account.email ?? account.id,
        ...(account.subscriptionEndsAt === undefined
          ? {}
          : { subscriptionEndsAt: account.subscriptionEndsAt }),
        limits: account.usageLimits,
      })),
      ...(source.quotaAccounts ?? []).flatMap((account) => {
        const provider = enabled.find(
          (provider) => provider.instanceId === account.providerInstanceId,
        );
        return provider
          ? [
              {
                key: JSON.stringify(["http", source.id, account.id]),
                driver: provider.driver,
                label: labelOf(account.label, undefined, account.id),
                disambiguatedLabel: account.id,
                limits: { checkedAt: account.readAt ?? "", windows: account.windows },
              },
            ]
          : [];
      }),
    ]),
  ];

  const observed = new Map<string, UsageNoticeWindow>();
  const lines = (
    [
      ["claudeAgent", "Claude"],
      ["codex", "Codex"],
    ] as const
  ).flatMap(([driver, name]) => {
    let oldest = Infinity;
    const pool = accounts.filter((account) => account.driver === driver);
    const labels = new Set<string>();
    const duplicates = new Set<string>();
    for (const account of pool) {
      const key = account.label.toLowerCase();
      if (labels.has(key)) duplicates.add(key);
      labels.add(key);
    }
    const entries = pool.flatMap((account) => {
      // Even an ended subscription is still a candidate when resolving an account name.
      if (Date.parse(account.subscriptionEndsAt ?? "") <= now) return [];
      const { limits } = account;
      const label = duplicates.has(account.label.toLowerCase())
        ? account.disambiguatedLabel
        : account.label;
      if (!limits || limits.unavailable || limits.needsUsageAccess) return `${label} ?`;
      const at = Date.parse(limits.checkedAt);
      if (!(at <= now && now - at <= MAX_TURN_USAGE_AGE_MS)) return `${label} ?`;
      const windows = quotaWindows(limits, now);
      if (!windows.length) return `${label} ?`;
      oldest = Math.min(oldest, at);
      const text = windows.map(({ kind, usedPercent, reset }) => {
        observed.set(`${account.key}:${kind}`, { usedPercent, reset });
        const status = usedPercent >= 100 ? " exhausted" : "";
        const resetText = reset === undefined ? "" : `@${utc(reset)}`;
        return `${kind === "session" ? "5h" : "7d"} ${usedPercent}%${status}${resetText}`;
      });
      return `${label} ${text.join(" ")}`;
    });
    return Number.isFinite(oldest)
      ? [`Usage: ${name} (as of ${utc(oldest)}) ${entries.join(" | ")}`]
      : [];
  });
  return lines.length === 0 ? undefined : { text: lines.join("\n"), windows: observed };
}
