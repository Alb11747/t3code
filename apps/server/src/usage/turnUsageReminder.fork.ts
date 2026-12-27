import { providerBehindHub } from "@t3tools/contracts/threadAccount.fork";
import type { ServerProvider } from "@t3tools/contracts/server";
import type {
  ServerProviderUsageLimits,
  UsageLimitSourceAccount,
  UsageLimitSourceSnapshot,
} from "@t3tools/contracts/providerUsageLimits";
import { accountPlanTier } from "@t3tools/shared/hubAccountLabel";
import { accountKeyResolver, remainingPercent } from "@t3tools/shared/usageLimits";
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

/** Antigravity meters Gemini apart from Claude and GPT, so each pool reads like its own account. */
function antigravityPools(account: UsageAccount): UsageAccount[] {
  const { limits } = account;
  if (!limits?.windows.length) return [account];
  const pools = Map.groupBy(limits.windows, ({ id }) =>
    id.startsWith("gemini-") ? "Gemini" : "Claude and GPT",
  );
  return [...pools].map(([pool, windows]) => ({
    ...account,
    key: `${account.key}:${pool}`,
    label: `${account.label} ${pool}`,
    disambiguatedLabel: `${account.disambiguatedLabel} ${pool}`,
    limits: { ...limits, windows },
  }));
}

/** Keep raw readings for controls, but count each subscription once in compact agent output. */
export function duplicateUsageReadings(
  native: ReadonlyArray<UsageProvider>,
  sources: ReadonlyArray<UsageLimitSourceSnapshot>,
  now: number,
) {
  const hubs = sources.flatMap((source) => source.accounts);
  const reports = native.map(({ driver, auth, usageLimits }) => ({
    driver,
    email: auth.email,
    workspaceId: auth.workspaceId,
    usageLimits,
  }));
  const keyOf = accountKeyResolver([...hubs, ...reports]);
  type Reading = UsageProvider | UsageLimitSourceAccount;
  const hidden = new Set<Reading>();
  const best = new Map<string, { reading: Reading; at: number }>();
  const consider = (reading: Reading, key: string | null) => {
    if (!key || reading.driver === "antigravity") return;
    const limits = reading.usageLimits;
    const checked = Date.parse(limits?.checkedAt ?? "");
    const at =
      limits &&
      !limits.unavailable &&
      !limits.needsUsageAccess &&
      checked <= now &&
      !("subscriptionEndsAt" in reading && Date.parse(reading.subscriptionEndsAt ?? "") <= now) &&
      limits.windows.some((window) => !(Date.parse(window.resetsAt ?? "") <= now))
        ? checked
        : -Infinity;
    const previous = best.get(key);
    if (previous && previous.at >= at) hidden.add(reading);
    else {
      if (previous) hidden.add(previous.reading);
      best.set(key, { reading, at });
    }
  };
  // Prefer the hub on ties so its plan and routing information remain visible.
  for (const account of hubs) consider(account, keyOf(account));
  native.forEach((provider, index) => consider(provider, keyOf(reports[index]!)));
  return hidden;
}

export function readTurnUsageSnapshot(
  providers: ReadonlyArray<UsageProvider>,
  sources: ReadonlyArray<UsageLimitSourceSnapshot>,
  now: number,
): UsageNoticeSnapshot | undefined {
  const enabled = providers.filter((provider) => provider.enabled);
  const copied = new Set(
    sources.flatMap((source) =>
      (source.quotaAccounts ?? []).map((account) => account.providerInstanceId),
    ),
  );
  // An Antigravity account shows once: its own reading, else a source's slower copy of it.
  const showsOwnReading = (provider: UsageProvider) =>
    provider.driver !== "antigravity" ||
    !!provider.usageLimits?.windows.length ||
    !copied.has(provider.instanceId);
  const native = enabled.filter(
    (provider) =>
      !providerBehindHub(provider) &&
      !provider.auth.subscriptionSharing &&
      showsOwnReading(provider),
  );
  const hidden = duplicateUsageReadings(native, sources, now);
  const accounts: UsageAccount[] = [
    ...native
      .filter((provider) => !hidden.has(provider))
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
      ...source.accounts
        .filter((account) => !hidden.has(account))
        .map((account) => ({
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
        return provider && (provider.driver !== "antigravity" || !showsOwnReading(provider))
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
      ["antigravity", "Antigravity"],
    ] as const
  ).flatMap(([driver, name]) => {
    let oldest = Infinity;
    const matching = accounts.filter((account) => account.driver === driver);
    const pool = driver === "antigravity" ? matching.flatMap(antigravityPools) : matching;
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
        const left = remainingPercent({ usedPercent });
        return `${kind === "session" ? "5h" : "7d"} ${left}% left${status}${resetText}`;
      });
      return `${label} ${text.join(" ")}`;
    });
    if (Number.isFinite(oldest))
      return [`Usage: ${name} (as of ${utc(oldest)}) ${entries.join(" | ")}`];
    // Antigravity's own poll stops while no client is open, so its reading is often old.
    const metered = pool.some(
      ({ limits }) => limits !== undefined && limits.unavailable?.reason !== "unsupported",
    );
    return driver === "antigravity" && metered ? [`Usage: ${name} ${entries.join(" | ")}`] : [];
  });
  return lines.length === 0 ? undefined : { text: lines.join("\n"), windows: observed };
}
