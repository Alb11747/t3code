import type {
  AccountUsageSummary,
  ThreadAccountUsage,
} from "@t3tools/contracts/threadAccount.fork";
import { remainingPercent } from "@t3tools/shared/usageLimits";
import * as DateTime from "effect/DateTime";

const minute = 60_000;
const day = 24 * 60 * minute;
const shortDate = new Intl.DateTimeFormat("en-US", {
  timeZone: "UTC",
  month: "short",
  day: "numeric",
});

// The apps' translated copy (`formatCodexPrimedReset`) needs gt-i18n, which the server leaves out.
const primedResetDate = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York",
  month: "short",
  day: "numeric",
  hour: "numeric",
  minute: "2-digit",
  timeZoneName: "short",
});

const accountParts = (name: string) => {
  const [identity = name, plan] = name.split(/ \(([^()]*)\)$/);
  return { identity, plan: plan?.split(", ")[0]?.replace(/^(Claude|Codex)(?: |$)/i, "") };
};

const localPart = (identity: string) => identity.split("@")[0] || identity;

const shortWindow = (label: string) => {
  if (label.startsWith("Weekly · ")) return label.slice("Weekly · ".length);
  const separator = label.lastIndexOf(" · ");
  const window = label.slice(separator === -1 ? 0 : separator + 3);
  const prefix = separator === -1 ? "" : `${label.slice(0, separator)} `;
  if (window === "Weekly") return `${prefix}wk`;
  if (window === "Session" || window === "Five hour") return `${prefix}5h`;
  return label;
};

const creditCount = new Intl.NumberFormat("en-US", {
  notation: "compact",
  maximumFractionDigits: 1,
});

export function formatUsage(usage: ThreadAccountUsage, now: number): string {
  const lines: string[] = [];
  const today = Math.floor(now / day);
  let latestFreshRead = -Infinity;
  const time = (at: number) => {
    const clock = `${DateTime.formatIso(DateTime.makeUnsafe(at)).slice(11, 16)}Z`;
    return Math.floor(at / day) === today ? clock : `${shortDate.format(at)} ${clock}`;
  };
  const readAge = (readAt: string | undefined, alwaysShow = false) => {
    const at = Date.parse(readAt ?? "");
    if (!Number.isFinite(at) || at > now) return " (read time unknown)";
    const age = now - at;
    if (!alwaysShow && age <= 10 * minute) {
      latestFreshRead = Math.max(latestFreshRead, at);
      return "";
    }
    const minutes = Math.floor(age / minute);
    return ` (read ${minutes < 60 ? `${minutes}m` : `${Math.floor(minutes / 60)}h`} ago)`;
  };
  const windowText = (window: AccountUsageSummary["windows"][number]) => {
    const reset = Date.parse(window.resetsAt ?? "");
    return `${shortWindow(window.label)} ${remainingPercent(window)}% left${Number.isFinite(reset) ? ` →${time(reset)}` : ""}`;
  };

  const names = new Map<string, Set<string>>();
  const remember = (name: string) => {
    const { identity } = accountParts(name);
    const key = localPart(identity).toLowerCase();
    const identities = names.get(key) ?? new Set<string>();
    identities.add(identity.toLowerCase());
    names.set(key, identities);
  };
  const shortName = (identity: string) => {
    const local = localPart(identity);
    return (names.get(local.toLowerCase())?.size ?? 0) > 1 ? identity : local;
  };
  const accounts = [
    ...usage.native.map((account) => ({ account, name: account.email ?? account.instanceId })),
    ...usage.hubs.flatMap((hub) =>
      hub.accounts.map((account) => ({
        account,
        name: account.account ?? account.email ?? account.driver,
      })),
    ),
  ];
  const current = usage.thread?.current;
  const threadAccount = current ?? usage.thread?.next ?? usage.thread?.chosen?.account;
  for (const { name } of accounts) remember(name);
  if (threadAccount) remember(threadAccount);

  for (const { account, name } of accounts) {
    const { identity, plan } = accountParts(name);
    const driver =
      account.driver === "claudeAgent" || identity === account.driver ? "" : account.driver;
    const label = [driver, shortName(identity), account.plan ?? plan].filter(Boolean).join(" ");
    const parts = [label, ...account.windows.map(windowText)];
    for (const reset of account.codexPrimedResets ?? []) {
      if (reset.claims_remaining > 0 && Date.parse(reset.expires_at) > now) {
        const claims = reset.claims_remaining;
        parts.push(
          `Reset primed until ${primedResetDate.format(Date.parse(reset.expires_at))}, ${claims} ${claims === 1 ? "claim" : "claims"}`,
        );
      }
    }
    if (account.unavailable) {
      const status = /\b[45]\d{2}\b/.exec(account.unavailable)?.[0];
      parts.push(status ? `unavailable (${status})` : "unavailable");
    } else if (account.windows.length === 0) parts.push("?");
    const ends = Date.parse(account.subscriptionEndsAt ?? "");
    if (ends >= now && ends <= now + 7 * day) parts.push(`ends ${time(ends)}`);
    const credits = account.usageCredits;
    if (credits?.unlimited) parts.push("unlimited credits");
    else if (credits?.balance && credits.balance > 0) {
      parts.push(`credits ${creditCount.format(credits.balance).toLowerCase()}`);
    } else if (credits?.hasCredits && credits.balance === undefined) parts.push("has credits");
    if (account.resetCredits) {
      parts.push(`${account.resetCredits} reset${account.resetCredits === 1 ? "" : "s"}`);
    }
    lines.push(parts.join(" | ") + readAge(account.checkedAt));
  }

  for (const hub of usage.hubs) {
    if (hub.error) lines.push(`${hub.label} | unavailable`);
    for (const account of hub.quotaAccounts ?? []) {
      const agy = /antigravity/i.test(account.label) || /antigravity/i.test(hub.label);
      const label = agy ? `agy ${localPart(account.id)}` : localPart(account.label);
      const windows = account.windows.map(windowText);
      lines.push(
        [label, ...(windows.length ? windows : ["?"])].join(" | ") + readAge(account.readAt, agy),
      );
    }
  }

  const footer: string[] = [];
  if (Number.isFinite(latestFreshRead)) footer.push(`read ${time(latestFreshRead)}`);
  if (usage.thread) {
    const name = threadAccount ? shortName(accountParts(threadAccount).identity) : "automatic";
    footer.push(`this thread: ${name} (${current ? "warm" : "cold"})`);
  }
  // Named by hub: t3_account_run_now takes the sourceId.
  const held = usage.hubs.flatMap((hub) =>
    hub.routingCounts?.held ? [`${hub.routingCounts.held} on hub ${hub.sourceId}`] : [],
  );
  if (held.length > 0) footer.push(`held ${held.join(", ")}`);
  if (footer.length > 0) lines.push(footer.join(" | "));
  return lines.length > 0 ? lines.join("\n") : "No usage readings";
}
