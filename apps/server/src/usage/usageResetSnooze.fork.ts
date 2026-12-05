import {
  claudeWindowApplies,
  type ProviderDriverKind,
  type ServerProvider,
  type ServerProviderUsageLimits,
  type ServerProviderUsageWindow,
  type PacedWindow,
  type UsageLimitSourceAccount,
  type UsageResetSnooze,
  type UsageResetSnoozeWindow,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { exhaustedUsageWindow } from "@t3tools/shared/usageLimits";

// Older Antigravity readings identify the pool by its id instead of listing its models.
function antigravityWindowApplies(window: ServerProviderUsageWindow, model: string): boolean {
  if (window.modelIds !== undefined || window.providerIds !== undefined) return true;
  const family = model.match(/^(gemini|claude|gpt)-/)?.[1];
  const pool = window.id.match(/^(gemini|claude|gpt|3p)-/)?.[1];
  return (
    pool === undefined ||
    family === undefined ||
    pool === family ||
    (pool === "3p" && (family === "claude" || family === "gpt"))
  );
}

/**
 * When an account next gets quota back for `model`: the first reset after which the app's
 * per-model rule (`exhaustedUsageWindow`) no longer finds a blocking window, or null when a blocker
 * never resets. An account that is not blocked reports the soonest reset among windows that can
 * limit `model` on their own, or that only limit it together; null when none can.
 */
export function accountResetAtMs(
  driver: ProviderDriverKind,
  limits: ServerProviderUsageLimits | undefined,
  model: string,
  now: number,
): number | null {
  if (!limits || limits.unavailable) return null;
  const windows = limits.windows.filter((window) => {
    if (driver === "claudeAgent") return claudeWindowApplies(window, model);
    if (driver === "antigravity") return antigravityWindowApplies(window, model);
    return true;
  });
  const blocks = (candidates: ReadonlyArray<ServerProviderUsageWindow>, at: number) =>
    exhaustedUsageWindow(
      { driver, usageLimits: { ...limits, windows: candidates } } as ServerProvider,
      at,
      model,
    ) !== undefined;
  const upcomingResets = (candidates: ReadonlyArray<ServerProviderUsageWindow>) =>
    candidates
      .map((window) => (window.resetsAt === undefined ? Number.NaN : Date.parse(window.resetsAt)))
      .filter((at) => Number.isFinite(at) && at > now)
      .sort((a, b) => a - b);
  if (blocks(windows, now)) {
    return upcomingResets(windows).find((at) => !blocks(windows, at)) ?? null;
  }
  const exhausted = (candidates: ReadonlyArray<ServerProviderUsageWindow>) =>
    candidates.map((window) => ({ ...window, usedPercent: 100 }));
  const limiting = windows.filter((window) => blocks(exhausted([window]), now));
  if (limiting.length > 0) return upcomingResets(limiting)[0] ?? null;
  // Only together, as with Cursor Auto's two pools; windows that never gate the model don't count.
  return blocks(exhausted(windows), now) ? (upcomingResets(windows)[0] ?? null) : null;
}

/**
 * For hubs that cannot say which account they will route to: the account that recovers first,
 * skipping accounts whose subscription ends before then.
 */
export function soonestHubReset(
  accounts: ReadonlyArray<UsageLimitSourceAccount>,
  model: string,
  now: number,
): { readonly resetsAtMs: number; readonly accountLabel: string } | null {
  let best: { resetsAtMs: number; accountLabel: string } | null = null;
  for (const account of accounts) {
    const resetsAtMs = accountResetAtMs(account.driver, account.usageLimits, model, now);
    if (resetsAtMs === null) continue;
    const endsAt =
      account.subscriptionEndsAt === undefined
        ? Number.NaN
        : Date.parse(account.subscriptionEndsAt);
    if (Number.isFinite(endsAt) && endsAt <= resetsAtMs) continue;
    if (best === null || resetsAtMs < best.resetsAtMs) {
      best = { resetsAtMs, accountLabel: account.email ?? account.id.replace(/\.json$/i, "") };
    }
  }
  return best;
}

const SNOOZE_WINDOW_KINDS = ["session", "weekly"] as const;

/** Each session and weekly window's reset for `model`, by `accountResetAtMs` over that kind alone. */
export function windowResets(
  driver: ProviderDriverKind,
  limits: ServerProviderUsageLimits | undefined,
  model: string,
  now: number,
): ReadonlyArray<UsageResetSnoozeWindow> {
  if (!limits || limits.unavailable) return [];
  return SNOOZE_WINDOW_KINDS.flatMap((kind) => {
    const windows = limits.windows.filter((reading) => reading.kind === kind);
    const resetsAtMs =
      windows.length > 0 ? accountResetAtMs(driver, { ...limits, windows }, model, now) : null;
    if (resetsAtMs === null) return [];
    const windowDurationMins = windows.find(
      (reading) => reading.windowDurationMins !== undefined,
    )?.windowDurationMins;
    return [
      {
        window: kind,
        resetsAt: DateTime.formatIso(DateTime.makeUnsafe(resetsAtMs)),
        ...(windowDurationMins === undefined ? {} : { windowDurationMins }),
      },
    ];
  });
}

/** The answer's overall reset, or one window's when an agent names it ("5h" is the session). */
export function usageResetAtFor(
  answer: UsageResetSnooze,
  window: PacedWindow | undefined,
): string | undefined {
  if (window === undefined) return answer.resetsAt;
  const kind = window === "5h" ? "session" : "weekly";
  return answer.windows?.find((reset) => reset.window === kind)?.resetsAt;
}
