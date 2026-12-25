import type {
  ServerProviderUsageLimits,
  ServerProviderUsageWindow,
} from "@t3tools/contracts/providerUsageLimits";

import { CODEX_USAGE_RECHECK_MS } from "@t3tools/shared/usageLimits";

const RECHECK = CODEX_USAGE_RECHECK_MS;
// CodexResets uses the same sample gap and allowance for reset timestamp drift.
export const CODEX_DRAIN_SAMPLE_GAP_MS = 120_000;
const RESET_DRIFT = 60_000;

type Kind = "session" | "weekly" | "monthly";
type Sample = {
  readonly reset: number;
  readonly requestedAt: number;
  readonly watermark: number;
  readonly balance: number | undefined;
};
type DrainLatch = { readonly reset: number; readonly establishedAt: number };
export type CodexDrainEvidence = ReadonlyMap<Kind, Sample | DrainLatch>;
/**
 * `until` ends the evidence. `reset` is when the limit itself resets: absent when that is `until`,
 * and null when nothing reported one and `until` is only the next recheck.
 */
type Blocker = {
  readonly until: number;
  readonly kind?: Kind | undefined;
  readonly reset?: null;
};
type WindowState = {
  readonly watermark?: number | undefined;
  readonly full?: boolean | undefined;
  readonly paid?: Blocker | undefined;
};
export const codexDispatchRejectionId = (input: {
  readonly attemptId: string;
  readonly providerTurnOrdinal: number;
}) => `${input.attemptId}:${input.providerTurnOrdinal}`;

export type CodexRejection = {
  readonly id: string;
  readonly observedAt: number;
  readonly plan?: string | undefined;
  readonly resetsAt?: number;
  readonly kind?: Kind | undefined;
};
export type CodexProbe = {
  readonly requestedAt: number;
  readonly observedAt: number;
  readonly limits: ServerProviderUsageLimits;
  readonly verified: boolean;
};
export type CodexAdmissionState = {
  readonly generation: string;
  readonly plan?: string | undefined;
  readonly latest?: {
    readonly ok: boolean;
    readonly requestedAt: number;
    readonly observedAt: number;
    readonly rolloverBases?: ReadonlyMap<Kind, number>;
    readonly rollovers?: ReadonlyMap<Kind, number>;
  };
  readonly windows: ReadonlyMap<Kind, WindowState>;
  readonly flag?: Blocker | undefined;
  readonly lastSuccess?: CodexAdmissionState["latest"];
  readonly rejections: ReadonlyMap<string, CodexRejection & Blocker>;
  readonly seenRejections: ReadonlySet<string>;
  readonly followUpAt?: number | undefined;
  readonly firstFull?: boolean | undefined;
};

export const emptyCodexAdmission = (generation: string): CodexAdmissionState => ({
  generation,
  windows: new Map(),
  rejections: new Map(),
  seenRejections: new Set(),
});

function planWindow(
  window: ServerProviderUsageWindow,
): window is ServerProviderUsageWindow & { kind: Kind } {
  return (
    window.kind !== "other" &&
    window.id !== "individual" &&
    window.id !== "monthly_spend" &&
    window.modelIds === undefined &&
    window.providerIds === undefined
  );
}

const resetOf = (window: ServerProviderUsageWindow) =>
  window.resetsAt === undefined ? undefined : Date.parse(window.resetsAt);

export function activeCodexDrains(evidence: CodexDrainEvidence, now: number) {
  const active = new Map<Kind, number>();
  for (const [kind, entry] of evidence) {
    if ("establishedAt" in entry && now < entry.reset) active.set(kind, entry.reset);
  }
  return active;
}

export function pruneCodexDrainEvidence(evidence: CodexDrainEvidence, now: number) {
  return new Map([...evidence].filter(([, entry]) => now < entry.reset));
}

export function invalidateCodexDrainSamples(evidence: CodexDrainEvidence, requestedAt: number) {
  return new Map(
    [...evidence].map(([kind, entry]) => [
      kind,
      "requestedAt" in entry && requestedAt > entry.requestedAt
        ? { ...entry, requestedAt, balance: undefined }
        : entry,
    ]),
  );
}

/** Apply an identity- and plan-verified reading to that account's drain evidence. */
export function acceptCodexDrainProbe(previous: CodexDrainEvidence, probe: CodexProbe) {
  const { limits, requestedAt, observedAt, verified } = probe;
  if (!verified || limits.unavailable || limits.needsUsageAccess) return previous;

  const windows = new Map(previous);
  for (const row of limits.windows.filter(planWindow)) {
    const reset = resetOf(row);
    if (reset === undefined || !Number.isFinite(reset)) continue;
    const old = windows.get(row.kind);
    const latch = old && "establishedAt" in old ? old : undefined;
    if (latch && observedAt < latch.reset) {
      if (
        requestedAt <= latch.establishedAt ||
        reset < latch.reset - RESET_DRIFT ||
        !(row.usedPercent < 100)
      )
        continue;
    }
    const sample = old && "requestedAt" in old ? old : undefined;
    if (sample && (requestedAt <= sample.requestedAt || reset < sample.watermark - RESET_DRIFT))
      continue;
    const balance = limits.usageCredits?.balance;
    const comparable =
      sample?.balance !== undefined &&
      sample.reset > observedAt &&
      requestedAt - sample.requestedAt <= CODEX_DRAIN_SAMPLE_GAP_MS &&
      Math.abs(reset - sample.reset) <= RESET_DRIFT;
    windows.set(
      row.kind,
      reset > observedAt &&
        row.usedPercent >= 100 &&
        comparable &&
        balance != null &&
        Number.isFinite(balance) &&
        balance < sample.balance
        ? { reset, establishedAt: observedAt }
        : {
            reset,
            requestedAt,
            watermark: Math.max(reset, sample?.watermark ?? reset),
            balance: balance != null && Number.isFinite(balance) ? balance : undefined,
          },
    );
  }
  return windows;
}

export function codexPaidFallback(limits: ServerProviderUsageLimits, now: number) {
  const caps = limits.windows.filter(
    (window) => window.id === "individual" || window.id === "monthly_spend",
  );
  const exhaustedCaps = caps.filter(
    (window) => window.usedPercent >= 100 && (resetOf(window) ?? Infinity) > now,
  );
  if (caps.some((window) => window.usedPercent >= 100) && limits.spendControlReached) {
    if (exhaustedCaps.length) return { status: "exhausted" as const, caps: exhaustedCaps };
    // The bit and the explained cap describe the same limit.
  } else if (limits.spendControlReached) return { status: "exhausted" as const, caps: [] };
  if (exhaustedCaps.length) return { status: "exhausted" as const, caps: exhaustedCaps };
  const credits = limits.usageCredits;
  if (
    credits?.unlimited ||
    caps.some((window) => window.usedPercent < 100 && (resetOf(window) ?? Infinity) > now)
  )
    return { status: "available" as const };
  if (!credits) return { status: "unknown" as const };
  return (credits.balance == null ? credits.hasCredits : credits.balance > 0)
    ? { status: "available" as const }
    : { status: "exhausted" as const, caps: [] };
}

function refutesRejection(rejection: CodexRejection, latest: CodexAdmissionState["latest"]) {
  if (
    !latest?.ok ||
    rejection.plan === undefined ||
    rejection.kind === undefined ||
    latest.requestedAt <= rejection.observedAt
  )
    return false;
  const reset = latest.rollovers?.get(rejection.kind);
  return (
    reset !== undefined &&
    reset >
      Math.max(
        rejection.resetsAt ?? -Infinity,
        latest.rolloverBases?.get(rejection.kind) ?? -Infinity,
      ) +
        RESET_DRIFT
  );
}

export function acceptCodexRejection(
  state: CodexAdmissionState,
  rejection: CodexRejection,
): CodexAdmissionState {
  if (state.seenRejections.has(rejection.id)) return state;
  const seenRejections = new Set(state.seenRejections).add(rejection.id);
  const rejections = new Map(state.rejections);
  if (
    (rejection.plan === undefined || rejection.plan === state.plan) &&
    !refutesRejection(rejection, state.lastSuccess)
  ) {
    rejections.set(rejection.id, {
      ...rejection,
      until: rejection.resetsAt ?? rejection.observedAt + RECHECK,
      ...(rejection.resetsAt === undefined ? { reset: null } : {}),
    });
  }
  return { ...state, rejections, seenRejections };
}

export function acceptCodexProbe(
  previous: CodexAdmissionState,
  probe: CodexProbe,
  activeDrains: ReadonlyMap<Kind, number> = new Map(),
): CodexAdmissionState {
  const { limits, requestedAt, observedAt, verified } = probe;
  const times = { requestedAt, observedAt };
  if (limits.unavailable || limits.needsUsageAccess)
    return {
      ...previous,
      latest: { ...times, ok: false },
      followUpAt: undefined,
      firstFull: undefined,
    };
  const plan = verified ? (limits.planType ?? previous.plan) : previous.plan;
  const state =
    plan === previous.plan
      ? previous
      : {
          ...emptyCodexAdmission(previous.generation),
          plan,
          seenRejections: previous.seenRejections,
        };
  const windows = new Map(state.windows);
  const rollovers = new Map<Kind, number>();
  const rolloverBases = new Map<Kind, number>();
  const fallback = codexPaidFallback(limits, observedAt);
  let flagWindow: Blocker | undefined;
  let followUpAt: number | undefined;
  let firstFull = false;
  for (const row of limits.windows.filter(planWindow)) {
    const kind = row.kind;
    const old = windows.get(kind);
    const reset = resetOf(row);
    const watermark = old?.watermark;
    if (reset !== undefined && watermark !== undefined && reset < watermark - RESET_DRIFT) continue;
    const rollover =
      verified && reset !== undefined && watermark !== undefined && reset > watermark + RESET_DRIFT;
    if (rollover) {
      rollovers.set(kind, reset);
      rolloverBases.set(kind, watermark);
    }
    const live = reset === undefined || reset > observedAt;
    const full = live && row.usedPercent >= 100;
    firstFull ||=
      full && !activeDrains.has(kind) && !limits.rateLimitReached && (rollover || !old?.full);
    const deadline = reset ?? observedAt + RECHECK;
    // The window's reset, or a recheck time (`reset: null`) when it reported none.
    const windowEnd: Blocker =
      reset === undefined ? { until: deadline, reset: null } : { until: deadline };
    const paid =
      full && fallback.status === "exhausted"
        ? fallback.caps.length
          ? // Each cap ends at its reset or the window's, whichever is sooner; the blocker is the
            // latest of those, and has no reset only when a recheck time is what set it.
            fallback.caps
              .map((cap): Blocker => {
                const capReset = resetOf(cap);
                const capEnd: Blocker =
                  capReset === undefined
                    ? { until: observedAt + RECHECK, reset: null }
                    : { until: capReset };
                return capEnd.until < windowEnd.until ? capEnd : windowEnd;
              })
              .reduce((latest, next) => (next.until > latest.until ? next : latest))
          : windowEnd
        : full && fallback.status === "unknown" && !rollover
          ? old?.paid
          : undefined;
    windows.set(kind, {
      full,
      watermark:
        verified && reset !== undefined ? Math.max(reset, watermark ?? -Infinity) : watermark,
      paid,
    });
    if (full && reset !== undefined && (!flagWindow || flagWindow.until < reset)) {
      flagWindow = { kind, until: reset };
    }
    if (full && !activeDrains.has(kind))
      followUpAt = Math.min(
        followUpAt ?? Infinity,
        requestedAt + CODEX_DRAIN_SAMPLE_GAP_MS / 2,
        deadline,
      );
  }
  if (fallback.status === "available") {
    for (const [kind, window] of windows) {
      if (window.paid) windows.set(kind, { ...window, paid: undefined });
    }
  }
  const oldFlag =
    state.flag && (state.flag.kind === undefined || !rollovers.has(state.flag.kind))
      ? state.flag
      : undefined;
  const reportedFlag: Blocker = flagWindow ?? { until: observedAt + RECHECK, reset: null };
  const flag = limits.rateLimitReached
    ? // Keep the longer flag, unless only the new one reports a real reset.
      oldFlag &&
      oldFlag.until >= reportedFlag.until &&
      !(oldFlag.reset === null && reportedFlag.reset !== null)
      ? oldFlag
      : reportedFlag
    : undefined;
  const latest = { ...times, ok: true, ...(verified ? { rollovers, rolloverBases } : {}) };
  const rejections = new Map(state.rejections);
  for (const [id, rejection] of rejections) {
    if (refutesRejection(rejection, latest)) rejections.delete(id);
  }
  return {
    ...state,
    windows,
    flag,
    latest,
    lastSuccess: latest,
    rejections,
    followUpAt,
    firstFull,
  };
}

export function codexAdmissionVerdict(
  state: CodexAdmissionState,
  now: number,
  planOnly: boolean,
  drainResets: Iterable<number> = [],
) {
  const blockers = [
    state.flag,
    ...state.rejections.values(),
    ...(planOnly
      ? Array.from(drainResets, (until) => ({ until }))
      : [...state.windows.values()].map((value) => value.paid)),
  ].filter((value): value is Blocker => value !== undefined && value.until > now);
  if (blockers.length === 0)
    return { status: state.latest?.ok ? ("available" as const) : ("unknown" as const) };
  const until = Math.max(...blockers.map((value) => value.until));
  // A recheck time is no reset: only blockers with a reported one count.
  const resets = blockers.flatMap((value) => (value.reset === null ? [] : [value.until]));
  if (resets.length === 0) return { status: "limited" as const, until, resetsAt: null };
  const reset = Math.max(...resets);
  return reset !== until
    ? { status: "limited" as const, until, resetsAt: reset }
    : { status: "limited" as const, until };
}
