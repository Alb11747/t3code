import type { RunAttemptId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2TurnItem,
  DelegateStartHold,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProviderUsageWindow } from "@t3tools/contracts/providerUsageLimits";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import {
  type UsageReport,
  usageProbeTime,
  usageReports,
  workspaceUsage,
} from "@t3tools/provider-core/server/usageLimits";
import {
  exhaustedUsageWindow,
  windowLimitsModel,
  CODEX_USAGE_RECHECK_MS,
} from "@t3tools/shared/usageLimits";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import type * as Scope from "effect/Scope";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import { isConfiguredRouterHub } from "../usage/ConfiguredRouterHub.fork.ts";
import type { EffectOutboxError } from "./EffectOutbox.ts";

// A provider accepts a turn before it sends the first retry. Count recent launches
// beyond that receipt, but never hold a permit for the lifetime of a waiting parent.
const OBSERVATION_MS = 30_000;
const MAX_RECOVERY_WINDOW = 24;
const BACKOFF_MS = 2_000;
// Fork: a reason shorter than this is never reported, and a release moving by less than a minute
// is not news. Each report is a stored run update that every client receives.
const START_HOLD_REPORT_MS = 5_000;
const START_HOLD_STEP_MS = 60_000;
// Fork: a quota router reads usage every few minutes and vouches for a reading for 2 minutes, so a
// held run looks once a minute. Between full checks it looks only for such a reading.
const HELD_LOOK_MS = 60_000;

type Pressure =
  | { readonly phase: "healthy" }
  | {
      readonly phase: "probing" | "recovering";
      readonly limit: number;
      readonly nextAt: number;
      readonly blockedUntil: number;
      readonly reducedAt: number;
    };

type FailureItem = Pick<
  Extract<OrchestrationV2TurnItem, { type: "error" }>,
  "id" | "providerThreadId" | "startedAt" | "status" | "retry" | "failure" | "updatedAt"
>;

const pressureCodes = new Set([
  "serverOverloaded",
  "429",
  "api_error_529",
  "overloaded",
  "rate_limit",
  "provider.rate-limit",
]);

type LimitSignal =
  | FailureItem
  | { readonly resetAt: string | null; readonly updatedAt: DateTime.Utc; readonly model: string };

function retryAt(item: LimitSignal, rateLimited: boolean, timedRetries?: Map<string, number>) {
  if ("resetAt" in item) {
    const at = DateTime.toEpochMillis(item.updatedAt);
    return { at, reset: item.resetAt ? Date.parse(item.resetAt) : 0, until: at };
  }
  // A Codex continuation's failed retry row and terminal can have different
  // native turn IDs. The provider thread and retry start survive both.
  const key =
    item.providerThreadId && item.startedAt
      ? `${item.providerThreadId}\0${DateTime.toEpochMillis(item.startedAt)}`
      : item.id;
  if (item.status !== "failed") timedRetries?.delete(key);
  if (item.status !== "failed" && !(item.status === "running" && item.retry)) return;
  const { failure } = item;
  if (
    !rateLimited &&
    failure.class !== "usage_limit" &&
    !pressureCodes.has(failure.code ?? "") &&
    !/\b(?:HTTP(?: status)?[: ]+429|429 Too Many Requests|rate limit exceeded)\b/i.test(
      failure.message,
    )
  )
    return;
  const at = DateTime.toEpochMillis(item.updatedAt);
  const reset = failure.resetAt == null ? 0 : Date.parse(failure.resetAt);
  // A terminal can retain a retry for an unrelated error. Only suppress the
  // fallback if this run already applied the same retry's pressure deadline.
  if (item.retry?.retryDelayMs != null) {
    if (item.status === "running") {
      timedRetries?.set(key, item.retry.attempt);
      return { at, reset, until: at + item.retry.retryDelayMs };
    }
    if (timedRetries?.get(key) === item.retry.attempt) return { at, reset, until: at };
  }
  return { at, reset, until: reset > at ? at : at + BACKOFF_MS };
}

function transition(
  state: Pressure,
  now: number,
  event:
    | { type: "probe" }
    | { type: "limited"; until: number; recent: number }
    | { type: "quota-opened" }
    | { type: "launch" }
    | { type: "success"; launchedAt: number },
): Pressure {
  if (event.type === "probe")
    return state.phase === "healthy"
      ? { phase: "probing", limit: 1, reducedAt: now, blockedUntil: now, nextAt: now }
      : state;
  if (event.type === "limited") {
    const limit = state.phase === "healthy" ? MAX_RECOVERY_WINDOW : state.limit;
    const blockedUntil = state.phase === "healthy" ? 0 : state.blockedUntil;
    const until = Math.max(blockedUntil, event.until);
    const reduce = state.phase === "healthy" || now - state.reducedAt >= OBSERVATION_MS;
    return {
      phase: "recovering",
      // Discount the refused start and reserve a foreground request. Concurrent
      // reports in the same observation window only extend the deadline.
      limit: reduce ? Math.max(1, Math.min(limit - 1, event.recent - 2)) : limit,
      reducedAt: reduce ? now : state.reducedAt,
      blockedUntil: until,
      nextAt: Math.max(until, state.phase === "healthy" ? 0 : state.nextAt),
    };
  }
  if (state.phase === "healthy") return state;
  if (event.type === "quota-opened")
    return state.phase === "probing"
      ? { phase: "healthy" }
      : { ...state, blockedUntil: Math.max(now, state.blockedUntil) };
  if (event.type === "launch")
    return { ...state, nextAt: now + Math.ceil(BACKOFF_MS / state.limit) };
  if (event.launchedAt < state.blockedUntil) return state;
  return state.limit >= MAX_RECOVERY_WINDOW - 1
    ? { phase: "healthy" }
    : { ...state, limit: state.limit + 1 };
}

export interface LaunchSlot {
  readonly release: Effect.Effect<unknown>;
  readonly capacity: number;
  readonly setResendWaiting?: (waiting: boolean) => Effect.Effect<void, EffectOutboxError>;
}

/**
 * Fork: proves that this run's own route can serve it despite a limit seen at `after`, and names
 * that route. Who was refused does not matter, and the proof grants no permission to spend.
 * Without `full`, it checks the route only if a shared look finds a fresh usage reading.
 */
type VerifyRoute = (after: number, full: boolean) => Effect.Effect<string | undefined>;
/** Fork: stores why a start is waiting. `stored` is what an earlier process left on this attempt. */
interface StartHoldReporter {
  readonly stored?: DelegateStartHold | undefined;
  readonly report: (hold: DelegateStartHold | null) => Effect.Effect<void>;
}
interface Job {
  proof?: { hold: QuotaHold; route: string };
  checks?: Queue.Queue<QuotaHold>;
  lastCheck?: { hold: QuotaHold; nextAt: number; fullAt: number; full: boolean };
  holds?: Queue.Queue<DelegateStartHold>;
  readonly checkout: string | undefined;
  readonly instanceId: ProviderInstanceId;
  readonly model: string | undefined;
  account: Account;
  readonly attemptId: RunAttemptId;
  readonly slot: LaunchSlot;
  readonly parent: ThreadId;
  readonly arrival: number;
  parentTurn: number;
  grantOrder?: number;
  ready: Deferred.Deferred<void>;
}
interface QuotaHold {
  readonly model?: string | Pick<ServerProviderUsageWindow, "id" | "modelIds">;
  readonly probeUntil?: number;
  readonly candidateUntil?: number;
  readonly auth: ServerProvider["auth"] | undefined;
  readonly at: number;
  readonly reset: number;
}

function quotaDeadline(hold: QuotaHold | undefined) {
  return Math.max(hold?.probeUntil ?? 0, hold?.reset ?? 0);
}

function loginChanged(previous: ServerProvider["auth"], auth: ServerProvider["auth"]) {
  return (
    auth.status === "authenticated" &&
    ((auth.type && previous.type && auth.type !== previous.type) ||
      auth.endpoint !== previous.endpoint ||
      (auth.email && previous.email && auth.email !== previous.email) ||
      (auth.profileId && previous.profileId && auth.profileId !== previous.profileId) ||
      (auth.workspaceId && previous.workspaceId && auth.workspaceId !== previous.workspaceId))
  );
}

function checkedAt(provider: UsageReport) {
  const probe = provider.partial ? 0 : Date.parse(usageProbeTime(provider, "workspace") ?? "") || 0;
  if (provider.driver === "codex" && provider.auth.workspaceId && provider.usageLimits)
    return probe;
  return Math.max(Date.parse(provider.checkedAt), probe);
}

function updateLogin(account: Account, report: UsageReport) {
  const { auth } = report;
  if (auth.status !== "authenticated") return;
  const at = checkedAt(report);
  const previous = account.login;
  if (previous && at <= previous.at) return;
  const switched = previous && loginChanged(previous.auth, auth);
  if (switched) {
    // Only unaccepted starts still occupy a worker. Accepted attempts are
    // observation samples for the previous login.
    for (const [id, launch] of account.launches) {
      if (launch.acceptedAt !== undefined) account.launches.delete(id);
      else launch.phase = "stale";
    }
    // Startup candidates need a check of the current login, even if the cached login changed.
    if (account.quota?.candidateUntil === undefined) delete account.quota;
    account.modelResets.clear();
    if (account.pressure.phase !== "probing") account.pressure = { phase: "healthy" };
  }
  // A failed allowance probe can still confirm the email but omit the workspace.
  account.login = { auth: switched ? auth : { ...previous?.auth, ...auth }, at };
}

function reconcileQuota(
  hold: QuotaHold,
  reports: readonly UsageReport[],
  now: number,
): QuotaHold | undefined {
  const { model } = hold;
  let next: QuotaHold | undefined = hold;
  let confirmedAt = hold.at;
  for (const provider of reports) {
    const { auth, usageLimits } = provider;
    if (hold.auth && checkedAt(provider) > hold.at && loginChanged(hold.auth, auth)) return;
    if (!usageLimits || Date.parse(usageLimits.checkedAt) <= hold.at) continue;
    // A subscription check cannot confirm a stored limit for an API key.
    if (
      hold.candidateUntil !== undefined &&
      auth.type === "apiKey" &&
      auth.status === "authenticated" &&
      usageLimits.unavailable?.reason === "unsupported"
    )
      return;
    const workspace =
      typeof model !== "string" &&
      provider.driver === "opencode" &&
      usageLimits.credentialFingerprint?.startsWith("workspace:");
    if (!workspace && !usageLimits.windows.length) continue;
    const confirmed =
      !provider.partial &&
      (!usageLimits.unavailable || (workspace && usageLimits.unavailable.reason === "unsupported"));
    const window =
      model === undefined
        ? exhaustedUsageWindow(provider, now, null)
        : usageLimits.windows.find((candidate) =>
            typeof model === "string"
              ? !windowLimitsModel(candidate, null) && windowLimitsModel(candidate, model)
              : candidate.id === model.id,
          );
    // A workspace lists its Go plan and all budgets. A gateway needs an explicit refill.
    if (model !== undefined && !window && !workspace) continue;
    if (confirmed) confirmedAt = Date.parse(usageLimits.checkedAt);
    const reset = Date.parse(window?.resetsAt ?? "");
    if (!window || window.usedPercent < 100 || reset <= now) {
      if (confirmed) next = undefined;
      continue;
    }
    if (!Number.isFinite(reset) || (!confirmed && reset <= (next?.reset ?? 0))) continue;
    next = {
      at: confirmedAt,
      auth,
      reset,
      ...(model !== undefined && { model: typeof model === "string" ? model : window }),
    };
  }
  return next;
}

interface Account {
  login?: { auth: ServerProvider["auth"]; at: number };
  quota?: QuotaHold;
  pressure: Pressure;
  readonly modelResets: Map<string, QuotaHold>;
  /** Fork: resets of refusals that speak for one account. They pace launches and hold none. */
  readonly routerResets: Set<number>;
  readonly pending: Set<Job>;
  readonly launches: Map<
    RunAttemptId,
    {
      launchedAt: number;
      acceptedAt?: number;
      phase: "granted" | "starting" | "stale";
      checkout: string | undefined;
    }
  >;
}

// OpenCode routes provider/model names to separate upstream credentials.
// Its Console usage snapshot cannot lift another provider's deadline.
function launchKey(binding: string, model: string | undefined) {
  if (!binding.startsWith("opencode:") || !model?.includes("/")) return binding;
  const upstream = model.slice(0, model.indexOf("/"));
  return upstream === "opencode" ? binding : `${binding}\0${upstream}`;
}

function openCodePools(instanceId: ProviderInstanceId, window: ServerProviderUsageWindow) {
  const models = window.modelIds ?? window.providerIds?.map((id) => `${id}/`) ?? ["opencode-go/"];
  return new Set(models.map((model) => launchKey(`opencode:\0${instanceId}`, model)));
}

function recentLaunches(account: Account) {
  return account.launches
    .values()
    .reduce((n, launch) => (launch.phase === "starting" ? n + 1 : n), 0);
}

function limit(account: Account, now: number, until = now) {
  account.pressure = transition(account.pressure, now, {
    type: "limited",
    until,
    recent: recentLaunches(account),
  });
}

function modelBlocked({ modelResets }: Account, model: string | undefined) {
  return (
    model &&
    modelResets.size &&
    (modelResets.has(model) ||
      modelResets
        .values()
        .some(
          ({ model: window }) =>
            typeof window === "object" &&
            (window.modelIds?.includes(model) ?? windowLimitsModel(window, model)),
        ))
  );
}

function modelReset({ modelResets }: Account, model: string) {
  let reset = 0;
  for (const [key, hold] of modelResets) {
    const window = hold.model;
    if (
      key === model ||
      (typeof window === "object" &&
        (window.modelIds?.includes(model) ?? windowLimitsModel(window, model)))
    )
      reset = Math.max(reset, hold.reset);
  }
  return reset;
}

/** Fork: which of the checks in `dispatch` and `nextJob` keeps this job waiting, in their order. */
function startHold(
  account: Account,
  job: Job,
  now: number,
  waiting: ReadonlySet<string>,
): DelegateStartHold {
  const { quota, pressure } = account;
  const iso = (at: number) => DateTime.formatIso(DateTime.makeUnsafe(at));
  const deadline = quotaDeadline(quota);
  if (deadline > now && job.proof?.hold !== quota)
    // Without a reset this is only the usage check that follows a restart.
    return quota?.reset
      ? { reason: "usage_limit", until: iso(deadline) }
      : { reason: "provider_busy", until: null };
  if (job.model && modelBlocked(account, job.model))
    return { reason: "usage_limit", until: iso(modelReset(account, job.model)) };
  if (
    pressure.phase !== "healthy" &&
    (pressure.nextAt > now || recentLaunches(account) >= pressure.limit)
  )
    // Ordinary backoff is seconds long and moves with every retry, so only a long one is named.
    return {
      reason: "provider_busy",
      until: pressure.blockedUntil - now < START_HOLD_STEP_MS ? null : iso(pressure.blockedUntil),
    };
  if (job.checkout && waiting.has(job.checkout)) return { reason: "checkout_busy", until: null };
  return { reason: "start_slots", until: null };
}

function sameStartHold(left: DelegateStartHold | undefined, right: DelegateStartHold) {
  return (
    left?.reason === right.reason &&
    (left.until === right.until ||
      (left.until !== null &&
        right.until !== null &&
        Math.abs(Date.parse(left.until) - Date.parse(right.until)) < START_HOLD_STEP_MS))
  );
}

function nextJob(account: Account, waiting: ReadonlySet<string>) {
  // Siblings can inherit different rotation positions when two login queues merge.
  const heads = new Map<ThreadId, Job>();
  let retry: Job | undefined;
  for (const job of account.pending) {
    if (account.quota?.reset && job.proof?.hold !== account.quota) continue;
    if (job.checkout && waiting.has(job.checkout)) continue;
    if (modelBlocked(account, job.model)) continue;
    if (job.grantOrder !== undefined) {
      if (job.grantOrder < (retry?.grantOrder ?? Infinity)) retry = job;
      continue;
    }
    const first = heads.get(job.parent);
    if (!first || job.arrival < first.arrival) heads.set(job.parent, job);
  }
  if (retry) return retry;
  let selected: Job | undefined;
  for (const job of heads.values()) {
    if (!selected || job.parentTurn < selected.parentTurn) selected = job;
  }
  return selected;
}

export class DelegateLaunches extends Context.Service<
  DelegateLaunches,
  {
    readonly quotaBlocks: Effect.Effect<readonly [ProviderInstanceId, string | null][]>;
    readonly acquire: (
      instanceId: ProviderInstanceId,
      parent: ThreadId,
      attemptId: RunAttemptId,
      slot: LaunchSlot,
      model?: string,
      checkout?: string,
      verifyRoute?: VerifyRoute,
      holdReporter?: StartHoldReporter,
    ) => Effect.Effect<
      { valid: Effect.Effect<boolean>; retry: Effect.Effect<void, EffectOutboxError> },
      EffectOutboxError,
      Scope.Scope
    >;
    readonly accepted: (attemptId: RunAttemptId) => Effect.Effect<void>;
    readonly observe: (
      instanceId: ProviderInstanceId,
      item: LimitSignal,
      context?: {
        readonly timedRetries: Map<string, number>;
        /** Fork: the quota router refused this one request; it judges the next one itself. */
        readonly routerRefused?: true;
        /** Fork: the refused attempt. Only a recent start says that starts come too fast. */
        readonly attemptId?: RunAttemptId;
        readonly isUsageLoginCurrent?:
          | ((retryLogin?: ServerProvider["auth"]) => boolean)
          | undefined;
        readonly model?: string;
        readonly rateLimited?: boolean;
        readonly modelCooldown?:
          | {
              model: string;
              resetAt: string | null;
              windowId?: string | undefined;
              accountResetAt?: string | null | undefined;
            }
          | undefined;
      },
    ) => Effect.Effect<void>;
    readonly finish: (
      attemptId: RunAttemptId,
      succeeded: boolean,
      /** Fork: the instance the run used, so its success prompts a check of the runs held there. */
      instanceId?: ProviderInstanceId,
    ) => Effect.Effect<void>;
  }
>()("t3/orchestration-v2/DelegateLaunches") {}

const make = Effect.gen(function* () {
  const instances = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
  const providers = Option.getOrUndefined(
    yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry),
  );
  const serverSettings = Option.getOrUndefined(
    yield* Effect.serviceOption(ServerSettings.ServerSettingsService),
  );
  const accounts = new Map<string, Account>();
  const knownAccounts = new WeakMap<ProviderInstance, string>();
  const wake = yield* Queue.sliding<void>(1);
  const signal = Queue.offer(wake, undefined).pipe(Effect.asVoid);
  const accountKey = Effect.fn("DelegateLaunches.accountKey")(function* (
    id: ProviderInstanceId,
    cached?: ServerProvider,
  ) {
    const instance = yield* instances.getInstance(id);
    const binding = instance?.auth?.credentialBinding;
    const individual = `instance:\0${id}`;
    if (instance?.driverKind === "opencode") return { key: `opencode:\0${id}`, provider: cached };
    if (!instance || !binding) return { key: individual, provider: cached };
    const shared = `binding:\0${instance.driverKind}\0${binding.owner}\0${instance.usageLimitKey ?? binding.key}`;
    if (binding.owner === "t3")
      return { key: shared, provider: cached ?? (yield* instance.snapshot.getSnapshot) };
    // The driver can confirm a new login before registry enrichment finishes.
    const provider = yield* instance.snapshot.getSnapshot;
    const known = knownAccounts.get(instance);
    let { auth } = provider;
    // A failed probe omits the auth type. Keep the last known override for
    // this instance so a missing API key classification cannot bypass a retry.
    if (auth.status === "unknown" && !auth.type && !auth.endpoint) {
      if (known) return { key: known, provider };
      // Cached auth can route a startup check, but cannot confirm who sent a live retry.
      auth =
        cached?.auth ??
        (providers && (yield* providers.getProviders).find((p) => p.instanceId === id)?.auth) ??
        auth;
    }
    const key =
      !auth.endpoint &&
      auth.type !== "apiKey" &&
      auth.type !== "customEndpoint" &&
      auth.type !== "bedrock" &&
      auth.type !== "vertex" &&
      (auth.status === "unknown" || auth.email || auth.workspaceId || auth.profileId)
        ? shared
        : individual;
    const previous = known && known !== key ? accounts.get(known) : undefined;
    if (previous && !previous.login) {
      // First discovery can move this instance between API key and subscription queues.
      const account = accountFor(key);
      if (previous.quota && (!account.quota || previous.quota.reset > account.quota.reset))
        account.quota = previous.quota;
      if (
        account.pressure.phase === "healthy" ||
        (previous.pressure.phase === "recovering" &&
          previous.pressure.blockedUntil > account.pressure.blockedUntil)
      )
        account.pressure = previous.pressure;
    }
    knownAccounts.set(instance, key);
    return { key, provider };
  });
  const accountFor = (key: string) => {
    const existing = accounts.get(key);
    if (existing) return existing;
    const account: Account = {
      pressure: { phase: "healthy" },
      modelResets: new Map(),
      routerResets: new Set(),
      pending: new Set(),
      launches: new Map(),
    };
    accounts.set(key, account);
    return account;
  };

  // The driver can see a new login before the registry publishes it. Move older
  // waiters before granting a new arrival the checkout under the new login.
  const movePending = (bindingFor: (id: ProviderInstanceId) => string | undefined) => {
    for (const [key, account] of accounts) {
      for (const job of account.pending) {
        const binding = bindingFor(job.instanceId);
        if (!binding) continue;
        const next = launchKey(binding, job.model);
        if (next === key) continue;
        account.pending.delete(job);
        job.account = accountFor(next);
        job.account.pending.add(job);
      }
    }
  };

  const accountSnapshots = Effect.fn("DelegateLaunches.accountSnapshots")(function* (
    snapshots: readonly ServerProvider[],
  ) {
    const sources = new Map<ProviderInstanceId, { key: string; provider: ServerProvider }>();
    for (const snapshot of snapshots) {
      const { key, provider } = yield* accountKey(snapshot.instanceId, snapshot);
      sources.set(snapshot.instanceId, { key, provider: provider ?? snapshot });
    }
    const latest = new Map<string, UsageReport[]>();
    for (const report of sources.values().flatMap(({ provider }) => usageReports(provider))) {
      const { key } = sources.get(report.instanceId)!;
      const { usageLimits } = report;
      if (report.driver === "opencode" && usageLimits) {
        // A Console budget can cover several upstreams, or selected models on each.
        const pools = new Map<string, ServerProviderUsageWindow[]>();
        const go = launchKey(key, "opencode-go/");
        pools.set(go, []);
        const held = new Map<string, QuotaHold>();
        // A workspace switch can remove coverage for an entire upstream.
        for (const [pool, account] of accounts) {
          if (!account.modelResets.size || (pool !== key && !pool.startsWith(`${key}\0`))) continue;
          for (const [id, hold] of account.modelResets) held.set(id, hold);
          // A failed provider listing leaves all-spend budgets without aliases.
          pools.set(
            pool,
            usageLimits.windows.filter(
              (w) => w.providerIds?.length === 0 && account.modelResets.has(w.id),
            ),
          );
        }
        for (const window of usageLimits.windows) {
          const previous = held.get(window.id);
          for (const pool of openCodePools(report.instanceId, window)) {
            // A budget can move to an entirely new set of aliases in one refresh.
            if (
              previous &&
              window.usedPercent >= 100 &&
              !accounts.get(pool)?.modelResets.has(window.id)
            )
              accountFor(pool).modelResets.set(window.id, previous);
            const windows = pools.get(pool) ?? [];
            windows.push(window);
            pools.set(pool, windows);
          }
        }
        for (const [pool, windows] of pools) {
          const source =
            pool === go ? usageLimits : (workspaceUsage.get(usageLimits) ?? usageLimits);
          latest.set(pool, [{ ...report, usageLimits: { ...source, windows } }]);
        }
      } else {
        const reports = latest.get(key);
        if (reports) reports.push(report);
        else latest.set(key, [report]);
      }
    }
    for (const [key, reports] of latest) {
      if (reports.length === 1) continue;
      const login = reports
        .filter((p) => p.auth.status === "authenticated")
        .sort((a, b) => checkedAt(b) - checkedAt(a))[0];
      // Start with the last complete probe. Later ticks can extend the wait
      // but cannot prove that another allowance has refilled.
      const current = reports
        .filter((p) => !login || !loginChanged(p.auth, login.auth))
        .sort((a, b) =>
          (a.usageLimits?.checkedAt ?? "").localeCompare(b.usageLimits?.checkedAt ?? ""),
        );
      const full = current.findLastIndex(
        (p) => p.usageLimits?.windows.length && !p.partial && !p.usageLimits.unavailable,
      );
      latest.set(key, full > 0 ? current.slice(full) : current);
    }
    return { sources, latest };
  });

  const reconcileModels = (
    account: Account,
    reports: readonly UsageReport[],
    now: number,
    since: number,
  ) => {
    const { modelResets } = account;
    for (const [key, hold] of modelResets) {
      since = Math.min(since, hold.at);
      const next = reconcileQuota(hold, reports, now);
      if (next) modelResets.set(key, next);
      else {
        modelResets.delete(key);
        if (account.pending.size) limit(account, now);
      }
    }
    // Startup has the failed instance and deadline but no reliable model.
    // Recover the actual scope from the current login's named allowances.
    for (const provider of reports) {
      const { usageLimits } = provider;
      if (!usageLimits) continue;
      for (const window of usageLimits.windows) {
        if (window.usedPercent < 100 || modelResets.has(window.id)) continue;
        const budget = provider.driver === "opencode" && (window.modelIds || window.providerIds);
        if (!budget && windowLimitsModel(window, null)) continue;
        // Claude can publish a rejected window before the terminal identifies
        // the model. Match both the family and reset before using older evidence.
        if (Date.parse(usageLimits.checkedAt) <= since) {
          if (budget) continue;
          const hold = modelResets
            .values()
            .find(
              (candidate) =>
                typeof candidate.model === "string" &&
                candidate.reset === Date.parse(window.resetsAt ?? "") &&
                windowLimitsModel(window, candidate.model),
            );
          if (hold) modelResets.set(window.id, { ...hold, model: window });
          continue;
        }
        const next = reconcileQuota(
          { model: window, auth: undefined, at: since, reset: 0 },
          reports,
          now,
        );
        if (!next?.reset) continue;
        if (budget) {
          for (const pool of openCodePools(provider.instanceId, window))
            accountFor(pool).modelResets.set(window.id, next);
        } else modelResets.set(window.id, next);
      }
    }
  };

  // A credit redemption or new sign-in can release a quota hold early. The
  // provider's retry delay remains independent of its quota window.
  if (providers)
    yield* providers.streamChanges.pipe(
      Stream.runForEach((snapshots) =>
        Effect.gen(function* () {
          if (!accounts.size) return;
          const now = yield* Clock.currentTimeMillis;
          const { sources, latest } = yield* accountSnapshots(snapshots);
          movePending((id) => sources.get(id)?.key);
          for (const [key, reports] of latest) {
            const account = accounts.get(key);
            if (!account) continue;
            for (const report of reports) updateLogin(account, report);
            const hold = account.quota;
            reconcileModels(account, reports, now, hold?.at ?? Infinity);
            if (!hold) continue;
            const quota = reconcileQuota(hold, reports, now);
            if (quota === hold) continue;
            if (quota) {
              account.quota = quota;
              if (quota.reset && account.pressure.phase !== "recovering") limit(account, now);
            } else {
              delete account.quota;
              account.pressure = transition(account.pressure, now, { type: "quota-opened" });
            }
          }
          yield* signal;
        }),
      ),
      Effect.forkScoped,
    );

  let sequence = 0;
  const dispatch = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    let deadline = Infinity;
    // A slow boot stops occupying a shared worker slot after the outbox
    // escape time, but still counts against its own account until acceptance.
    let occupied = 0;
    const starting = new Map<Account, number>();
    // Checkout leases are shared even when a login change moves jobs to another account.
    const waiting = new Set<string>();
    for (const account of accounts.values()) {
      for (const [id, launch] of account.launches) {
        if (launch.checkout) waiting.add(launch.checkout);
        const { launchedAt, acceptedAt } = launch;
        const until = (acceptedAt ?? launchedAt) + OBSERVATION_MS;
        if (until > now) deadline = Math.min(deadline, until);
        if (acceptedAt === undefined) {
          if (until > now) occupied++;
          else if (launch.phase === "granted") continue;
          if (launch.phase === "stale") continue;
          starting.set(account, (starting.get(account) ?? 0) + 1);
        } else if (until <= now) {
          account.launches.delete(id);
          account.pressure = transition(account.pressure, now, { type: "success", launchedAt });
        }
      }
    }
    for (const [key, account] of accounts) {
      const { launches, pending } = account;
      for (const [model, { reset }] of account.modelResets) {
        if (reset > now) deadline = Math.min(deadline, reset);
        else {
          account.modelResets.delete(model);
          limit(account, now);
        }
      }
      // Refused runs resume together at the router's reset, so ramp launches up again from there.
      for (const reset of account.routerResets) {
        if (reset > now) deadline = Math.min(deadline, reset);
        else {
          account.routerResets.delete(reset);
          limit(account, now);
        }
      }
      const blockedUntil = quotaDeadline(account.quota);
      if (blockedUntil > now) {
        deadline = Math.min(deadline, blockedUntil);
        // Without a reset this only waits for the first usage check after a restart.
        if (!account.quota?.reset || !pending.size) continue;
        // Only notify the waiting acquisition. Router I/O must never block the scheduler.
        for (const job of pending) {
          if (!job.checks || job.proof?.hold === account.quota) continue;
          // Quota can refill without a local completion. Use the existing Codex
          // recheck cadence and coalesce each pending attempt's wakeups.
          let last = job.lastCheck?.hold === account.quota ? job.lastCheck : undefined;
          if (!last || last.nextAt <= now) {
            const nextAt = now + HELD_LOOK_MS;
            last =
              last && last.fullAt > now
                ? { ...last, nextAt }
                : {
                    hold: account.quota,
                    nextAt,
                    fullAt: now + CODEX_USAGE_RECHECK_MS,
                    full: true,
                  };
            job.lastCheck = last;
            yield* Queue.offer(job.checks, account.quota);
          }
          deadline = Math.min(deadline, last.nextAt);
        }
      }
      if (blockedUntil <= now && account.quota?.reset) {
        delete account.quota;
        account.pressure = transition(account.pressure, now, { type: "quota-opened" });
      }
      const pressure = account.pressure;
      if (!pending.size) {
        if (!recentLaunches(account) && !account.modelResets.size) {
          const idleAt = pressure.phase === "healthy" ? now : pressure.blockedUntil + 5 * 60_000;
          if (idleAt > now) deadline = Math.min(deadline, idleAt);
          else {
            account.pressure = { phase: "healthy" };
            if (account.quota?.candidateUntil && account.quota.candidateUntil > now)
              deadline = Math.min(deadline, account.quota.candidateUntil);
            else if (!launches.size && !account.routerResets.size) accounts.delete(key);
          }
        }
        continue;
      }
      if (pressure.phase !== "healthy") {
        if (recentLaunches(account) >= pressure.limit) continue;
        // Space checkout grants too. A slow checkout can yield the next opening,
        // but a single opening shouldn't send a whole batch through the lease.
        let nextAt = pressure.nextAt;
        for (const launch of launches.values()) {
          if (launch.phase === "granted")
            nextAt = Math.max(nextAt, launch.launchedAt + Math.ceil(BACKOFF_MS / pressure.limit));
        }
        if (nextAt > now) {
          deadline = Math.min(deadline, nextAt);
          continue;
        }
      }
      const job = nextJob(account, waiting);
      if (!job) continue;
      const local = starting.get(account) ?? 0;
      if (occupied >= job.slot.capacity || local >= job.slot.capacity) continue;
      pending.delete(job);
      if (job.grantOrder === undefined) {
        job.grantOrder = ++sequence;
        // Move siblings behind the other parents. Keep that turn when accounts merge.
        for (const sibling of pending) {
          if (sibling.parent === job.parent) sibling.parentTurn = job.grantOrder;
        }
      }
      accounts.delete(key);
      accounts.set(key, account);
      occupied++;
      starting.set(account, local + 1);
      if (job.checkout) waiting.add(job.checkout);
      launches.set(job.attemptId, { launchedAt: now, phase: "granted", checkout: job.checkout });
      deadline = Math.min(deadline, now + OBSERVATION_MS);
      yield* Deferred.succeed(job.ready, undefined);
    }
    for (const account of accounts.values()) {
      for (const job of account.pending) {
        if (job.holds) yield* Queue.offer(job.holds, startHold(account, job, now, waiting));
      }
    }
    if (deadline === Infinity) yield* Queue.take(wake);
    else
      yield* Queue.take(wake).pipe(
        Effect.timeoutOption(Math.min(86_400_000, Math.max(1, deadline - now))),
      );
  });
  yield* dispatch.pipe(Effect.forever, Effect.forkScoped);

  return DelegateLaunches.of({
    quotaBlocks: Effect.gen(function* () {
      const now = yield* Clock.currentTimeMillis;
      const blocked: [ProviderInstanceId, string | null][] = [];
      for (const { instanceId, driverKind, snapshot } of yield* instances.listInstances) {
        const { key } = yield* accountKey(instanceId);
        const account = accounts.get(key);
        if (driverKind !== "opencode") {
          if (quotaDeadline(account?.quota) > now) {
            blocked.push([instanceId, null]);
            continue;
          }
          if (!account?.modelResets.size) continue;
        }
        // A delegate's run keeps the model name its parent typed, which can be an alias.
        for (const { slug, aliases = [] } of (yield* snapshot.getSnapshot).models)
          for (const model of [slug, ...aliases]) {
            const pool = accounts.get(launchKey(key, model));
            if (pool && (quotaDeadline(pool.quota) > now || modelBlocked(pool, model)))
              blocked.push([instanceId, model]);
          }
      }
      return blocked;
    }),
    acquire: Effect.fn("DelegateLaunches.acquire")(
      function* (instanceId, parent, attemptId, slot, model, checkout, verifyRoute, holdReporter) {
        const ready = yield* Deferred.make<void>();
        const { key, provider } = yield* accountKey(instanceId);
        const checks = verifyRoute ? yield* Queue.sliding<QuotaHold>(1) : undefined;
        const holds = holdReporter ? yield* Queue.sliding<DelegateStartHold>(1) : undefined;
        const job = yield* Effect.acquireRelease(
          Effect.sync(() => {
            movePending((id) => (id === instanceId ? key : undefined));
            const account = accountFor(launchKey(key, model));
            if (provider) updateLogin(account, provider);
            const queued: Job = {
              ...(checks ? { checks } : {}),
              ...(holds ? { holds } : {}),
              parent,
              arrival: ++sequence,
              parentTurn: sequence,
              instanceId,
              model,
              account,
              attemptId,
              slot,
              ready,
              checkout,
            };
            account.pending.add(queued);
            return queued;
          }),
          (job) =>
            Effect.gen(function* () {
              const { account } = job;
              if (
                !account.pending.delete(job) &&
                account.launches.get(attemptId)?.acceptedAt === undefined
              ) {
                account.launches.delete(attemptId);
              }
              yield* signal;
            }),
        );
        let shown = holdReporter?.stored;
        const reportHolds =
          holdReporter && holds
            ? Effect.gen(function* () {
                yield* Effect.sleep(START_HOLD_REPORT_MS);
                const hold = yield* Queue.take(holds);
                if (sameStartHold(shown, hold)) return;
                // Set first: a grant can interrupt a report that already reached the store.
                shown = hold;
                yield* holdReporter.report(hold);
              }).pipe(Effect.forever)
            : Effect.never;
        const wait = Effect.gen(function* () {
          if (slot.setResendWaiting) yield* slot.setResendWaiting(true);
          yield* slot.release;
          yield* signal;
          const ready = Effect.raceFirst(Deferred.await(job.ready), reportHolds);
          if (verifyRoute && checks) {
            const check = Effect.gen(function* () {
              const hold = yield* Queue.take(checks);
              if (job.account.quota !== hold) return;
              const full = job.lastCheck?.full !== false;
              if (job.lastCheck) job.lastCheck.full = false;
              const route = yield* verifyRoute(hold.at, full);
              if (route && job.account.quota === hold && job.account.pending.has(job)) {
                job.proof = { hold, route };
                yield* signal;
              }
            });
            yield* Effect.raceFirst(ready, check.pipe(Effect.forever));
          } else yield* ready;
          if (shown && holdReporter) yield* holdReporter.report(null);
          shown = undefined;
          if (slot.setResendWaiting) yield* slot.setResendWaiting(false);
        });
        yield* wait;
        const retry = Effect.gen(function* () {
          const current = yield* accountKey(instanceId);
          // Transfer the grant back into the queue without a gap for a younger sibling.
          job.account.launches.delete(attemptId);
          movePending((id) => (id === instanceId ? current.key : undefined));
          job.account = accountFor(launchKey(current.key, model));
          delete job.proof;
          delete job.lastCheck;
          job.ready = Deferred.makeUnsafe<void>();
          job.account.pending.add(job);
          yield* wait;
        });
        const valid = Effect.gen(function* () {
          const current = yield* accountKey(instanceId);
          const { account } = job;
          if (accounts.get(launchKey(current.key, model)) !== account) return false;
          if (current.provider) updateLogin(account, current.provider);
          const hold = account.quota;
          const verified =
            hold &&
            job.proof?.hold === hold &&
            verifyRoute &&
            (yield* verifyRoute(hold.at, true)) === job.proof.route;
          const launch = account.launches.get(attemptId);
          if (
            !launch ||
            launch.phase === "stale" ||
            (account.quota?.reset && (!verified || account.quota !== hold)) ||
            modelBlocked(account, model)
          )
            return false;
          if (launch.phase === "starting") return true;
          const now = yield* Clock.currentTimeMillis;
          const { pressure } = account;
          if (
            pressure.phase !== "healthy" &&
            (pressure.nextAt > now || recentLaunches(account) >= pressure.limit)
          )
            return false;
          // Checkout waits can outlast their worker reservation. When git releases
          // several waiters, charge capacity in lease order, even for older grants.
          let occupied = 0;
          let local = 0;
          for (const owner of accounts.values()) {
            for (const other of owner.launches.values()) {
              if (other.acceptedAt !== undefined || other.phase === "granted") continue;
              if (other.launchedAt + OBSERVATION_MS > now) occupied++;
              if (owner === account && other.phase === "starting") local++;
            }
          }
          if (occupied >= slot.capacity || local >= slot.capacity) return false;
          launch.launchedAt = now;
          launch.phase = "starting";
          launch.checkout = undefined;
          account.pressure = transition(pressure, now, { type: "launch" });
          yield* signal;
          return true;
        });
        return { valid, retry };
      },
    ),
    accepted: Effect.fn("DelegateLaunches.accepted")(function* (attemptId) {
      for (const account of accounts.values()) {
        const launch = account.launches.get(attemptId);
        if (!launch || launch.acceptedAt !== undefined) continue;
        if (launch.phase === "stale") account.launches.delete(attemptId);
        else launch.acceptedAt = yield* Clock.currentTimeMillis;
        return yield* signal;
      }
    }),
    observe: Effect.fn("DelegateLaunches.observe")(function* (instanceId, item, context) {
      const timing = retryAt(item, context?.rateLimited === true, context?.timedRetries);
      if (!timing) return;
      const modelCooldown = context?.modelCooldown;
      const { at, until } = timing;
      const reset = modelCooldown
        ? Date.parse(modelCooldown.accountResetAt ?? "") || 0
        : timing.reset;
      const now = yield* Clock.currentTimeMillis;
      const restoring = "resetAt" in item;
      const instance = restoring ? yield* instances.getInstance(instanceId) : undefined;
      // Claude can report a known account limit alongside an undated model limit.
      if (restoring && !item.resetAt && instance?.driverKind !== "claudeAgent") return;
      const checkQuota =
        restoring ||
        reset > now ||
        modelCooldown?.accountResetAt === null ||
        (!modelCooldown && "failure" in item && item.failure.class === "usage_limit");
      const snapshots = providers ? yield* providers.getProviders : [];
      const { latest, sources } = yield* accountSnapshots(snapshots);
      const source = sources.get(instanceId) ?? (yield* accountKey(instanceId));
      const key = launchKey(source.key, restoring ? item.model : context?.model);
      const current = latest.get(key);
      const account = accountFor(key);
      for (const report of current ?? []) updateLogin(account, report);
      const auth = account.login?.auth ?? source.provider?.auth;
      const retryLogin = !restoring && item.status === "running" ? auth : undefined;
      const sessionCurrent = context?.isUsageLoginCurrent?.(retryLogin);
      if (sessionCurrent === false) return yield* signal;
      // A running retry from a fresh session can precede its own alias's login report.
      if (
        !restoring &&
        !(sessionCurrent && retryLogin?.email && retryLogin.workspaceId) &&
        source.provider &&
        auth &&
        loginChanged(source.provider.auth, auth)
      )
        return yield* signal;
      // Fork: a hub passes on the limit of one of its accounts. Only a cooldown it names for a whole
      // model, or its own reset for the model, speaks for every account.
      const pooled =
        !restoring &&
        item.failure.class === "usage_limit" &&
        source.provider?.driver === "claudeAgent" &&
        serverSettings !== undefined &&
        (yield* serverSettings.getSettings.pipe(
          Effect.map(({ usageLimitSources }) =>
            isConfiguredRouterHub(auth?.endpoint, usageLimitSources),
          ),
          Effect.orElseSucceed(() => false),
        ));
      const wholeModel = modelCooldown?.resetAt && !modelCooldown.windowId;
      if (context?.routerRefused || (pooled && !wholeModel)) {
        // Another account or work class may still have room, so nothing is held.
        if (timing.reset > now) account.routerResets.add(timing.reset);
        if (context?.attemptId && account.launches.has(context.attemptId)) limit(account, now);
        return yield* signal;
      }
      if (!checkQuota && !modelCooldown) {
        limit(account, now, until);
        return yield* signal;
      }
      // Persisted failures identify an instance, not its current login. After a
      // restart only the current account's own exhausted windows can set a deadline.
      const awaitingProbe =
        restoring && (yield* instance?.snapshot.isAwaitingFirstCheck ?? Effect.succeed(false));
      const hold: QuotaHold = {
        ...(restoring && { candidateUntil: reset }),
        ...(awaitingProbe && { probeUntil: Math.min(reset || Infinity, now + OBSERVATION_MS) }),
        auth: restoring ? undefined : auth,
        at,
        reset: restoring ? 0 : reset,
      };
      if (modelCooldown?.resetAt) {
        const { model, resetAt, windowId } = modelCooldown;
        const end = Date.parse(resetAt);
        const id = windowId ?? model;
        if (end > Math.max(now, account.modelResets.get(id)?.reset ?? 0))
          account.modelResets.set(id, { model: windowId ? { id } : model, reset: end, at, auth });
      }
      if (current) reconcileModels(account, current, now, at);
      // Fork: `accountResetAt` is one account's, also when the model is out on all of them.
      if (!checkQuota || pooled) return yield* signal;
      const quota = current ? reconcileQuota(hold, current, now) : hold;
      if (quota) {
        const previous = account.quota;
        // A new refusal invalidates pending proofs even when the reset did not move.
        if (previous?.reset && quota.reset) {
          account.quota = {
            auth: quota.auth,
            at: Math.max(previous.at, quota.at),
            reset: Math.max(previous.reset, quota.reset),
          };
        } else if (!previous || quota.reset > previous.reset) account.quota = quota;
        else if (!previous.reset && !quota.reset) {
          account.quota = {
            ...(previous.at > quota.at ? previous : quota),
            ...(restoring &&
              previous.candidateUntil !== undefined && {
                candidateUntil: Math.max(previous.candidateUntil, reset),
              }),
            probeUntil: Math.max(previous.probeUntil ?? 0, quota.probeUntil ?? 0),
          };
        }
      }
      if (!restoring || quota?.reset) limit(account, now, until);
      else if (quota) account.pressure = transition(account.pressure, now, { type: "probe" });
      yield* signal;
    }),
    finish: Effect.fn("DelegateLaunches.finish")(function* (attemptId, succeeded, instanceId) {
      // A successful foreground request prompts a fresh check. Its success alone
      // says nothing about a different model, pin, or funding policy.
      if (succeeded && instanceId) {
        const held = accounts.get((yield* accountKey(instanceId)).key);
        if (held?.quota?.reset && held.pending.size) {
          for (const job of held.pending) delete job.lastCheck;
          yield* signal;
        }
      }
      for (const account of accounts.values()) {
        const launch = account.launches.get(attemptId);
        if (!launch) continue;
        account.launches.delete(attemptId);
        if (succeeded && launch.phase !== "stale")
          account.pressure = transition(account.pressure, yield* Clock.currentTimeMillis, {
            type: "success",
            launchedAt: launch.launchedAt,
          });
        yield* signal;
        return;
      }
    }),
  });
});

export const layer = Layer.effect(DelegateLaunches, make);
