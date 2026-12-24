import { makePolicyWake, encodePolicyKey } from "./RouterPolicyWake.fork.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as Option from "effect/Option";
import {
  codexCreditBlockDisabledOf,
  type ServerSettings as ServerSettingsValue,
} from "@t3tools/contracts/settings";
import { CommandId, type RunId } from "@t3tools/contracts/baseSchemas";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import { codexFundingPolicy, codexUsageAdmission } from "../usage/codexUsageAdmission.fork.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import { routineSpan } from "@t3tools/shared/observability";

export { limitRecoveryCommand } from "./usageLimitRecovery.ts";
import { limitRecoveryCommand } from "./usageLimitRecovery.ts";

// Events that can make a thread a candidate or change its command; streaming items cannot.
const affectsLimitRecovery = (event: OrchestrationV2DomainEvent) =>
  event.type.startsWith("thread.") ||
  event.type === "run.created" ||
  event.type === "run.updated" ||
  event.type === "runtime-request.updated" ||
  event.type.startsWith("provider-session.") ||
  (event.type === "turn-item.updated" && event.payload.type === "error");

const makeSweep = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const projects = Option.getOrUndefined(
    yield* Effect.serviceOption(ProjectService.ProjectService),
  );
  const recoveryCwd = Effect.fnUntraced(function* (
    threadId: import("@t3tools/contracts/baseSchemas").ThreadId,
  ) {
    const records = yield* threads
      .getThreadRecords(threadId, [])
      .pipe(Effect.orElseSucceed(() => undefined));
    if (!records) return undefined;
    const thread = records.thread;
    if (thread.worktreePath) return thread.worktreePath;
    return yield* (
      projects?.getShell(thread.projectId).pipe(
        Effect.map((project) => Option.getOrUndefined(project)?.workspaceRoot),
        Effect.orElseSucceed(() => undefined),
      ) ?? Effect.undefined
    );
  });
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const due = DueHint.make();
  const usage = yield* ThreadUsage.ThreadUsageCheck;
  const outbox = Option.getOrUndefined(yield* Effect.serviceOption(EffectOutbox.EffectOutboxV2));
  const policy = usage.routerPolicy
    ? yield* makePolicyWake(usage.routerPolicy, due.invalidate)
    : undefined;
  // Runs that failed on a direct login, so a waiting candidate reads its launch config only once.
  const directRuns = new Set<RunId>();
  let lastHolds = "";
  let usageChanged = false;
  const failedOnDirectLogin = Effect.fnUntraced(function* (
    thread: ProjectionStore.ProjectionLimitRecoveryCandidate,
  ) {
    if (thread.modelSelection === undefined) return false;
    const reading = yield* usage
      .check({
        modelSelection: thread.modelSelection,
        accountChoice: thread.accountChoice,
        cwd: yield* recoveryCwd(thread.id),
      })
      .pipe(Effect.timeoutOption("15 seconds"));
    return Option.isSome(reading) && reading.value.nativeRoute === true;
  });
  yield* forkParked(
    Stream.runForEach(usage.changes, () =>
      Effect.sync(() => {
        usageChanged = true;
      }).pipe(Effect.andThen(due.invalidate)),
    ),
  );
  yield* forkParked(
    Stream.runForEach(orchestrator.streamReactorEvents("withTurnItems"), (event) =>
      affectsLimitRecovery(event) ? due.invalidate : Effect.void,
    ),
  );
  yield* forkParked(Stream.runForEach(settings.streamChanges, () => due.invalidate));
  return Effect.fn("UsageLimitRecoveryWorker.sweep", { attributes: routineSpan })(function* () {
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    const holds = policy && outbox?.routerHolds ? yield* outbox.routerHolds : [];
    const signature = encodePolicyKey(holds);
    if (signature === lastHolds && (yield* due.isIdle(nowMs))) return;
    const readVersion = yield* due.version;
    const includeWaiting = usageChanged;
    usageChanged = false;
    const preferences = yield* settings.getSettings;
    const candidates = yield* projections.getLimitRecoveryCandidates({
      now,
      includeWaiting,
      autoResume: preferences.autoResumeLimitedThreads,
      snooze: preferences.snoozeLimitedThreads,
    });
    const refreshStartedAt = new Map<string, number>();
    const candidateRuns = new Set(candidates.map((thread) => thread.latestRunId));
    for (const runId of directRuns) if (!candidateRuns.has(runId)) directRuns.delete(runId);
    let acted = false;
    for (const candidate of candidates) {
      let thread = candidate;
      let codexHold =
        thread.codex === true &&
        codexUsageAdmission({
          now: DateTime.toEpochMillis(thread.latestRunCompletedAt ?? thread.updatedAt),
          paused: false,
          wait: thread.codexQuotaWait,
          legacyPlanOnly: thread.codexFunding === undefined && thread.planUsageOnly,
          quota: { status: "limited", resetAt: thread.usageLimitResetAt ?? null },
        }).kind === "hold";
      const codexReturnsError = thread.codex === true && thread.codexQuotaWait === "return-error";
      if (codexReturnsError) continue;
      // Only a router's quota waits by itself. After a direct login's refusal, the global setting
      // decides like upstream, unless the thread asked to wait.
      if (
        codexHold &&
        thread.codexQuotaWait !== "until-reset" &&
        thread.latestRunId !== null &&
        thread.limitRecovery?.runId !== thread.latestRunId &&
        (!preferences.autoResumeLimitedThreads || thread.usageLimitResetAt == null) &&
        (directRuns.has(thread.latestRunId) || (yield* failedOnDirectLogin(thread)))
      ) {
        directRuns.add(thread.latestRunId);
        codexHold = false;
        thread = { ...thread, planUsageOnly: false };
      }
      let command = limitRecoveryCommand(
        thread,
        codexHold || preferences.autoResumeLimitedThreads,
        nowMs,
        preferences.snoozeLimitedThreads,
      );
      const recovery = thread.limitRecovery;
      if (
        thread.routerQuotaPause !== true &&
        command?.type !== "thread.metadata.update" &&
        recovery?.autoResume &&
        thread.modelSelection !== undefined
      ) {
        const isDue = command?.type === "message.dispatch";
        if (!includeWaiting && !isDue) continue;
        const instanceId = thread.modelSelection.instanceId;
        const sweepRefresh = thread.codex ? undefined : refreshStartedAt.get(instanceId);
        const refresh = isDue && sweepRefresh === undefined;
        if (refresh && !thread.codex)
          refreshStartedAt.set(instanceId, yield* Clock.currentTimeMillis);
        const reading = yield* usage
          .check({
            modelSelection: thread.modelSelection,
            accountChoice: thread.accountChoice,
            ...(thread.codex === true
              ? codexFundingPolicy(preferences, {
                  funding: thread.codexFunding,
                  legacyPlanOnly: thread.planUsageOnly,
                  creditGrant: thread.allowCodexCredits,
                })
              : {
                  planUsageOnly: thread.planUsageOnly,
                  allowCodexCredits:
                    thread.allowCodexCredits || thread.codexFunding === "allow-credits",
                }),
            nativeSession: thread.nativeSession,
            ...(thread.codex === true ? { cwd: yield* recoveryCwd(thread.id) } : {}),
            after: Math.max(
              DateTime.toEpochMillis(thread.latestRunCompletedAt ?? thread.updatedAt),
              isDue ? (sweepRefresh ?? 0) : 0,
            ),
            refresh,
          })
          .pipe(
            // One slow launch read must not stall the sweep; an unknown reading waits.
            Effect.timeoutOption("15 seconds"),
            Effect.map((result) =>
              result._tag === "Some" ? result.value : ({ status: "unknown" } as const),
            ),
          );
        const resetAt = reading.status === "limited" ? reading.resetAt : null;
        // A limit with no future reset still has evidence that lasts until a recheck; continuing
        // before then would send the message into a known-limited account.
        const evidenceUntil = reading.status === "limited" ? reading.evidenceExpiresAt : undefined;
        const nextCheckAt =
          resetAt !== null && Date.parse(resetAt) > nowMs
            ? resetAt
            : evidenceUntil !== undefined && Date.parse(evidenceUntil) > nowMs
              ? evidenceUntil
              : null;
        if (isDue && nextCheckAt !== null) {
          acted = true;
          yield* orchestrator
            .autoArmLimitRecovery({
              commandId: CommandId.make(
                "limit-recheck:" +
                  thread.id +
                  ":" +
                  (recovery.requestId ?? recovery.runId) +
                  ":" +
                  nextCheckAt,
              ),
              threadId: thread.id,
              expectedRequestId: recovery.requestId ?? null,
              limitRecovery: { ...recovery, nextCheckAt },
            })
            .pipe(
              Effect.catchCause((cause) =>
                Effect.logWarning("orchestration-v2.limit-recovery.reschedule-failed", {
                  threadId: thread.id,
                  cause,
                }),
              ),
            );
          continue;
        }
        if (!isDue && reading.status === "available") {
          command = limitRecoveryCommand(thread, false, nowMs, false, true);
        }
      }
      if (command === null) continue;
      acted = true;
      yield* Effect.gen(function* () {
        if (command.type === "thread.metadata.update" && command.limitRecovery != null) {
          if (includeWaiting) usageChanged = true;
          yield* orchestrator.autoArmLimitRecovery({
            commandId: command.commandId,
            threadId: command.threadId,
            limitRecovery: command.limitRecovery,
          });
        } else {
          yield* threads.dispatch(command);
        }
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("orchestration-v2.limit-recovery.dispatch-failed", {
            threadId: thread.id,
            cause,
          }),
        ),
      );
    }
    if (policy) {
      for (const hold of holds) {
        const check = yield* policy.register(hold.source_id, hold.effect_id);
        // An admission already claimed remains unobserved until it returns to pending.
        if (!check || hold.status !== "pending" || !outbox?.recheckRouterHold) continue;
        if (yield* outbox.recheckRouterHold(hold.effect_id)) {
          policy.seen.set(hold.effect_id, check.revision);
        } else {
          // A claim can return to pending with the same signature between ticks.
          yield* due.invalidate;
        }
      }
      policy.finish();
    }
    lastHolds = signature;
    // A sweep that acted, or failed to, re-checks on the next tick.
    if (acted) return;
    const wakeAt = yield* projections.getLimitRecoveryWakeAt(now);
    yield* due.record(readVersion, wakeAt ?? Infinity, nowMs);
  });
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const sweep = yield* makeSweep;
    const scheduler = yield* Scheduler.Scheduler;
    yield* scheduler.register("usage-limit-recovery", sweep());
  }),
);

export const layerCodexHoldWake = Layer.effectDiscard(
  Effect.gen(function* () {
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const usage = yield* ThreadUsage.ThreadUsageCheck;
    const settings = yield* ServerSettings.ServerSettingsService;
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const wake = (...args: Parameters<typeof outbox.wakeCodexHolds>) =>
      outbox
        .wakeCodexHolds(...args)
        .pipe(Effect.catch((cause) => Effect.logWarning("Could not wake held Codex runs", cause)));
    // Until hub sources first load, a source-driven wake could only re-hold hub runs.
    let sourcesReady = usage.codexSourcesReady === undefined;
    const sourceWake = () =>
      sourcesReady ? wake() : wake(undefined, undefined, { skipHub: true });
    yield* forkParked(Stream.runForEach(usage.codexChanges ?? Stream.never, sourceWake));
    yield* forkParked(
      outbox.hasCodexQuotaHolds.pipe(
        Effect.flatMap((held) => (held ? usage.refreshCodexCreditPolicies : Effect.void)),
        Effect.catchCause((cause) =>
          Effect.logWarning("Could not refresh Codex quota policy", cause),
        ),
        Effect.repeat(Schedule.spaced("45 seconds")),
      ),
    );
    yield* forkParked(
      Effect.gen(function* () {
        const policyOf = (value: ServerSettingsValue) =>
          `${value.codexPaused}:${value.codexPlanUsageOnly}`;
        const changes = yield* settings.subscribeChanges;
        const saved = Option.getOrUndefined(yield* Effect.option(settings.getSettings));
        let blockOff = saved !== undefined && codexCreditBlockDisabledOf(saved);
        let policy: string | undefined;
        yield* Stream.runForEach(changes, (value) => {
          const next = policyOf(value);
          const switched = codexCreditBlockDisabledOf(value) !== blockOff;
          // The first change after boot has nothing to compare with and wakes every hold, unless it
          // is the credit block switch.
          const before = policy ?? (switched && saved !== undefined ? policyOf(saved) : undefined);
          blockOff = codexCreditBlockDisabledOf(value);
          policy = next;
          if (next !== before) return sourceWake();
          // A hold without context would start on an unknown reading, and this switch proves nothing.
          return switched
            ? wake(undefined, undefined, { skipHub: !sourcesReady, withContext: true })
            : Effect.void;
        });
      }).pipe(Effect.scoped),
    );
    yield* forkParked(
      Stream.runForEach(orchestrator.streamDomainEvents, (event) =>
        event.type === "thread.metadata-updated" ? wake(event.threadId) : Effect.void,
      ),
    );
    yield* forkParked(
      (usage.codexSourcesReady ?? Effect.void).pipe(
        Effect.andThen(
          Effect.sync(() => {
            sourcesReady = true;
          }),
        ),
        Effect.andThen(wake()),
      ),
    );
  }),
);
