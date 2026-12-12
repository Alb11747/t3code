import * as ProjectService from "../project/ProjectService.ts";
import * as Option from "effect/Option";
import { CommandId, MessageId, type OrchestrationV2Command } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { forkParked } from "../serverActivation.ts";
import { watchDomainEvents } from "./DomainEventWatch.fork.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import { codexUsageAdmission, usesCodexPlanQuota } from "../usage/codexUsageAdmission.fork.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import { CODEX_USAGE_RECHECK_MS } from "@t3tools/shared/usageLimits";
import { routineSpan } from "@t3tools/shared/observability";

export const MAX_OVERDUE_ARM_MS = 24 * 60 * 60 * 1000;

export function limitRecoveryCommand(
  thread: ProjectionStore.ProjectionLimitRecoveryCandidate,
  autoResume: boolean,
  nowMs: number,
  snooze = false,
  ready = false,
): OrchestrationV2Command | null {
  if (
    thread.status !== "failed" ||
    thread.lastErrorClass !== "usage_limit" ||
    (thread.codex === true && thread.codexQuotaWait === "return-error") ||
    !thread.latestRunId ||
    (thread.usageLimitResetAt == null &&
      !(
        thread.codex === true &&
        (thread.codexQuotaWait === "until-reset" ||
          (thread.codexQuotaWait === undefined &&
            thread.codexFunding === undefined &&
            thread.planUsageOnly))
      )) ||
    thread.archivedAt !== null ||
    thread.settledOverride === "settled" ||
    thread.pendingRuntimeRequest !== null
  )
    return null;
  const resetAt = thread.usageLimitResetAt ?? null;
  const resetMs = resetAt === null ? Infinity : Date.parse(resetAt);
  // An already-expired window reported with a fresh failure cannot start a retry loop.
  if (
    (resetAt !== null && !Number.isFinite(resetMs)) ||
    resetMs <= DateTime.toEpochMillis(thread.latestRunCompletedAt ?? thread.updatedAt)
  )
    return null;
  const identity = `${thread.id}:${thread.latestRunId}:${resetMs}`;
  const recovery = thread.limitRecovery;
  if (
    recovery?.runId !== thread.latestRunId ||
    (recovery.resetUnknown ? null : recovery.resetAt) !== resetAt
  ) {
    if (nowMs - resetMs > MAX_OVERDUE_ARM_MS) return null;
    // "Pause until reset" promises a resume, whatever the global setting.
    autoResume ||= thread.pausedUntilReset === true || thread.routerQuotaPause === true;
    if (!autoResume && (resetAt === null || !snooze || resetMs <= nowMs)) return null;
    return {
      type: "thread.metadata.update",
      commandId: CommandId.make(`limit-arm:${identity}`),
      threadId: thread.id,
      limitRecovery: {
        runId: thread.latestRunId,
        // Keep the old ISO field decodable. This timestamp is a check, not a reported reset.
        resetAt: resetAt ?? DateTime.formatIso(DateTime.makeUnsafe(nowMs + CODEX_USAGE_RECHECK_MS)),
        ...(resetAt === null ? { resetUnknown: true as const } : {}),
        autoResume,
        snooze: snooze && resetAt !== null && resetMs > nowMs,
      },
    };
  }
  const nextCheckMs = Date.parse(recovery.nextCheckAt ?? recovery.resetAt);
  const snoozedUntil =
    thread.snoozedUntil == null ? null : DateTime.toEpochMillis(thread.snoozedUntil);
  if (
    !recovery.autoResume ||
    (!ready && nextCheckMs > nowMs) ||
    (snoozedUntil !== null &&
      snoozedUntil > nowMs &&
      !(ready && recovery.snooze && snoozedUntil === nextCheckMs))
  )
    return null;
  const deliveryIdentity = `${identity}:${recovery.requestId ?? "legacy"}`;
  return {
    type: "message.dispatch",
    commandId: CommandId.make(`limit-resume:${deliveryIdentity}`),
    messageId: MessageId.make(`limit-resume:${deliveryIdentity}`),
    threadId: thread.id,
    usageLimitContinuationOfRunId: thread.latestRunId,
    ...(ready ? { usageLimitReady: true } : {}),
    ...(recovery.requestId === undefined
      ? {}
      : { usageLimitRecoveryRequestId: recovery.requestId }),
    text: "Continue where you left off.",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "agent",
    creationSource: "server",
  };
}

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
    threadId: import("@t3tools/contracts").ThreadId,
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
  let usageChanged = false;
  yield* forkParked(
    Stream.runForEach(usage.changes, () =>
      Effect.sync(() => {
        usageChanged = true;
      }).pipe(Effect.andThen(due.invalidate)),
    ),
  );
  yield* forkParked(
    watchDomainEvents(
      orchestrator,
      { name: "usage limit recovery", catchUp: due.invalidate },
      (event) => (affectsLimitRecovery(event) ? due.invalidate : Effect.void),
    ),
  );
  yield* forkParked(Stream.runForEach(settings.streamChanges, () => due.invalidate));
  return Effect.fn("UsageLimitRecoveryWorker.sweep", { attributes: routineSpan })(function* () {
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    if (yield* due.isIdle(nowMs)) return;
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
    let acted = false;
    for (const thread of candidates) {
      const codexHold =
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
            allowCodexCredits: thread.allowCodexCredits || thread.codexFunding === "allow-credits",
            planUsageOnly:
              thread.codex === true
                ? usesCodexPlanQuota({
                    funding: thread.codexFunding,
                    legacyPlanOnly: thread.planUsageOnly,
                    defaultPlanOnly: preferences.codexPlanUsageOnly,
                    creditGrant: thread.allowCodexCredits,
                  })
                : thread.planUsageOnly,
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
      Stream.runForEach(usage.codexCredentialChanges ?? Stream.never, (instances) =>
        wake(undefined, instances, sourcesReady ? undefined : { skipHub: true }),
      ),
    );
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
      settings.streamChanges.pipe(
        Stream.map(({ codexPaused, codexPlanUsageOnly }) => `${codexPaused}:${codexPlanUsageOnly}`),
        Stream.changes,
        Stream.runForEach(sourceWake),
      ),
    );
    yield* forkParked(
      watchDomainEvents(
        orchestrator,
        { name: "Codex hold wake", catchUp: Effect.suspend(sourceWake) },
        (event) => (event.type === "thread.metadata-updated" ? wake(event.threadId) : Effect.void),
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
