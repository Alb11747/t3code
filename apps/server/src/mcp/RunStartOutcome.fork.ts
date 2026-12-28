import type { DelegateStartHold, OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import type {
  OrchestratorMcpDelegateTaskResult,
  OrchestratorMcpRunStartOutcome,
} from "@t3tools/contracts/orchestratorMcp";
import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { latestRootProviderFailure } from "@t3tools/shared/orchestrationV2ThreadError";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import {
  isProviderProgress,
  providerProgressTypes,
  providerTurnConfirmsAcceptance,
  rootProviderTurns,
} from "../orchestration-v2/ProviderTurnAcceptance.fork.ts";
import {
  backgroundWorkWaitNotice,
  queuedClaudeReplacement,
  claudeReplacementNotice,
  queuedBackgroundWork,
} from "../orchestration-v2/BackgroundWorkWait.fork.ts";
import { activeStartHold, startHoldNotice } from "../orchestration-v2/StartHold.fork.ts";
import {
  isTerminalRunStatus,
  type ThreadManagementService,
} from "../orchestration-v2/ThreadManagementService.ts";
import {
  ClaudeKeepWarm,
  routerHoldFollowsTurn,
  routerHoldOutcome,
} from "../provider/ClaudeKeepWarm.fork.ts";
import * as DateTime from "effect/DateTime";

export const START_WAIT_MS = 15_000;
const stillStarting: OrchestratorMcpRunStartOutcome = {
  state: "still-starting",
  reason: "The provider has not confirmed the turn yet. It may still start.",
};

type StartupQueries = Pick<
  ThreadManagementService["Service"],
  "getThreadEventSequence" | "getThreadRecords" | "getThreadShell" | "streamStoredEventsFrom"
>;

interface RunStartObservation {
  readonly status: OrchestrationV2Run["status"];
  readonly startHeld?: DelegateStartHold | undefined;
  readonly startOutcome?: OrchestratorMcpRunStartOutcome;
}

export const waitForRunStart = Effect.fn("RunStartOutcome.waitForRunStart")(function* (
  threads: StartupQueries,
  input: {
    readonly threadId: ThreadId;
    readonly runId: RunId;
    readonly waitMs?: number;
  },
) {
  const { threadId, runId } = input;
  // Read the cursor before the snapshot so a transition in between is replayed.
  const afterSequence = yield* threads.getThreadEventSequence(threadId);
  let ambiguousRouterHold = false;
  const read = Effect.gen(function* () {
    const { runs } = yield* threads.getThreadRecords(threadId, ["runs"], { runIds: [runId] });
    const missing: RunStartObservation = {
      status: "failed",
      startOutcome: { state: "failed", reason: "The turn is no longer available." },
    };
    const initialRun = runs[0];
    if (initialRun === undefined) return missing;
    const shell = yield* threads.getThreadShell(threadId);
    // The provider evidence and receipt status must come from the same projection snapshot.
    const evidence =
      initialRun.activeAttemptId === null || shell === null || shell.deletedAt !== null
        ? undefined
        : yield* threads.getThreadRecords(threadId, ["runs", "providerTurns", "turnItems"], {
            runIds: [runId],
            providerTurnAttemptIds: [initialRun.activeAttemptId],
            turnItemRunIds: [runId],
            turnItemTypes: providerProgressTypes,
          });
    const run = evidence === undefined ? initialRun : evidence.runs[0];
    if (run === undefined) return missing;
    const observed = (startOutcome?: OrchestratorMcpRunStartOutcome): RunStartObservation =>
      startOutcome === undefined ? { status: run.status } : { status: run.status, startOutcome };
    if (shell === null || shell.deletedAt !== null)
      return observed({ state: "failed", reason: "The thread is no longer available." });
    if (evidence !== undefined && run.activeAttemptId === initialRun.activeAttemptId) {
      const startedTurns = rootProviderTurns(run, evidence.providerTurns);
      const hold = shell.activeRunId === runId ? shell.keepWarmHold : null;
      if (hold != null && hold.released !== true && !isTerminalRunStatus(run.status)) {
        const turn = startedTurns.at(-1);
        if (
          turn?.startedAt != null &&
          routerHoldFollowsTurn(hold, DateTime.toEpochMillis(turn.startedAt))
        )
          return observed(routerHoldOutcome(threadId, hold));
        ambiguousRouterHold = true;
      }
      const started = { state: "started", reason: "The provider accepted the turn." } as const;
      if (
        startedTurns.some(providerTurnConfirmsAcceptance) ||
        (startedTurns.length > 0 &&
          evidence.turnItems.some(
            (item) =>
              isProviderProgress(item) &&
              startedTurns.some((turn) => item.providerTurnId === turn.id),
          ))
      )
        return observed(started);
    }
    const queueHold =
      run.status === "queued" ? yield* queuedReceiptOutcome(threads, run) : undefined;
    if (queueHold !== undefined) return observed(queueHold);
    if (run.status === "completed") {
      return observed({ state: "started", reason: "The turn has already completed." });
    }
    if (isTerminalRunStatus(run.status)) {
      const { turnItems } = yield* threads.getThreadRecords(threadId, ["turnItems"], {
        turnItemRunIds: [runId],
        turnItemTypes: ["error"],
        turnItemStatuses: ["failed"],
      });
      return observed({
        state: "failed",
        reason:
          latestRootProviderFailure(run, turnItems)?.message ?? `The turn ended as ${run.status}.`,
      });
    }
    return { status: run.status, startHeld: activeStartHold(run) };
  });
  const initial = yield* read;
  if (initial.startOutcome !== undefined) return initial;

  const waitMs = Math.max(1, Math.min(input.waitMs ?? START_WAIT_MS, START_WAIT_MS));
  const { checkStartupHold } = yield* ClaudeKeepWarm;
  const transitions = threads.streamStoredEventsFrom({ threadId, afterSequence }).pipe(
    Stream.filter(
      ({ event }) =>
        event.type === "thread.metadata-updated" ||
        event.type === "thread.deleted" ||
        (event.runId === runId &&
          (event.type === "run.updated" ||
            event.type === "provider-turn.updated" ||
            (event.type === "turn-item.updated" &&
              (isProviderProgress(event.payload) ||
                (event.payload.type === "system_notice" &&
                  event.payload.keepWarm !== undefined))))),
    ),
    Stream.map(() => undefined),
  );
  const startupCheck =
    checkStartupHold === undefined || waitMs < 3_000
      ? Stream.empty
      : Stream.fromEffect(
          Effect.sleep(Math.floor((waitMs * 2) / 3)).pipe(
            Effect.andThen(checkStartupHold(threadId, runId)),
            Effect.tap((ambiguous) =>
              Effect.sync(() => {
                ambiguousRouterHold ||= ambiguous === true;
              }),
            ),
          ),
        );
  const watched = yield* Stream.merge(transitions, startupCheck).pipe(
    Stream.mapEffect(() => read),
    Stream.filter((observation) => observation.startOutcome !== undefined),
    Stream.runHead,
    Effect.timeoutOption(waitMs),
  );
  const outcome = Option.flatten(watched);
  if (Option.isSome(outcome)) return outcome.value;
  const { startHeld, ...latest } = yield* read;
  return {
    ...latest,
    startOutcome:
      latest.startOutcome ??
      (ambiguousRouterHold
        ? {
            ...stillStarting,
            reason:
              "The router reports a hold on this session, but T3 cannot confirm it applies to this turn.",
          }
        : startHeld === undefined
          ? stillStarting
          : { ...stillStarting, reason: startHoldNotice(startHeld) }),
  };
});

/** An observation failure must not discard the receipt for work already submitted. */
export const observeRunReceipt = (
  threads: StartupQueries,
  input: Parameters<typeof waitForRunStart>[1],
) =>
  waitForRunStart(threads, input).pipe(
    Effect.catchCause((cause) =>
      Cause.hasInterruptsOnly(cause)
        ? Effect.interrupt
        : Effect.logWarning("Could not observe a submitted run's startup", {
            ...input,
            cause,
          }).pipe(Effect.as(undefined)),
    ),
  );

export const observeRunStart = (
  threads: StartupQueries,
  input: Parameters<typeof waitForRunStart>[1],
) => observeRunReceipt(threads, input).pipe(Effect.map((observation) => observation?.startOutcome));

const backgroundWorkOutcome = (work: ReadonlyArray<string>): OrchestratorMcpRunStartOutcome => ({
  state: "held",
  reason: backgroundWorkWaitNotice(work),
  until: null,
});

/** Why a message that queued waits, when that is more than the running turn. */
export const queuedReceiptOutcome = Effect.fn("RunStartOutcome.queuedReceiptOutcome")(function* (
  threads: Pick<StartupQueries, "getThreadRecords">,
  run: OrchestrationV2Run,
) {
  const own = queuedStartOutcome(run);
  if (own !== undefined) return own;
  const { runs } = yield* threads
    .getThreadRecords(run.threadId, ["runs"], { runStatuses: ["queued"] })
    .pipe(Effect.orElseSucceed(() => ({ runs: [] })));
  const parked = queuedClaudeReplacement(runs);
  if (parked) return queuedStartOutcome(parked);
  const work = queuedBackgroundWork(runs);
  return work === undefined ? undefined : backgroundWorkOutcome(work);
});

function queuedStartOutcome(
  run: Pick<
    OrchestrationV2Run,
    "afterCompactionMessageId" | "queueHeld" | "waitsForBackgroundWork"
  >,
): OrchestratorMcpRunStartOutcome | undefined {
  if (run.afterCompactionMessageId !== undefined)
    return {
      state: "held",
      reason: "The turn is waiting for its prerequisite compaction.",
      until: null,
    };
  if (run.queueHeld === true)
    return { state: "held", reason: "The thread's queue is paused.", until: null };
  if (run.waitsForBackgroundWork?.reason === "claude_replacement")
    return {
      state: "held",
      reason: claudeReplacementNotice(run.waitsForBackgroundWork.work),
      until: null,
    };
  return run.waitsForBackgroundWork === undefined
    ? undefined
    : backgroundWorkOutcome(run.waitsForBackgroundWork.work);
}

export function holdActionInEnvironment(
  next: string,
  environmentId: string | undefined,
  label?: string,
): string {
  if (environmentId === undefined || next.startsWith("In linked environment")) return next;
  const name = label === undefined ? "" : ` ${JSON.stringify(label)}`;
  return `In linked environment${name}, pass environmentId ${JSON.stringify(environmentId)}. ${next}`;
}

export function startupOutcomeInEnvironment(
  outcome: OrchestratorMcpRunStartOutcome | undefined,
  environmentId: string | undefined,
  label?: string,
): OrchestratorMcpRunStartOutcome | undefined {
  return outcome?.state === "held" && outcome.next !== undefined
    ? { ...outcome, next: holdActionInEnvironment(outcome.next, environmentId, label) }
    : outcome;
}

export function runReceiptStatus(
  status: OrchestrationV2Run["status"],
  outcome: OrchestratorMcpRunStartOutcome | undefined,
): OrchestrationV2Run["status"] {
  if (isTerminalRunStatus(status)) return status;
  if (outcome?.state === "held") return outcome.hold === undefined ? "queued" : "waiting";
  if (outcome?.state === "failed") return "failed";
  if (outcome?.state === "still-starting" && status === "running") return "starting";
  if (outcome?.state === "started" && (status === "starting" || status === "preparing"))
    return "running";
  return status;
}

export function withDelegateStartOutcome(
  result: OrchestratorMcpDelegateTaskResult,
  observed: OrchestratorMcpRunStartOutcome | undefined,
): OrchestratorMcpDelegateTaskResult {
  const { environmentId, label } = result.remoteChild ?? {};
  const startOutcome = startupOutcomeInEnvironment(observed, environmentId, label);
  if (startOutcome === undefined) return result;
  const terminal = isTerminalTaskStatus(result.status);
  const holdNext = startOutcome.state === "held" ? startOutcome.next : undefined;
  let status = result.status;
  if (!terminal && !result.hasPendingQuestion && result.pendingApproval === null) {
    if (startOutcome.state === "held")
      status = startOutcome.hold === undefined ? "queued" : "waiting";
    if (startOutcome.state === "still-starting") status = "starting";
    if (startOutcome.state === "started" && status === "starting") status = "running";
  }
  return {
    ...result,
    startOutcome,
    status,
    ...(holdNext === undefined || terminal
      ? {}
      : { next: result.next === undefined ? holdNext : `${holdNext} ${result.next}` }),
  };
}

type DelegateTaskStatus = OrchestratorMcpDelegateTaskResult["status"];
type TerminalTaskStatus = Extract<
  DelegateTaskStatus,
  "completed" | "failed" | "cancelled" | "interrupted"
>;

export function isTerminalTaskStatus(status: DelegateTaskStatus): status is TerminalTaskStatus {
  return (
    status === "completed" ||
    status === "failed" ||
    status === "cancelled" ||
    status === "interrupted"
  );
}
