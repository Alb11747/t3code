import {
  type OrchestrationV2Run,
  type OrchestratorMcpRunStartOutcome,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import { latestRootProviderFailure } from "@t3tools/shared/orchestrationV2ThreadError";
import * as Clock from "effect/Clock";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import {
  isProviderProgress,
  providerProgressTypes,
  providerTurnConfirmsAcceptance,
  rootProviderTurns,
} from "../orchestration-v2/ProviderTurnAcceptance.ts";
import {
  isTerminalRunStatus,
  type ThreadManagementService,
} from "../orchestration-v2/ThreadManagementService.ts";
import { ClaudeKeepWarm, routerHoldOutcome } from "../provider/ClaudeKeepWarm.ts";

export const START_WAIT_MS = 15_000;
const stillStarting: OrchestratorMcpRunStartOutcome = {
  state: "still-starting",
  reason: "The provider has not confirmed the turn yet. It may still start.",
};

type StartupQueries = Pick<
  ThreadManagementService["Service"],
  "getThreadEventSequence" | "getThreadRecords" | "getThreadShell" | "streamStoredEventsFrom"
>;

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
  const read = Effect.gen(function* () {
    const { runs } = yield* threads.getThreadRecords(threadId, ["runs"], { runIds: [runId] });
    const run = runs[0];
    if (run === undefined)
      return { state: "failed", reason: "The turn is no longer available." } as const;
    const shell = yield* threads.getThreadShell(threadId);
    if (shell === null || shell.deletedAt !== null)
      return { state: "failed", reason: "The thread is no longer available." } as const;
    if (shell.activeRunId === runId && !isTerminalRunStatus(run.status)) {
      const hold = shell.keepWarmHold;
      if (hold != null && hold.released !== true) return routerHoldOutcome(threadId, hold);
    }
    if (run.activeAttemptId !== null) {
      const { providerTurns } = yield* threads.getThreadRecords(threadId, ["providerTurns"], {
        providerTurnAttemptIds: [run.activeAttemptId],
      });
      const startedTurns = rootProviderTurns(run, providerTurns);
      const started = { state: "started", reason: "The provider accepted the turn." } as const;
      if (startedTurns.some(providerTurnConfirmsAcceptance)) return started;
      if (startedTurns.length > 0) {
        const { turnItems } = yield* threads.getThreadRecords(threadId, ["turnItems"], {
          turnItemRunIds: [runId],
          turnItemTypes: providerProgressTypes,
        });
        if (
          turnItems.some(
            (item) =>
              isProviderProgress(item) &&
              startedTurns.some((turn) => item.providerTurnId === turn.id),
          )
        )
          return started;
      }
    }
    if (shell.activeRunId === runId) {
      const pacedUntil = shell.pacedUntil;
      if (pacedUntil != null && Date.parse(pacedUntil) > (yield* Clock.currentTimeMillis)) {
        return {
          state: "held",
          reason: "The thread is waiting on pacing.",
          until: pacedUntil,
        } as const;
      }
    }
    if (run.status === "queued") return queuedStartOutcome(run);
    if (run.status === "completed") {
      return { state: "started", reason: "The turn has already completed." } as const;
    }
    if (isTerminalRunStatus(run.status)) {
      const { turnItems } = yield* threads.getThreadRecords(threadId, ["turnItems"], {
        turnItemRunIds: [runId],
        turnItemTypes: ["error"],
        turnItemStatuses: ["failed"],
      });
      return {
        state: "failed",
        reason:
          latestRootProviderFailure(run, turnItems)?.message ?? `The turn ended as ${run.status}.`,
      } as const;
    }
    return undefined;
  });
  const initial = yield* read;
  if (initial !== undefined) return initial;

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
          ),
        );
  const watched = yield* Stream.merge(transitions, startupCheck).pipe(
    Stream.mapEffect(() => read),
    Stream.filter((outcome) => outcome !== undefined),
    Stream.runHead,
    Effect.timeoutOption(waitMs),
  );
  const outcome = Option.flatten(watched);
  if (Option.isSome(outcome)) return outcome.value;
  return (yield* read) ?? stillStarting;
});

/** An observation failure must not discard the receipt for work already submitted. */
export const observeRunStart = (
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

export function queuedStartOutcome(
  run: Pick<OrchestrationV2Run, "afterCompactionMessageId" | "queueHeld">,
): OrchestratorMcpRunStartOutcome | undefined {
  if (run.afterCompactionMessageId !== undefined)
    return {
      state: "held",
      reason: "The turn is waiting for its prerequisite compaction.",
      until: null,
    };
  if (run.queueHeld === true)
    return { state: "held", reason: "The thread's queue is paused.", until: null };
  return undefined;
}
