import {
  type OrchestrationV2Run,
  type OrchestratorMcpRunStartOutcome,
  type OrchestrationV2TurnItem,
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
  isTerminalRunStatus,
  type ThreadManagementService,
} from "../orchestration-v2/ThreadManagementService.ts";

const START_WAIT_MS = 15_000;
const stillStarting: OrchestratorMcpRunStartOutcome = {
  state: "still-starting",
  reason: "The provider has not confirmed the turn yet. It may still start.",
};

const isProviderProgress = (item: OrchestrationV2TurnItem) =>
  item.providerTurnId !== null &&
  (item.type === "assistant_message" ||
    item.type === "reasoning" ||
    item.type === "command_execution" ||
    item.type === "approval_request" ||
    item.type === "user_input_request");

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
    if (run.activeAttemptId !== null) {
      const { providerTurns } = yield* threads.getThreadRecords(threadId, ["providerTurns"], {
        providerTurnAttemptIds: [run.activeAttemptId],
      });
      const startedTurns = providerTurns.filter(
        (candidate) =>
          candidate.nodeId === run.rootNodeId &&
          candidate.startedAt !== null &&
          !candidate.promptDropped,
      );
      const started = { state: "started", reason: "The provider accepted the turn." } as const;
      if (startedTurns.some((turn) => turn.nativeTurnRef?.driver !== "claudeAgent")) return started;
      if (startedTurns.length > 0) {
        // Claude attaches a local turn before the API accepts its request.
        const { turnItems } = yield* threads.getThreadRecords(threadId, ["turnItems"], {
          turnItemRunIds: [runId],
          turnItemTypes: [
            "assistant_message",
            "reasoning",
            "command_execution",
            "approval_request",
            "user_input_request",
          ],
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
    const shell = yield* threads.getThreadShell(threadId);
    if (shell === null || shell.deletedAt !== null)
      return { state: "failed", reason: "The thread is no longer available." } as const;
    if (shell.activeRunId === runId) {
      const hold = shell.keepWarmHold;
      if (hold != null) {
        return {
          state: "held",
          reason: hold.paced
            ? "The usage router is waiting for the account to get back on pace."
            : "The usage router is holding the turn" +
              (hold.account === undefined ? "." : ` on account ${hold.account}.`),
          until: hold.resetUnknown ? null : hold.releaseAt,
        } as const;
      }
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

  const watched = yield* threads.streamStoredEventsFrom({ threadId, afterSequence }).pipe(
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
    Stream.mapEffect(() => read),
    Stream.filter((outcome) => outcome !== undefined),
    Stream.runHead,
    Effect.timeoutOption(Math.max(1, Math.min(input.waitMs ?? START_WAIT_MS, START_WAIT_MS))),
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
