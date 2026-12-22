import type {
  NodeId,
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
  RunId,
} from "@t3tools/contracts";
import { runRanAfter } from "@t3tools/shared/orchestrationV2ThreadError";

type OwnedRun = Pick<
  OrchestrationV2Run,
  | "id"
  | "delegatedTaskId"
  | "userMessageId"
  | "afterCompactionMessageId"
  | "restartContinuationOfRunId"
>;

// A follow-up owns its primary wakes, restarts and prerequisite compactions.
// A report steered or batched into another run must never reassign that run.
// Missing causes can be older than the control window.
export function followUpOwnedRuns(
  runs: ReadonlyArray<OwnedRun>,
  messages: ReadonlyArray<
    Pick<OrchestrationV2ConversationMessage, "id" | "runId" | "delegatedCompletion">
  >,
): { readonly owned: ReadonlyMap<RunId, NodeId>; readonly missing: ReadonlyArray<RunId> } {
  const byId = new Map(runs.map((run) => [run.id, run]));
  const wakeParent = new Map<RunId, RunId>();
  for (const message of messages) {
    if (
      message.runId !== null &&
      message.delegatedCompletion !== undefined &&
      byId.get(message.runId)?.userMessageId === message.id
    ) {
      wakeParent.set(message.runId, message.delegatedCompletion.parentRunId);
    }
  }
  const compactionWaiter = new Map<string, RunId>();
  for (const run of runs) {
    if (run.afterCompactionMessageId !== undefined) {
      compactionWaiter.set(run.afterCompactionMessageId, run.id);
    }
  }
  const missing = new Set<RunId>();
  const ownerOf = (start: OwnedRun): NodeId | undefined => {
    const seen = new Set<RunId>();
    for (let run = start; ;) {
      if (run.delegatedTaskId !== undefined) return run.delegatedTaskId;
      seen.add(run.id);
      const causeId =
        wakeParent.get(run.id) ??
        run.restartContinuationOfRunId ??
        compactionWaiter.get(run.userMessageId);
      if (causeId === undefined || seen.has(causeId)) return undefined;
      const cause = byId.get(causeId);
      if (cause === undefined) {
        missing.add(causeId);
        return undefined;
      }
      run = cause;
    }
  };
  const owned = new Map<RunId, NodeId>();
  for (const run of runs) {
    if (run.delegatedTaskId !== undefined) continue;
    const owner = ownerOf(run);
    if (owner !== undefined) owned.set(run.id, owner);
  }
  return { owned, missing: [...missing] };
}

/** A follow-up's newest run when its message joined another run's turn, so its own never starts. */
export function joinedFollowUpRun(
  runs: ReadonlyArray<OrchestrationV2Run>,
  taskId: NodeId,
): OrchestrationV2Run | undefined {
  const newest = runs.findLast((run) => run.delegatedTaskId === taskId);
  return newest?.joinedRunId === undefined ? undefined : newest;
}

/** The run a follow-up's message joined, and the later runs that continue the same work. */
export function joinedTurnRuns(
  joined: OrchestrationV2Run,
  runs: ReadonlyArray<OrchestrationV2Run>,
  ownerOf: (run: OrchestrationV2Run) => NodeId | undefined,
): ReadonlyArray<OrchestrationV2Run> {
  const carrier = runs.find((run) => run.id === joined.joinedRunId);
  if (carrier === undefined) return [];
  const taskId = ownerOf(carrier);
  return runs.filter((run) => ownerOf(run) === taskId && !runRanAfter(carrier, run));
}

// Send Now retires the queued run. Its task can attest to the move, never to
// a read or to the outcome of the turn shared with other work.
export function promotionReceipt(
  source: OrchestrationV2Run,
  records: Pick<OrchestrationV2ThreadProjection, "messages" | "runs" | "turnItems">,
) {
  const target = records.runs[0];
  const message = records.messages[0];
  const item = records.turnItems[0];
  if (
    target === undefined ||
    target.id === source.id ||
    message?.id !== source.userMessageId ||
    message.role !== "user" ||
    message.runId !== target.id ||
    item?.type !== "user_message" ||
    item.messageId !== message.id ||
    item.runId !== target.id ||
    item.inputIntent !== "promoted_queued_to_steer"
  )
    return undefined;
  return `Promotion completed. The message moved to run ${target.id} as a steer. Whether the child read it is unknown. The target run's result is separate.`;
}
