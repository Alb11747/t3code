import type {
  NodeId,
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
  RunId,
} from "@t3tools/contracts";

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
