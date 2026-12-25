import { compactedForMessageId } from "@t3tools/contracts/idleCompactionRun.fork";
import type { NodeId, RunId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
  OrchestrationV2Subagent,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { runRanAfter } from "@t3tools/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";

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
  const byMessageId = new Map(runs.map((run) => [String(run.userMessageId), run.id]));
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
        compactionWaiter.get(run.userMessageId) ??
        // The message stopped waiting once its compaction failed or a person sent it.
        byMessageId.get(compactedForMessageId(run.userMessageId) ?? "");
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

/** Send now can run a later follow-up first, so the order they were sent in is not enough. */
export function inFinishOrder(
  tasks: ReadonlyArray<OrchestrationV2Subagent>,
  resultRunOf: (task: OrchestrationV2Subagent) => OrchestrationV2Run | undefined,
): ReadonlyArray<OrchestrationV2Subagent> {
  const finishedAt = (task: OrchestrationV2Subagent) => {
    const completedAt = resultRunOf(task)?.completedAt;
    return completedAt == null ? 0 : DateTime.toEpochMillis(completedAt);
  };
  return tasks.toSorted((a, b) => finishedAt(a) - finishedAt(b));
}

/**
 * The parent run that reports tasks which one child turn or a settling child ends, in one notice.
 * An ended run, since interrupting a running one drops its results; the oldest survives a rollback.
 * Not shared across a clear, which hides earlier results, or between the tasks that a delegated
 * parent works for, since each waits for its own answer.
 */
export function sharedReportRuns(
  tasks: ReadonlyArray<OrchestrationV2Subagent>,
  childRuns: ReadonlyArray<OrchestrationV2Run>,
  parentRuns: ReadonlyArray<OrchestrationV2Run>,
  ownerOf: (childRun: OrchestrationV2Run) => NodeId,
  childSettled: boolean,
): ReadonlyMap<NodeId, RunId> {
  const groups = Map.groupBy(
    tasks.flatMap((task) => {
      const sender = parentRuns.find((run) => run.id === task.runId);
      return sender === undefined ||
        sender.status === "rolled_back" ||
        (sender.delegatedCompletion ?? { disposition: "open" }).disposition !== "open" ||
        (task.completionDelivery ?? { state: "pending" }).state !== "pending" ||
        task.cancelledRunId !== undefined
        ? []
        : [{ taskId: task.id, sender }];
    }),
    ({ taskId, sender }) => {
      const joined = joinedFollowUpRun(childRuns, taskId);
      const carrier = childRuns.find((run) => run.id === joined?.joinedRunId);
      const turn = carrier === undefined ? taskId : ownerOf(carrier);
      return `${childSettled ? "settled" : turn} ${sender.providerThreadId} ${sender.delegatedTaskId}`;
    },
  );
  const reportRuns = new Map<NodeId, RunId>();
  for (const group of groups.values()) {
    const [reporter] = group
      .map(({ sender }) => sender)
      .filter(({ status }) => !["preparing", "starting", "running"].includes(status))
      .toSorted((a, b) => a.ordinal - b.ordinal);
    if (reporter !== undefined) for (const { taskId } of group) reportRuns.set(taskId, reporter.id);
  }
  return reportRuns;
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
