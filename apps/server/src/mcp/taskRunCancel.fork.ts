import {
  canonicalJsonDigest,
  OrchestratorMcpFailure,
  type OrchestrationV2Subagent,
  type OrchestratorMcpTaskCancelResult,
  type OrchestratorMcpThreadInterruptResult,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";

// One cancellation per immutable target, even if a provider session or link reconnects.
export const cancelRunKey = (task: OrchestrationV2Subagent, runId: RunId) =>
  canonicalJsonDigest([
    task.threadId,
    task.id,
    task.childThreadId ?? task.remoteChild?.threadId,
    runId,
  ]);

export const unboundRun = () =>
  new OrchestratorMcpFailure({
    code: "task_not_cancellable",
    message: "Cannot verify this task and run. Do not retry without expectedRunId.",
  });

export function cancelRunReceipt(
  task: OrchestrationV2Subagent,
  threadId: ThreadId,
  runId: RunId,
  result: OrchestratorMcpThreadInterruptResult,
) {
  if (
    result.threadId !== threadId ||
    result.runId !== runId ||
    result.status === "no_active_run" ||
    result.status === "rolled_back"
  ) {
    return Effect.fail(unboundRun());
  }
  return Effect.succeed({
    taskId: task.id,
    runId,
    status: result.status === "interrupt_requested" ? "cancel_requested" : result.status,
  } satisfies OrchestratorMcpTaskCancelResult);
}
