import type { MessageId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";

export type BackgroundThread = Pick<
  OrchestrationV2AppThread,
  "createdBy" | "workflowRun" | "routerCoordinator"
> & {
  readonly lineage: Pick<OrchestrationV2AppThread["lineage"], "relationshipToParent">;
};

export type BackgroundRun = Pick<
  OrchestrationV2Run,
  | "id"
  | "ordinal"
  | "userMessageId"
  | "delegatedTaskId"
  | "restartContinuationOfRunId"
  | "usageLimitContinuationOfRunId"
>;

/** An agent started this thread: a delegate, an agent's launch or a workflow step. */
const agentThread = (thread: BackgroundThread) =>
  thread.createdBy === "agent" ||
  thread.lineage.relationshipToParent === "subagent" ||
  thread.workflowRun !== undefined;

/** Restart and usage-limit continuations run for the run they continue. */
function continuationSource<R extends BackgroundRun>(runs: ReadonlyArray<R>, run: R): R {
  const seen = new Set([run.id]);
  let source = run;
  for (;;) {
    const sourceId = source.restartContinuationOfRunId ?? source.usageLimitContinuationOfRunId;
    const next = sourceId === undefined ? undefined : runs.find((r) => r.id === sourceId);
    if (next === undefined || seen.has(next.id)) return source;
    seen.add(next.id);
    source = next;
  }
}

/**
 * Agent-started work for the quota router (`X-T3-Router-Worker`): every run of a thread an
 * agent made or a scheduled task opened; in a user's thread, only a run a scheduled task or a
 * delegated task started. Steers and replies never reclassify either. A coordinator thread
 * (`X-T3-Router-Coordinator`) is never worker work, however it started.
 */
export const isRouterWorkerRun = Effect.fnUntraced(function* <E>(
  readMessages: (
    ids: ReadonlyArray<MessageId>,
  ) => Effect.Effect<ReadonlyArray<Pick<OrchestrationV2ConversationMessage, "scheduledTaskId">>, E>,
  thread: BackgroundThread,
  runs: ReadonlyArray<BackgroundRun>,
  run: BackgroundRun,
  delegate: boolean,
) {
  if (thread.routerCoordinator === true) return false;
  if (delegate || agentThread(thread)) return true;
  const source = continuationSource(runs, run);
  if (source.delegatedTaskId !== undefined) return true;
  const first = runs.reduce<BackgroundRun>((a, b) => (b.ordinal < a.ordinal ? b : a), run);
  const messages = yield* readMessages([...new Set([first.userMessageId, source.userMessageId])]);
  return messages.some((message) => message.scheduledTaskId !== undefined);
});
