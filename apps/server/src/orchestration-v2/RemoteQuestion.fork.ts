import {
  CommandId,
  MessageId,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadShell,
  type OrchestratorMcpThreadWaitInput,
  type RuntimeRequestId,
} from "@t3tools/contracts";
import { reportLabel } from "@t3tools/provider-core/server/notification";
import type * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type { McpClientCaller } from "../mcp/McpInvocationContext.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import { queuedRunCancellationEvents } from "./QueuedAgentReportDelivery.fork.ts";

export function isLinkedParent(
  client: McpClientCaller | undefined,
  thread: Pick<OrchestrationV2ThreadShell, "linkOrigin" | "delegatedFrom">,
) {
  const parent = thread.delegatedFrom;
  return (
    client?.linked === true &&
    thread.linkOrigin?.sessionId === client.sessionId &&
    parent != null &&
    parent.environmentId === client.senderThread?.environmentId &&
    parent.threadId === client.senderThread.threadId
  );
}

export function linkedQuestionCursor(
  client: McpClientCaller | undefined,
  thread: Pick<OrchestrationV2ThreadShell, "linkOrigin" | "delegatedFrom">,
  input: OrchestratorMcpThreadWaitInput,
) {
  return input.runId !== undefined &&
    input.untilDelegatedWorkSettled === true &&
    client?.knownQuestionId !== undefined &&
    isLinkedParent(client, thread)
    ? { knownQuestionId: client.knownQuestionId }
    : {};
}

export function observedQuestion(
  task: OrchestrationV2Subagent,
  id: RuntimeRequestId | null | undefined,
) {
  if (id == null) return undefined;
  // Returning a question upgrades the blocking wait's completion policy. Retain the
  // original delivery choice across later status updates and follower restarts.
  return task.remoteQuestion?.requestId === id
    ? task.remoteQuestion
    : { requestId: id, notify: task.completionWake !== "settled_only" };
}

export function remoteQuestionNotice(task: OrchestrationV2Subagent) {
  const remote = task.remoteChild;
  const question = task.remoteQuestion;
  if (
    !remote ||
    !question?.notify ||
    task.result !== null ||
    task.completionDelivery?.state === "disposed"
  )
    return;
  const key = [task.threadId, task.id, question.requestId].map(encodeURIComponent).join(":");
  const label = reportLabel(task.title?.trim() || task.prompt);
  const target = JSON.stringify({
    environmentId: remote.environmentId,
    threadId: remote.threadId,
    requestId: question.requestId,
  });
  return {
    type: "message.dispatch",
    commandId: CommandId.make(`server:delegated-task-question:linked:${key}`),
    threadId: task.threadId,
    messageId: MessageId.make(`message:delegated-task-question:linked:${key}`),
    text: `Delegated task ${task.id} is blocked on a question. Read it with t3_pending_request action read using ${target}. If still pending, respond when the answer follows from the task or the user's instructions. Otherwise ask the user first.`,
    notification: {
      source: { kind: "delegated_task", taskIds: [task.id] },
      outcome: "updated",
      summary: `Delegated task${label === undefined ? "" : ` "${label}"`} has a question`,
    },
    attachments: [],
    dispatchMode: { type: "queue_after_active" },
    createdBy: "agent",
    creationSource: "server",
  } satisfies OrchestrationV2ServerCommand;
}

export const cancelRemoteQuestion = Effect.fnUntraced(function* (
  store: ProjectionStoreV2Shape,
  task: OrchestrationV2Subagent,
  now: DateTime.Utc,
) {
  const notice = remoteQuestionNotice(task);
  if (notice === undefined) return [];
  const { threadId, messageId } = notice;
  const { messages } = yield* store.getThreadRecords(threadId, ["messages"], {
    messageIds: [messageId],
  });
  const runId = messages[0]?.runId;
  if (runId == null) return [];
  const { runs } = yield* store.getThreadRecords(threadId, ["runs"], { runIds: [runId] });
  const run = runs[0];
  if (run?.status !== "queued" || run.userMessageId !== messageId) return [];
  const records = yield* store.getThreadRecords(threadId, ["nodes", "attempts"], {
    nodeIds: run.rootNodeId === null ? [] : [run.rootNodeId],
    attemptIds: run.activeAttemptId === null ? [] : [run.activeAttemptId],
  });
  return queuedRunCancellationEvents(records, run, now);
});
