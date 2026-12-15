import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
  OrchestratorMcpQueueEntry,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import { queueOrigin } from "../../../orchestration-v2/QueueProvenance.fork.ts";
import { isPassiveInboxRun } from "../../../orchestration-v2/QueuedRunOrder.ts";

export function queueEntry(
  run: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage | undefined,
  limit: number,
  includeSender: boolean,
): OrchestratorMcpQueueEntry | undefined {
  if (
    run.status !== "queued" ||
    isPassiveInboxRun(run) ||
    message === undefined ||
    message.id !== run.userMessageId ||
    message.threadId !== run.threadId ||
    message.runId !== run.id ||
    message.role !== "user"
  )
    return undefined;
  const origin = queueOrigin(message);
  // Each Unicode code point takes at most two UTF-16 units. Keep one extra to detect truncation.
  const characters = Array.from(message.text.slice(0, limit * 2 + 1));
  return {
    queuedRunId: run.id,
    text: characters.slice(0, limit).join(""),
    truncated: characters.length > limit,
    ...(run.deliveryUncertain === true ? { deliveryUncertain: true as const } : {}),
    requestedAt: DateTime.formatIso(run.requestedAt),
    createdBy: message.createdBy ?? null,
    creationSource: message.creationSource ?? null,
    origin,
    isDirectUser: origin === "user",
    ...(includeSender && message.senderThreadId !== undefined
      ? { senderThreadId: message.senderThreadId }
      : {}),
    ...(includeSender && message.linkedSender !== undefined
      ? {
          linkedSender: {
            environmentId: message.linkedSender.environmentId,
            threadId: message.linkedSender.threadId,
          },
        }
      : {}),
    ...(includeSender && message.scheduledTaskId !== undefined
      ? { scheduledTaskId: message.scheduledTaskId }
      : {}),
  };
}
