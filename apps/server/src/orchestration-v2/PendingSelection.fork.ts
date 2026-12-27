import { modelSelectionsEqual } from "@t3tools/shared/model";
import { isBufferedProviderNotification } from "./NotificationMailbox.ts";
import {
  TurnItemId,
  type CommandId,
  type MessageId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type * as DateTime from "effect/DateTime";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2TurnItem,
  OrchestrationV2ThreadProjection,
  OrchestrationV2ConversationMessage,
} from "@t3tools/contracts/orchestrationV2";
import * as Context from "effect/Context";

// Only the verified local MCP invocation can grant this to one dispatch. It is never a wire field.
export const selfSelection = Context.Reference<
  { readonly threadId: ThreadId; readonly commandId: CommandId } | undefined
>("t3/orchestration-v2/SelfSelection", { defaultValue: () => undefined });

export function selectionResult(thread: OrchestrationV2AppThread) {
  return {
    modelSelection: thread.modelSelection,
    ...(thread.pendingModelSelection === undefined
      ? {}
      : { pendingModelSelection: thread.pendingModelSelection }),
  };
}

export function refusalNotice(
  thread: OrchestrationV2AppThread,
  ordinal: number,
  now: DateTime.Utc,
  reason: string,
): OrchestrationV2TurnItem {
  return {
    id: TurnItemId.make(`provider-switch:${thread.id}:${ordinal}`),
    threadId: thread.id,
    runId: null,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal,
    type: "system_notice",
    status: "completed",
    title: "Provider switch cancelled",
    message: `Kept ${thread.modelSelection.model}. ${reason}`,
    level: "warning",
    startedAt: now,
    completedAt: now,
    updatedAt: now,
  };
}

// Clients can send the unchanged picker with every prompt. Keep later explicit picks and
// buffered output on their own providers, including while a message is held.
export function* inheritedQueue(
  projection: OrchestrationV2ThreadProjection,
  follows: (message: OrchestrationV2ConversationMessage) => boolean,
) {
  const byId = new Map(projection.messages.map((message) => [message.id, message]));
  const pinnedCompactions = new Set<MessageId>();
  const queued = new Set<MessageId>();
  for (const run of projection.runs) {
    if (run.status !== "queued") continue;
    queued.add(run.userMessageId);
    if (!run.afterCompactionMessageId) continue;
    const message = byId.get(run.userMessageId);
    if (
      message &&
      !follows(message) &&
      !modelSelectionsEqual(run.modelSelection, projection.thread.modelSelection)
    )
      pinnedCompactions.add(run.afterCompactionMessageId);
  }
  for (const run of projection.runs) {
    if (run.status !== "queued") continue;
    const message = byId.get(run.userMessageId);
    if (!message || isBufferedProviderNotification(message)) continue;
    // Keep the whole group together until compaction runs. Completed prerequisites must
    // still detach when the switch applies. A previous switch can leave reservations stale.
    const group = run.afterCompactionMessageId ?? run.userMessageId;
    if (pinnedCompactions.has(group) && queued.has(group)) {
      if (message.followsThreadSelection)
        yield { run, inherited: message, pin: projection.thread.modelSelection };
      continue;
    }
    if (follows(message)) yield { run, inherited: undefined };
    else if (modelSelectionsEqual(run.modelSelection, projection.thread.modelSelection))
      yield { run, inherited: message };
  }
}
