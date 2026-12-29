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
  OrchestrationV2DomainEvent,
  OrchestrationV2TurnItem,
  OrchestrationV2ThreadProjection,
  OrchestrationV2ConversationMessage,
} from "@t3tools/contracts/orchestrationV2";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import {
  applyToProjection,
  emptyProjection,
  type ProjectionStoreV2Shape,
} from "./ProjectionStore.ts";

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

// A picker change must not decode even the last finished turn. Read only queued
// runs and their prompts, then apply this command's changes under the thread lock.
export const readSelectionQueue = Effect.fnUntraced(function* (
  store: Pick<ProjectionStoreV2Shape, "getThreadRecords">,
  threadId: ThreadId,
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
) {
  const pending = events.filter((event) => event.threadId === threadId);
  const created = pending.find((event) => event.type === "thread.created");
  if (created) return pending.reduce(applyToProjection, emptyProjection(created));

  const { thread, runs } = yield* store.getThreadRecords(threadId, ["runs"], {
    runStatuses: ["queued"],
  });
  const messages =
    runs.length === 0
      ? []
      : (yield* store.getThreadRecords(threadId, ["messages"], {
          messageIds: runs.map((run) => run.userMessageId),
          messageRoles: ["user"],
        })).messages;
  return pending.reduce<OrchestrationV2ThreadProjection>(applyToProjection, {
    ...emptyProjection({ payload: thread, occurredAt: thread.updatedAt }),
    runs,
    messages,
  });
});

// Clients can send the unchanged picker with every prompt. Keep later explicit picks and
// buffered output on their own providers, including while a message is held.
export function* queueSelectionUpdates(
  projection: OrchestrationV2ThreadProjection,
  follows: (message: OrchestrationV2ConversationMessage) => boolean,
  now: DateTime.Utc,
  scope: "deferred" | "queued-provider-change",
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
    // Schedules already follow the thread unless the check explicitly chose a model.
    if (message.scheduledTaskId !== undefined && !follows(message)) continue;
    // Keep the whole group together until compaction runs. Completed prerequisites must
    // still detach when the switch applies. A previous switch can leave reservations stale.
    const group = run.afterCompactionMessageId ?? run.userMessageId;
    // Ordinary prompts change only groups already following the thread. Other explicit
    // reservations retain their models, even when they match the outgoing picker.
    if (
      scope === "queued-provider-change" &&
      (!queued.has(group) || !byId.get(group)?.followsThreadSelection)
    )
      continue;
    const pinned = pinnedCompactions.has(group) && queued.has(group);
    if (pinned && !message.followsThreadSelection) continue;
    const inherit = !follows(message);
    if (inherit && !modelSelectionsEqual(run.modelSelection, projection.thread.modelSelection))
      continue;
    if (scope === "queued-provider-change" && !pinned && !inherit) continue;
    const pin = pinned ? projection.thread.modelSelection : undefined;
    const events: Array<Omit<OrchestrationV2DomainEvent, "id">> = [];
    const common = { threadId: run.threadId, runId: run.id, occurredAt: now };
    if (pin || inherit) {
      events.push({
        ...common,
        type: "message.updated",
        payload: { ...message, followsThreadSelection: pin ? undefined : true, updatedAt: now },
      });
    }
    if (pin) {
      events.push({
        ...common,
        type: "run.updated",
        payload: { ...run, modelSelection: pin, providerInstanceId: pin.instanceId },
      });
    }
    yield { run, events, pinned };
  }
}
