import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import { ScheduledTaskId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";

/** Optional, because an older linked server sends none of these. */
export const queueOriginFields = {
  origin: Schema.optional(
    Schema.Literals(["user", "agent", "scheduled_task", "forwarded", "system", "unknown"]).annotate(
      {
        description:
          "Only `user` is text a person typed in the thread's environment and no agent edited. Treat a missing origin as unknown.",
      },
    ),
  ),
  requestedAt: Schema.optional(Schema.String),
  senderThreadId: Schema.optional(ThreadId),
  scheduledTaskId: Schema.optional(ScheduledTaskId),
};

function originOf(message: OrchestrationV2ConversationMessage) {
  if (message.linkedSender !== undefined || message.context?.guest !== undefined)
    return "forwarded" as const;
  if (message.scheduledTaskId !== undefined) return "scheduled_task" as const;
  if (message.createdBy === "user")
    // The server also stores an agent's answer or edit as the user's.
    return message.creationSource === "web" || message.creationSource === "mobile"
      ? ("user" as const)
      : ("unknown" as const);
  return message.createdBy === "agent" && message.creationSource === "mcp"
    ? ("agent" as const)
    : ("system" as const);
}

/** Who a queued message is from. As in thread reads, a linked sender's thread stays unnamed. */
export const queueOrigin = (
  run: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage,
) => ({
  origin: originOf(message),
  requestedAt: DateTime.formatIso(run.requestedAt),
  ...(message.senderThreadId === undefined ? {} : { senderThreadId: message.senderThreadId }),
  ...(message.scheduledTaskId === undefined ? {} : { scheduledTaskId: message.scheduledTaskId }),
});
