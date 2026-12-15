import type {
  OrchestrationV2Command,
  OrchestrationV2ConversationMessage,
  OrchestratorMcpQueueEntry,
} from "@t3tools/contracts";

type Dispatch = Extract<OrchestrationV2Command, { type: "message.dispatch" }>;

function clientInput(input: Dispatch | OrchestrationV2ConversationMessage) {
  return (
    input.createdBy === "user" &&
    (input.creationSource === "web" || input.creationSource === "mobile") &&
    input.senderThreadId === undefined &&
    input.linkedSender === undefined &&
    input.scheduledTaskId === undefined &&
    input.context?.guest === undefined &&
    input.idleCompaction === undefined &&
    input.notification === undefined &&
    input.delegatedCompletion === undefined
  );
}

export function queueProvenance(
  command: Dispatch,
  messages: ReadonlyArray<OrchestrationV2ConversationMessage>,
) {
  if (command.viaLink === true || command.context?.guest !== undefined)
    return { isForwarded: true as const };
  const direct = clientInput(command);
  if (!direct && command.creationSource !== "mcp") return {};
  // A declined steer reuses its message ID and original creator, even after an agent edit.
  const previous = messages.find((message) => message.id === command.messageId);
  if (previous?.isForwarded === true || previous?.context?.guest !== undefined)
    return { isForwarded: true as const };
  if (
    !direct ||
    command.guestMessageId !== undefined ||
    command.restartContinuationOfRunId !== undefined ||
    command.usageLimitContinuationOfRunId !== undefined ||
    command.manualContinuationOfRunId !== undefined ||
    command.sourcePlanRef !== undefined
  )
    return {};
  if (
    previous === undefined
      ? command.steerFollowUpOfRunId !== undefined
      : previous.isDirectUser !== true
  )
    return {};
  return { isDirectUser: true as const };
}

export function queueOrigin(
  message: OrchestrationV2ConversationMessage,
): OrchestratorMcpQueueEntry["origin"] {
  if (
    message.isForwarded === true ||
    message.linkedSender !== undefined ||
    message.context?.guest !== undefined
  )
    return "forwarded";
  if (message.scheduledTaskId !== undefined) return "scheduled_task";
  if (message.senderThreadId !== undefined || message.createdBy === "agent") return "agent";
  if (message.isDirectUser === true && clientInput(message)) return "user";
  if (
    message.createdBy === "system" ||
    message.creationSource === "server" ||
    message.notification !== undefined ||
    message.idleCompaction !== undefined
  )
    return "system";
  return "unknown";
}
