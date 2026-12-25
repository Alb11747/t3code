import type { MessageId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2RuntimeRequest } from "@t3tools/contracts/orchestrationV2";

/** A pending request the turn waits on. An async question stays open while the agent works on. */
export const isBlockingRuntimeRequest = (
  request: Pick<OrchestrationV2RuntimeRequest, "status" | "responseCapability">,
): boolean => request.status === "pending" && request.responseCapability.type !== "message";

/**
 * Whether a message answers a question card. After a restart nobody knows if the agent read the
 * steers it had not confirmed, so a person decides about those. An answer goes out again: its card
 * is closed, and it repeats the question, so a second copy does no harm (rules.md#restart-delivery).
 */
export const answersQuestionCard = (messageId: MessageId): boolean =>
  messageId.startsWith("async-answer:");
