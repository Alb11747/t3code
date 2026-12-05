import {
  type OrchestrationV2ConversationMessage,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  withMessageSenderNote,
} from "@t3tools/contracts";
import type { AgentMessageOffer } from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { hasClaudeSkillMention } from "../provider/Drivers/ClaudeSkillDispatch.ts";
import { isBufferedProviderNotification } from "./NotificationMailbox.ts";

// Commands and skills need their own prompt. Attachments and composer context belong only to
// their original message. QueuedRunOrder checks constraints that belong to the run.
const LEADING_COMMAND = /^\s*(?:\/|\p{Sc}[a-zA-Z0-9:_-]*[a-zA-Z])/u;

type BatchMessage = Pick<
  OrchestrationV2ConversationMessage,
  "createdBy" | "creationSource" | "senderThreadId" | "linkedSender" | "scheduledTaskId" | "text"
>;

export function isBatchableAgentText(text: string): boolean {
  return text.trim() !== "" && !LEADING_COMMAND.test(text) && !hasClaudeSkillMention(text);
}

function hasBatchableText(message: OrchestrationV2ConversationMessage): boolean {
  return (
    !isBufferedProviderNotification(message) &&
    message.attachments.length === 0 &&
    message.context === undefined &&
    message.idleCompaction === undefined &&
    isBatchableAgentText(message.text)
  );
}

export function isBatchableAgentMessage(message: OrchestrationV2ConversationMessage): boolean {
  const notification = message.notification;
  return (
    message.createdBy === "agent" &&
    (message.creationSource === "mcp" ||
      notification?.source.kind === "reporting_thread" ||
      notification?.source.kind === "background_task" ||
      (notification?.source.kind === "command" && notification.outcome !== "updated") ||
      message.delegatedCompletion !== undefined) &&
    message.scheduledTaskId === undefined &&
    hasBatchableText(message)
  );
}

/** One item of a shared turn: its text under the header that names its sender. */
export function batchItemText(message: BatchMessage): string {
  const noted = withMessageSenderNote(message, message.text);
  if (noted !== message.text) return noted;
  const sender =
    message.createdBy === "user"
      ? "[T3 Code: the user sent this message.]"
      : "[T3 Code: a notice from T3 Code, not a message from the user.]";
  return `${sender}\n\n${message.text}`;
}

/** The provider input already includes a known sender's note. Add the fallback only when absent. */
export function batchLeadPrefix(message: BatchMessage): string {
  return withMessageSenderNote(message, message.text) === message.text
    ? batchItemText(message).slice(0, -message.text.length)
    : "";
}

/**
 * Groups steers a tool boundary offers. Consecutive batchable offers share one native input, as
 * separate text blocks; the rest go one by one.
 */
export function groupAgentReportOffers(offers: ReadonlyArray<AgentMessageOffer>) {
  const groups: Array<{
    readonly lead: AgentMessageOffer;
    readonly offers: Array<AgentMessageOffer>;
    readonly blocks: Array<string> | undefined;
    size: number;
  }> = [];
  for (const offer of offers) {
    const block = offer.batchable === true ? batchItemText(offer) : undefined;
    const prior = groups.at(-1);
    if (
      prior?.blocks !== undefined &&
      block !== undefined &&
      prior.size + 2 + block.length <= PROVIDER_SEND_TURN_MAX_INPUT_CHARS
    ) {
      prior.offers.push(offer);
      prior.blocks.push(block);
      prior.size += 2 + block.length;
    } else {
      groups.push({
        lead: offer,
        offers: [offer],
        blocks: block === undefined ? undefined : [block],
        size: block?.length ?? 0,
      });
    }
  }
  return groups;
}
