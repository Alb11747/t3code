import {
  type OrchestrationV2ConversationMessage,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  withMessageSenderNote,
} from "@t3tools/contracts";
import type { AgentMessageOffer } from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { hasClaudeSkillMention } from "../provider/Drivers/ClaudeSkillDispatch.ts";

// Commands and skills need their own prompt. Attachments and composer context belong only to
// their original message. QueuedRunOrder checks constraints that belong to the run.
const LEADING_COMMAND = /^\s*(?:\/|\p{Sc}[a-zA-Z0-9:_-]*[a-zA-Z])/u;

type BatchMessage = Pick<
  OrchestrationV2ConversationMessage,
  | "createdBy"
  | "creationSource"
  | "senderThreadId"
  | "linkedSender"
  | "scheduledTaskId"
  | "attachments"
  | "text"
> &
  Partial<
    Pick<
      OrchestrationV2ConversationMessage,
      "notification" | "delegatedCompletion" | "context" | "idleCompaction"
    >
  >;

export function isBatchableMessage(message: BatchMessage): boolean {
  return (
    message.attachments.length === 0 &&
    message.context === undefined &&
    message.idleCompaction === undefined &&
    message.scheduledTaskId === undefined &&
    !isPullRequestWatchNotice(message) &&
    message.text.trim() !== "" &&
    !LEADING_COMMAND.test(message.text) &&
    !hasClaudeSkillMention(message.text)
  );
}

export function isPullRequestWatchNotice(message: Pick<BatchMessage, "notification">): boolean {
  const source = message.notification?.source;
  return source?.kind === "monitor" && source.pullRequest !== undefined;
}

/** One item of a shared turn: its text under the header that names its sender. */
export function batchItemText(message: BatchMessage): string {
  const noted = withMessageSenderNote(message, message.text);
  if (noted !== message.text) return noted;
  const note =
    message.notification !== undefined ||
    message.delegatedCompletion !== undefined ||
    message.creationSource === "server" ||
    message.creationSource === "provider"
      ? "[T3 Code: a notice from T3 Code, not a message from the user.]"
      : message.createdBy === "user"
        ? "[T3 Code: the user sent this message.]"
        : "[T3 Code: this message came through T3 Code, not from the user typing in this chat.]";
  return `${note}\n\n${message.text}`;
}

/** The provider input already includes a known sender's note. Add the fallback only when absent. */
export function batchLeadPrefix(message: BatchMessage): string {
  return withMessageSenderNote(message, message.text) === message.text
    ? batchItemText(message).slice(0, -message.text.length)
    : "";
}

export function ordinaryAgentReportText(message: BatchMessage): string | undefined {
  return isBatchableMessage(message) ? batchItemText(message) : undefined;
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
    const block = offer.batchable === true ? ordinaryAgentReportText(offer) : undefined;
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
