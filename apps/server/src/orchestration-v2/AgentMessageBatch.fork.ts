import {
  type OrchestrationV2ConversationMessage,
  withMessageSenderNote,
} from "@t3tools/contracts/orchestrationV2";
import { PROVIDER_SEND_TURN_MAX_INPUT_CHARS } from "@t3tools/contracts/chatAttachment";
import type { AgentMessageOffer } from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { hasClaudeSkillMention } from "../provider/Drivers/ClaudeSkillDispatch.ts";
import { coalesceInboxReports, compareInboxArrival } from "./ReportInboxBatch.fork.ts";
import { isBufferedProviderNotification } from "./NotificationMailbox.ts";
import { isDelegatedUsageNoticeId } from "./HoldNotice.fork.ts";
import { isStartAccountNoticeId } from "./StartAccountNotice.fork.ts";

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

export function isGeneratedReportText(
  message: Pick<OrchestrationV2ConversationMessage, "text" | "notification">,
) {
  return (
    message.notification?.source.kind === "reporting_thread" &&
    message.text.startsWith("[T3 Code: ")
  );
}

function hasBatchableText(message: OrchestrationV2ConversationMessage): boolean {
  return (
    !isBufferedProviderNotification(message) &&
    message.attachments.length === 0 &&
    message.context === undefined &&
    message.idleCompaction === undefined &&
    (isGeneratedReportText(message) || isBatchableAgentText(message.text))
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
      // Fork: usage notices to a delegated owner wait as timed FYIs and join any turn.
      (notification?.source.kind === "delegated_task" && isDelegatedUsageNoticeId(message.id)) ||
      isStartAccountNoticeId(message.id) ||
      message.delegatedCompletion !== undefined) &&
    message.scheduledTaskId === undefined &&
    hasBatchableText(message)
  );
}

/**
 * One item of a shared turn: its text under the header that names its sender. Commands and skill
 * mentions stay as sent, because providers read them from the start of the text. So does text the
 * server stores as the user's: an agent's answer to a question or an automatic continue, which a
 * header would turn into the user's own words.
 */
export function batchItemText(message: BatchMessage): string {
  const noted = withMessageSenderNote(message, message.text);
  if (
    noted !== message.text ||
    LEADING_COMMAND.test(message.text) ||
    (message.createdBy === "user" && message.creationSource === "server")
  )
    return noted;
  const sender =
    message.createdBy === "user"
      ? "[T3 Code: the user sent this message.]"
      : "[T3 Code: a notice from T3 Code, not a message from the user.]";
  return `${sender}\n\n${message.text}`;
}

/**
 * The header still missing from a provider text that opens with this message. That text already
 * includes a known sender's note, but a person's own text has none until it shares a turn.
 */
export function batchLeadPrefix(message: BatchMessage): string {
  const item = batchItemText(message);
  return withMessageSenderNote(message, message.text) === message.text
    ? item.slice(0, item.length - message.text.length)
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
  const arrivals: AgentMessageOffer[] = [];
  let batchStart = 0;
  for (let index = 0; index <= offers.length; index++) {
    const barrier = offers[index];
    if (barrier?.batchable === true) continue;
    arrivals.push(
      ...offers
        .slice(batchStart, index)
        .sort((a, b) =>
          compareInboxArrival(
            { id: a.messageId, createdAt: a.createdAt ?? a.report?.createdAt },
            { id: b.messageId, createdAt: b.createdAt ?? b.report?.createdAt },
          ),
        ),
    );
    if (barrier !== undefined) arrivals.push(barrier);
    batchStart = index + 1;
  }
  for (const offer of arrivals) {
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
  const renderGroup = (group: (typeof groups)[number]): Array<(typeof groups)[number]> => {
    if (group.offers.length < 2 || group.blocks === undefined) return [group];
    const receipts = coalesceInboxReports(
      group.offers.map((offer) => ({
        ...offer,
        id: offer.messageId,
        createdAt: offer.createdAt ?? offer.report?.createdAt,
        notification: offer.report?.notification,
      })),
    );
    const blocks = receipts.map(batchItemText);
    const size = blocks.join("\n\n").length;
    if (size > PROVIDER_SEND_TURN_MAX_INPUT_CHARS) {
      const tail = group.offers.at(-1)!;
      return [
        ...renderGroup({
          ...group,
          offers: group.offers.slice(0, -1),
          blocks: group.blocks.slice(0, -1),
        }),
        {
          lead: tail,
          offers: [tail],
          blocks: [batchItemText(tail)],
          size: group.blocks.at(-1)!.length,
        },
      ];
    }
    const positions = new Map(receipts.map((offer, index) => [offer.messageId, index]));
    const offers = group.offers.toSorted(
      (a, b) => (positions.get(a.messageId) ?? -1) - (positions.get(b.messageId) ?? -1),
    );
    return [
      {
        ...group,
        size,
        blocks,
        // The adapter reserves timeline ordinals in receipt order.
        offers: offers.map((offer) => {
          const position = positions.get(offer.messageId);
          const receipt = position === undefined ? undefined : receipts[position];
          const reportBatch =
            receipt === undefined
              ? ("omit" as const)
              : receipt.notification?.completedTurns === undefined ||
                  receipt.notification.detail === undefined
                ? undefined
                : {
                    completedTurns: receipt.notification.completedTurns,
                    fyiCount: receipt.notification.fyiCount,
                    detail: receipt.notification.detail,
                  };
          return reportBatch === undefined ? offer : { ...offer, reportBatch };
        }),
      },
    ];
  };
  return groups.flatMap(renderGroup);
}
