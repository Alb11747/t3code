import type * as DateTime from "effect/DateTime";
import {
  type OrchestrationV2ConversationMessage,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  withMessageSenderNote,
} from "@t3tools/contracts";
import type { AgentMessageOffer } from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { hasClaudeSkillMention } from "../provider/Drivers/ClaudeSkillDispatch.ts";
import {
  coalesceInboxReports,
  compareInboxArrival,
  inboxDeliveryHeader,
} from "./ReportInboxBatch.fork.ts";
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

export function isGeneratedReportText(
  message: Pick<OrchestrationV2ConversationMessage, "text" | "notification">,
) {
  return (
    message.notification?.source.kind === "reporting_thread" &&
    message.text.startsWith("[T3 Code: ")
  );
}

export function hasBatchableText(message: OrchestrationV2ConversationMessage): boolean {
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
export function groupAgentReportOffers(
  offers: ReadonlyArray<AgentMessageOffer>,
  deliveredAt?: DateTime.Utc,
) {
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
    const passive = group.offers.filter((offer) => offer.passive === true);
    if (
      group.blocks === undefined ||
      (group.offers.length < 2 && (deliveredAt === undefined || passive.length === 0))
    )
      return [group];
    const receipts = coalesceInboxReports(
      group.offers.map((offer) => ({
        ...offer,
        id: offer.messageId,
        createdAt: offer.createdAt ?? offer.report?.createdAt,
        notification: offer.report?.notification,
      })),
      undefined,
      group.offers.some((offer) => offer.passive !== undefined)
        ? new Set(passive.map((offer) => offer.messageId))
        : undefined,
      deliveredAt === undefined
        ? undefined
        : {
            deliveredAt,
            senderTitles: new Map(
              passive.flatMap(({ senderThreadId, senderTitle }) =>
                senderThreadId === undefined ? [] : [[senderThreadId, senderTitle] as const],
              ),
            ),
          },
    );
    const blocks = receipts.map(batchItemText);
    if (deliveredAt !== undefined && passive.length > 0) {
      blocks[0] = inboxDeliveryHeader(deliveredAt) + "\n\n" + blocks[0]!;
    }
    const size = blocks.join("\n\n").length;
    if (size > PROVIDER_SEND_TURN_MAX_INPUT_CHARS && group.offers.length > 1) {
      const tail = group.offers.at(-1)!;
      return [
        ...renderGroup({
          ...group,
          offers: group.offers.slice(0, -1),
          blocks: group.blocks.slice(0, -1),
        }),
        ...renderGroup({
          lead: tail,
          offers: [tail],
          blocks: [batchItemText(tail)],
          size: group.blocks.at(-1)!.length,
        }),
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
              : receipt.notification?.completedTurns === undefined &&
                  receipt.notification?.fyiCount === undefined &&
                  receipt.notification?.inboxDeliveredAt === undefined
                ? undefined
                : {
                    ...(receipt.notification.source.kind === "agent_fyi" &&
                    receipt.notification.inboxDeliveredAt !== undefined
                      ? { summary: receipt.notification.summary }
                      : {}),
                    completedTurns: receipt.notification.completedTurns,
                    fyiCount: receipt.notification.fyiCount,
                    inboxSentAt: receipt.notification.inboxSentAt,
                    inboxDeliveredAt: receipt.notification.inboxDeliveredAt,
                    inboxEntries: receipt.notification.inboxEntries,
                    detail:
                      receipt.notification.detail ??
                      receipt.notification.inboxEntries?.map(({ text }) => text).join("\n\n") ??
                      "",
                  };
          return reportBatch === undefined ? offer : { ...offer, reportBatch };
        }),
      },
    ];
  };
  return groups.flatMap(renderGroup);
}
