import {
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
  parseGoalCommand,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
} from "@t3tools/contracts";
import { isSlashCommand } from "@t3tools/shared/composerTrigger";
import { expandAssistantCitationsForProvider } from "@t3tools/shared/assistantCitations";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import { projectComposerContextForProvider } from "@t3tools/shared/composerContextReferences";
import * as DateTime from "effect/DateTime";
import { hasClaudeSkillMention } from "../provider/Drivers/ClaudeSkillDispatch.ts";
import {
  coalesceInboxReports,
  compareInboxArrival,
  inboxDeliveryHeader,
  INBOX_SENDER_TITLE_CHARS,
} from "./ReportInboxBatch.fork.ts";
import {
  batchItemText,
  batchLeadPrefix,
  hasBatchableText,
  isBatchableAgentMessage,
  isGeneratedReportText,
} from "./AgentMessageBatch.fork.ts";
import { providerPromptText, type ProviderPromptMessage } from "./ProviderPromptText.fork.ts";

export function isAutomaticCompletionRun(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
  run: OrchestrationV2Run,
): boolean {
  return projection.messages.some(
    (message) => message.id === run.userMessageId && message.delegatedCompletion !== undefined,
  );
}

/** `boundaryMessageIds` marks steers waiting for a tool boundary; like Auto, they stop at a fresh context. */
export function queuedSteeringRunIds(
  runs: ReadonlyArray<OrchestrationV2Run>,
  boundaryMessageIds: ReadonlySet<string> = new Set(),
) {
  const queuedMessageIds = new Set(
    runs.filter((run) => run.status === "queued").map((run) => run.userMessageId),
  );
  const firstFreshPosition = Math.min(
    ...runs
      .filter((run) => run.status === "queued" && run.freshContext === true)
      .map((run) => run.queuePosition ?? run.ordinal),
  );
  return new Set(
    runs
      .filter(
        (run) =>
          run.status === "queued" &&
          !isPassiveInboxRun(run) &&
          (run.steerAfterCompactionMessageId === undefined ||
            !queuedMessageIds.has(run.steerAfterCompactionMessageId)) &&
          (run.deliveryIntent === "steer" ||
            ((run.deliveryIntent === "auto" || boundaryMessageIds.has(run.userMessageId)) &&
              (run.queuePosition ?? run.ordinal) < firstFreshPosition)),
      )
      .map((run) => run.id),
  );
}

export function queuedRunPriorities(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
) {
  const messages = new Map(projection.messages.map((message) => [message.id, message]));
  const byMessageId = new Map(projection.runs.map((run) => [run.userMessageId, run]));
  const triggers = new Map<OrchestrationV2Run["id"], OrchestrationV2Run>();
  const systemCompactions = new Set<OrchestrationV2Run["id"]>();
  const compare = (a: OrchestrationV2Run, b: OrchestrationV2Run) =>
    (messages.get(a.userMessageId)?.createdAt ?? a.requestedAt).epochMilliseconds -
      (messages.get(b.userMessageId)?.createdAt ?? b.requestedAt).epochMilliseconds ||
    a.ordinal - b.ordinal;
  for (const run of projection.runs) {
    if (run.status !== "queued" || run.queueHeld === true) continue;
    const prerequisite = run.afterCompactionMessageId ?? run.steerAfterCompactionMessageId;
    if (prerequisite === undefined) continue;
    const compact = byMessageId.get(prerequisite);
    if (compact?.status !== "queued") continue;
    const message = messages.get(prerequisite);
    if (message?.createdBy === "system" || message?.creationSource === "server") {
      systemCompactions.add(compact.id);
    } else if (run.nowDelivery === true) {
      const previous = triggers.get(compact.id);
      if (previous === undefined || compare(run, previous) < 0) triggers.set(compact.id, run);
    }
  }
  return {
    priority(run: OrchestrationV2Run) {
      const message = messages.get(run.userMessageId);
      if (
        systemCompactions.has(run.id) ||
        run.manualContinuationOfRunId !== undefined ||
        run.restartContinuationOfRunId !== undefined ||
        run.usageLimitContinuationOfRunId !== undefined ||
        (run.queuePosition === 1 && message !== undefined && isSlashCommand(message))
      )
        return 3;
      if (run.restartDelivery === true) return 2;
      return isNowDelivery(run, message) || triggers.has(run.id) ? 1 : 0;
    },
    compareNow(a: OrchestrationV2Run, b: OrchestrationV2Run) {
      return compare(triggers.get(a.id) ?? a, triggers.get(b.id) ?? b) || a.ordinal - b.ordinal;
    },
  };
}

export function queuedRunsInDeliveryOrder(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
): ReadonlyArray<OrchestrationV2Run> {
  const goalMessageIds = new Set(
    projection.messages
      .filter((message) => parseGoalCommand(message) !== null)
      .map((message) => message.id),
  );
  const automaticCompletionMessageIds = new Set(
    projection.messages
      .filter((message) => message.delegatedCompletion !== undefined)
      .map((message) => message.id),
  );
  const steeringRunIds = queuedSteeringRunIds(projection.runs);
  const queued = projection.runs
    .filter((run) => run.status === "queued" && !isPassiveInboxRun(run))
    .toSorted(
      (left, right) =>
        (left.queuePosition ?? left.ordinal) - (right.queuePosition ?? right.ordinal) ||
        left.ordinal - right.ordinal,
    );
  const tiers = queuedRunPriorities(projection);
  const completions = queued.filter((run) => automaticCompletionMessageIds.has(run.userMessageId));
  const messages = queued.filter((run) => !automaticCompletionMessageIds.has(run.userMessageId));
  // Completions and messages each keep their queue order and interleave by request time,
  // so neither kind can hold the other back while more of it keeps arriving.
  const ordered: Array<OrchestrationV2Run> = [];
  let completionIndex = 0;
  let messageIndex = 0;
  for (;;) {
    const completion = completions[completionIndex];
    const message = messages[messageIndex];
    if (completion === undefined || message === undefined) {
      const orderedWithSteers = withBoundarySteersFirst(projection, queued, steeringRunIds, [
        ...ordered,
        ...completions.slice(completionIndex),
        ...messages.slice(messageIndex),
      ]).toSorted((left, right) => {
        const commandPriority =
          Number(right.queuePosition === 1 && goalMessageIds.has(right.userMessageId)) -
          Number(left.queuePosition === 1 && goalMessageIds.has(left.userMessageId));
        return (
          commandPriority ||
          Number(steeringRunIds.has(right.id)) - Number(steeringRunIds.has(left.id))
        );
      });
      return withCompactionFollowUpsNext(
        projection.runs,
        orderedWithSteers.toSorted((left, right) => {
          const priority = tiers.priority(left);
          const order = tiers.priority(right) - priority;
          return order || (priority === 1 ? tiers.compareNow(left, right) : 0);
        }),
      );
    }
    const completionAt = DateTime.toEpochMillis(completion.requestedAt);
    const messageAt = DateTime.toEpochMillis(message.requestedAt);
    // Same-millisecond requests follow commit order.
    if (
      completionAt < messageAt ||
      (completionAt === messageAt && completion.ordinal < message.ordinal)
    ) {
      ordered.push(completion);
      completionIndex += 1;
    } else {
      ordered.push(message);
      messageIndex += 1;
    }
  }
}

export function isExplicitQueue(run: Pick<OrchestrationV2Run, "explicitQueue" | "queueIntent">) {
  return run.explicitQueue === true || run.queueIntent === "queue";
}

export function isNowDelivery(
  run: OrchestrationV2Run,
  message?: OrchestrationV2ConversationMessage,
) {
  return (
    run.inboxOnly !== true &&
    !isExplicitQueue(run) &&
    (run.nowDelivery === true ||
      run.deliveryIntent !== undefined ||
      run.queueIntent === "auto" ||
      message?.atToolBoundary === true ||
      message?.notification?.source.kind === "reporting_thread")
  );
}

export function isQueuePrerequisite(
  run: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage | undefined,
  prerequisites: ReadonlySet<OrchestrationV2Run["userMessageId"] | undefined>,
) {
  return (
    prerequisites.has(run.userMessageId) ||
    run.manualContinuationOfRunId !== undefined ||
    run.restartContinuationOfRunId !== undefined ||
    run.usageLimitContinuationOfRunId !== undefined ||
    (run.queuePosition === 1 && message !== undefined && isSlashCommand(message))
  );
}

export function orderQueuedBatchMessages(
  members: ReadonlyArray<{
    run: Pick<OrchestrationV2Run, "ordinal">;
    message: OrchestrationV2ConversationMessage;
  }>,
) {
  return members
    .toSorted((a, b) => compareInboxArrival(a.message, b.message) || a.run.ordinal - b.run.ordinal)
    .map(({ message }) => message);
}

type QueuedInput = { run: OrchestrationV2Run; message: OrchestrationV2ConversationMessage };

function compareQueuedInputs(a: QueuedInput, b: QueuedInput) {
  return compareInboxArrival(a.message, b.message) || a.run.ordinal - b.run.ordinal;
}

function pendingInbox(projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">) {
  const messages = new Map(projection.messages.map((message) => [message.id, message]));
  return projection.runs
    .flatMap((run) => {
      if (!isPassiveInboxRun(run) || run.boundaryOffer !== undefined) return [];
      const message = messages.get(run.userMessageId);
      return message === undefined ? [] : [{ run, message }];
    })
    .sort(compareQueuedInputs);
}

type InboxSizeMessage = Parameters<typeof coalesceInboxReports>[0][number];

function renderedInboxSize(
  messages: ReadonlyArray<InboxSizeMessage>,
  passiveIds: ReadonlySet<OrchestrationV2ConversationMessage["id"]>,
  lead?: { message: OrchestrationV2ConversationMessage; text: string },
  deliveredAt?: DateTime.Utc,
) {
  const options =
    deliveredAt === undefined || passiveIds.size === 0
      ? undefined
      : {
          deliveredAt,
          // Sender titles are loaded at binding, after the scheduler decides whether to split.
          senderTitles: new Map(
            messages.flatMap(({ id, senderThreadId, linkedSender }) =>
              passiveIds.has(id) && senderThreadId !== undefined && linkedSender === undefined
                ? [[senderThreadId, "x".repeat(INBOX_SENDER_TITLE_CHARS)] as const]
                : [],
            ),
          ),
        };
  const text = coalesceInboxReports(messages, lead?.message.id, passiveIds, options)
    .map((entry) =>
      entry === lead?.message
        ? lead.text
        : projectComposerContextForProvider({ text: batchItemText(entry), records: [] }),
    )
    .join("\n\n");
  const header = options === undefined ? "" : inboxDeliveryHeader(options.deliveredAt) + "\n\n";
  return expandAssistantCitationsForProvider(header + text).length;
}

// The relative age can gain digits as the item waits for delivery.
const FYI_WAIT_AGE_HEADROOM_CHARS = 10;

export function fyiInputSize(
  message: Omit<InboxSizeMessage, "createdAt">,
  now: DateTime.Utc,
): number {
  return (
    renderedInboxSize([{ ...message, createdAt: now }], new Set([message.id]), undefined, now) +
    FYI_WAIT_AGE_HEADROOM_CHARS
  );
}

export function inboxTriggerSize(
  message: ProviderPromptMessage,
  outputSchema: OrchestrationV2Run["outputSchema"],
  includeQueuedReports = false,
): number {
  if (isSlashCommand(message)) return PROVIDER_SEND_TURN_MAX_INPUT_CHARS;
  const prefix = includeQueuedReports ? batchLeadPrefix(message) : "";
  return expandAssistantCitationsForProvider(prefix + providerPromptText(message, outputSchema))
    .length;
}

export function inboxOverflowLead(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
  triggerSize: number,
  trigger?: QueuedInput,
  deliveredAt?: DateTime.Utc,
) {
  const inbox = pendingInbox(projection).filter(
    (item) => trigger === undefined || compareQueuedInputs(item, trigger) < 0,
  );
  if (inbox.length === 0) return undefined;
  const messages = inbox.map(({ message }) => message);
  const passiveIds = new Set(messages.map(({ id }) => id));
  return renderedInboxSize(messages, passiveIds, undefined, deliveredAt) + 2 + triggerSize >
    PROVIDER_SEND_TURN_MAX_INPUT_CHARS
    ? inbox[0]?.run
    : undefined;
}

export function queuedAgentReportBatch(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
  first: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage,
  ordered = queuedRunsInDeliveryOrder(projection),
  providerText?: string,
  deliveredAt?: DateTime.Utc,
) {
  const firstReport = queuedAgentReportText(
    first.status === "queued" ? first : { ...first, startedAt: null },
    message,
  );
  const messages = new Map(projection.messages.map((row) => [row.id, row]));
  const candidates: Array<{
    run: OrchestrationV2Run;
    message: OrchestrationV2ConversationMessage;
    size: number;
  }> = [];
  const includeQueuedReports =
    first.inboxOnly !== true &&
    firstReport !== undefined &&
    (first.status === "queued" ? ordered[0]?.id === first.id : first.batchQueuedReports === true);
  const addCandidate = (run: OrchestrationV2Run, member: OrchestrationV2ConversationMessage) => {
    const text = projectComposerContextForProvider({ text: batchItemText(member), records: [] });
    if (!isPassiveInboxRun(run) && !isGeneratedReportText(member) && hasClaudeSkillMention(text))
      return false;
    candidates.push({ run, message: member, size: text.length + 2 });
    return true;
  };
  if (includeQueuedReports) {
    for (const run of first.status === "queued" ? ordered.slice(1) : ordered) {
      const member = messages.get(run.userMessageId);
      if (
        run.id === first.id ||
        !canJoinQueuedBatch(first, run) ||
        member === undefined ||
        !canBatchQueuedMessage(run, member) ||
        (first.nowDelivery === true && !isNowDelivery(run, member)) ||
        !addCandidate(run, member)
      )
        break;
    }
  }
  const prompts = candidates.toSorted(compareQueuedInputs);
  const trigger =
    first.inboxTriggerMessageId === undefined
      ? undefined
      : projection.runs.find((run) => run.userMessageId === first.inboxTriggerMessageId);
  const triggerMessage = trigger === undefined ? undefined : messages.get(trigger.userMessageId);
  const cutoff =
    trigger !== undefined && triggerMessage !== undefined
      ? { run: trigger, message: triggerMessage }
      : (prompts.at(-1) ?? { run: first, message });
  // A prompt may bring earlier inbox input from a previous provider session.
  for (const item of pendingInbox(projection)) {
    if (item.run.id !== first.id && compareQueuedInputs(item, cutoff) < 0)
      addCandidate(item.run, item.message);
  }
  candidates.sort(compareQueuedInputs);
  const lead =
    providerText ??
    projectComposerContextForProvider({
      text: firstReport ?? batchItemText(message),
      records: message.context?.records ?? [],
    });
  const fits = (members: ReadonlyArray<QueuedInput>) => {
    const inputs = [{ message, run: first }, ...members];
    const passiveIds = new Set(
      inputs.flatMap(({ run, message }) => (run.inboxOnly === true ? [message.id] : [])),
    );
    return (
      renderedInboxSize(
        orderQueuedBatchMessages(inputs),
        passiveIds,
        { message, text: lead },
        deliveredAt,
      ) <= PROVIDER_SEND_TURN_MAX_INPUT_CHARS
    );
  };
  // The overflow planner measures rendered input. Check that same input
  // before falling back to a prefix for a batch that really is too large.
  if (fits(candidates)) return candidates;
  const requiredContext =
    trigger === undefined
      ? candidates.filter(
          (item) =>
            isPassiveInboxRun(item.run) && compareQueuedInputs(item, { run: first, message }) < 0,
        )
      : candidates;
  if (requiredContext.length < candidates.length && fits(requiredContext)) return requiredContext;

  const members: Array<{ run: OrchestrationV2Run; message: OrchestrationV2ConversationMessage }> =
    [];
  let size = lead.length;
  for (const { run, message, size: addition } of candidates) {
    if (size + addition > PROVIDER_SEND_TURN_MAX_INPUT_CHARS) break;
    members.push({ run, message });
    size += addition;
  }
  while (members.length > 0) {
    if (trigger === undefined) {
      const lastPrompt = members.findLast(({ run }) => !isPassiveInboxRun(run)) ?? {
        run: first,
        message,
      };
      while (
        members.at(-1) !== undefined &&
        isPassiveInboxRun(members.at(-1)!.run) &&
        compareQueuedInputs(members.at(-1)!, lastPrompt) > 0
      )
        members.pop();
      if (members.length === 0) break;
    }
    if (fits(members)) break;
    members.pop();
  }
  return members;
}

// Output schemas, delegated startup, plan implementation, and workspace setup bind the run
// to one message. The caller checks model compatibility against the lead.
function blocksQueuedBatch(run: OrchestrationV2Run) {
  return (
    isExplicitQueue(run) ||
    run.restartDelivery === true ||
    run.startedAt !== null ||
    run.queuedReportMessageIds !== undefined ||
    run.queueHeld === true ||
    run.boundaryOffer !== undefined ||
    run.afterCompactionMessageId !== undefined ||
    run.keepFullHistory === true ||
    run.freshContext === true ||
    run.outputSchema !== undefined ||
    run.delegatedTaskId !== undefined ||
    run.sourcePlanRef !== undefined ||
    run.workspacePreparation !== undefined ||
    run.manualContinuationOfRunId !== undefined ||
    run.restartContinuationOfRunId !== undefined ||
    run.usageLimitContinuationOfRunId !== undefined
  );
}

function canJoinQueuedBatch(first: OrchestrationV2Run, next: OrchestrationV2Run) {
  return (
    !blocksQueuedBatch(next) &&
    ((first.nowDelivery !== true && next.nowDelivery !== true) ||
      (first.explicitQueue !== true &&
        first.queueIntent !== "queue" &&
        next.explicitQueue !== true &&
        next.queueIntent !== "queue")) &&
    next.providerThreadId === first.providerThreadId &&
    modelSelectionsEqual(next.modelSelection, first.modelSelection)
  );
}

function queuedAgentReportText(
  run: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage | undefined,
) {
  if (message === undefined || !canBatchQueuedMessage(run, message)) return undefined;
  return batchItemText(message);
}

export function canBatchQueuedMessage(
  run: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage,
): boolean {
  return (
    !blocksQueuedBatch(run) &&
    (message.senderThreadId !== run.threadId || run.inboxOnly === true) &&
    (isBatchableAgentMessage(message) ||
      (message.createdBy === "user" &&
        message.scheduledTaskId === undefined &&
        run.nowDelivery === true &&
        hasBatchableText(message)))
  );
}

export const isPassiveInboxRun = (run: OrchestrationV2Run) =>
  run.status === "queued" && run.inboxOnly === true && run.deliveryUncertain !== true;

export function withDirectBatch(
  run: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage,
): OrchestrationV2Run {
  return run.status === "starting" && canBatchQueuedMessage(run, message)
    ? { ...run, batchQueuedReports: true }
    : run;
}

/**
 * A steer that missed its tool boundary moves ahead of the plain messages committed before it.
 * Completions keep their place, so one never passes a message committed before it. Like Auto, a
 * steer stops at a fresh context.
 */
function withBoundarySteersFirst(
  projection: Pick<OrchestrationV2ThreadProjection, "messages">,
  queued: ReadonlyArray<OrchestrationV2Run>,
  steeringRunIds: ReadonlySet<OrchestrationV2Run["id"]>,
  merged: ReadonlyArray<OrchestrationV2Run>,
): Array<OrchestrationV2Run> {
  const boundaryMessageIds = new Set(
    projection.messages
      .filter(
        (message) => message.atToolBoundary === true && message.delegatedCompletion === undefined,
      )
      .map((message) => message.id),
  );
  const completionMessageIds = new Set(
    projection.messages
      .filter((message) => message.delegatedCompletion !== undefined)
      .map((message) => message.id),
  );
  const boundarySteerIds = queuedSteeringRunIds(queued, boundaryMessageIds);
  const result: Array<OrchestrationV2Run> = [];
  let firstPlain = -1;
  for (const run of merged) {
    if (boundarySteerIds.has(run.id) && !steeringRunIds.has(run.id)) {
      if (firstPlain === -1) result.push(run);
      else result.splice(firstPlain++, 0, run);
      continue;
    }
    if (
      firstPlain === -1 &&
      !steeringRunIds.has(run.id) &&
      !completionMessageIds.has(run.userMessageId)
    )
      firstPlain = result.length;
    result.push(run);
  }
  return result;
}

/**
 * A message sent with a compaction is the first turn after it: it follows its queued compaction
 * directly, or leads the queue once that compaction has started. Nothing else, however urgent,
 * runs in between. A follow-up whose compaction failed is held and loses this place.
 */
function withCompactionFollowUpsNext(
  runs: ReadonlyArray<OrchestrationV2Run>,
  sorted: ReadonlyArray<OrchestrationV2Run>,
): ReadonlyArray<OrchestrationV2Run> {
  const compactionOf = (run: OrchestrationV2Run) =>
    runs.find((candidate) => candidate.userMessageId === run.afterCompactionMessageId);
  const followUps = sorted.filter(
    (run) =>
      run.afterCompactionMessageId !== undefined &&
      run.queueHeld !== true &&
      !ENDED_WITHOUT_COMPACTING.has(compactionOf(run)?.status ?? "queued"),
  );
  if (followUps.length === 0) return sorted;
  const rest = sorted.filter((run) => !followUps.includes(run));
  const ordered = followUps.filter((run) => compactionOf(run)?.status !== "queued");
  for (const run of rest) {
    ordered.push(
      run,
      ...followUps.filter((followUp) => followUp.afterCompactionMessageId === run.userMessageId),
    );
  }
  return ordered;
}

const ENDED_WITHOUT_COMPACTING = new Set<OrchestrationV2Run["status"]>([
  "failed",
  "cancelled",
  "interrupted",
  "rolled_back",
]);
