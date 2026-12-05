import {
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
  isSlashCommand,
  parseGoalCommand,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
} from "@t3tools/contracts";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import { projectComposerContextForProvider } from "@t3tools/shared/composerContextReferences";
import * as DateTime from "effect/DateTime";
import { hasClaudeSkillMention } from "../provider/Drivers/ClaudeSkillDispatch.ts";
import { coalesceInboxReports, compareInboxArrival } from "./ReportInboxBatch.fork.ts";
import {
  batchItemText,
  hasBatchableText,
  isBatchableAgentMessage,
  isGeneratedReportText,
} from "./AgentMessageBatch.fork.ts";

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
        withNowBeforeQueue(projection, orderedWithSteers),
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

function withNowBeforeQueue(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
  ordered: ReadonlyArray<OrchestrationV2Run>,
) {
  const messages = new Map(projection.messages.map((message) => [message.id, message]));
  const prerequisites = new Set(
    ordered.flatMap((run) => [run.afterCompactionMessageId, run.steerAfterCompactionMessageId]),
  );
  const first: OrchestrationV2Run[] = [];
  const now: OrchestrationV2Run[] = [];
  const queued: OrchestrationV2Run[] = [];
  for (const run of ordered) {
    const message = messages.get(run.userMessageId);
    if (
      prerequisites.has(run.userMessageId) ||
      run.restartContinuationOfRunId !== undefined ||
      run.usageLimitContinuationOfRunId !== undefined ||
      (run.queuePosition === 1 && message !== undefined && isSlashCommand(message))
    )
      first.push(run);
    else if (isNowDelivery(run, message)) now.push(run);
    else queued.push(run);
  }
  now.sort((a, b) => {
    const first = messages.get(a.userMessageId);
    const second = messages.get(b.userMessageId);
    return (first && second ? compareInboxArrival(first, second) : 0) || a.ordinal - b.ordinal;
  });
  return [...first, ...now, ...queued];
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

export function queuedAgentReportBatch(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
  first: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage,
  ordered = queuedRunsInDeliveryOrder(projection),
  providerText?: string,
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
    firstReport !== undefined &&
    (first.status === "queued" ? ordered[0]?.id === first.id : first.batchQueuedReports === true);
  const addCandidate = (run: OrchestrationV2Run, member: OrchestrationV2ConversationMessage) => {
    const text = projectComposerContextForProvider({ text: batchItemText(member), records: [] });
    if (!isPassiveInboxRun(run) && !isGeneratedReportText(member) && hasClaudeSkillMention(text))
      return false;
    candidates.push({ run, message: member, size: text.length + 2 });
    return true;
  };
  // Inbox items follow the receiving conversation across model and session changes.
  for (const run of projection.runs) {
    if (run.id === first.id || !isPassiveInboxRun(run) || run.boundaryOffer !== undefined) continue;
    const member = messages.get(run.userMessageId);
    if (member !== undefined) addCandidate(run, member);
  }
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
  candidates.sort(
    (a, b) =>
      compareInboxArrival(a.message, b.message) ||
      (a.message.createdAt === undefined || b.message.createdAt === undefined
        ? 0
        : a.run.ordinal - b.run.ordinal),
  );
  // A collapsed report can add framing to a set of very short notices.
  const lead = providerText ?? firstReport ?? batchItemText(message);
  const members: Array<{ run: OrchestrationV2Run; message: OrchestrationV2ConversationMessage }> =
    [];
  let size = lead.length;
  for (const { run, message, size: addition } of candidates) {
    if (size + addition > PROVIDER_SEND_TURN_MAX_INPUT_CHARS) break;
    members.push({ run, message });
    size += addition;
  }
  while (members.length > 0) {
    const delivery = coalesceInboxReports(
      orderQueuedBatchMessages([{ message, run: first }, ...members]),
      message.id,
      new Set(members.flatMap(({ run, message }) => (isPassiveInboxRun(run) ? [message.id] : []))),
    );
    const text = delivery
      .map((entry) => (entry === message ? lead : batchItemText(entry)))
      .join("\n\n");
    if (text.length <= PROVIDER_SEND_TURN_MAX_INPUT_CHARS) break;
    members.pop();
  }
  return members;
}

// Output schemas, delegated startup, plan implementation, and workspace setup bind the run
// to one message. The caller checks model compatibility against the lead.
function blocksQueuedBatch(run: OrchestrationV2Run) {
  return (
    isExplicitQueue(run) ||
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
