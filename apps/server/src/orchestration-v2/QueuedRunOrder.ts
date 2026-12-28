import type { MessageId } from "@t3tools/contracts/baseSchemas";
import {
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
  parseGoalCommand,
} from "@t3tools/contracts/orchestrationV2";
import { PROVIDER_SEND_TURN_MAX_INPUT_CHARS } from "@t3tools/contracts/chatAttachment";
import { isPassiveInboxRun } from "@t3tools/provider-core/server/subagentProjection";
import { isSlashCommand } from "@t3tools/shared/composerTrigger";
import { projectComposerContextForProvider } from "@t3tools/shared/composerContextReferences";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import * as DateTime from "effect/DateTime";
import { hasClaudeSkillMention } from "../provider/Drivers/ClaudeSkillDispatch.ts";
import { coalesceInboxReportsWithin, compareInboxArrival } from "./ReportInboxBatch.fork.ts";
import {
  batchItemText,
  isBatchableAgentMessage,
  isGeneratedReportText,
} from "./AgentMessageBatch.fork.ts";

// Stored queue positions only order runs within one of these lanes; nothing keeps them comparable
// across lanes, so each lane is ordered by itself.
const LANES = ["completion", "notification", "message"] as const;

function queueLane(
  message: Pick<OrchestrationV2ConversationMessage, "delegatedCompletion" | "notification">,
): (typeof LANES)[number] {
  if (message.delegatedCompletion !== undefined) return "completion";
  return message.notification === undefined ? "message" : "notification";
}

/** A delegated completion or wake notification: delivered in request order, never moved by hand. */
export function isAutomaticCompletionRun(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
  run: OrchestrationV2Run,
): boolean {
  return projection.messages.some(
    (message) => message.id === run.userMessageId && queueLane(message) !== "message",
  );
}

/** `boundaryMessageIds` marks steers waiting for a tool boundary; like Auto, they stop at a fresh context. */
export function queuedSteeringRunIds(
  runs: ReadonlyArray<OrchestrationV2Run>,
  boundaryMessageIds: ReadonlySet<string> = new Set(),
) {
  // A native wake can pass a parked run, but cannot claim it or the steers behind it.
  if (
    runs.some(
      (run) =>
        run.status === "queued" && run.waitsForBackgroundWork?.reason === "claude_replacement",
    )
  )
    return new Set<OrchestrationV2Run["id"]>();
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

export function queuedNowRunIds(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
) {
  const ids = queuedSteeringRunIds(
    projection.runs,
    new Set(
      projection.messages.filter((message) => message.atToolBoundary === true).map(({ id }) => id),
    ),
  );
  for (const run of projection.runs) {
    if (run.status === "queued" && !isPassiveInboxRun(run) && run.nowDelivery === true) {
      ids.add(run.id);
    }
  }
  return ids;
}

export function queuedRunPriorities(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
) {
  const nowIds = queuedNowRunIds(projection);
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
        // Moving a message above a restart's by hand takes its turn away.
        (run.queuePosition === 1 &&
          (run.startsNext === true ||
            (message !== undefined && parseGoalCommand(message) !== null)))
      )
        return 2;
      return nowIds.has(run.id) || triggers.has(run.id) ? 1 : 0;
    },
    compareNow(a: OrchestrationV2Run, b: OrchestrationV2Run) {
      return compare(triggers.get(a.id) ?? a, triggers.get(b.id) ?? b) || a.ordinal - b.ordinal;
    },
  };
}

export function queuedRunsInDeliveryOrder(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
  agentNowArriving = false,
): ReadonlyArray<OrchestrationV2Run> {
  const queued = projection.runs.filter(
    (run) => run.status === "queued" && !isPassiveInboxRun(run),
  );
  if (queued.length < 2) return queued;

  const queuedIds = new Set(queued.map((run) => run.userMessageId));
  const laneByMessageId = new Map<MessageId, (typeof LANES)[number]>();
  for (const message of projection.messages) {
    if (queuedIds.has(message.id)) laneByMessageId.set(message.id, queueLane(message));
  }
  queued.sort(
    (left, right) =>
      (left.queuePosition ?? left.ordinal) - (right.queuePosition ?? right.ordinal) ||
      left.ordinal - right.ordinal,
  );
  const goalMessageIds = new Set(
    projection.messages
      .filter((message) => queuedIds.has(message.id) && parseGoalCommand(message) !== null)
      .map((message) => message.id),
  );
  const steeringRunIds = queuedSteeringRunIds(projection.runs);
  const hasNewNow =
    agentNowArriving || queued.some((run) => run.nowDelivery === true || run.startsNext === true);
  const tiers = hasNewNow ? queuedRunPriorities(projection) : undefined;
  const priority = (run: OrchestrationV2Run) =>
    tiers?.priority(run) ??
    Number(run.queuePosition === 1 && goalMessageIds.has(run.userMessageId)) * 2;
  const laneOf = (run: OrchestrationV2Run) => laneByMessageId.get(run.userMessageId) ?? "message";
  // A single lane still needs steer, Run now and compaction follow-up ordering.
  const lanes = LANES.map((lane) => ({
    runs: queued.filter((run) => laneOf(run) === lane),
    index: 0,
  }));
  // Each lane keeps its queue order and the lanes interleave by request time, so no kind can
  // hold another back while more of it keeps arriving.
  const ordered: Array<OrchestrationV2Run> = [];
  for (;;) {
    let next:
      | { readonly lane: (typeof lanes)[number]; readonly run: OrchestrationV2Run }
      | undefined;
    for (const lane of lanes) {
      const run = lane.runs[lane.index];
      if (run === undefined) continue;
      const runAt = DateTime.toEpochMillis(run.requestedAt);
      const nextAt = next === undefined ? Infinity : DateTime.toEpochMillis(next.run.requestedAt);
      // Same-millisecond requests follow commit order.
      if (runAt < nextAt || (runAt === nextAt && run.ordinal < (next?.run.ordinal ?? Infinity))) {
        next = { lane, run };
      }
    }
    if (next === undefined) {
      return withCompactionFollowUpsNext(
        projection.runs,
        withBoundarySteersFirst(projection, queued, steeringRunIds, ordered).toSorted(
          (left, right) => {
            const leftPriority = priority(left);
            const ordering = priority(right) - leftPriority;
            if (ordering !== 0) return ordering;
            if (leftPriority === 1 && tiers !== undefined) return tiers.compareNow(left, right);
            return Number(steeringRunIds.has(right.id)) - Number(steeringRunIds.has(left.id));
          },
        ),
      );
    }
    ordered.push(next.run);
    next.lane.index += 1;
  }
}

function orderQueuedBatchMessages(
  members: ReadonlyArray<{
    run: Pick<OrchestrationV2Run, "ordinal">;
    message: OrchestrationV2ConversationMessage;
  }>,
) {
  return members
    .toSorted((a, b) => compareInboxArrival(a.message, b.message) || a.run.ordinal - b.run.ordinal)
    .map(({ message }) => message);
}

/**
 * The messages one prompt delivers, with each thread's reports merged. Undefined once they are too
 * long for `limit`.
 */
export function queuedBatchDelivery(
  first: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage,
  batch: ReadonlyArray<{ run: OrchestrationV2Run; message: OrchestrationV2ConversationMessage }>,
  limit = Infinity,
) {
  // The lead text of a turn held after it took reports holds all of them; merging it would lose them.
  const keepLead = first.queuedReportMessageIds !== undefined;
  const delivery = coalesceInboxReportsWithin(
    orderQueuedBatchMessages(keepLead ? batch : [{ message, run: first }, ...batch]),
    limit,
    message.id,
    new Set(batch.flatMap(({ run, message }) => (isPassiveInboxRun(run) ? [message.id] : []))),
  );
  return keepLead && delivery !== undefined ? [message, ...delivery] : delivery;
}

/**
 * The oldest members whose text, as delivered, fits one provider prompt beside the lead. A later
 * report shortens its thread's earlier ones, so the length does not always grow with the count: the
 * result always fits, but a larger count could too.
 */
export function fitQueuedBatch<
  T extends { run: OrchestrationV2Run; message: OrchestrationV2ConversationMessage },
>(
  first: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage,
  lead: string,
  members: ReadonlyArray<T>,
): ReadonlyArray<T> {
  const fits = (count: number) => {
    const delivery = queuedBatchDelivery(
      first,
      message,
      members.slice(0, count),
      PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
    );
    if (delivery === undefined) return false;
    const parts = delivery.map((entry) =>
      entry === message
        ? lead
        : projectComposerContextForProvider({ text: batchItemText(entry), records: [] }),
    );
    return parts.join("\n\n").length <= PROVIDER_SEND_TURN_MAX_INPUT_CHARS;
  };
  if (members.length === 0 || fits(members.length)) return members;
  let fitting = 0;
  let tooMany = members.length;
  while (tooMany - fitting > 1) {
    const middle = Math.floor((fitting + tooMany) / 2);
    if (fits(middle)) fitting = middle;
    else tooMany = middle;
  }
  return members.slice(0, fitting);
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
  }> = [];
  const includeQueuedReports =
    firstReport !== undefined &&
    (first.status === "queued" ? ordered[0]?.id === first.id : first.batchQueuedReports === true);
  const addCandidate = (run: OrchestrationV2Run, member: OrchestrationV2ConversationMessage) => {
    const text = projectComposerContextForProvider({ text: batchItemText(member), records: [] });
    if (!isGeneratedReportText(member) && hasClaudeSkillMention(text)) return false;
    candidates.push({ run, message: member });
    return true;
  };
  // Inbox items follow the receiving conversation across model and session changes.
  for (const run of projection.runs) {
    if (run.id === first.id || !isPassiveInboxRun(run)) continue;
    const member = messages.get(run.userMessageId);
    if (member !== undefined && isBatchableAgentMessage(member) && !addCandidate(run, member))
      break;
  }
  if (includeQueuedReports) {
    for (const run of first.status === "queued" ? ordered.slice(1) : ordered) {
      const member = messages.get(run.userMessageId);
      if (
        run.id === first.id ||
        !canJoinQueuedBatch(first, run) ||
        member === undefined ||
        !canBatchQueuedMessage(run, member) ||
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
  return fitQueuedBatch(
    first,
    message,
    providerText ?? firstReport ?? batchItemText(message),
    candidates,
  );
}

// Output schemas, plan implementation, and workspace setup bind the run to one message. The caller checks model compatibility against the lead.
function blocksQueuedBatch(run: OrchestrationV2Run) {
  return (
    run.waitsForBackgroundWork?.reason === "claude_replacement" ||
    run.startedAt !== null ||
    run.queuedReportMessageIds !== undefined ||
    run.queueHeld === true ||
    run.boundaryOffer !== undefined ||
    run.afterCompactionMessageId !== undefined ||
    run.keepFullHistory === true ||
    run.freshContext === true ||
    run.outputSchema !== undefined ||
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
    canJoinTurnOf(next, first) &&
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

/** Fork: a wake continues the delegated follow-up it is tagged with, which keeps the wake's own turn. */
export function continuesDelegatedTask(
  run: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage,
): boolean {
  return run.delegatedTaskId !== undefined && queueLane(message) !== "message";
}

/**
 * Fork: a follow-up settles with the turn it joins, so that turn must be a follow-up's too. Nothing
 * tracks the work a scheduled prompt or a monitor update leaves behind.
 */
export function canJoinTurnOf(
  run: OrchestrationV2Run,
  target: OrchestrationV2Run | undefined,
): boolean {
  return (
    run.waitsForBackgroundWork?.reason !== "claude_replacement" &&
    (run.delegatedTaskId === undefined || target?.delegatedTaskId !== undefined)
  );
}

/**
 * Fork: agents' steers that queued with no delivery mark because their turn could not take them,
 * as when a restart cut it. The turn running now takes them, in order. One that needs its own turn
 * keeps its place, marked or not, so the steers behind it wait too. So does one parked for a tool
 * boundary, unless its provider can take it at any time (`steersAnytime`).
 */
export function waitingNowSteerIds(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
  running: OrchestrationV2Run,
  steersAnytime: boolean,
): ReadonlySet<MessageId> {
  const ids = new Set<MessageId>();
  const messages = new Map(projection.messages.map((message) => [message.id, message]));
  for (const run of queuedRunsInDeliveryOrder(projection)) {
    const message = messages.get(run.userMessageId);
    if (
      run.nowDelivery !== true ||
      run.explicitQueue === true ||
      run.queueIntent === "queue" ||
      run.queueHeld === true ||
      run.deliveryUncertain === true ||
      message === undefined ||
      message.scheduledTaskId !== undefined
    )
      continue;
    if (
      (!steersAnytime && message.atToolBoundary === true) ||
      blocksQueuedBatch(run) ||
      isSlashCommand(message) ||
      !canJoinTurnOf(run, running) ||
      // A message that named no model joins as a direct steer does, whatever was picked since.
      (message.followsThreadSelection !== true &&
        !modelSelectionsEqual(run.modelSelection, running.modelSelection))
    )
      break;
    if (run.deliveryIntent === undefined) ids.add(message.id);
  }
  return ids;
}

export function canBatchQueuedMessage(
  run: OrchestrationV2Run,
  message: OrchestrationV2ConversationMessage,
): boolean {
  return (
    !blocksQueuedBatch(run) &&
    !continuesDelegatedTask(run, message) &&
    (message.senderThreadId !== run.threadId || run.inboxOnly === true) &&
    isBatchableAgentMessage(message)
  );
}

// Fork: delegated progress shares this predicate, so it lives beside that check.
export { isPassiveInboxRun };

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
 * Delegated completions keep their place. Wake notifications yield to boundary steers.
 * Like Auto, a steer stops at a fresh context.
 */
function withBoundarySteersFirst(
  projection: Pick<OrchestrationV2ThreadProjection, "messages">,
  queued: ReadonlyArray<OrchestrationV2Run>,
  steeringRunIds: ReadonlySet<OrchestrationV2Run["id"]>,
  merged: ReadonlyArray<OrchestrationV2Run>,
): Array<OrchestrationV2Run> {
  const boundaryMessageIds = new Set(
    projection.messages
      .filter((message) => message.atToolBoundary === true && queueLane(message) === "message")
      .map((message) => message.id),
  );
  const automaticMessageIds = new Set(
    projection.messages
      .filter((message) => queueLane(message) === "completion")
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
      !automaticMessageIds.has(run.userMessageId)
    )
      firstPlain = result.length;
    result.push(run);
  }
  return result;
}

/**
 * A message sent with a compaction is the first turn after it: it follows its queued compaction
 * directly, or leads the queue once that compaction has started. Nothing else, however urgent,
 * runs in between. A follow-up whose compaction ended without success loses this place.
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
