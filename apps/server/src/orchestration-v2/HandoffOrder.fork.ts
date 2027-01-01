import type {
  OrchestrationV2ContextHandoff,
  OrchestrationV2HistoricalMessage,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";

type History = NonNullable<OrchestrationV2ContextHandoff["history"]>;
type Message = OrchestrationV2HistoricalMessage;

export function sourceKind(item: OrchestrationV2TurnItem): Message["sourceKind"] {
  if (item.type === "assistant_message")
    return item.phase === "final_answer" &&
      item.status === "completed" &&
      !item.streaming &&
      !item.delivery
      ? "final"
      : undefined;
  if (item.type !== "user_message") return undefined;
  if (
    item.senderThreadId ||
    item.linkedSender ||
    item.scheduledTaskId ||
    item.workflowScript ||
    item.idleCompaction ||
    item.creationSource === "server" ||
    item.createdBy !== "user"
  )
    return "agent";
  if (
    item.textOmitted ||
    !item.text.trim() ||
    (item.creationSource !== "web" && item.creationSource !== "mobile")
  )
    return "unknown";
  return item.inputIntent === "steer" || item.inputIntent === "promoted_queued_to_steer"
    ? "steer"
    : "human";
}

export function latestDirection(messages: readonly Message[]) {
  const last = messages.findLast(
    (m) =>
      m.kind === "user_message" &&
      !m.usageLimitResume &&
      !m.compactionCommand &&
      m.sourceKind !== "agent",
  );
  if (!last || last.sourceOrdinal === undefined) return undefined;
  return {
    threadId: last.threadId,
    ordinal: last.sourceOrdinal,
    ...(last.sourceKind === "human" || last.sourceKind === "steer" ? { itemId: last.itemId } : {}),
  };
}

export function reconcileHistory(
  pending: readonly OrchestrationV2ContextHandoff[],
  delivered: ReadonlySet<string>,
) {
  // Match the selector's last readable summary. Its cut belongs only to its source.
  const summaries = new Map<string, Message>();
  for (const { history } of pending)
    for (const message of history?.messages ?? [])
      if (message.kind === "compaction" && message.text.trim() && !delivered.has(message.itemId))
        summaries.set(message.itemId, message);
  const summary = [...summaries.values()].at(-1);
  const covered = (threadId: string, ordinal: number | undefined) =>
    ordinal !== undefined &&
    summary?.threadId === threadId &&
    summary.sourceOrdinal !== undefined &&
    ordinal <= summary.sourceOrdinal;
  const seen = new Set(delivered);
  const omitted = new Set<Message["itemId"]>();
  const unique = new Map<string, Message>();
  let anonymous = 0;
  let direction: History["direction"] | null;
  for (const { history, threadId } of pending) {
    if (!history) continue;
    const ids = history.omittedItemIds ?? [];
    anonymous += Math.max(0, history.omittedItems - ids.length);
    for (const [index, id] of ids.entries()) {
      if (covered(threadId, history.omittedOrdinals?.[index])) seen.add(id);
      else omitted.add(id);
    }
    const next = history.direction;
    if (next && !covered(next.threadId, next.ordinal)) {
      if (!direction || next.threadId !== direction.threadId || next.ordinal >= direction.ordinal)
        direction = next;
    } else if (
      !next &&
      ((history.omittedOrdinals === undefined && history.omittedItems > 0) ||
        history.messages.some((m) => m.kind === "user_message" && m.sourceOrdinal === undefined))
    )
      direction = null;
    for (const message of history.messages) {
      if (message.kind === "compaction") continue;
      if (covered(message.threadId, message.sourceOrdinal)) {
        seen.add(message.itemId);
        unique.delete(message.itemId);
        continue;
      }
      if (delivered.has(message.itemId)) continue;
      seen.add(message.itemId);
      const previous = unique.get(message.itemId);
      if (!previous) unique.set(message.itemId, message);
      // Keep an excerpt with the exact comment it illustrates, never a different revision.
      else if (
        previous.threadId === message.threadId &&
        previous.text === message.text &&
        ((previous.attachedComments === undefined && message.attachedComments !== undefined) ||
          (previous.attachedComments === message.attachedComments &&
            previous.attachedExcerpts === undefined &&
            message.attachedExcerpts !== undefined))
      )
        unique.set(message.itemId, {
          ...previous,
          attachedComments: message.attachedComments,
          attachedExcerpts: message.attachedExcerpts,
        });
    }
  }
  // The selector keeps only the last summary. Preserve all offers for the delivery notice.
  const stored = [...summaries.values(), ...unique.values()];
  // Keep incomparable source slots stable, including legacy rows with no position.
  const groups = new Map<string, number[]>();
  for (const [index, message] of stored.entries()) {
    if (message.kind === "compaction" || message.sourceOrdinal === undefined) continue;
    const indices = groups.get(message.threadId) ?? [];
    indices.push(index);
    groups.set(message.threadId, indices);
  }
  for (const indices of groups.values()) {
    const ordered = indices
      .map((index) => stored[index]!)
      .sort((a, b) => a.sourceOrdinal! - b.sourceOrdinal!);
    for (const [i, index] of indices.entries()) stored[index] = ordered[i]!;
  }
  const omittedItemIds = [...omitted].filter((id) => !seen.has(id));
  return { stored, direction, omittedItemIds, omittedItems: anonymous + omittedItemIds.length };
}
