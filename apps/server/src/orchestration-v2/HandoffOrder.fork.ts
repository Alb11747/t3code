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
  const seen = new Set(delivered);
  const omitted = new Set<NonNullable<History["omittedItemIds"]>[number]>();
  const stored: Message[] = [];
  let anonymous = 0;
  let direction: History["direction"];
  for (const { history } of pending) {
    if (!history) continue;
    const ids = new Set(history.omittedItemIds);
    anonymous += Math.max(0, history.omittedItems - ids.size);
    for (const id of ids) omitted.add(id);
    const next = history.direction;
    // A legacy record cannot prove which user-role message was human, or what its trim lost.
    if (
      !next &&
      direction &&
      history.messages.some(
        (m) => m.kind === "user_message" && m.sourceOrdinal === undefined && !seen.has(m.itemId),
      )
    ) {
      direction = { threadId: direction.threadId, ordinal: direction.ordinal };
    }
    if (
      next &&
      (!direction || next.threadId !== direction.threadId || next.ordinal >= direction.ordinal)
    )
      direction = next;
    for (const message of history.messages) {
      if (seen.has(message.itemId) || (message.kind === "compaction" && !message.text.trim()))
        continue;
      seen.add(message.itemId);
      stored.push(message);
    }
  }
  // Sort only comparable slots. Never move a row across a summary or another source's slot.
  const groups = new Map<string, number[]>();
  let boundary = 0;
  for (const [index, message] of stored.entries()) {
    if (message.kind === "compaction") boundary++;
    else if (message.sourceOrdinal !== undefined) {
      const key = boundary + ":" + message.threadId;
      const indices = groups.get(key) ?? [];
      indices.push(index);
      groups.set(key, indices);
    }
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
