import {
  isCompactionCommandMessage,
  type OrchestrationV2ContextHandoff,
  type OrchestrationV2HistoricalMessage,
  type OrchestrationV2TurnItem,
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

export function humanDirection(
  item: OrchestrationV2TurnItem,
  usageLimitResume: boolean,
): History["direction"] {
  if (
    item.type !== "user_message" ||
    usageLimitResume ||
    (!item.attachments.length && isCompactionCommandMessage({ role: "user", text: item.text }))
  )
    return undefined;
  const kind = sourceKind(item);
  if (kind === "agent") return undefined;
  return {
    threadId: item.threadId,
    ordinal: item.ordinal,
    ...(kind === "human" || kind === "steer" ? { itemId: item.id } : {}),
  };
}

// Start from stable source order. Only rows with comparable committed positions exchange slots.
export function orderPositionedSlots<T>(
  rows: T[],
  position: (row: T) => number | undefined,
  source: (row: T) => string,
) {
  const groups = new Map<string, number[]>();
  for (const [index, row] of rows.entries()) {
    if (position(row) === undefined) continue;
    const key = source(row);
    const indices = groups.get(key) ?? [];
    indices.push(index);
    groups.set(key, indices);
  }
  for (const indices of groups.values()) {
    const ordered = indices
      .map((index) => rows[index]!)
      .sort((a, b) => position(a)! - position(b)!);
    for (const [i, index] of indices.entries()) rows[index] = ordered[i]!;
  }
}

export function reconcileHistory(
  pending: readonly OrchestrationV2ContextHandoff[],
  delivered: ReadonlySet<string>,
  includeSummaries = true,
) {
  // Match the selector's last readable summary. Its cut belongs only to its source.
  const summaries = new Map<string, Message>();
  if (includeSummaries)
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
  for (const { history } of pending) {
    if (!history) continue;
    const ids = history.omittedItemIds ?? [];
    anonymous += Math.max(0, history.omittedItems - ids.length);
    for (const [index, id] of ids.entries()) {
      const position = history.omittedPositions?.[index];
      if (position && covered(position.threadId, position.ordinal)) seen.add(id);
      else omitted.add(id);
    }
    const next = history.direction;
    if (next && !covered(next.threadId, next.ordinal)) {
      // A dropped summary can be the only copy of a correction. Count its reference
      // once unless another history (or the receiver) still has the original.
      if (next.itemId) omitted.add(next.itemId);
      if (!direction || next.threadId !== direction.threadId || next.ordinal >= direction.ordinal)
        direction = next;
    } else if (
      !next &&
      ((history.omittedPositions === undefined && history.omittedItems > 0) ||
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
  orderPositionedSlots(
    stored,
    (message) => (message.kind === "compaction" ? undefined : message.sourceOrdinal),
    (message) => message.threadId,
  );
  const omittedItemIds = [...omitted].filter((id) => !seen.has(id));
  return { stored, direction, omittedItemIds, omittedItems: anonymous + omittedItemIds.length };
}
