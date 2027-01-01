import { HANDOFF_HEADING } from "./PreparedHandoff.fork.ts";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import type { EventId, RunId } from "@t3tools/contracts/baseSchemas";
import type { ProviderSwitchHistoryItem } from "./ProjectionStore.ts";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2HistoricalMessage,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { PostCompactHookInput } from "@anthropic-ai/claude-agent-sdk";

type Compaction = Extract<OrchestrationV2TurnItem, { type: "compaction" }>;
type Summary = {
  readonly text: string;
  readonly through?: number;
  readonly sourceRunId?: RunId;
  readonly gap?: boolean;
};

// The adapter and projection writer share an in-process value. Neither the provider event
// logger nor the client/event codecs serialize symbol keys.
const summary = Symbol("compactionSummary");
export function summaryOf(value: object): Summary | undefined {
  return (value as { [summary]?: Summary })[summary];
}

export function withSummary<T extends object>(
  item: T,
  text: string | undefined,
  through?: number,
  sourceRunId?: RunId,
  gap = false,
) {
  return text?.trim() ? { ...item, [summary]: { text, through, sourceRunId, gap } } : item;
}

export function takePreparedSummary<T extends object>(value: T) {
  const { [summary]: saved, ...provider } = value as T & { [summary]?: Summary };
  return { provider, text: saved?.text, partial: saved?.through === 0 };
}

// The CLI normally runs PostCompact before emitting compact_boundary. Keep the pair local
// to a single turn and compacting interval. A failed status never supplies history.
export function compactionPair() {
  let early: PostCompactHookInput | undefined;
  let waiting: Compaction | undefined;
  let trigger: PostCompactHookInput["trigger"] | undefined;
  let through: number | undefined;
  let closed = false;
  // The SDK gives no compaction id. If an unmatched boundary outlives its interval,
  // later hooks of that kind are ambiguous for the remainder of this turn.
  const ambiguous = new Set<PostCompactHookInput["trigger"]>();
  return {
    begin() {
      if (waiting && trigger) ambiguous.add(trigger);
      early = undefined;
      waiting = undefined;
      trigger = undefined;
      closed = false;
    },
    hook(input: PostCompactHookInput, session: string) {
      if (
        closed ||
        ambiguous.has(input.trigger) ||
        early ||
        input.agent_id !== undefined ||
        input.session_id !== session ||
        !input.compact_summary.trim()
      )
        return;
      if (!waiting) {
        early = input;
        return;
      }
      if (input.trigger !== trigger) return;
      const result = withSummary(waiting, input.compact_summary, through);
      waiting = undefined;
      closed = true;
      return result;
    },
    boundary(item: Compaction, partial: boolean, kind: PostCompactHookInput["trigger"]) {
      if (closed || waiting || ambiguous.has(kind)) return item;
      through = partial ? 0 : undefined;
      if (!early) {
        waiting = item;
        trigger = kind;
        return item;
      }
      closed = true;
      const text = early.trigger === kind ? early.compact_summary : undefined;
      early = undefined;
      return withSummary(item, text, through);
    },
  };
}

export function preparedSummary(entries: readonly object[]) {
  const boundary = entries.findLastIndex(
    (row) => "subtype" in row && row.subtype === "compact_boundary",
  );
  if (boundary < 0) return;
  const marker = entries[boundary]!;
  const metadata = "compactMetadata" in marker ? marker.compactMetadata : undefined;
  const partial =
    !!metadata &&
    typeof metadata === "object" &&
    ("preservedSegment" in metadata || "preservedMessages" in metadata);
  for (const row of entries.slice(boundary + 1)) {
    if (
      !("isCompactSummary" in row && row.isCompactSummary === true) ||
      ("isSidechain" in row && row.isSidechain === true) ||
      !("message" in row)
    )
      continue;
    const message = row.message;
    if (!message || typeof message !== "object" || !("content" in message)) continue;
    if (typeof message.content === "string") return { text: message.content, partial };
    if (Array.isArray(message.content))
      return {
        partial,
        text: message.content
          .flatMap((block: unknown) =>
            block && typeof block === "object" && "text" in block && typeof block.text === "string"
              ? [block.text]
              : [],
          )
          .join("\n"),
      };
  }
}

export function summarizedHistory(items: readonly ProviderSwitchHistoryItem[], strategy: string) {
  for (const item of items) {
    if (
      !("type" in item) ||
      item.type !== "compaction" ||
      item.status !== "completed" ||
      item.driver !== "claudeAgent" ||
      item.parentItemId !== null
    )
      continue;
    const saved = summaryOf(item);
    if (!saved) continue;
    const through = saved.through ?? item.ordinal;
    // A provider returning to a prepared copy may already know everything before the cut.
    if (
      strategy === "delta_since_target_last_seen" &&
      !items.some(
        (candidate) =>
          "ordinal" in candidate &&
          candidate.threadId === item.threadId &&
          candidate.ordinal <= through &&
          candidate.id !== item.id,
      )
    )
      continue;
    const first: OrchestrationV2HistoricalMessage = {
      role: "assistant",
      text: "Claude summary of earlier conversation:\n" + saved.text,
      itemId: item.id,
      threadId: item.threadId,
      providerThreadId: item.providerThreadId,
      runId: item.runId,
      status: item.status,
      kind: "compaction",
      // A delayed compaction marker may cover less than its own ordinal.
      sourceOrdinal: through,
    };
    return { first, through, threadId: item.threadId, gap: saved.gap };
  }
  return undefined;
}

// Domain validation drops private fields. Restore only the adapter's in-process symbol.
export function restoreSummary(decoded: object, original: object) {
  const saved = summaryOf(original);
  if (saved) Object.assign(decoded, { [summary]: saved });
}

export const summaryGap = "A newer Claude compaction has no saved summary.";

export const messageRecovery = (threadId: string) =>
  `For original messages use t3_thread_read({threadId:${JSON.stringify(threadId)},view:"messages",afterPosition:-1,includeOriginalMessages:true}). While hasMore, pass nextPosition as afterPosition.`;

export function handoffStatus(
  messages: readonly OrchestrationV2HistoricalMessage[],
  omitted: number,
  gap: boolean,
  threadId: string,
  offeredSummaries: number,
  largeFullHistory: boolean,
) {
  const summary = messages.find((message) => message.kind === "compaction");
  const shortened = summary?.text.includes("[Summary shortened to fit the handoff.]");
  const dropped = offeredSummaries > 0 && !summary;
  const reply = messages.findLast((message) => message.kind === "assistant_message");
  // Imported and inherited messages can lack a local run. A known failed or stopped run
  // disqualifies even text the adapter already marked complete.
  const prepared =
    reply?.status === "completed" &&
    (reply.runStatus ?? "completed") === "completed" &&
    reply.text.split("\n", 1)[0]?.trimEnd() === HANDOFF_HEADING;
  const missing = !summary && !dropped && largeFullHistory && !prepared;
  if (!shortened && !gap && !omitted && !dropped && !missing) return;
  // Combined handoffs can offer several summaries. Selection considers only the last one.
  const retainedSummaries = Number(summary !== undefined);
  const transferred = messages.length - retainedSummaries;
  const skipped = omitted - (offeredSummaries - retainedSummaries);
  return [
    ...(shortened ? ["Shortened Claude summary."] : []),
    ...(summary && offeredSummaries > 1 ? ["Only one Claude summary was transferred."] : []),
    ...(dropped
      ? [offeredSummaries > 1 ? "No Claude summary fit." : "The Claude summary did not fit."]
      : []),
    ...(missing ? ["Large history transferred without a summary."] : []),
    ...(gap ? [summaryGap] : []),
    `Transferred ${transferred} history ${transferred === 1 ? "item" : "items"} and skipped ${skipped}.`,
    messageRecovery(threadId),
  ].join(" ");
}

export function handoffNotice(
  id: EventId,
  run: OrchestrationV2Run,
  turnItems: readonly OrchestrationV2TurnItem[],
  updatedAt: OrchestrationV2TurnItem["updatedAt"],
  message: string,
): OrchestrationV2DomainEvent {
  const { threadId, id: runId, rootNodeId, providerThreadId, providerInstanceId } = run;
  return {
    id,
    type: "turn-item.updated",
    threadId,
    runId,
    providerInstanceId,
    occurredAt: updatedAt,
    payload: {
      id: derive.runSignalTurnItem({ runId, signal: "handoff-coverage" }),
      threadId,
      runId,
      nodeId: rootNodeId,
      providerThreadId,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal:
        turnItems.reduce((n, item) => (item.runId === runId ? Math.max(n, item.ordinal) : n), 0) +
        1,
      status: "completed",
      startedAt: updatedAt,
      completedAt: updatedAt,
      updatedAt,
      type: "system_notice",
      title: "Conversation context",
      level: "info",
      message,
    },
  };
}
