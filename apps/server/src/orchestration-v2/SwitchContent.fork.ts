import type { EnvironmentId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2StoredEvent } from "@t3tools/contracts/orchestrationV2";
import { switchScope } from "./SwitchProof.fork.ts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Stream from "effect/Stream";
import * as NodeUtil from "node:util";
import { openObligations, type WorkReads } from "./SwitchObligations.fork.ts";
import type { EventSinkV2Shape } from "./EventSink.ts";
import { inventoryEntry, replayInventory, type InventoryEntry } from "./SwitchInventory.fork.ts";
import type { ThreadManagementServiceShape } from "./ThreadManagementService.ts";

// The caller must already have history access. The trial allowlist is an additional
// restriction, never a grant. No path, asset URL or arbitrary item ID is accepted.
type History = Pick<ThreadManagementServiceShape, "getMessagesById" | "getTurnItem">;
type Scope = {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
};
const held = (reason: string) => ({ kind: "held" as const, reason });

const readVersion = Effect.fnUntraced(function* (
  history: History,
  { event }: OrchestrationV2StoredEvent,
  reference: InventoryEntry,
) {
  const threadId = event.threadId;
  if (event.type === "message.updated") {
    const original = event.payload;
    if (original.role === "system" || original.workflowScript || original.streaming)
      return held("restricted-or-streaming-message");
    const current = (yield* history.getMessagesById(threadId, [original.id])).get(original.id);
    if (!current) return held("missing-message");
    if (
      current.threadId !== threadId ||
      current.id !== original.id ||
      current.runId !== original.runId ||
      current.role !== original.role ||
      current.streaming ||
      current.workflowScript ||
      !DateTime.Equivalence(current.updatedAt, original.updatedAt) ||
      !NodeUtil.isDeepStrictEqual(current.attachments, original.attachments)
    )
      return held("changed-message");
    return {
      kind: "message" as const,
      role: current.role,
      text: Redacted.make(current.text),
      quality: current.text === original.text ? "unverified" : "possibly shortened",
    };
  }
  if (event.type !== "turn-item.updated") return held("restricted-event");
  const original = event.payload;
  if (original.type === "dynamic_tool") return held("unverified-dynamic-payload");
  if (
    original.type !== "assistant_message" &&
    original.type !== "user_message" &&
    original.type !== "command_execution"
  )
    return held("restricted-item");
  const { item } = yield* history.getTurnItem({ threadId, itemId: original.id });
  if (!item) return held("missing-item");
  if (
    item.threadId !== threadId ||
    item.runId !== original.runId ||
    item.id !== original.id ||
    item.type !== original.type ||
    item.status !== original.status ||
    !DateTime.Equivalence(item.updatedAt, original.updatedAt)
  )
    return held("changed-item");
  if (item.type === "command_execution" && original.type === "command_execution") {
    // Paths indicate a preview. They never authorize reading another file.
    const partial =
      item.status !== "completed" ||
      item.outputOmitted ||
      item.savedOutputPath !== undefined ||
      item.output === undefined ||
      item.output !== original.output ||
      item.input !== original.input ||
      !("result" in reference) ||
      reference.result !== "restricted";
    return {
      kind: "stored-command" as const,
      input: Redacted.make(item.input),
      output: Redacted.make(item.output ?? ""),
      quality: partial ? "possibly shortened" : "unverified",
      status: item.status,
    };
  }
  if (
    item.type === "command_execution" ||
    original.type === "command_execution" ||
    (original.type === "assistant_message" &&
      (original.streaming || original.delivery === "async")) ||
    (item.type === "assistant_message" && (item.streaming || item.delivery === "async")) ||
    (original.type === "assistant_message" &&
      item.type === "assistant_message" &&
      original.phase !== item.phase) ||
    (original.type === "user_message" && original.workflowScript) ||
    (item.type === "user_message" && item.workflowScript) ||
    !NodeUtil.isDeepStrictEqual(item.attachments, original.attachments) ||
    item.messageId !== original.messageId
  )
    return held("restricted-or-changed-message-item");
  return {
    kind: "message" as const,
    role: item.type === "assistant_message" ? ("assistant" as const) : ("user" as const),
    text: Redacted.make(item.text),
    quality:
      item.textOmitted || original.textOmitted || item.text !== original.text
        ? "possibly shortened"
        : "unverified",
  };
});

// Resolve only sequences selected by a verified replay. Retain opaque references,
// never bodies. Redacted prevents incidental serialization, not disclosure to a model.
// This is for local reconciliation only and does not authorize a send or a retry.
export const openInventoryContent = Effect.fnUntraced(function* (
  sink: Pick<EventSinkV2Shape, "stream" | "latestSequence">,
  scope: Scope,
  authorizedHistory: History,
  rawMarker: string,
  authorizedWork: WorkReads,
) {
  const { threadId, runId } = scope;
  const namespace = (yield* switchScope)?.(threadId, scope.environmentId);
  if (!namespace) return yield* Effect.fail("inventory-content-disabled");
  const selected = new Map<number, InventoryEntry>();
  const finals = new Map<string, InventoryEntry>();
  const replay = yield* replayInventory(sink, threadId, runId, rawMarker).pipe(
    Stream.tap((page) =>
      Effect.sync(() => {
        for (const entry of page.turn) {
          if ("versionAt" in entry) selected.set(entry.sequence, entry);
        }
        // Once the run starts, only its three predecessors are eligible, even if a
        // new final arrives on the very same page.
        for (const entry of page.ledger) {
          if (entry.kind !== "final") continue;
          if (page.priorFinals && !page.priorFinals.some((p) => p.sequence === entry.sequence))
            continue;
          finals.delete(entry.id);
          finals.set(entry.id, entry);
          if (finals.size > 3) finals.delete(finals.keys().next().value!);
        }
      }),
    ),
    Stream.runLast,
    Effect.map((page) => Option.getOrUndefined(page)),
    Effect.orElseSucceed(() => undefined),
  );
  // Never expose a partially replayed selection. The independent current work
  // inventory remains useful even if the source history was pruned or changed.
  const last = replay?.referencesVerified && replay.priorFinals ? replay : undefined;
  if (!last) selected.clear();
  const gaps = last?.gaps ?? ["unverified-inventory"];
  const priorFinals = last?.priorFinals ?? [];
  const priorSequences = new Set(priorFinals.map((p) => p.sequence));
  for (const prior of priorFinals) {
    const entry = finals.get(prior.id);
    if (entry?.sequence !== prior.sequence) {
      gaps.push("missing-prior-final");
      continue;
    }
    selected.set(entry.sequence, entry);
  }
  const through =
    last?.binding.through ??
    (yield* sink.latestSequence({ threadId }).pipe(Effect.orElseSucceed(() => undefined)));
  const read = Effect.fnUntraced(function* (sequence: number) {
    const reference = selected.get(sequence);
    if (!reference) return held("outside-replay");
    if ((yield* sink.latestSequence({ threadId })) !== through) return held("stale-inventory");
    const row = yield* sink
      .stream({ threadId, afterSequence: sequence - 1, throughSequence: sequence })
      .pipe(Stream.runHead);
    if (
      Option.isNone(row) ||
      row.value.event.threadId !== threadId ||
      !NodeUtil.isDeepStrictEqual(inventoryEntry(row.value), reference)
    )
      return held("changed-event");
    const event = row.value.event;
    if (event.type !== "message.updated" && event.type !== "turn-item.updated")
      return held("restricted-event");
    if (
      event.payload.threadId !== threadId ||
      (event.runId !== undefined && event.runId !== event.payload.runId) ||
      (event.payload.runId !== runId && !priorSequences.has(sequence))
    )
      return held("outside-replay");
    const content = yield* readVersion(authorizedHistory, row.value, reference).pipe(
      Effect.orElseSucceed(() => held("history-read-unavailable")),
    );
    if ((yield* sink.latestSequence({ threadId })) !== through) return held("stale-inventory");
    return { ...content, lookup: Redacted.make(event.payload.id) };
  });
  return {
    binding: last?.binding,
    through,
    obligations: yield* openObligations(sink, authorizedWork, threadId, through),
    // Do not hand out the mutable comparison records captured by read().
    references: [...selected.values()]
      .sort((a, b) => a.sequence - b.sequence)
      .map((entry) => ({
        sequence: entry.sequence,
        kind: entry.kind,
        thread: entry.thread,
        item: "itemId" in entry ? entry.itemId : entry.id,
        messageRef: entry.id,
        intent: "intent" in entry ? entry.intent : undefined,
        priority:
          entry.kind === "request" || entry.kind === "user" || entry.kind === "final"
            ? "prompt-or-final"
            : entry.kind === "inbox" || entry.kind === "statement" || entry.kind === "assistant"
              ? "agent-message"
              : "context",
        trust: "untrusted-data",
        priorFinal: priorSequences.has(entry.sequence),
        attachments:
          "attachmentRefs" in entry
            ? entry.attachmentRefs?.map((id, index) => ({ id, index, availability: "unverified" }))
            : undefined,
        result: "result" in entry ? entry.result : undefined,
      })),
    read,
    complete: false,
    gaps,
  };
});
