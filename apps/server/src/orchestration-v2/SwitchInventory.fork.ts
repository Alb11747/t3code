import type { OrchestrationV2StoredEvent } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import { forkParked } from "../serverActivation.ts";
import type { EventSinkV2Shape } from "./EventSink.ts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- deterministic private directory names, as in StepArchive.
import * as NodeCrypto from "node:crypto";
import { ThreadId, type RunId } from "@t3tools/contracts/baseSchemas";

import { capToolItemForStorage, mayBeShortened } from "./toolItemStorage.ts";

const ref = (id: string) => NodeCrypto.createHash("sha256").update(id).digest("hex");
export const inventoryMessageRef = ref;
const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const pageSize = 128;
const finalRef = Schema.Struct({ id: Schema.String, sequence: Schema.Number });
const checkpointSchema = Schema.Struct({
  cursor: Schema.Number,
  history: Schema.String,
  finals: Schema.Array(finalRef),
  latestInput: Schema.Number,
});
type Checkpoint = typeof checkpointSchema.Type;
const decodeCheckpoint = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      ...checkpointSchema.fields,
      version: Schema.Literal(4),
      complete: Schema.Literal(false),
      resume: checkpointSchema,
      checksum: Schema.String,
    }),
  ),
);
export const emptyInventory: Checkpoint = {
  cursor: 0,
  finals: [],
  latestInput: 0,
  history: ref(""),
};
const checksum = (current: Checkpoint, resume: Checkpoint) =>
  ref(
    encode(
      [current, resume].map(({ cursor, latestInput, finals, history }) => [
        history,
        cursor,
        latestInput,
        finals.map(({ id, sequence }) => [id, sequence]),
      ]),
    ),
  );

// Earlier checkpoints skipped event classes. Rebuild from source on upgrade or corruption.
export function recoverInventory(raw: string, through: number) {
  const saved = Option.getOrUndefined(decodeCheckpoint(raw));
  const valid = ({ cursor, latestInput, finals, history }: Checkpoint) =>
    /^[a-f0-9]{64}$/.test(history) &&
    Number.isSafeInteger(cursor) &&
    cursor >= 0 &&
    cursor <= through &&
    Number.isSafeInteger(latestInput) &&
    latestInput >= 0 &&
    latestInput <= cursor &&
    finals.length <= 3 &&
    finals.every(
      ({ id, sequence }) =>
        /^[a-f0-9]{64}$/.test(id) &&
        Number.isSafeInteger(sequence) &&
        sequence > 0 &&
        sequence <= cursor,
    );
  if (
    !saved ||
    !valid(saved) ||
    !valid(saved.resume) ||
    saved.resume.cursor > saved.cursor ||
    saved.checksum !== checksum(saved, saved.resume)
  ) {
    return undefined;
  }
  return saved;
}

export type InventoryEntry = ReturnType<typeof inventoryEntry>;
type Entry = InventoryEntry;
export function advanceCheckpoint(
  previous: Checkpoint,
  page: { cursor: number; entries: ReadonlyArray<Entry> },
): Checkpoint {
  let { finals, latestInput } = previous;
  for (const entry of page.entries) {
    if (entry.kind === "final") {
      finals = [
        ...finals.filter((x) => x.id !== entry.id),
        { id: entry.id, sequence: entry.sequence },
      ].slice(-3);
    }
    if (
      entry.kind === "request" ||
      entry.kind === "user" ||
      entry.kind === "inbox" ||
      entry.kind === "scheduled" ||
      ("status" in entry && entry.status === "queued")
    ) {
      latestInput = entry.sequence;
    }
  }
  // Global sequence gaps are normal. Chain only the allowlisted references in commit order
  // so a later replay can detect missing interior rows without hashing message bodies.
  const history = ref(encode([previous.history, page.entries]));
  return { cursor: page.cursor, finals, latestInput, history };
}

// Omission comparison is per page. A note can acknowledge evidence but cannot close it.
// Even a completed tool may have left an external side effect to reconcile.
export function omittedSources(entries: ReadonlyArray<Entry>, mentioned: ReadonlySet<number>) {
  return entries.filter((entry) => !mentioned.has(entry.sequence));
}

// Sequence numbers resolve only in the original server's authorized history.
// No bodies, provider metadata, paths, hidden reasoning or attachment bytes leave it.
export function inventoryEntry({ sequence, event }: OrchestrationV2StoredEvent) {
  const source = {
    sequence,
    thread: ref(event.threadId),
    eventId: ref(event.id),
    run: event.runId ? ref(event.runId) : null,
    driver: event.driver === "codex" || event.driver === "claudeAgent" ? event.driver : null,
  };
  switch (event.type) {
    case "message.updated":
      return {
        ...source,
        id: ref(event.payload.id),
        run: event.payload.runId ? ref(event.payload.runId) : source.run,
        versionAt: DateTime.formatIso(event.payload.updatedAt),
        attachments: event.payload.attachments.length,
        attachmentRefs: event.payload.attachments.map((a) => ref(a.id)),
        schedule: event.payload.scheduledTaskId ? ref(event.payload.scheduledTaskId) : null,
        kind: event.payload.scheduledTaskId
          ? "scheduled"
          : event.payload.senderThreadId
            ? "inbox"
            : event.payload.role,
      };
    case "turn-item.updated": {
      const item = event.payload;
      const evidence = {
        ...source,
        run: item.runId ? ref(item.runId) : source.run,
        id: ref(item.id),
        versionAt: DateTime.formatIso(item.updatedAt),
        status: item.status,
      };
      switch (item.type) {
        case "assistant_message":
          return {
            ...evidence,
            itemId: evidence.id,
            id: ref(item.messageId),
            attachments: item.attachments?.length ?? 0,
            attachmentRefs: item.attachments?.map((a) => ref(a.id)) ?? [],
            omitted: item.textOmitted === true,
            kind:
              item.phase === "final_answer" &&
              item.status === "completed" &&
              !item.streaming &&
              item.delivery !== "async"
                ? "final"
                : "statement",
          };
        case "user_message":
          return {
            ...evidence,
            itemId: evidence.id,
            id: ref(item.messageId),
            kind: item.scheduledTaskId ? "scheduled" : item.senderThreadId ? "inbox" : "request",
            schedule: item.scheduledTaskId ? ref(item.scheduledTaskId) : null,
            attachments: item.attachments.length,
            attachmentRefs: item.attachments.map((a) => ref(a.id)),
            omitted: item.textOmitted === true,
            intent: item.inputIntent,
          };
        case "reasoning":
          return { ...evidence, kind: "restricted-item" };
        case "dynamic_tool":
        case "command_execution":
          return {
            ...evidence,
            kind: "verify-effect",
            tool: item.type,
            result:
              item.outputOmitted ||
              mayBeShortened(item) ||
              (item.type === "command_execution" &&
                (item.savedOutputPath !== undefined ||
                  /\n\[\d+ characters removed\]\n/u.test(item.output ?? "")))
                ? "withheld-or-shortened"
                : item.output === undefined
                  ? "missing"
                  : capToolItemForStorage(item) !== item
                    ? "oversized"
                    : "restricted",
          };
        case "todo_list":
        case "proposed_plan":
          return { ...evidence, kind: item.type, plan: ref(item.planId) };
        case "approval_request":
        case "user_input_request":
          return { ...evidence, kind: item.type, request: ref(item.requestId) };
        case "subagent":
          return { ...evidence, kind: item.type, child: ref(item.subagentId) };
        case "handoff":
          return { ...evidence, kind: item.type, handoff: ref(item.contextHandoffId) };
        case "file_change":
          // Resolve individual changes by their position in this event, never by a copied path.
          return { ...evidence, kind: item.type, files: item.changes?.length || 1 };
        case "notification":
        case "system_notice":
        case "run_interrupt_request":
        case "run_interrupt_result":
        case "error":
          return { ...evidence, kind: item.type };
        default:
          return { ...evidence, kind: "unknown-item" };
      }
    }
    case "plan.updated":
      return {
        ...source,
        id: ref(event.payload.id),
        kind: event.type,
        status: event.payload.status,
        run: event.payload.runId ? ref(event.payload.runId) : source.run,
      };
    case "context-handoff.updated":
      return {
        ...source,
        id: ref(event.payload.id),
        kind: event.type,
        target: ref(event.payload.targetRunId),
      };
    case "run.background-work-cancelled":
      return {
        ...source,
        id: ref(event.id),
        run: ref(event.payload.runId),
        kind: event.type,
        cancelled: event.payload.restartCancelledBackgroundWork.map((job) => ({
          kind: job.kind,
          id: job.id ? ref(job.id) : null,
          run: ref(job.runId ?? event.payload.runId),
        })),
      };
    case "run.output-submitted":
      return { ...source, id: ref(event.id), run: ref(event.payload.runId), kind: event.type };
    case "runtime-request.updated":
      return {
        ...source,
        id: ref(event.payload.id),
        status: event.payload.status,
        node: ref(event.payload.nodeId),
        kind: "runtime-request",
      };
    case "run.created":
    case "run.updated":
      return {
        ...source,
        id: ref(event.payload.id),
        status: event.payload.status,
        run: ref(event.payload.id),
        created: event.type === "run.created",
        input: ref(event.payload.userMessageId),
        kind:
          event.payload.queueHeld ||
          event.payload.outageHeld ||
          event.payload.startHeld ||
          event.payload.codexUsageHold ||
          event.payload.waitsForBackgroundWork
            ? "hold"
            : "work",
        uncertainDelivery: event.payload.deliveryUncertain === true,
      };
    case "subagent.updated":
      return {
        ...source,
        id: ref(event.payload.id),
        status: event.payload.status,
        run: event.payload.runId ? ref(event.payload.runId) : source.run,
        kind: event.payload.origin,
        jobs: event.payload.backgroundWork?.map((job) => job.kind) ?? [],
        cancelledRun: event.payload.cancelledRunId ? ref(event.payload.cancelledRunId) : null,
      };
    case "node.updated":
      return {
        ...source,
        id: ref(event.payload.id),
        status: event.payload.status,
        run: event.payload.runId ? ref(event.payload.runId) : source.run,
        kind: "activity",
      };
    case "thread.created":
    case "thread.snoozed":
    case "thread.unsnoozed":
    case "thread.metadata-updated":
      return {
        ...source,
        id: ref(event.threadId),
        worktree: event.payload.worktreePath != null,
        kind: "thread",
      };
    default:
      return { ...source, id: source.eventId, kind: "unknown-event" };
  }
}

// Keep the committed range fixed for a scan. Each page is independently resumable.
// Never infer closure from a later statement, absent note, or terminal event.
export function inventoryPage(
  sink: Pick<EventSinkV2Shape, "stream">,
  threadId: ThreadId,
  afterSequence: number,
  throughSequence: number,
) {
  return sink.stream({ threadId, afterSequence, throughSequence }).pipe(
    Stream.take(pageSize),
    Stream.runFold(
      () => ({
        cursor: afterSequence,
        entries: [] as Entry[],
      }),
      (page, stored) => {
        page.entries.push(inventoryEntry(stored));
        page.cursor = stored.sequence;
        return page;
      },
    ),
  );
}

export function inventoryMarker(
  previous: Checkpoint,
  page: { cursor: number; entries: ReadonlyArray<Entry> },
  through: number,
) {
  const checkpoint = advanceCheckpoint(previous, page);
  const resume = page.entries.length < pageSize ? previous : checkpoint;
  return {
    version: 4,
    ...checkpoint,
    resume: {
      cursor: resume.cursor,
      latestInput: resume.latestInput,
      finals: resume.finals,
      history: resume.history,
    },
    checksum: checksum(checkpoint, resume),
    through,
    complete: false,
    firstPage: "0.json",
    gaps: [
      "restricted-content",
      "resolve-attachments-and-tool-results",
      "replay-required",
      "unclassified-sources-require-review",
      "unverified-effects",
      "external-jobs",
      ...(page.cursor < through ? ["backfill"] : []),
    ],
  };
}

// Only the same authoritative record can retire an open state. These pointers are
// separate from the append-only review evidence (including every external effect).
function trackPending(pending: Map<string, number>, entry: Entry) {
  if (!("status" in entry)) return;
  const update = (group: string, open: boolean) => {
    const key = group + "/" + entry.id;
    if (open) pending.set(key, entry.sequence);
    else pending.delete(key);
  };
  switch (entry.kind) {
    case "runtime-request":
      update("request", entry.status === "pending");
      break;
    case "plan.updated":
      update("plan", entry.status === "draft" || entry.status === "active");
      break;
    case "work":
    case "hold":
      update(
        "queue",
        entry.kind === "hold" ||
          entry.status === "queued" ||
          ("uncertainDelivery" in entry && entry.uncertainDelivery === true),
      );
      break;
    case "provider_native":
    case "app_owned":
      update("child", entry.status !== "completed" || ("jobs" in entry && !!entry.jobs?.length));
      break;
    case "verify-effect":
      // A tool result settles the missing-result question only. It cannot verify a side effect.
      update("result", "result" in entry && entry.result !== "restricted");
      break;
  }
}

// On-demand only. The caller supplies its authorized thread and interrupted run, never
// a provider transcript or an inferred "latest" run. Re-read the committed store rather
// than trusting mutable page files. A note affects the omission list only. The ledger
// remains append-only: a cancellation and a subsequent result are independent evidence.
export function replayInventory(
  sink: Pick<EventSinkV2Shape, "stream" | "latestSequence">,
  threadId: ThreadId,
  runId: RunId,
  rawMarker: string,
  mentioned: ReadonlySet<number> = new Set(),
) {
  const source = ref(runId);
  return Stream.unwrap(
    Effect.gen(function* () {
      const through = yield* sink.latestSequence({ threadId });
      const saved = recoverInventory(rawMarker, through);
      if (!saved || saved.cursor !== through || !through)
        return yield* Effect.fail("reconcile-stale-or-incomplete-inventory");
      const binding = {
        thread: ref(threadId),
        source,
        through,
        inputRevision: saved.latestInput,
        history: saved.history,
      };
      const pending = new Map<string, number>();
      type Cursor = { previous: Checkpoint; prior: Checkpoint["finals"] | undefined };
      const initial: Cursor = { previous: emptyInventory, prior: undefined };
      return Stream.paginate(initial, (cursor: Cursor) =>
        Effect.gen(function* () {
          const { previous } = cursor;
          const page = yield* inventoryPage(sink, threadId, previous.cursor, through);
          if (
            page.cursor <= previous.cursor ||
            (page.entries.length < pageSize && page.cursor < through)
          )
            return yield* Effect.fail("reconcile-missing-history");
          const next = advanceCheckpoint(previous, page);
          let prior = cursor.prior;
          if (!prior) {
            const start = page.entries.findIndex(
              (entry) => entry.run === source && "created" in entry && entry.created,
            );
            if (start >= 0)
              prior = advanceCheckpoint(previous, {
                cursor: page.cursor,
                entries: page.entries.slice(0, start),
              }).finals;
          }
          const last = next.cursor === through;
          if (
            last &&
            (!prior || next.history !== saved.history || next.latestInput !== saved.latestInput)
          )
            return yield* Effect.fail("reconcile-source-or-history-changed");
          if ((yield* sink.latestSequence({ threadId })) !== through)
            return yield* Effect.fail("reconcile-new-input-or-history");
          for (const entry of page.entries) trackPending(pending, entry);
          const result = {
            binding,
            pendingSequences: last ? [...pending.values()].sort((a, b) => a - b) : undefined,
            after: previous.cursor,
            cursor: next.cursor,
            priorFinals: prior,
            turn: page.entries.filter(
              (entry) => entry.run === source && entry.kind !== "restricted-item",
            ),
            ledger: page.entries,
            omitted: omittedSources(page.entries, mentioned).map((entry) => entry.sequence),
            // A matching chain proves only that the indexed references replayed.
            referencesVerified: last,
            complete: false,
            gaps: ["restricted-content", "unverified-external-effects"],
          };
          return [
            [result],
            last ? Option.none<Cursor>() : Option.some({ previous: next, prior }),
          ] as const;
        }),
      );
    }),
  );
}

export const startInventory = Effect.fn("SwitchInventory.start")(function* (
  sink: EventSinkV2Shape,
) {
  const env = yield* HostProcess.Environment;
  const ids = env.T3_SWITCH_SHADOW_LEADS?.split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  if (!ids?.length || !env.T3_SWITCH_SHADOW_NAMESPACE) return;
  const home = yield* HostProcess.HomeDirectory;
  const path = yield* Path.Path;
  const fs = yield* FileSystem.FileSystem;
  for (const id of new Set(ids)) {
    const threadId = ThreadId.make(id);
    const key = NodeCrypto.createHash("sha256")
      .update(encode([env.T3_SWITCH_SHADOW_NAMESPACE, id]))
      .digest("hex");
    const dir = path.join(home, "Local", "Agents", "State", "switch-shadow", key);
    yield* scanInventory(sink, threadId, dir).pipe(
      Effect.provideService(FileSystem.FileSystem, fs),
      Effect.provideService(Path.Path, path),
      Effect.catchCause(() => Effect.logWarning("Switch shadow inventory incomplete", { key })),
      Effect.andThen(Effect.sleep("15 seconds")),
      Effect.forever,
      forkParked,
    );
  }
});

export const scanInventory = Effect.fn("SwitchInventory.scan")(function* (
  sink: Pick<EventSinkV2Shape, "stream" | "latestSequence">,
  threadId: ThreadId,
  dir: string,
) {
  const path = yield* Path.Path;
  const fs = yield* FileSystem.FileSystem;
  const marker = path.join(dir, "handoff.json");
  const publish = Effect.fn("SwitchInventory.publish")(function* (name: string, body: string) {
    const temp = name + ".tmp";
    yield* fs.writeFileString(temp, body, { mode: 0o600 });
    yield* fs.rename(temp, name);
  });
  yield* fs.makeDirectory(dir, { recursive: true, mode: 0o700 });
  const through = yield* sink.latestSequence({ threadId });
  const exists = yield* fs.exists(marker);
  const saved = exists ? recoverInventory(yield* fs.readFileString(marker), through) : undefined;
  if (saved?.cursor === through) return;
  if (exists && !saved) {
    yield* Effect.logWarning("Rebuilding incomplete switch inventory", { key: ref(threadId) });
  }
  // Re-read at most one partial page, so sparse updates fill the same file.
  // The page is published first. Readers must respect the committed marker cursor.
  let checkpoint: Checkpoint = saved?.resume ?? emptyInventory;
  let cursor = checkpoint.cursor;
  if (through === 0) {
    yield* publish(
      marker,
      encode({
        version: 4,
        ...emptyInventory,
        resume: emptyInventory,
        checksum: checksum(emptyInventory, emptyInventory),
        through,
        complete: false,
        gaps: ["no-history"],
      }),
    );
    return;
  }
  // Bound each sweep. Resume at the last published page instead of rereading history.
  for (let pages = 0; cursor < through && pages < 8; pages++) {
    const page = yield* inventoryPage(sink, threadId, cursor, through);
    // A short page before the fixed high-water mark is a gap, not a new tail.
    if (page.cursor <= cursor || (page.entries.length < pageSize && page.cursor < through)) {
      return yield* Effect.fail("missing history");
    }
    // A crash before cursor publication rewrites the same page on replay.
    yield* publish(
      path.join(dir, String(cursor) + ".json"),
      encode({ ...page, after: cursor, through, complete: false }),
    );
    const next = inventoryMarker(checkpoint, page, through);
    yield* publish(marker, encode(next));
    checkpoint = next;
    cursor = page.cursor;
    yield* Effect.yieldNow;
  }
});
