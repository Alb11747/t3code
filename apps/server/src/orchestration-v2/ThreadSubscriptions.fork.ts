import {
  CommandId,
  type EnvironmentId,
  RunId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2Command,
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { ThreadSubscription, sameSubscription } from "@t3tools/contracts/threadSubscriptions.fork";
import {
  type ThreadSubscriptionEndpoint,
  subscriptionWithinModes,
  threadSubscriptionBlockReason,
} from "@t3tools/contracts/threadSubscriptionAccess.fork";
import {
  SUBAGENT_RESULT_TURN_ITEM_TYPES,
  subagentResultForRun,
} from "@t3tools/provider-core/server/subagentProjection";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";

import {
  linkedListenerAllowed,
  nextRecipients,
  type SubscriptionPeers,
  visitPeer,
} from "./LinkedSubscriptions.fork.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import { REPORT_TO_NOTICE_MESSAGE_PREFIX, sameReportTo } from "./ReportToDeliveryFailure.fork.ts";
import {
  FINAL_MESSAGE_MARKER,
  fitLatestReportResult,
  inboxTextPreview,
  reportFullTurnPointer,
} from "./ReportInboxBatch.fork.ts";
import {
  isSubscriptionNotice,
  isSubscriptionReview,
  QUIET_REVIEW_INSTRUCTION,
  subscriptionNoticeId,
} from "./SubscriptionNotice.fork.ts";

/** Enough to judge whether the full turn needs reading; the listener may follow many threads. */
const EXCERPT_LENGTH = 1_200;
/** A longer reporting chain is almost surely a mistake, and each step costs a read. */
const MAX_REACH = 256;

type Subscriber = Pick<
  OrchestrationV2ThreadShell,
  "subscribeTo" | "subscriptionDeliverWithinMinutes" | "linkedSubscribers"
>;

export const subscriptionShellFields = (thread: Subscriber): Subscriber => ({
  ...(thread.linkedSubscribers === undefined
    ? {}
    : { linkedSubscribers: thread.linkedSubscribers }),
  ...(thread.subscribeTo === undefined ? {} : { subscribeTo: thread.subscribeTo }),
  ...(thread.subscriptionDeliverWithinMinutes === undefined
    ? {}
    : { subscriptionDeliverWithinMinutes: thread.subscriptionDeliverWithinMinutes }),
});

/** Every saved subscription, readable from the listener's side and from the source's. */
export class SubscriptionIndex {
  readonly linkedSources = new Set<ThreadId>();
  private readonly byListener = new Map<ThreadId, ReadonlySet<ThreadId>>();
  private readonly bySource = new Map<ThreadId, Set<ThreadId>>();

  set(listenerId: ThreadId, subscribeTo: ReadonlyArray<ThreadSubscription> | undefined) {
    for (const sourceId of this.byListener.get(listenerId) ?? []) {
      const listeners = this.bySource.get(sourceId);
      listeners?.delete(listenerId);
      if (listeners?.size === 0) this.bySource.delete(sourceId);
    }
    this.byListener.delete(listenerId);
    if (subscribeTo === undefined || subscribeTo.length === 0) return;
    const sources = new Set(
      subscribeTo.flatMap((entry) => (entry.environmentId === undefined ? [entry.threadId] : [])),
    );
    this.byListener.set(listenerId, sources);
    for (const sourceId of sources) {
      const listeners = this.bySource.get(sourceId) ?? new Set();
      listeners.add(listenerId);
      this.bySource.set(sourceId, listeners);
    }
  }

  listenersOf(sourceId: ThreadId): Array<ThreadId> {
    return [...(this.bySource.get(sourceId) ?? [])];
  }

  sources(): ReadonlyArray<ThreadId> {
    return [...new Set([...this.bySource.keys(), ...this.linkedSources])];
  }
}

const decodeSubscribeTo = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Array(ThreadSubscription)),
);

/**
 * Reads every thread, so only server start, a save and an explicit read may use it. Archived
 * listeners count: unarchiving one brings its subscriptions back.
 */
export const loadSubscriptions = Effect.fn("ThreadSubscriptions.load")(function* (
  sql: SqlClient.SqlClient,
) {
  const rows = yield* sql<{
    readonly thread_id: ThreadId;
    readonly subscribe_to: string | null;
    readonly linked: number | null;
  }>`
    SELECT thread_id, json_extract(payload_json, '$.subscribeTo') AS subscribe_to,
      json_array_length(payload_json, '$.linkedSubscribers') AS linked
    FROM orchestration_v2_projection_threads
    WHERE deleted_at IS NULL AND CASE WHEN json_valid(payload_json) THEN
      json_array_length(payload_json, '$.subscribeTo') > 0 OR
      json_array_length(payload_json, '$.linkedSubscribers') > 0 END
  `;
  const index = new SubscriptionIndex();
  for (const row of rows) {
    if (row.subscribe_to !== null)
      index.set(row.thread_id, yield* decodeSubscribeTo(row.subscribe_to));
    if (row.linked) index.linkedSources.add(row.thread_id);
  }
  return index;
});

/**
 * The one rule for sending, delivering and waking: the listener still subscribes, since before
 * `at`, to a source it may read. Reports about earlier work and removed sources are dropped.
 */
export function subscriptionAllows(
  listener: (ThreadSubscriptionEndpoint & Subscriber) | null,
  source: ThreadSubscriptionEndpoint | null,
  at: DateTime.Utc | undefined,
) {
  const subscription = listener?.subscribeTo?.find(
    (entry) => entry.environmentId === undefined && entry.threadId === source?.id,
  );
  if (listener === null || subscription === undefined) return false;
  if (
    at !== undefined &&
    subscription.boundAt !== undefined &&
    DateTime.toEpochMillis(at) < Date.parse(subscription.boundAt)
  )
    return false;
  return threadSubscriptionBlockReason(listener, source) === undefined;
}

/** Whether an unread subscription report may still reach `listener`. */
export const subscriptionNoticeAllowed = Effect.fnUntraced(function* <E, R>(
  message: Pick<OrchestrationV2ConversationMessage, "notification"> & {
    readonly createdAt?: DateTime.Utc | undefined;
  },
  listener: Parameters<typeof subscriptionAllows>[0],
  lookup: (threadId: ThreadId) => Effect.Effect<ThreadSubscriptionEndpoint | null, E, R>,
  allowed?: ProjectionStoreV2Shape["subscriptionLinkAllowed"],
) {
  const source = message.notification?.source;
  if (source?.kind === "reporting_thread" && source.environmentId !== undefined) {
    const modes = source.subscriptionModes;
    const entry = listener?.subscribeTo?.find(
      (row) => row.environmentId === source.environmentId && row.threadId === source.childThreadId,
    );
    return (
      listener !== null &&
      modes !== undefined &&
      entry !== undefined &&
      linkedListenerAllowed(listener) &&
      allowed !== undefined &&
      (yield* allowed(source.environmentId)) &&
      subscriptionWithinModes(listener, modes) &&
      (entry.boundAt === undefined ||
        (source.subscriptionCompletedAt !== undefined &&
          Date.parse(source.subscriptionCompletedAt) >= Date.parse(entry.boundAt)))
    );
  }
  return (
    source?.kind === "reporting_thread" &&
    subscriptionAllows(listener, yield* lookup(source.childThreadId), message.createdAt)
  );
});

type MetadataUpdate = Extract<OrchestrationV2Command, { type: "thread.metadata.update" }>;

/** The stored fields for a save. A kept source keeps its start; a client can't choose one. */
export const subscriptionUpdate = (
  thread: OrchestrationV2AppThread,
  command: Pick<MetadataUpdate, "subscribeTo" | "subscriptionDeliverWithinMinutes">,
  now: DateTime.Utc,
): Subscriber => ({
  ...(command.subscribeTo === undefined
    ? {}
    : {
        subscribeTo: command.subscribeTo.map(
          (entry) =>
            thread.subscribeTo?.find((kept) => sameSubscription(kept, entry)) ?? {
              ...entry,
              boundAt: DateTime.formatIso(now),
            },
        ),
      }),
  ...(command.subscriptionDeliverWithinMinutes === undefined
    ? {}
    : { subscriptionDeliverWithinMinutes: command.subscriptionDeliverWithinMinutes }),
});

/**
 * Fails with the reason a save must be refused. Follows reports forward from the changed thread,
 * to its owner and its subscribers: coming back to it would let the threads wake each other
 * forever.
 */
export const validate = Effect.fn("ThreadSubscriptions.validate")(function* (
  command: Pick<MetadataUpdate, "threadId" | "subscribeTo" | "reportTo">,
  store: Pick<ProjectionStoreV2Shape, "getThreadShell" | "getSubscriptions">,
  peers?: SubscriptionPeers,
  here?: EnvironmentId,
) {
  const { threadId, subscribeTo, reportTo } = command;
  if (!subscribeTo?.length && reportTo == null) return;
  const lookup = store.getThreadShell;
  const thread = yield* lookup(threadId);
  if (thread === null) return;
  const added = (subscribeTo ?? []).filter(
    (entry) => !thread.subscribeTo?.some((kept) => sameSubscription(kept, entry)),
  );
  if (subscribeTo?.some((entry, i) => subscribeTo.findIndex((r) => sameSubscription(r, entry)) < i))
    return yield* Effect.fail("subscribeTo names a thread twice.");
  // Saving an unchanged owner adds no edge and must work while its peer is offline.
  if (added.length === 0 && (reportTo == null || sameReportTo(thread.reportTo, reportTo))) return;
  for (const entry of added) {
    if (entry.environmentId !== undefined) continue;
    const reason = threadSubscriptionBlockReason(thread, yield* lookup(entry.threadId));
    if (reason !== undefined)
      return yield* Effect.fail(`Cannot subscribe to thread ${entry.threadId}. ${reason}`);
  }
  const index = yield* store.getSubscriptions;
  if (subscribeTo !== undefined) index.set(threadId, subscribeTo);
  const visited = new Set<string>();
  const pending: ThreadSubscription[] = [{ threadId }];
  for (let ref = pending.pop(); ref !== undefined; ref = pending.pop()) {
    const key = `${encodeURIComponent(ref.environmentId ?? "")}:${ref.threadId}`;
    if (visited.has(key)) continue;
    visited.add(key);
    if (visited.size > MAX_REACH) return yield* Effect.fail("The reporting chain is too long.");
    let next: ThreadSubscription[];
    if (ref.environmentId !== undefined) {
      next = yield* visitPeer(peers, here, thread, ref, false);
    } else {
      const current = ref.threadId === threadId ? thread : yield* lookup(ref.threadId);
      if (current === null || current.deletedAt !== null) continue;
      next = nextRecipients(
        current,
        index.listenersOf(current.id),
        current.id === threadId && reportTo !== undefined ? reportTo : current.reportTo,
      );
    }
    for (const target of next) {
      if (
        (target.environmentId === undefined && target.threadId === threadId) ||
        added.some((source) => sameSubscription(source, target))
      )
        return yield* Effect.fail("This would form a reporting loop.");
      pending.push(target);
    }
  }
  const linked = added.filter((entry) => entry.environmentId !== undefined);
  // Check every peer before the first write in a batch. A lost acknowledgement can still leave
  // a stale route, which the receiver refuses and the outbox removes on the next report.
  if (linked.length > 1) {
    for (const entry of linked) yield* visitPeer(peers, here, thread, entry, false);
  }
  for (const entry of linked) yield* visitPeer(peers, here, thread, entry, true);
});

const linkedCompletion = (message: OrchestrationV2ConversationMessage) => {
  const source = message.notification?.source;
  return source?.kind === "reporting_thread" && source.subscriptionCompletedAt !== undefined;
};

/** A passive owner completion only has a timer when it doubles as a subscription. */
export const sharedSubscriptionDeadline = (
  run: OrchestrationV2Run,
  message?: OrchestrationV2ConversationMessage,
) =>
  run.inboxOnly === true &&
  run.inboxFlushAt !== undefined &&
  run.userMessageId.startsWith(REPORT_TO_NOTICE_MESSAGE_PREFIX) &&
  (run.userMessageId.endsWith(":finished") || (message !== undefined && linkedCompletion(message)));

// A peer notice has an opaque, stable ID. Read only timed peer messages to distinguish a
// shared completion from a failure or hold, including after the timer worker restarts.
export const subscriptionDeadlines = Effect.fnUntraced(function* (
  store: Pick<ProjectionStoreV2Shape, "getThreadRecords">,
  threadId: ThreadId,
  runs: ReadonlyArray<OrchestrationV2Run>,
) {
  const messageIds = runs
    .filter(
      (run) =>
        run.inboxOnly &&
        run.inboxFlushAt !== undefined &&
        run.userMessageId.startsWith(`${REPORT_TO_NOTICE_MESSAGE_PREFIX}peer:`),
    )
    .map((run) => run.userMessageId);
  const linked = messageIds.length
    ? (yield* store.getThreadRecords(threadId, ["messages"], { messageIds })).messages.filter(
        linkedCompletion,
      )
    : [];
  const shared = new Set(linked.map((message) => message.id));
  return {
    linked,
    isQuiet: (run: OrchestrationV2Run) =>
      isSubscriptionNotice(run.userMessageId) ||
      sharedSubscriptionDeadline(run) ||
      shared.has(run.userMessageId),
  };
});

/** Remove unread notices in the same commit as the list change, even with no wake scheduled. */
export const removedReports = Effect.fn("ThreadSubscriptions.removedReports")(function* (
  store: Pick<ProjectionStoreV2Shape, "getThreadRecords">,
  before: OrchestrationV2AppThread,
  after: OrchestrationV2AppThread,
) {
  const removed = before.subscribeTo?.filter(
    (row) => !after.subscribeTo?.some((entry) => sameSubscription(entry, row)),
  );
  if (!removed?.length) return;
  const { runs } = yield* store.getThreadRecords(before.id, ["runs"], { runStatuses: ["queued"] });
  const { isQuiet } = yield* subscriptionDeadlines(store, before.id, runs);
  const queued = runs.filter(isQuiet);
  if (!queued.length) return;
  const projection = yield* store.getThreadRecords(before.id, ["messages", "nodes", "attempts"], {
    messageIds: queued.map((run) => run.userMessageId),
    nodeIds: queued.flatMap((run) => (run.rootNodeId === null ? [] : [run.rootNodeId])),
    attemptIds: queued.flatMap((run) =>
      run.activeAttemptId === null ? [] : [run.activeAttemptId],
    ),
  });
  const ids = new Set(
    projection.messages.flatMap((message) => {
      const ref = message.notification?.source;
      return ref?.kind === "reporting_thread" &&
        removed.some(
          (row) => row.threadId === ref.childThreadId && row.environmentId === ref.environmentId,
        )
        ? [message.id]
        : [];
    }),
  );
  return { projection, runs: queued.filter((run) => ids.has(run.userMessageId)) };
});

export const reportResult = Effect.fnUntraced(function* (
  projections: Pick<ProjectionStoreV2Shape, "getThreadRecords">,
  run: OrchestrationV2Run,
) {
  const records = yield* projections.getThreadRecords(
    run.threadId,
    ["messages", "turnItems", "providerTurns"],
    {
      messageRoles: ["assistant"],
      messageRunIds: [run.id],
      turnItemRunIds: [run.id],
      turnItemTypes: [...SUBAGENT_RESULT_TURN_ITEM_TYPES],
      providerTurnAttemptIds: run.activeAttemptId === null ? [] : [run.activeAttemptId],
    },
  );
  return subagentResultForRun(records, run);
});

/** A dual-role listener has only the owner's copy. Rebuild the quiet excerpt for that
 * exact turn if ownership ended before delivery, without carrying the owner's prompt. */
export const unreadOwnerReport = Effect.fnUntraced(function* (
  store: Pick<ProjectionStoreV2Shape, "getRun" | "getThreadRecords">,
  listener: ThreadSubscriptionEndpoint & Subscriber,
  source: ThreadSubscriptionEndpoint & Pick<OrchestrationV2ThreadShell, "title">,
  message: OrchestrationV2ConversationMessage,
) {
  const outcome = message.notification?.outcome;
  if (outcome !== "completed" && outcome !== "failed" && outcome !== "cancelled") return;
  const prefix = `${REPORT_TO_NOTICE_MESSAGE_PREFIX}${encodeURIComponent(source.id)}:`;
  const suffix = outcome === "failed" ? ":failed" : ":finished";
  if (
    !message.id.startsWith(prefix) ||
    !message.id.endsWith(suffix) ||
    !subscriptionAllows(listener, source, message.createdAt)
  )
    return;
  const runId = RunId.make(message.id.slice(prefix.length, -suffix.length));
  const run = yield* store.getRun(source.id, runId);
  if (
    run === undefined ||
    run.status !== (outcome === "cancelled" ? "interrupted" : outcome) ||
    (run.status === "interrupted" && run.startedAt === null) ||
    run.completedAt === null ||
    isSubscriptionReview(run) ||
    !subscriptionAllows(listener, source, run.completedAt)
  )
    return;
  const ref = message.notification?.source;
  const minutes =
    ref?.kind === "reporting_thread" ? ref.subscriptionDeliverWithinMinutes : undefined;
  return subscriptionReport({
    listener:
      minutes === undefined
        ? listener
        : { id: listener.id, subscriptionDeliverWithinMinutes: minutes },
    source,
    run: { ...run, completedAt: run.completedAt },
    result: (yield* reportResult(store, run)).text?.trim(),
  });
});

/** The passive report `listener` gets when a turn of `source` ends. */
export function subscriptionReport(input: {
  readonly environmentId?: EnvironmentId | undefined;
  readonly listener: Pick<OrchestrationV2ThreadShell, "id" | "subscriptionDeliverWithinMinutes">;
  readonly source: Pick<OrchestrationV2ThreadShell, "id" | "title">;
  readonly run: OrchestrationV2Run & { readonly completedAt: DateTime.Utc };
  readonly result: string | undefined;
}) {
  const { listener, source, run, result } = input;
  const messageId = subscriptionNoticeId(listener.id, source.id, run.id);
  const [did, outcome] =
    run.status === "failed"
      ? (["failed", "failed"] as const)
      : run.status === "interrupted"
        ? (["was stopped", "cancelled"] as const)
        : (["finished", "completed"] as const);
  const excerpt = result ? fitLatestReportResult(result, EXCERPT_LENGTH) : undefined;
  const body =
    excerpt === undefined ? "\n\nIt sent no final message." : FINAL_MESSAGE_MARKER + excerpt;
  const minutes = listener.subscriptionDeliverWithinMinutes;
  return {
    type: "message.dispatch" as const,
    commandId: CommandId.make(`server:${messageId}`),
    messageId,
    threadId: listener.id,
    text: `[T3 Code: Thread ${formatThreadLink({ environmentId: input.environmentId ?? null, threadId: source.id }, source.title)}, which you subscribe to, ${did} (run ${run.id}). ${QUIET_REVIEW_INSTRUCTION}]${body}${excerpt === result ? "" : reportFullTurnPointer(`threadId ${source.id}`)}`,
    notification: {
      source: { kind: "reporting_thread" as const, childThreadId: source.id },
      outcome,
      summary: `Thread "${source.title}" ${did}`,
      preview: inboxTextPreview(result),
    },
    inboxOnly: true as const,
    ...(minutes == null ? {} : { inboxFlushAt: DateTime.add(run.completedAt, { minutes }) }),
    attachments: [],
    dispatchMode: { type: "queue_after_active" as const },
    createdBy: "agent" as const,
    creationSource: "server" as const,
  };
}
