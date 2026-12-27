import { CommandId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2Command,
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { ThreadSubscription } from "@t3tools/contracts/threadSubscriptions.fork";
import {
  type ThreadSubscriptionEndpoint,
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

import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import {
  FINAL_MESSAGE_MARKER,
  fitLatestReportResult,
  inboxTextPreview,
  reportFullTurnPointer,
} from "./ReportInboxBatch.fork.ts";
import { QUIET_REVIEW_INSTRUCTION, subscriptionNoticeId } from "./SubscriptionNotice.fork.ts";

/** Enough to judge whether the full turn needs reading; the listener may follow many threads. */
const EXCERPT_LENGTH = 1_200;
/** A longer reporting chain is almost surely a mistake, and each step costs a read. */
const MAX_REACH = 256;

type Subscriber = Pick<
  OrchestrationV2ThreadShell,
  "subscribeTo" | "subscriptionDeliverWithinMinutes"
>;

export const subscriptionShellFields = (thread: Subscriber): Subscriber => ({
  ...(thread.subscribeTo === undefined ? {} : { subscribeTo: thread.subscribeTo }),
  ...(thread.subscriptionDeliverWithinMinutes === undefined
    ? {}
    : { subscriptionDeliverWithinMinutes: thread.subscriptionDeliverWithinMinutes }),
});

/** Every saved subscription, readable from the listener's side and from the source's. */
export class SubscriptionIndex {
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
    const sources = new Set(subscribeTo.map(({ threadId }) => threadId));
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
    return [...this.bySource.keys()];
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
  const rows = yield* sql<{ readonly thread_id: ThreadId; readonly subscribe_to: string }>`
    SELECT thread_id, json_extract(payload_json, '$.subscribeTo') AS subscribe_to
    FROM orchestration_v2_projection_threads
    WHERE deleted_at IS NULL
      AND CASE WHEN json_valid(payload_json)
        THEN json_array_length(payload_json, '$.subscribeTo') END > 0
  `;
  const index = new SubscriptionIndex();
  for (const row of rows) index.set(row.thread_id, yield* decodeSubscribeTo(row.subscribe_to));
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
  const subscription = listener?.subscribeTo?.find(({ threadId }) => threadId === source?.id);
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
) {
  const source = message.notification?.source;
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
          ({ threadId }) =>
            thread.subscribeTo?.find((kept) => kept.threadId === threadId) ?? {
              threadId,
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
) {
  const { threadId, subscribeTo, reportTo } = command;
  if (!subscribeTo?.length && reportTo == null) return;
  const lookup = store.getThreadShell;
  const thread = yield* lookup(threadId);
  if (thread === null) return;
  if (subscribeTo !== undefined) {
    if (subscribeTo.some(({ environmentId }) => environmentId !== undefined))
      return yield* Effect.fail(
        "Subscribing to a thread in a linked environment isn't supported yet.",
      );
    if (new Set(subscribeTo.map((entry) => entry.threadId)).size < subscribeTo.length)
      return yield* Effect.fail("subscribeTo names a thread twice.");
    for (const entry of subscribeTo) {
      if (thread.subscribeTo?.some((kept) => kept.threadId === entry.threadId)) continue;
      const reason = threadSubscriptionBlockReason(thread, yield* lookup(entry.threadId));
      if (reason !== undefined)
        return yield* Effect.fail(`Cannot subscribe to thread ${entry.threadId}. ${reason}`);
    }
  }
  const index = yield* store.getSubscriptions;
  if (subscribeTo !== undefined) index.set(threadId, subscribeTo);
  const visited = new Set<ThreadId>();
  const pending = [threadId];
  for (let id = pending.pop(); id !== undefined; id = pending.pop()) {
    if (visited.has(id)) continue;
    visited.add(id);
    if (visited.size > MAX_REACH) return yield* Effect.fail("The reporting chain is too long.");
    const current = id === threadId ? thread : yield* lookup(id);
    // A deleted thread never runs again, so no report passes through it.
    if (current === null || current.deletedAt !== null) continue;
    const owner = id === threadId && reportTo !== undefined ? reportTo : current.reportTo;
    const next = index.listenersOf(id);
    if (owner != null && owner.environmentId === undefined && owner.on !== "never")
      next.push(owner.threadId);
    if (next.includes(threadId)) return yield* Effect.fail("This would form a reporting loop.");
    pending.push(...next);
  }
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

/** The passive report `listener` gets when a turn of `source` ends. */
export function subscriptionReport(input: {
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
    text: `[T3 Code: Thread ${formatThreadLink({ environmentId: null, threadId: source.id }, source.title)}, which you subscribe to, ${did} (run ${run.id}). ${QUIET_REVIEW_INSTRUCTION}]${body}${excerpt === result ? "" : reportFullTurnPointer(`threadId ${source.id}`)}`,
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
