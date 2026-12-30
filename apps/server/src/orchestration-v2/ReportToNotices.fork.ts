import {
  latestExecutedRun,
  latestRootProviderFailure,
} from "@t3tools/shared/orchestrationV2ThreadError";
import { routerWorkQuotaNotice, routerWorkQuotaReset } from "./RouterQuotaPause.fork.ts";
import { delegatedOwner } from "./DelegatedRunOwner.fork.ts";
import {
  claudeWaitOf,
  type ClaudeKeepWarmHold,
  type ClaudeWaitKind,
  routerReasonText,
} from "@t3tools/contracts/claudeKeepWarm.fork";
import {
  DEFAULT_THREAD_REPORT_ON,
  type ThreadReportTo,
} from "@t3tools/contracts/threadReportTo.fork";
import { subscriptionWithinModes } from "@t3tools/contracts/threadSubscriptionAccess.fork";
import { type FyiFlushKind, resolveFyiFlushDelayMs } from "@t3tools/contracts/fyiFlush.fork";
import { CommandId, MessageId, type RunId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DomainEvent,
  OrchestrationV2Notification,
  OrchestrationV2Run,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2Subagent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import {
  compactedForMessageId,
  isIdleCompactionMessageId,
} from "@t3tools/contracts/idleCompactionRun.fork";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as Duration from "effect/Duration";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { reportLabel } from "@t3tools/provider-core/server/notification";
import { RemoteReportToDelivery } from "../peer/RemoteReportToDelivery.fork.ts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";

import { readScheduledTaskTitle } from "../scheduledTasks/ScheduledTaskService.ts";
import { forkParked } from "../serverActivation.ts";
import {
  activeCodexHold,
  cancelQueuedCodexHoldNotices,
  CODEX_HOLD_KEY,
  CODEX_HOLD_STATUSES,
  codexHoldKey,
  describeCodexHold,
} from "./CodexHoldNotice.fork.ts";
import {
  capLatestReportResult,
  inboxTextPreview,
  reportFullTurnPointer,
  reportPromptLine,
  reportPromptPreview,
} from "./ReportInboxBatch.fork.ts";
import { canDeliverReportTo, findLocalHoldRecipient } from "./DispatchModeLimit.ts";
import { peerReportEffectPrefix, SETTLED_EFFECT_RETENTION } from "./EffectOutbox.ts";
import { EventStoreV2 } from "./EventStore.ts";
import { EventSinkV2 } from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ServerSettingsService from "../serverSettings.ts";
import { heldCacheText, QUOTA_PIN_HOLD_GRACE_MS } from "../provider/ClaudeKeepWarm.fork.ts";
import {
  claudeHoldNoticeIds,
  claudeRunHoldNoticePrefix,
  holdNoticePrefix,
  parseClaudeHoldNotice,
  sameClaudeWait,
} from "./HoldNotice.fork.ts";
import {
  claudeHoldNoticeIsStale,
  currentWaitItems,
  sentClaudeWaitNotices,
} from "./HoldNoticeStale.fork.ts";
import {
  DELEGATED_COMPLETION_HOLD_PREFIX,
  isReportToHoldNotice,
  REPORT_TO_DELIVERY_FAILURE_ITEM_PREFIX,
  REPORT_TO_NOTICE_MESSAGE_PREFIX,
  recordReportToDeliveryFailure,
  reportToDeliveryFailureItemId,
} from "./ReportToDeliveryFailure.fork.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { isSubscriptionReview } from "./SubscriptionNotice.fork.ts";
import {
  type SubscriptionIndex,
  reportResult,
  subscriptionAllows,
  subscriptionReport,
} from "./ThreadSubscriptions.fork.ts";

/** Results longer than this are left for the owner to read, as delegated results are. */
const RESULT_INLINE_BYTES = 16 * 1024;
const ACTIVE_RUN_STATUSES = ["queued", "preparing", "starting", "running", "waiting"] as const;

/** T3's own compaction is no work of the thread's; see `isQuietCompaction` for the exception. */
const isCompaction = (run: OrchestrationV2Run) => isIdleCompactionMessageId(run.userMessageId);

function isReportableRun(run: OrchestrationV2Run) {
  return (
    (!isCompaction(run) || run.status === "completed") &&
    (run.status === "failed" ||
      run.status === "interrupted" ||
      (run.status === "completed" && run.startedAt !== null))
  );
}
const ANSWERABLE_KINDS = new Set(["user_input"]);
const USER_ONLY_KINDS = new Set(["auth_refresh"]);

/** One notice per event: a replay or restart derives the same ids and the dispatch dedupes. */
function reportToNoticeIds(childThreadId: ThreadId, key: string) {
  return {
    commandId: CommandId.make(`server:report-to:${encodeURIComponent(childThreadId)}:${key}`),
    messageId: MessageId.make(
      `${REPORT_TO_NOTICE_MESSAGE_PREFIX}${encodeURIComponent(childThreadId)}:${key}`,
    ),
  };
}

export const finishedReportToNoticeMessageId = (
  childThreadId: ThreadId,
  runId: OrchestrationV2Run["id"],
) => reportToNoticeIds(childThreadId, `${runId}:finished`).messageId;

/**
 * Never suggest moving a wait whose cache still lives (a stall, or a hold on a spent account): the
 * move rewrites it cold. A `native` subagent runs in its parent's session, so it can't move alone.
 */
export function keepWarmHoldNotice(
  hold: ClaudeKeepWarmHold,
  native = false,
): {
  readonly state: ClaudeWaitKind;
  readonly reason: string | null;
  readonly body: string;
} {
  const wait = claudeWaitOf(hold);
  const account = hold.account === undefined ? "its account" : `account ${hold.account}`;
  const because =
    wait.reason === null ? "" : ` The router's reason: ${routerReasonText(wait.reason)}.`;
  const nativeAdvice = "It runs in your session and continues on its own, so just wait for it.";
  if (wait.kind === "stalled") {
    const until = hold.resetUnknown
      ? `The router checks again at ${hold.releaseAt}.`
      : `The usage window resets at ${hold.resetAt}.`;
    return {
      state: "stalled",
      reason: wait.reason,
      body: `It is stalled on ${account}.${because} ${until} ${
        native
          ? nativeAdvice
          : "Its prompt cache is kept warm, and it resumes on its own; just wait for it. Do not move it to another account (t3_thread_configure or a stall switch): a move rewrites its whole cache cold."
      }`,
    };
  }
  // The router reports no reset for an account it cannot use right now; it names the next check.
  const until = hold.resetUnknown
    ? `until the router can use ${account} again (it checks again at ${hold.releaseAt})`
    : `until ${hold.resetAt}`;
  const pinned = hold.waitingForAccount ? " It is pinned to wait for that account." : "";
  return {
    state: "held",
    reason: wait.reason,
    body: `It is held on ${account} ${until}.${because}${pinned}${
      native
        ? ` ${nativeAdvice}`
        : hold.cache === "warm"
          ? `${heldCacheText(hold)} It continues on its own when the hold ends, so just wait for it. Do not move it to another account (t3_thread_configure or a stall switch) while its cache is warm: a move rewrites the whole cache.`
          : `${heldCacheText(hold)} It continues on its own when the hold ends; you need not act unless the work cannot wait (then move it to another account with t3_thread_configure).`
    }`,
  };
}

function threadName(thread: Pick<OrchestrationV2AppThread, "id" | "title">) {
  const label = reportLabel(thread.title);
  return label === undefined ? `Thread ${thread.id}` : `Thread "${label}" (${thread.id})`;
}

/** Fork: automatic reports to a thread's reportTo owner. Ordinary turn results default to FYI. */
export class ReportToNotices extends Context.Service<
  ReportToNotices,
  {
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    readonly handle: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
    /** Sends notices a restart missed; ids dedupe the ones already sent. */
    readonly recover: () => Effect.Effect<void>;
  }
>()("t3/orchestration-v2/ReportToNotices.fork/ReportToNotices") {}

const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const sink = yield* EventSinkV2;
  const eventStore = yield* EventStoreV2;
  const remote = yield* RemoteReportToDelivery;
  const sql = yield* SqlClient.SqlClient;
  // Narrow layers without settings keep every notice immediate.
  const settings = yield* Effect.serviceOption(ServerSettingsService.ServerSettingsService);

  // Kept in memory so a turn's end costs a source without subscribers no read at all.
  let subscriptions: SubscriptionIndex | undefined;
  const loadedSubscriptions = Effect.suspend(() =>
    subscriptions === undefined
      ? projections.getSubscriptions.pipe(Effect.map((loaded) => (subscriptions ??= loaded)))
      : Effect.succeed(subscriptions),
  );
  const holdReactions = yield* KeyedLock.make<ThreadId>();
  // Keyed by child and run: a newer wait end on the run restarts its grace.
  const endedWaitChecks = yield* FiberMap.make<string>();
  const reportingThread = Effect.fnUntraced(function* (
    threadId: ThreadId,
    operationalHold = false,
  ) {
    const thread = yield* projections.findThread(threadId);
    const reportTo = thread?.reportTo;
    if (
      thread == null ||
      reportTo == null ||
      (!operationalHold && reportTo.on === "never") ||
      thread.deletedAt !== null
    )
      return undefined;
    return { thread, reportTo };
  });

  /** Fork: the timed-FYI delay for a notice kind, from the owner's (else the sender's) project. */
  const flushDelayMs = Effect.fnUntraced(function* (
    kind: FyiFlushKind,
    owner: ThreadReportTo,
    thread: OrchestrationV2AppThread,
  ) {
    if (settings._tag === "None") return 0;
    const ownerThread =
      owner.environmentId === undefined ? yield* projections.findThread(owner.threadId) : null;
    return resolveFyiFlushDelayMs(
      yield* settings.value.getSettings,
      ownerThread?.projectId ?? thread.projectId,
      kind,
    );
  });

  const ownerBusy = Effect.fnUntraced(function* (ownerId: ThreadId) {
    const { runs } = yield* projections.getThreadRecords(ownerId, ["runs"], {
      runStatuses: ["preparing", "starting", "running", "waiting"],
    });
    return runs.length > 0;
  });

  const send = Effect.fnUntraced(function* (input: {
    readonly thread: OrchestrationV2AppThread;
    readonly owner: ThreadReportTo;
    readonly key: string;
    /** Fork: a Claude wait notice uses its own id and, for a delegated owner, its task source. */
    readonly ids?: ReturnType<typeof reportToNoticeIds>;
    readonly delegated?: { readonly taskId: OrchestrationV2Subagent["id"] };
    readonly inboxOnly?: true;
    readonly subscriptionTurnEndedAt?: DateTime.Utc | undefined;
    /** Fork: a timed FYI of this kind, or an immediate notice when its delay is zero. */
    readonly flush?: FyiFlushKind;
    readonly active?: { readonly requestId: OrchestrationV2RuntimeRequest["id"] };
    readonly text: string;
    readonly outcome: OrchestrationV2Notification["outcome"];
    /** Fork: a Claude wait notice's kind and router reason, for the owner's lifecycle row. */
    readonly wait?: OrchestrationV2Notification["wait"];
    readonly waitReason?: string;
    readonly summary: string;
    readonly preview?: string | undefined;
  }) {
    const ids = input.ids ?? reportToNoticeIds(input.thread.id, input.key);
    const failureItem = yield* projections.getTurnItem({
      threadId: input.thread.id,
      itemId: reportToDeliveryFailureItemId(ids.messageId),
    });
    if (failureItem != null) return;
    const {
      owner: destination,
      thread,
      text,
      outcome,
      summary,
      preview,
      active,
      inboxOnly,
    } = input;
    // A busy local owner gets a failure at its next tool boundary, as before, so the one-minute
    // promise holds mid-turn. A peer gets flushAfterMs without inboxOnly: an older peer ignores
    // it and delivers at once instead of keeping a passive notice forever.
    const flushAfterMs =
      input.flush === undefined ||
      (input.flush === "failure" &&
        destination.environmentId === undefined &&
        (yield* ownerBusy(destination.threadId)))
        ? 0
        : yield* flushDelayMs(input.flush, destination, thread);
    const delivery = inboxOnly === true ? { inboxOnly } : flushAfterMs > 0 ? { flushAfterMs } : {};
    if (destination.environmentId !== undefined) {
      yield* remote.enqueue(
        thread,
        { ...destination, environmentId: destination.environmentId },
        {
          send: {
            messageId: ids.messageId,
            text,
            outcome,
            summary,
            preview,
            ...delivery,
            ...(input.subscriptionTurnEndedAt === undefined
              ? {}
              : { completedAt: DateTime.formatIso(input.subscriptionTurnEndedAt) }),
          },
          ...(active === undefined ? {} : { active }),
        },
      );
      return;
    }
    const ownerThreadId = destination.threadId;
    const failed = (reason: string) =>
      recordReportToDeliveryFailure(projections, sink, {
        reporterId: input.thread.id,
        ownerId: ownerThreadId,
        messageId: ids.messageId,
        reason,
      });
    const owner = yield* projections.findThread(ownerThreadId);
    if (owner != null) {
      // A report already received or queued by the owner is not a new attempt.
      const { messages } = yield* projections.getThreadRecords(ownerThreadId, ["messages"], {
        messageIds: [ids.messageId],
      });
      if (messages.length > 0) return;
    }
    if (owner == null || owner.deletedAt !== null) {
      yield* failed("The owner thread is unavailable.");
      return;
    }
    // A delegated owner was verified against its task row by delegatedOwner.
    const allowed =
      input.delegated !== undefined ||
      (isReportToHoldNotice(thread.id, ids.messageId)
        ? (yield* findLocalHoldRecipient(input.thread, projections.findThread)) === owner.id
        : canDeliverReportTo(input.thread, owner));
    if (owner.archivedAt !== null || !allowed) {
      yield* failed(
        owner.archivedAt !== null
          ? "The owner thread is archived."
          : "The reporting relationship no longer permits delivery.",
      );
      return;
    }
    // One local FYI also stands in for a subscription. Keep its deadline even if
    // ownership ends while that only copy is waiting in the inbox.
    const minutes =
      (input.key.endsWith(":finished") || input.key.endsWith(":failed")) &&
      subscriptionAllows(owner, thread, input.subscriptionTurnEndedAt)
        ? (owner.subscriptionDeliverWithinMinutes ?? null)
        : undefined;
    const deadline =
      input.subscriptionTurnEndedAt && minutes != null
        ? DateTime.add(input.subscriptionTurnEndedAt, { minutes })
        : undefined;
    yield* engine
      .dispatch({
        type: "message.dispatch",
        ...ids,
        ...(inboxOnly === true || flushAfterMs > 0 ? { inboxOnly: true as const } : {}),
        ...(deadline === undefined ? {} : { inboxFlushAt: deadline }),
        ...(flushAfterMs > 0 && inboxOnly !== true
          ? {
              inboxFlushAt: DateTime.add(yield* DateTime.now, { milliseconds: flushAfterMs }),
            }
          : {}),
        threadId: ownerThreadId,
        text: input.text,
        notification: {
          source:
            input.delegated === undefined
              ? {
                  kind: "reporting_thread",
                  childThreadId: input.thread.id,
                  ...(minutes === undefined ? {} : { subscriptionDeliverWithinMinutes: minutes }),
                }
              : {
                  kind: "delegated_task",
                  taskIds: [input.delegated.taskId],
                  childThreadId: input.thread.id,
                },
          outcome: input.outcome,
          ...(input.wait === undefined ? {} : { wait: input.wait }),
          ...(input.waitReason === undefined ? {} : { waitReason: input.waitReason }),
          summary,
          preview,
        },
        attachments: [],
        // Like a delegated task's notice, it joins a busy owner at its next tool boundary.
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      })
      .pipe(Effect.tapError(() => failed("T3 Code could not confirm delivery.")));
  });

  const resultText = (run: OrchestrationV2Run) =>
    reportResult(projections, run).pipe(Effect.map(({ text }) => text));

  /** Claude can read a background task's notification while it compacts, and answers it there. */
  const isQuietCompaction = (run: OrchestrationV2Run) =>
    !isCompaction(run)
      ? Effect.succeed(false)
      : run.status !== "completed"
        ? Effect.succeed(true)
        : reportResult(projections, run).pipe(Effect.map(({ messageId }) => messageId === null));

  const initiatingPrompt = Effect.fnUntraced(function* (run: OrchestrationV2Run) {
    const { messages } = yield* projections.getThreadRecords(run.threadId, ["messages"], {
      messageIds: [run.userMessageId],
    });
    const message = messages[0];
    if (message === undefined) return undefined;
    const schedule =
      message.scheduledTaskId === undefined
        ? undefined
        : yield* readScheduledTaskTitle(message.scheduledTaskId).pipe(
            Effect.provideService(SqlClient.SqlClient, sql),
          );
    const sender =
      message.linkedSender?.title ??
      (message.senderThreadId === undefined
        ? undefined
        : ((yield* projections.findThread(message.senderThreadId))?.title ??
          message.senderThreadId));
    return {
      agent: message.createdBy === "agent",
      preview: reportPromptPreview(message, { sender, schedule }),
    };
  });

  const providerFailure = (run: OrchestrationV2Run) =>
    run.status !== "failed"
      ? Effect.succeed(null)
      : projections
          .getThreadRecords(run.threadId, ["turnItems"], {
            turnItemRunIds: [run.id],
            turnItemTypes: ["error"],
          })
          .pipe(Effect.map(({ turnItems }) => latestRootProviderFailure(run, turnItems)));

  // The message this compaction was queued for goes out without it, and its own turn is
  // reported. Only a usage limit holds that message too.
  const isSkippedCompaction = (
    run: OrchestrationV2Run,
    failure: ReturnType<typeof latestRootProviderFailure>,
  ) =>
    run.status === "failed" &&
    failure?.class !== "usage_limit" &&
    compactedForMessageId(run.userMessageId) !== undefined;

  const onRunEnded = Effect.fnUntraced(function* (run: OrchestrationV2Run) {
    if (!isReportableRun(run)) return;
    const failure = yield* providerFailure(run);
    if (isSkippedCompaction(run, failure)) return;
    const reset = routerWorkQuotaReset(failure);
    const context = yield* reportingThread(run.threadId, reset !== undefined);
    if (context === undefined) return;
    if (yield* isQuietCompaction(run)) return;
    const { thread, reportTo } = context;
    const reportOn = reportTo.on ?? DEFAULT_THREAD_REPORT_ON;
    if (
      run.status === "interrupted" &&
      run.startedAt === null &&
      reportOn !== DEFAULT_THREAD_REPORT_ON
    )
      return;
    if (
      reportTo.boundAt !== undefined &&
      run.completedAt !== null &&
      DateTime.toEpochMillis(run.completedAt) < Date.parse(reportTo.boundAt)
    )
      return;
    const reporterAddress =
      reportTo.environmentId === undefined
        ? `threadId ${thread.id}`
        : `threadId ${thread.id} and the environmentId from the sender link`;
    const failed = run.status === "failed";
    if (!failed) {
      const { runs } = yield* projections.getThreadRecords(thread.id, ["runs"], {
        runStatuses: [...ACTIVE_RUN_STATUSES],
        inboxRuns: "hide",
      });
      const pending = runs.filter(
        (candidate) => candidate.id !== run.id && !isCompaction(candidate),
      );
      const moving = pending.filter((candidate) => candidate.queueHeld !== true);
      if (reportTo.on === "settle" && moving.length > 0) return;
      const result = yield* resultText(run);
      const held = pending.length - moving.length;
      const state =
        run.status === "interrupted"
          ? "was stopped"
          : reportTo.on === "settle"
            ? "finished a turn with no more work ready to run"
            : moving.length > 0
              ? "finished a turn and has more queued"
              : "finished a turn";
      const heldNote =
        held === 0
          ? ""
          : ` ${held} queued message${held === 1 ? " is" : "s are"} held there until a person or a restart send releases ${held === 1 ? "it" : "them"}.`;
      const finalMessage = result?.trim();
      const prompt = run.status === "completed" ? yield* initiatingPrompt(run) : undefined;
      const excerpt =
        run.status === "completed" && finalMessage
          ? capLatestReportResult(finalMessage, prompt?.preview.length)
          : finalMessage;
      const body = !excerpt
        ? "It sent no final message."
        : Buffer.byteLength(excerpt) <= RESULT_INLINE_BYTES
          ? `Its final message:\n${excerpt}`
          : `Its final message is long; read it with t3_thread_read, ${reporterAddress}.`;
      const pointer = excerpt !== finalMessage ? reportFullTurnPointer(reporterAddress) : "";
      yield* send({
        thread,
        owner: reportTo,
        key: `${run.id}:finished`,
        ...(run.status === "completed" && reportOn === DEFAULT_THREAD_REPORT_ON
          ? {
              inboxOnly: true as const,
              subscriptionTurnEndedAt: isSubscriptionReview(run)
                ? undefined
                : (run.completedAt ?? undefined),
            }
          : {}),
        text: `[T3 Code: ${threadName(thread)}, which reports to you, ${state}.${heldNote}]${reportPromptLine(prompt)}\n\n${body}${pointer}`,
        preview: inboxTextPreview(finalMessage),
        outcome: run.status === "interrupted" ? "cancelled" : "completed",
        summary: `${threadName(thread)} ${run.status === "interrupted" ? "was stopped" : "finished"}`,
      });
      return;
    }
    if (failure !== null && reset !== undefined) {
      if (
        reportTo.environmentId === undefined &&
        (yield* delegatedOwner(projections, thread, run))?.ownerId === reportTo.threadId
      )
        return;
      yield* send({
        thread,
        owner: reportTo,
        key: `hold:router-quota-pause:${run.id}`,
        flush: "hold",
        text: `[T3 Code: ${threadName(thread)}, which reports to you, ${routerWorkQuotaNotice(failure, reset, reportTo.environmentId === undefined ? thread.id : undefined)}]`,
        outcome: "updated",
        summary: `${threadName(thread)} hit a usage limit until its quota resets`,
      });
      return;
    }
    const error = yield* resultText(run);
    yield* send({
      thread,
      owner: reportTo,
      key: `${run.id}:failed`,
      flush: "failure",
      text: `[T3 Code: ${threadName(thread)}, which reports to you, failed its turn.]\n\n${
        error === null || error === undefined || error.trim() === ""
          ? "No error detail was recorded."
          : error.slice(0, RESULT_INLINE_BYTES)
      }\n\nRead it with t3_thread_read, ${reporterAddress}. Retry with t3_thread_send, or tell the user if it needs a person.`,
      preview: inboxTextPreview(error),
      outcome: "failed",
      summary: `${threadName(thread)} failed`,
    });
  });

  /** The thread's latest executed run; T3's own quiet compaction after it does not hide it. */
  const latestReportableRun = Effect.fnUntraced(function* (threadId: ThreadId) {
    const { runs } = yield* projections.getThreadRecords(threadId, ["runs"], {
      includeLatestExecutedRun: true,
      runStatuses: [],
    });
    const last = runs.at(-1);
    if (last === undefined || !(yield* isQuietCompaction(last))) return last;
    const recent = yield* projections.getThreadRecords(threadId, ["runs"], {
      latestRunLimit: 20,
      inboxRuns: "hide",
    });
    const quiet = new Set([last.id]);
    for (;;) {
      const run = latestExecutedRun(recent.runs.filter(({ id }) => !quiet.has(id)));
      if (run === null || !(yield* isQuietCompaction(run))) return run;
      quiet.add(run.id);
    }
  });

  /**
   * Fork: one passive report per subscriber, after the owner's report, which replaces it for an
   * owner that also subscribes. A turn that a subscription report started is a review, not work
   * to review, and a quota pause continues by itself.
   */
  const reportToSubscribers = Effect.fnUntraced(function* (run: OrchestrationV2Run) {
    const index = yield* loadedSubscriptions;
    const listenerIds = index.listenersOf(run.threadId);
    const { completedAt } = run;
    if (
      (listenerIds.length === 0 && !index.linkedSources.has(run.threadId)) ||
      completedAt === null ||
      !isReportableRun(run) ||
      (run.status === "interrupted" && run.startedAt === null) ||
      isSubscriptionReview(run) ||
      (yield* isQuietCompaction(run))
    )
      return;
    const failure = yield* providerFailure(run);
    if (isSkippedCompaction(run, failure) || routerWorkQuotaReset(failure) !== undefined) return;
    const source = yield* projections.findThread(run.threadId);
    if (source === null) return;
    const result = (yield* resultText(run))?.trim();
    for (const listenerId of listenerIds) {
      const listener = yield* projections.findThread(listenerId);
      if (listener === null || !subscriptionAllows(listener, source, completedAt)) continue;
      const report = subscriptionReport({
        listener,
        source,
        run: { ...run, completedAt },
        result,
      });
      const { messages } = yield* projections.getThreadRecords(listenerId, ["messages"], {
        messageIds: [
          report.messageId,
          ...["finished", "failed"].map(
            (end) => reportToNoticeIds(source.id, `${run.id}:${end}`).messageId,
          ),
        ],
      });
      if (messages.length > 0) continue;
      yield* engine
        .dispatch(report)
        .pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("sending a subscription report failed", { listenerId, cause }),
          ),
        );
    }
    for (const listener of source.linkedSubscribers ?? []) {
      if (
        DateTime.toEpochMillis(completedAt) < Date.parse(listener.boundAt) ||
        !subscriptionWithinModes(listener, source)
      )
        continue;
      const end = run.status === "failed" ? "failed" : "finished";
      const ownerNoticeId = reportToNoticeIds(source.id, `${run.id}:${end}`).messageId;
      const report = subscriptionReport({
        listener: { id: listener.threadId },
        environmentId: remote.environmentId,
        source,
        run: { ...run, completedAt },
        result,
      });
      const { outcome, summary, preview } = report.notification;
      yield* remote.enqueue(source, listener, {
        send: {
          messageId: report.messageId,
          ownerNoticeId,
          completedAt: DateTime.formatIso(completedAt),
          inboxOnly: true,
          text: report.text,
          outcome,
          summary,
          preview,
        },
      });
    }
  });

  const onQueueCancelled = Effect.fnUntraced(function* (run: OrchestrationV2Run) {
    if (run.startedAt !== null) return;
    const context = yield* reportingThread(run.threadId);
    if (context?.reportTo.on !== "settle") return;
    const last = yield* latestReportableRun(run.threadId);
    if (last != null) yield* onRunEnded(last);
  });

  const onSettled = Effect.fnUntraced(function* (
    threadId: ThreadId,
    settledAt: DateTime.Utc | null,
    occurredAt: DateTime.Utc,
  ) {
    if (settledAt === null) return;
    const context = yield* reportingThread(threadId);
    if (
      context === undefined ||
      (context.reportTo.on ?? DEFAULT_THREAD_REPORT_ON) !== DEFAULT_THREAD_REPORT_ON
    )
      return;
    const { thread, reportTo } = context;
    if (
      reportTo.boundAt !== undefined &&
      DateTime.toEpochMillis(occurredAt) < Date.parse(reportTo.boundAt)
    )
      return;
    yield* send({
      thread,
      owner: reportTo,
      key: `settled:${DateTime.formatIso(settledAt)}`,
      // Settling is bookkeeping: whatever needs the owner has its own waking notice.
      inboxOnly: true,
      text: `[T3 Code: ${threadName(thread)}, which reports to you, settled.]`,
      outcome: "completed",
      summary: `${threadName(thread)} settled`,
    });
  });

  const onRequest = Effect.fnUntraced(function* (
    threadId: ThreadId,
    request: OrchestrationV2RuntimeRequest,
  ) {
    const context = yield* reportingThread(threadId);
    if (context === undefined) return;
    const { thread, reportTo } = context;
    const key = `request:${request.id}`;
    if (request.status !== "pending") {
      yield* cancelQueued(reportTo, thread.id, key);
      return;
    }
    const how =
      reportTo.environmentId !== undefined
        ? "Tell the user if it needs their input. The sender link opens the reporting thread."
        : ANSWERABLE_KINDS.has(request.kind)
          ? `Read it with t3_pending_request action read, threadId ${thread.id}, requestId ${request.id}, and answer it with action respond when the answer follows from your instructions or the work; otherwise leave it for the user.`
          : USER_ONLY_KINDS.has(request.kind)
            ? "Only the user can complete it; tell the user if it blocks work."
            : `It asks for approval (${request.kind}). Read it with t3_pending_request action read, threadId ${thread.id}, requestId ${request.id}; decide it with action respond and \`decision\` when your instructions cover it, otherwise leave it for the user.`;
    yield* send({
      thread,
      owner: reportTo,
      key,
      active: { requestId: request.id },
      text: `[T3 Code: ${threadName(thread)}, which reports to you, is waiting for a person.]\n\n${how} Once answered, it leaves the user's attention.`,
      outcome: "updated",
      summary: `${threadName(thread)} needs input`,
    });
  });

  /**
   * The Claude wait notices sent to a linked owner for one run, or for all of the thread's runs,
   * newest generation first. A range read on the outbox key: no copy of them is stored here.
   */
  const linkedWaitNotices = Effect.fnUntraced(function* (
    owner: ThreadReportTo,
    threadId: ThreadId,
    runId?: RunId,
  ) {
    const sendPrefix = peerReportEffectPrefix(owner, "send");
    const cancelPrefix = peerReportEffectPrefix(owner, "cancel");
    const from =
      sendPrefix +
      (runId === undefined
        ? holdNoticePrefix(threadId)
        : claudeRunHoldNoticePrefix(threadId, runId));
    const rows = yield* sql<{
      readonly message_id: string;
      readonly completed_at: string | null;
      readonly cancelled: number;
    }>`
      SELECT substr(sent.effect_id, ${sendPrefix.length + 1}) AS message_id, sent.completed_at,
        EXISTS (
          SELECT 1 FROM orchestration_v2_effect_outbox AS cancelled
          WHERE cancelled.effect_id =
            ${cancelPrefix} || substr(sent.effect_id, ${sendPrefix.length + 1})
        ) AS cancelled
      FROM orchestration_v2_effect_outbox AS sent
      WHERE sent.effect_id >= ${from} AND sent.effect_id < ${from + "\uffff"}
    `.pipe(NodeSqliteClient.readOnly);
    return rows
      .flatMap((row) => {
        const notice = parseClaudeHoldNotice(row.message_id);
        return notice === undefined
          ? []
          : [
              {
                ...notice,
                messageId: MessageId.make(row.message_id),
                completedAt: row.completed_at,
                cancelled: row.cancelled === 1,
              },
            ];
      })
      .toSorted((left, right) => right.generation - left.generation);
  });

  /**
   * Fork: the one sender of Claude router wait notices: to the parent of an unresolved delegated
   * task, else to the reportTo owner (even "never"). Ids name the wait, not the item; a new
   * generation reports a kind or account change, or the same wait after a notice dropped unread.
   */
  const onClaudeWait = Effect.fnUntraced(function* (
    threadId: ThreadId,
    item: Extract<OrchestrationV2DomainEvent, { type: "turn-item.updated" }>["payload"],
    hold: ClaudeKeepWarmHold,
  ) {
    if (hold.released === true || item.runId === null) return;
    const { thread, run, items } = yield* currentWaitItems(projections, threadId, item.runId);
    if (
      run === undefined ||
      thread.deletedAt !== null ||
      !items.some((current) => current.id === item.id)
    )
      return;
    const delegated = yield* delegatedOwner(projections, thread, run);
    const task =
      delegated !== undefined &&
      delegated.task.result === null &&
      delegated.task.completionDelivery?.state !== "disposed"
        ? delegated
        : undefined;
    const owner: ThreadReportTo | undefined =
      task !== undefined ? { threadId: task.ownerId } : (thread.reportTo ?? undefined);
    if (owner === undefined) return;
    yield* sendClaudeWait({ thread, runId: run.id, owner, hold, taskId: task?.task.id });
  });

  /** Fork: tells the parent that a native subagent waits; the subagent has no run to report it. */
  const onNativeSubagentWait = Effect.fnUntraced(function* (
    item: Extract<OrchestrationV2TurnItem, { type: "subagent" }>,
    childThreadId: ThreadId,
    runId: RunId,
    hold: ClaudeKeepWarmHold,
  ) {
    const thread = yield* projections.findThread(childThreadId);
    if (thread == null || thread.deletedAt !== null) return;
    yield* sendClaudeWait({
      thread,
      runId,
      owner: { threadId: item.threadId },
      hold,
      taskId: item.subagentId,
      native: true,
    });
  });

  const sendClaudeWait = Effect.fnUntraced(function* ({
    thread,
    runId,
    owner,
    hold,
    taskId,
    native = false,
  }: {
    readonly thread: OrchestrationV2AppThread;
    readonly runId: RunId;
    readonly owner: ThreadReportTo;
    readonly hold: ClaudeKeepWarmHold;
    readonly taskId: OrchestrationV2Subagent["id"] | undefined;
    readonly native?: boolean;
  }) {
    // Generations count across owners, so a new owner never reuses an earlier owner's id.
    const [latest] = yield* sentClaudeWaitNotices(thread.id, runId).pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
    );
    const linked =
      owner.environmentId === undefined ? [] : yield* linkedWaitNotices(owner, thread.id, runId);
    // An older notice still waiting to go out covers a wait that was briefly another kind.
    if (
      linked.some(
        (notice, index) =>
          !notice.cancelled &&
          (index === 0 || notice.completedAt === null) &&
          sameClaudeWait(notice, hold),
      )
    )
      return;
    let generation = (linked[0]?.generation ?? 0) + 1;
    if (latest !== undefined) {
      if (
        owner.environmentId === undefined &&
        latest.ownerThreadId === owner.threadId &&
        sameClaudeWait(latest, hold)
      ) {
        const { runs } = yield* projections.getThreadRecords(owner.threadId, ["runs"], {
          runIds: latest.ownerRunId === null ? [] : [latest.ownerRunId],
        });
        if (runs[0]?.status !== "cancelled") return;
      }
      generation = Math.max(generation, latest.generation + 1);
    }
    const notice = keepWarmHoldNotice(hold, native);
    const nextCheck = `The next router release or check is at ${hold.releaseAt}.`;
    const subject = !native
      ? "Delegated task"
      : hold.subagentThreadId === undefined
        ? "One of your built-in subagents"
        : `Your built-in subagent in ${threadName(thread)}`;
    yield* send({
      thread,
      owner,
      key: "",
      ids: claudeHoldNoticeIds(thread.id, runId, hold, generation),
      ...(taskId === undefined ? {} : { delegated: { taskId } }),
      flush: "hold",
      text:
        taskId === undefined
          ? `[T3 Code: ${threadName(thread)}, which reports to you, is ${notice.state}.]\n\n${notice.body}`
          : `[T3 Code: ${native ? subject : `delegated task ${taskId} in ${threadName(thread)}`} is ${notice.state}. ${nextCheck}]\n\n${notice.body}`,
      outcome: "updated",
      wait: notice.state,
      ...(notice.reason === null ? {} : { waitReason: notice.reason }),
      summary: `${taskId === undefined ? threadName(thread) : subject} is ${notice.state}`,
    });
    // An account change ends no wait item, so the replaced notice needs its own check.
    if (linked.length > 0) yield* checkEndedWait(thread.id, runId);
  });

  /** A linked owner gets a cancel for each ended wait's notice, which drops it if still queued. */
  const dropLinkedEndedWaits = Effect.fnUntraced(function* (
    thread: OrchestrationV2AppThread,
    runId?: RunId,
  ) {
    const peer = thread.reportTo;
    if (peer?.environmentId == null) return;
    // Older receipts may have lost their cancel's receipt to pruning.
    const since = DateTime.formatIso(
      DateTime.subtractDuration(yield* DateTime.now, SETTLED_EFFECT_RETENTION),
    );
    for (const notice of yield* linkedWaitNotices(peer, thread.id, runId)) {
      if (notice.cancelled || (notice.completedAt !== null && notice.completedAt < since)) continue;
      const { messageId } = notice;
      if ((yield* claudeHoldNoticeIsStale(projections, messageId)) !== true) continue;
      // A never-tried notice goes away with its row, so the same wait can come back under this id.
      const unsent = yield* sql`
        DELETE FROM orchestration_v2_effect_outbox
        WHERE effect_id = ${peerReportEffectPrefix(peer, "send") + messageId}
          AND status = 'pending' AND attempt_count = 0
        RETURNING effect_id
      `;
      if (unsent.length > 0) continue;
      yield* remote.enqueue(
        thread,
        { ...peer, environmentId: peer.environmentId },
        { cancel: messageId },
      );
    }
  });

  /** Fork: drops this run's still-undelivered wait notices once their wait is over. */
  const dropEndedWait = Effect.fnUntraced(function* (threadId: ThreadId, runId: RunId) {
    const thread = yield* projections.findThread(threadId);
    if (thread == null) return;
    yield* dropLinkedEndedWaits(thread, runId);
    const { runs } = yield* projections.getThreadRecords(threadId, ["runs"], { runIds: [runId] });
    const delegated =
      runs[0] === undefined ? undefined : yield* delegatedOwner(projections, thread, runs[0]);
    const owners = new Set([
      ...(thread.reportTo == null || thread.reportTo.environmentId !== undefined
        ? []
        : [thread.reportTo.threadId]),
      ...(delegated === undefined ? [] : [delegated.ownerId]),
      // Without the run, this is a native subagent: its parent got the notice.
      ...(runs[0] === undefined && thread.lineage.parentThreadId !== null
        ? [thread.lineage.parentThreadId]
        : []),
    ]);
    const prefix = claudeRunHoldNoticePrefix(threadId, runId);
    for (const ownerId of owners) {
      const { runs: queued } = yield* projections.getThreadRecords(ownerId, ["runs"], {
        runStatuses: ["queued"],
      });
      for (const notice of queued) {
        if (!notice.userMessageId.startsWith(prefix)) continue;
        if ((yield* claudeHoldNoticeIsStale(projections, notice.userMessageId)) !== true) continue;
        yield* engine.dispatch({
          type: "queued-run.cancel",
          commandId: CommandId.make(`server:report-to-cancel:${notice.userMessageId}`),
          threadId: ownerId,
          runId: notice.id,
        });
      }
    }
  });

  /** The next poll can show the same wait again, so its end counts only after the poll grace. */
  const afterWaitGrace = <E>(key: string, drop: Effect.Effect<void, E>) =>
    FiberMap.run(
      endedWaitChecks,
      key,
      Effect.sleep(Duration.millis(QUOTA_PIN_HOLD_GRACE_MS)).pipe(
        Effect.andThen(drop),
        Effect.catchCause((cause) =>
          Effect.logWarning("dropping an ended wait notice failed", { cause }),
        ),
      ),
    );
  const checkEndedWait = (threadId: ThreadId, runId: RunId) =>
    afterWaitGrace(`${threadId}\u0000${runId}`, dropEndedWait(threadId, runId));

  const cancelQueued = (owner: ThreadReportTo, childThreadId: ThreadId, key: string) =>
    cancelQueuedMessage(owner, childThreadId, reportToNoticeIds(childThreadId, key).messageId);

  const cancelQueuedMessage = Effect.fnUntraced(function* (
    owner: ThreadReportTo,
    childThreadId: ThreadId,
    messageId: MessageId,
  ) {
    if (owner.environmentId !== undefined) {
      yield* remote.enqueue(
        { id: childThreadId },
        { ...owner, environmentId: owner.environmentId },
        {
          cancel: messageId,
        },
      );
      return;
    }
    const ownerThreadId = owner.threadId;
    const { runs } = yield* projections.getThreadRecords(ownerThreadId, ["runs"], {
      runStatuses: ["queued"],
    });
    const queued = runs.find((run) => run.userMessageId === messageId);
    if (queued === undefined) return;
    yield* engine.dispatch({
      type: "queued-run.cancel",
      commandId: CommandId.make(`server:report-to-cancel:${messageId}`),
      threadId: ownerThreadId,
      runId: queued.id,
    });
  });

  const reconcileCodexHolds = Effect.fn("ReportToNotices.reconcileCodexHolds")(function* (
    threadId: ThreadId,
    runId?: RunId,
  ) {
    const context = yield* reportingThread(threadId, true);
    if (context === undefined || context.thread.archivedAt !== null) return;
    const { thread, reportTo } = context;
    const { runs } = yield* projections.getThreadRecords(threadId, ["runs"], {
      runStatuses: CODEX_HOLD_STATUSES,
      ...(runId === undefined ? {} : { runIds: [runId] }),
    });
    const active = runs.flatMap((run) => {
      const hold = activeCodexHold(run);
      return hold === undefined ? [] : [{ run, hold, key: `hold:${codexHoldKey(run.id, hold)}` }];
    });
    const activeIds = active.map(({ key }) => reportToNoticeIds(threadId, key).messageId);
    const keyPrefix = `hold:${runId === undefined ? CODEX_HOLD_KEY : codexHoldKey(runId)}`;
    const { messageId: prefix } = reportToNoticeIds(threadId, keyPrefix);
    if (reportTo.environmentId === undefined) {
      yield* cancelQueuedCodexHoldNotices(
        projections,
        engine,
        reportTo.threadId,
        prefix,
        activeIds,
      );
    } else {
      const sendPrefix = peerReportEffectPrefix(reportTo, "send", true);
      const cancelPrefix = peerReportEffectPrefix(reportTo, "cancel", true);
      const from = sendPrefix + prefix;
      // The send records retain the exact peer message IDs, including an unconfirmed send.
      // One that was never tried needs no cancel: the checks before it goes out drop it.
      const rows = yield* sql<{ readonly message_id: string }>`
        SELECT substr(sent.effect_id, ${sendPrefix.length + 1}) AS message_id
        FROM orchestration_v2_effect_outbox AS sent
        WHERE sent.effect_id >= ${from} AND sent.effect_id < ${from + "\uffff"}
          AND sent.thread_id = ${threadId}
          AND sent.attempt_count > 0
          AND NOT EXISTS (
            SELECT 1 FROM orchestration_v2_effect_outbox AS cancelled
            WHERE cancelled.effect_id =
              ${cancelPrefix} || substr(sent.effect_id, ${sendPrefix.length + 1})
          )
      `.pipe(NodeSqliteClient.readOnly);
      for (const { message_id } of rows) {
        const messageId = MessageId.make(message_id);
        if (!activeIds.includes(messageId)) {
          yield* remote.enqueue(
            thread,
            { ...reportTo, environmentId: reportTo.environmentId },
            {
              cancel: messageId,
            },
          );
        }
      }
    }
    for (const { run, hold, key } of active) {
      if (reportTo.environmentId === undefined) {
        // An open task's own hold notice already tells this owner.
        const delegated = yield* delegatedOwner(projections, thread, run);
        if (
          delegated?.ownerId === reportTo.threadId &&
          delegated.task.result === null &&
          delegated.task.completionDelivery?.state !== "disposed"
        )
          continue;
      }
      yield* send({
        thread,
        owner: reportTo,
        key,
        flush: "hold",
        text: `[T3 Code: ${threadName(thread)}, which reports to you, is held.]\n\n${describeCodexHold(hold)}`,
        outcome: "updated",
        summary: `${threadName(thread)} is held`,
      });
    }
  });

  const logFailure = <E>(threadId: ThreadId, effect: Effect.Effect<void, E>) =>
    effect.pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("sending a reportTo notice failed", { threadId, cause }),
      ),
    );

  // Runs for every domain event; most return before any read.
  const handle: ReportToNotices["Service"]["handle"] = Effect.fnUntraced(
    function* (event) {
      switch (event.type) {
        case "run.updated":
          if (event.payload.codexUsageHold !== undefined) {
            yield* holdReactions.withLock(
              event.threadId,
              reconcileCodexHolds(event.threadId, event.payload.id),
            );
          }
          if (event.payload.status === "cancelled") return yield* onQueueCancelled(event.payload);
          yield* logFailure(event.threadId, onRunEnded(event.payload));
          return yield* reportToSubscribers(event.payload);
        case "thread.settled":
          return yield* onSettled(event.threadId, event.payload.settledAt, event.occurredAt);
        case "runtime-request.updated":
          return yield* onRequest(event.threadId, event.payload);
        case "turn-item.updated": {
          const item = event.payload;
          if (item.type === "error" && item.id.startsWith(DELEGATED_COMPLETION_HOLD_PREFIX)) {
            const thread = yield* projections.findThread(event.threadId);
            if (thread == null || thread.reportTo?.environmentId !== undefined) return;
            const ownerId = yield* findLocalHoldRecipient(thread, projections.findThread);
            if (ownerId === undefined) return;
            return yield* send({
              thread,
              owner: { threadId: ownerId },
              key: `hold:${item.id}`,
              text: `${item.failure.message} Open thread ${thread.id} to inspect the held result.`,
              outcome: "failed",
              summary: "Delegated completion held",
            });
          }
          if (item.type === "subagent") {
            const { childThreadId, routerHold, runId } = item;
            if (routerHold === undefined || childThreadId === null || runId === null) return;
            // Recovery cancels a subagent without clearing its hold.
            return yield* routerHold === null || item.status !== "running"
              ? checkEndedWait(childThreadId, runId)
              : onNativeSubagentWait(item, childThreadId, runId, routerHold);
          }
          if (item.type !== "system_notice" || item.keepWarm === undefined) return;
          if (item.status === "running" && !item.keepWarm.released)
            return yield* onClaudeWait(event.threadId, item, item.keepWarm);
          // A wait that ended before the owner read its notice no longer needs it.
          if (item.runId !== null) yield* checkEndedWait(event.threadId, item.runId);
          return;
        }
        default:
          return;
      }
    },
    (effect, event) => logFailure(event.threadId, effect),
  );

  const recover: ReportToNotices["Service"]["recover"] = Effect.fn("ReportToNotices.recover")(
    function* () {
      const threads = yield* projections.getReportingThreads();
      for (const thread of threads) {
        const keepGoing = <A, E>(effect: Effect.Effect<A, E>) =>
          effect.pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("recovering a reportTo notice failed", {
                threadId: thread.id,
                cause,
              }),
            ),
          );
        yield* keepGoing(holdReactions.withLock(thread.id, reconcileCodexHolds(thread.id)));
        // A restart ends waits and loses their pending checks. A local owner's are made on delivery.
        if (thread.reportTo?.environmentId !== undefined)
          yield* afterWaitGrace(thread.id, dropLinkedEndedWaits(thread));
        yield* keepGoing(
          Effect.gen(function* () {
            const reportTo = thread.reportTo;
            if (
              reportTo?.boundAt !== undefined &&
              (reportTo.on === "turn" || reportTo.on === DEFAULT_THREAD_REPORT_ON)
            ) {
              let afterOrdinal = 0;
              for (;;) {
                const runs = yield* projections.getPendingReportToRuns({
                  reporterId: thread.id,
                  ...(reportTo.environmentId === undefined
                    ? { ownerId: reportTo.threadId }
                    : { peerEffectPrefix: peerReportEffectPrefix(reportTo, "send") }),
                  boundAt: reportTo.boundAt,
                  messagePrefix: `${REPORT_TO_NOTICE_MESSAGE_PREFIX}${encodeURIComponent(thread.id)}:`,
                  issuePrefix: REPORT_TO_DELIVERY_FAILURE_ITEM_PREFIX,
                  afterOrdinal,
                });
                const last = runs.at(-1);
                if (last === undefined) break;
                for (const run of runs) yield* keepGoing(onRunEnded(run));
                afterOrdinal = last.ordinal;
              }
            } else {
              const run = yield* latestReportableRun(thread.id);
              if (
                run != null &&
                // Quota-pause failures can still report to a lineage-only owner.
                (reportTo?.on !== "never" || run.status === "failed") &&
                // Reports skipped by the legacy default are not missed FYIs.
                !(
                  reportTo?.on === undefined &&
                  run.status === "interrupted" &&
                  run.startedAt === null
                )
              )
                yield* keepGoing(onRunEnded(run));
            }
            if (reportTo?.on === DEFAULT_THREAD_REPORT_ON && thread.settledAt !== null) {
              const lastSettlement = yield* eventStore
                .read({
                  threadId: thread.id,
                  eventType: "thread.settled",
                })
                .pipe(Stream.runLast);
              if (Option.isSome(lastSettlement))
                yield* keepGoing(
                  onSettled(thread.id, thread.settledAt, lastSettlement.value.event.occurredAt),
                );
            }
          }),
        );
        if (thread.reportTo?.on === "never") continue;
        yield* keepGoing(
          Effect.gen(function* () {
            const { runtimeRequests } = yield* projections.getThreadRecords(
              thread.id,
              ["runtimeRequests"],
              { runtimeRequestStatuses: ["pending"] },
            );
            for (const request of runtimeRequests) yield* keepGoing(onRequest(thread.id, request));
          }),
        );
      }
      // Turns are reported as they end, so a stop can cut off only the last few. The turns after
      // them may already run. A higher limit would send a source's long-blocked reports late.
      for (const threadId of (yield* loadedSubscriptions).sources()) {
        yield* logFailure(
          threadId,
          Effect.gen(function* () {
            const { runs } = yield* projections.getThreadRecords(threadId, ["runs"], {
              // Waiting messages and ones that joined another turn are runs too.
              latestRunLimit: 50,
              inboxRuns: "hide",
            });
            yield* Effect.forEach(runs.filter(isReportableRun).slice(-5), reportToSubscribers, {
              discard: true,
            });
          }),
        );
      }
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("recovering reportTo notices failed", { cause }),
    ),
  );

  const start: ReportToNotices["Service"]["start"] = Effect.fn("ReportToNotices.start")(
    function* () {
      // Keyed by the reporting thread, so its notices keep their order.
      const reactions = yield* KeyedLock.makeRunner<ThreadId>();
      const events = (yield* engine.domainEventsFromNow().pipe(Effect.orDie)).pipe(
        // In stream order, ahead of the per-thread queues: the next turn's end must see it.
        Stream.tap((event) =>
          Effect.sync(() => {
            if (event.type === "thread.metadata-updated") {
              subscriptions?.set(event.threadId, event.payload.subscribeTo);
              if (event.payload.linkedSubscribers?.length)
                subscriptions?.linkedSources.add(event.threadId);
              else subscriptions?.linkedSources.delete(event.threadId);
            }
          }),
        ),
      );
      // Loaded after subscribing to events, so a change during the load is applied from there.
      yield* loadedSubscriptions.pipe(Effect.ignore({ log: "Warn" }));
      yield* forkParked(
        Stream.runForEach(events, (event) =>
          (event.type === "run.updated" &&
            (event.payload.codexUsageHold !== undefined ||
              event.payload.status === "completed" ||
              event.payload.status === "failed" ||
              event.payload.status === "interrupted" ||
              (event.payload.status === "cancelled" && event.payload.startedAt === null))) ||
          event.type === "thread.settled" ||
          event.type === "runtime-request.updated" ||
          (event.type === "turn-item.updated" &&
            (event.payload.type === "system_notice" ||
              (event.payload.type === "subagent" && event.payload.routerHold !== undefined) ||
              (event.payload.type === "error" &&
                event.payload.id.startsWith(DELEGATED_COMPLETION_HOLD_PREFIX))))
            ? reactions.run(event.threadId, handle(event))
            : Effect.void,
        ).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("reportTo notice event stream failed", { cause }),
          ),
        ),
      );
      yield* remote.start();
      yield* forkParked(recover());
    },
  );

  return { start, handle, recover } satisfies ReportToNotices["Service"];
});

export const layer = Layer.effect(ReportToNotices, make);
