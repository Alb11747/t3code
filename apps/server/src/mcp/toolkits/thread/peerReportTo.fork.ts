import { CommandId, MessageId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { linkOriginIsFenced } from "@t3tools/contracts/orchestrationV2";
import { sameSubscription } from "@t3tools/contracts/threadSubscriptions.fork";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as Digest from "effect/crypto/Digest";
import * as Hex from "effect/encoding/Hex";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { isReportToRecipient } from "../../../orchestration-v2/DispatchModeLimit.ts";
import { REPORT_TO_NOTICE_MESSAGE_PREFIX } from "../../../orchestration-v2/ReportToDeliveryFailure.fork.ts";
import { subscriptionNoticeAllowed } from "../../../orchestration-v2/ThreadSubscriptions.fork.ts";
import { isSubscriptionNotice } from "../../../orchestration-v2/SubscriptionNotice.fork.ts";
import {
  linkedListenerAllowed,
  nextRecipients,
  Registration,
  subscriptionPeers,
} from "../../../orchestration-v2/LinkedSubscriptions.fork.ts";
import {
  PeerReportersTool,
  PeerReportToTool,
  PeerSubscriptionTool,
} from "../../../peer/reportToProtocol.fork.ts";
import { McpInvocationContext } from "../../McpInvocationContext.ts";
import { ThreadManagementService } from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { assertTargetWithinLimits, readCaller, unavailable } from "../../threadAccess.ts";

const receive = Effect.fn("mcp.peerReportTo")(function* (
  input: typeof PeerReportToTool.parametersSchema.Type,
  subscription = false,
) {
  const { scope, threads } = yield* readCaller();
  const client = scope.client;
  if (client?.linked !== true)
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message: "Only a linked environment can deliver a reportTo notice.",
    });

  const sender = client.senderThread;
  // A settle report may follow the subscription when queued work is cancelled. Both use
  // one receipt for the turn, while the inbox prefix still selects the right delivery policy.
  const noticeId = subscription
    ? input.notice?.ownerNoticeId
    : (input.notice?.messageId ?? input.cancel);
  if (
    noticeId !== undefined &&
    (sender === undefined || sender.environmentId === scope.environmentId)
  )
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "A report needs a sender from another environment.",
    });

  const key =
    noticeId === undefined || sender === undefined
      ? undefined
      : Hex.encode(
          yield* (yield* Digest.Digest)
            .digest(
              Digest.sha256,
              new TextEncoder().encode(
                [sender.environmentId, sender.threadId, input.threadId, noticeId]
                  .map((part) => `${part.length}:${part}`)
                  .join(""),
              ),
            )
            .pipe(Effect.mapError(unavailable)),
        );
  const messageId =
    key === undefined
      ? undefined
      : MessageId.make(
          `${subscription ? "message:subscription:" : REPORT_TO_NOTICE_MESSAGE_PREFIX}peer:${key}`,
        );
  const owner = yield* threads.getThreadShell(input.threadId).pipe(Effect.mapError(unavailable));
  if (owner === null || owner.deletedAt !== null)
    return yield* new OrchestratorMcpFailure({
      code: "thread_not_found",
      message: `reportTo thread ${input.threadId} was not found in the linked environment.`,
    });

  if (sender === undefined || key === undefined || messageId === undefined) {
    if (owner.archivedAt !== null || !isReportToRecipient(owner))
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message:
          owner.archivedAt !== null
            ? "The reportTo owner is archived."
            : "A delegated child cannot receive reportTo notices.",
      });
    if (input.reporterModes !== undefined)
      yield* assertTargetWithinLimits(input.reporterModes, owner);
    return {
      threadId: owner.id,
      ...(owner.reportTo == null ? {} : { reportTo: owner.reportTo }),
    };
  }

  if (input.cancel !== undefined) {
    const { runs } = yield* threads
      .getThreadRecords(owner.id, ["runs"], { runStatuses: ["queued"] })
      .pipe(Effect.mapError(unavailable));
    const queued = runs.find((run) => run.userMessageId === messageId);
    if (queued !== undefined) {
      yield* threads
        .dispatch({
          type: "queued-run.cancel",
          commandId: CommandId.make(`server:peer-report-to-cancel:${key}`),
          threadId: owner.id,
          runId: queued.id,
        })
        .pipe(Effect.mapError(unavailable));
    }
    return {};
  }

  const notice = input.notice;
  if (notice === undefined) return {};
  // Replay an accepted notice even if the owner became unavailable after accepting it.
  const messages = yield* threads
    .getThreadRecords(owner.id, ["messages"], {
      messageIds: [
        MessageId.make(`${REPORT_TO_NOTICE_MESSAGE_PREFIX}peer:${key}`),
        MessageId.make(`message:subscription:peer:${key}`),
      ],
    })
    .pipe(Effect.mapError(unavailable));
  if (messages.messages.length > 0) return {};
  if (owner.archivedAt !== null || !isReportToRecipient(owner))
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message:
        owner.archivedAt !== null
          ? "The reportTo owner is archived."
          : "A delegated child cannot receive reportTo notices.",
    });

  if (
    owner.reportTo?.environmentId === sender.environmentId &&
    owner.reportTo.threadId === sender.threadId
  )
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "The reportTo relationship would wake both threads in a loop.",
    });

  const source = {
    kind: "reporting_thread" as const,
    childThreadId: sender.threadId,
    environmentId: sender.environmentId,
  };
  const notification = {
    source: {
      ...source,
      subscriptionModes: client.narrowedTo,
      subscriptionCompletedAt: notice.completedAt,
    },
    outcome: notice.outcome,
    summary: notice.summary,
    preview: notice.preview,
    detail: formatThreadLink(sender, sender.title),
  };
  // A passive completion may be the subscriber's only copy. An old peer supplies no
  // completion time, and a stale route must never give an ordinary owner a wake.
  const subscribed =
    subscription ||
    (notice.inboxOnly === true &&
      notice.outcome === "completed" &&
      notice.completedAt !== undefined &&
      client.access === "full-access" &&
      (yield* subscriptionNoticeAllowed(
        { notification },
        owner,
        threads.getThreadShell,
        (yield* subscriptionPeers)?.allowed,
      ).pipe(Effect.mapError(unavailable))));
  const minutes = subscribed ? owner.subscriptionDeliverWithinMinutes : undefined;
  // A timed notice comes without inboxOnly, so an older receiver delivers it at once. A failure
  // to an owner that is mid-turn keeps the old next-tool-boundary delivery, as locally.
  const timed =
    notice.inboxOnly !== true &&
    notice.flushAfterMs !== undefined &&
    !(
      notice.outcome === "failed" &&
      (yield* threads
        .getThreadRecords(owner.id, ["runs"], {
          runStatuses: ["preparing", "starting", "running", "waiting"],
        })
        .pipe(Effect.mapError(unavailable))).runs.length > 0
    );
  yield* threads
    .dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`server:peer-report-to:${key}`),
      messageId,
      threadId: owner.id,
      text: notice.text,
      ...(notice.inboxOnly === true || timed ? { inboxOnly: true as const } : {}),
      ...(timed && notice.flushAfterMs !== undefined
        ? {
            inboxFlushAt: DateTime.add(yield* DateTime.now, {
              milliseconds: notice.flushAfterMs,
            }),
          }
        : {}),
      ...(minutes == null || notice.completedAt === undefined
        ? {}
        : { inboxFlushAt: DateTime.add(DateTime.makeUnsafe(notice.completedAt), { minutes }) }),
      linkedSender: sender,
      notification: subscribed ? notification : { ...notification, source },
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "server",
    })
    .pipe(Effect.mapError(unavailable));
  return {};
});

export const peerReportTo = McpToolAccess.writesThreads(
  (input: typeof PeerReportToTool.parametersSchema.Type) => [input.threadId],
  (input) => receive(input),
);

const denied = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

const handlePeerSubscription = Effect.fn("mcp.peerSubscription")(function* (
  input: typeof PeerSubscriptionTool.parametersSchema.Type,
) {
  const { scope, threads, limits } = yield* readCaller();
  const sender = scope.client?.senderThread;
  if (
    scope.client?.linked !== true ||
    scope.client.access !== "full-access" ||
    sender === undefined ||
    sender.environmentId === scope.environmentId ||
    scope.client.narrowedTo === undefined
  )
    return yield* denied("Subscriptions need a linked sender and its permission modes.");
  const peers = yield* subscriptionPeers;
  if (!peers || !(yield* peers.allowed(sender.environmentId)))
    return yield* denied("Subscriptions need a full-access return link.");
  const thread = yield* threads.getThreadShell(input.threadId).pipe(Effect.mapError(unavailable));
  if (input.action === "deliver") {
    const notice = input.notice;
    if (
      !notice?.completedAt ||
      !notice.ownerNoticeId?.startsWith(REPORT_TO_NOTICE_MESSAGE_PREFIX) ||
      !isSubscriptionNotice(notice.messageId)
    )
      return yield* denied("Invalid subscription report.");
    const entry = thread?.subscribeTo?.find((row) => sameSubscription(row, sender));
    if (!thread || !entry) return { subscribed: false, next: [] };
    if (
      !linkedListenerAllowed(thread) ||
      (entry.boundAt && Date.parse(notice.completedAt) < Date.parse(entry.boundAt))
    )
      return { subscribed: true, next: [] };
    yield* assertTargetWithinLimits(thread, { ...limits, id: sender.threadId });
    yield* receive(
      { threadId: thread.id, notice: { ...notice, inboxOnly: true, flushAfterMs: undefined } },
      true,
    );
    return { subscribed: true, next: [] };
  }
  if (
    !thread ||
    thread.deletedAt !== null ||
    (thread.linkOrigin && linkOriginIsFenced(thread.linkOrigin))
  )
    return yield* denied("The source is unavailable or belongs to another link session.");
  yield* assertTargetWithinLimits(limits, thread);
  if (input.action === "register") {
    if (thread.archivedAt !== null) return yield* denied("The source is archived.");
    const existing = thread.linkedSubscribers?.find((row) => sameSubscription(row, sender));
    if (!existing && (thread.linkedSubscribers?.length ?? 0) >= 100)
      return yield* denied("This source already has 100 linked subscribers.");
    const boundAt = DateTime.formatIso(yield* DateTime.now);
    const entry = {
      environmentId: sender.environmentId,
      threadId: sender.threadId,
      boundAt,
      runtimeMode: limits.runtimeMode,
      interactionMode: limits.interactionMode,
    };
    const key = [thread.id, sender.environmentId, sender.threadId]
      .map(encodeURIComponent)
      .join(":");
    yield* threads
      .dispatch({
        type: "thread.metadata.update",
        threadId: thread.id,
        commandId: CommandId.make(`server:subscribe:${key}:${boundAt}`),
      })
      .pipe(
        Effect.provideService(Registration, { entry, remove: false }),
        Effect.mapError(unavailable),
      );
    return { subscribed: true, next: [] };
  }
  const index = yield* threads.getSubscriptions.pipe(Effect.mapError(unavailable));
  const next = nextRecipients(thread, index.listenersOf(thread.id)).map((row) => ({
    threadId: row.threadId,
    environmentId: row.environmentId ?? scope.environmentId,
  }));
  return { subscribed: true, next };
});

export const peerSubscription = McpToolAccess.writesWithCapability(handlePeerSubscription);

export const peerReporters = McpToolAccess.reads(
  Effect.fn("mcp.peerReporters")(function* (input: typeof PeerReportersTool.parametersSchema.Type) {
    const scope = yield* McpInvocationContext;
    if (scope.client?.linked !== true)
      return yield* new OrchestratorMcpFailure({
        code: "capability_denied",
        message: "Only a linked environment can read its reportTo relationships here.",
      });
    const threads = yield* ThreadManagementService;
    const reporters = yield* threads
      .getReportingThreads(input.ownerThreadId, input.ownerEnvironmentId)
      .pipe(Effect.mapError(unavailable));
    return { reporters: reporters.slice(0, 100).map(({ id, title }) => ({ threadId: id, title })) };
  }),
);
