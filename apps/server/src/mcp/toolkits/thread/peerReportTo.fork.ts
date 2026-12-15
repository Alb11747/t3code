import { CommandId, MessageId, OrchestratorMcpFailure } from "@t3tools/contracts";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as Digest from "effect/crypto/Digest";
import * as Hex from "effect/encoding/Hex";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { isReportToRecipient } from "../../../orchestration-v2/DispatchModeLimit.ts";
import { REPORT_TO_NOTICE_MESSAGE_PREFIX } from "../../../orchestration-v2/ReportToDeliveryFailure.fork.ts";
import { PeerReportersTool, PeerReportToTool } from "../../../peer/reportToProtocol.fork.ts";
import { expirePeerHoldCommandId, PENDING_HOLD_PREFIX } from "../../../peer/reportToNotice.fork.ts";
import { McpInvocationContext } from "../../McpInvocationContext.ts";
import { ThreadManagementService } from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { assertTargetWithinLimits, readCaller, unavailable } from "../../threadAccess.ts";

export const peerReportTo = McpToolAccess.writesThreads(
  (input: typeof PeerReportToTool.parametersSchema.Type) => [input.threadId],
  Effect.fn("mcp.peerReportTo")(function* (input: typeof PeerReportToTool.parametersSchema.Type) {
    const { scope, threads } = yield* readCaller();
    const client = scope.client;
    if (client?.linked !== true)
      return yield* new OrchestratorMcpFailure({
        code: "capability_denied",
        message: "Only a linked environment can deliver a reportTo notice.",
      });

    const sender = client.senderThread;
    const noticeId = input.notice?.messageId ?? input.cancel;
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
        : MessageId.make(`${REPORT_TO_NOTICE_MESSAGE_PREFIX}peer:${key}`);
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

    const pendingId = MessageId.make(`${PENDING_HOLD_PREFIX}${key}`);
    const notice = input.notice;
    // The original notice and its confirmation share the sender's key. Retire only that
    // reservation when the confirmation wins the race with the receiver's expiry timer.
    if (input.cancel !== undefined || notice?.holdPhase === "confirmed") {
      const { runs } = yield* threads
        .getThreadRecords(owner.id, ["runs"], { runStatuses: ["queued"] })
        .pipe(Effect.mapError(unavailable));
      for (const queued of runs) {
        const pending = queued.userMessageId === pendingId;
        if (!pending && (input.cancel === undefined || queued.userMessageId !== messageId))
          continue;
        yield* threads
          .dispatch({
            type: "queued-run.cancel",
            commandId: pending
              ? expirePeerHoldCommandId(queued.id)
              : CommandId.make(`server:peer-report-to-cancel:${key}`),
            threadId: owner.id,
            runId: queued.id,
          })
          .pipe(Effect.mapError(unavailable));
      }
      if (input.cancel !== undefined) return {};
    }

    if (notice === undefined) return {};
    const pending =
      notice.holdPhase === "pending" &&
      notice.inboxOnly !== true &&
      notice.outcome === "updated" &&
      (notice.flushAfterMs ?? 0) > 0;
    // Replay an accepted notice even if the owner became unavailable after accepting it.
    const messages = yield* threads
      .getThreadRecords(owner.id, ["messages"], {
        messageIds: pending ? [messageId, pendingId] : [messageId],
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
        commandId: CommandId.make(
          pending ? `server:peer-hold-pending:${key}` : `server:peer-report-to:${key}`,
        ),
        messageId: pending ? pendingId : messageId,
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
        linkedSender: sender,
        notification: {
          source: {
            kind: "reporting_thread",
            childThreadId: sender.threadId,
            environmentId: sender.environmentId,
          },
          outcome: notice.outcome,
          summary: notice.summary,
          preview: notice.preview,
          detail: formatThreadLink(sender, sender.title),
        },
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      })
      .pipe(Effect.mapError(unavailable));
    return {};
  }),
);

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
