import {
  CommandId,
  EventId,
  linkOriginIsFenced,
  MessageId,
  type OrchestrationV2AppThread,
  type ThreadReportTo,
  type TurnItemId,
} from "@t3tools/contracts";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import { SqlClient } from "effect/sql/SqlClient";
import type * as Scope from "effect/Scope";

import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import {
  EffectOutboxV2,
  peerReportEffectPrefix,
  EffectOutboxError,
  type OrchestrationEffectRequestV2,
} from "../orchestration-v2/EffectOutbox.ts";
import {
  layerWithOptions,
  OrchestrationEffectExecutionError,
  OrchestrationEffectExecutorV2,
  runDaemonWithOptions,
} from "../orchestration-v2/EffectWorker.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import {
  isReportToHoldNotice,
  quotaWaitNoticeCommandId,
  recordReportToDeliveryFailure,
} from "../orchestration-v2/ReportToDeliveryFailure.fork.ts";
import { forkParked } from "../serverActivation.ts";
import { PeerLinks } from "./PeerLinks.ts";
import {
  isConfirmedUnsentPeerFailure,
  PeerMcpClient,
  transportFailure,
  unconfirmedReplyDetail,
} from "./PeerMcpClient.ts";
import { PeerReportToTool } from "./reportToProtocol.fork.ts";

const UNSENT_WAIT_RECEIPT = "quota-wait.peer-unsent";
const ATTEMPTED_WAIT_RECEIPT = "peer-report-to.deliver";

type Delivery = Extract<OrchestrationEffectRequestV2, { type: "peer-report-to.deliver" }>;

export class RemoteReportToDelivery extends Context.Service<
  RemoteReportToDelivery,
  {
    readonly enqueue: (
      reporter: Pick<OrchestrationV2AppThread, "id">,
      owner: ThreadReportTo & { readonly environmentId: Delivery["environmentId"] },
      notice: Delivery["notice"],
    ) => Effect.Effect<void, EffectOutboxError>;
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
  }
>()("t3/peer/RemoteReportToDelivery.fork/RemoteReportToDelivery") {}

export const layer = Layer.effect(
  RemoteReportToDelivery,
  Effect.gen(function* () {
    const peers = yield* PeerMcpClient;
    const links = yield* PeerLinks;
    const environment = yield* ServerEnvironmentIdentity;
    const projections = yield* ProjectionStoreV2;
    const sink = yield* EventSinkV2;
    const sql = yield* SqlClient;
    const outbox = yield* EffectOutboxV2;
    const wake = yield* Queue.dropping<void>(1);
    const environmentId = yield* environment.getEnvironmentId;

    const deliveryExecutor = OrchestrationEffectExecutorV2.of({
      execute: Effect.fn("RemoteReportToDelivery.execute")(
        function* (job, options) {
          const request = job.request;
          if (request.type !== "peer-report-to.deliver") return;
          const { notice } = request;
          const reporter = yield* projections.findThread(job.threadId);
          const reportTo = reporter?.reportTo;
          const active = "send" in notice ? notice.active : undefined;
          const holdId = active !== undefined && "holdId" in active ? active.holdId : undefined;
          const unsentReceiptCondition = sql`(
            command_type = ${UNSENT_WAIT_RECEIPT} OR
            (command_type = ${ATTEMPTED_WAIT_RECEIPT} AND ${job.attemptCount} = 1)
          )`;
          const currentEffect = sql`EXISTS (
            SELECT 1 FROM orchestration_v2_effect_outbox AS effect
            WHERE effect.effect_id = ${job.id} AND effect.command_id = ${job.commandId}
              AND effect.status = 'running' AND effect.attempt_count = ${job.attemptCount}
          )`;
          const releaseUnsentWait = (holdId: TurnItemId) =>
            sink.withProviderBatch(
              Effect.gen(function* () {
                const rows = yield* sql`
                  DELETE FROM orchestration_command_receipts
                  WHERE command_id = ${job.commandId} AND aggregate_id = ${job.threadId}
                    AND ${unsentReceiptCondition} AND ${currentEffect}
                  RETURNING command_id
                `;
                if (rows.length === 0) return false;
                const item = yield* projections.getTurnItem({
                  threadId: job.threadId,
                  itemId: holdId,
                });
                if (
                  item?.type !== "system_notice" ||
                  !item.keepWarm ||
                  item.keepWarm.released ||
                  (item.status !== "running" && !item.keepWarm.interruptedByRestart)
                )
                  return true;
                yield* sink.write({
                  events: [
                    {
                      id: EventId.make(`event:quota-wait-owner-changed:${job.id}`),
                      type: "turn-item.updated",
                      threadId: job.threadId,
                      occurredAt: yield* DateTime.now,
                      payload: item,
                    },
                  ],
                });
                return true;
              }),
            );
          if (
            reporter == null ||
            reporter.deletedAt !== null ||
            reporter.archivedAt !== null ||
            reportTo == null ||
            (reportTo.on === "never" &&
              !isReportToHoldNotice(
                job.threadId,
                "send" in notice ? notice.send.messageId : notice.cancel,
              )) ||
            reportTo.threadId !== request.ownerId ||
            reportTo.environmentId !== request.environmentId ||
            reportTo.boundAt !== request.boundAt
          ) {
            if (holdId !== undefined) {
              const released = yield* releaseUnsentWait(holdId);
              if (!released)
                yield* recordReportToDeliveryFailure(projections, sink, {
                  reporterId: job.threadId,
                  ownerId: request.ownerId,
                  messageId: "send" in notice ? notice.send.messageId : notice.cancel,
                  reason:
                    "The reporting owner changed before T3 Code could confirm delivery to the previous owner.",
                });
            }
            return;
          }

          if (active !== undefined) {
            if ("requestId" in active) {
              const { runtimeRequests } = yield* projections.getThreadRecords(
                reporter.id,
                ["runtimeRequests"],
                {
                  runtimeRequestStatuses: ["pending"],
                },
              );
              if (!runtimeRequests.some((request) => request.id === active.requestId)) return;
            } else {
              const hold = yield* projections.getTurnItem({
                threadId: reporter.id,
                itemId: active.holdId,
              });
              if (
                hold?.type !== "system_notice" ||
                hold.keepWarm === undefined ||
                (hold.status !== "running" && !hold.keepWarm.interruptedByRestart) ||
                hold.keepWarm.released === true
              )
                return;
            }
          }

          const failed = (reason: string, bindingOnly = false) =>
            recordReportToDeliveryFailure(projections, sink, {
              reporterId: reporter.id,
              ownerId: request.ownerId,
              messageId: bindingOnly
                ? MessageId.make(job.id)
                : "send" in notice
                  ? notice.send.messageId
                  : notice.cancel,
              reason,
            });
          const failedBeforeSend = (reason: string) =>
            sink.withProviderBatch(
              Effect.gen(function* () {
                const unsent = holdId !== undefined && (yield* releaseUnsentWait(holdId));
                // Keep the old binding's failure visible while allowing a new owner to receive
                // a wait that has never been sent.
                yield* failed(reason, unsent);
              }),
            );
          if (reporter.linkOrigin !== undefined && linkOriginIsFenced(reporter.linkOrigin)) {
            yield* failedBeforeSend("The reporting thread cannot use links from this environment.");
            return;
          }

          const link = yield* links.get(request.environmentId);
          if (Option.isNone(link)) {
            yield* failedBeforeSend("The owner's environment is no longer linked.");
            return;
          }
          // Record possible delivery before sending, so a crash cannot make the wait eligible
          // for another recipient. A transport that confirms no send can restore the reservation.
          const firstPossibleSend =
            holdId !== undefined &&
            (yield* sql`
            UPDATE orchestration_command_receipts
            SET command_type = ${ATTEMPTED_WAIT_RECEIPT}
            WHERE command_id = ${job.commandId} AND aggregate_id = ${job.threadId}
              AND ${unsentReceiptCondition} AND ${currentEffect}
            RETURNING command_id
          `).length > 0;
          yield* peers
            .call({
              environmentId: request.environmentId,
              tool: PeerReportToTool.name,
              success: PeerReportToTool.successSchema,
              arguments: {
                threadId: request.ownerId,
                ...("send" in notice
                  ? {
                      notice: {
                        ...notice.send,
                        text: `${notice.send.text}\n\nReporting thread ${formatThreadLink({ environmentId, threadId: reporter.id }, reporter.title)}`,
                      },
                    }
                  : { cancel: notice.cancel }),
              },
              sender: { environmentId, threadId: reporter.id, title: reporter.title },
              limits: {
                runtimeMode: reporter.runtimeMode,
                interactionMode: reporter.interactionMode,
              },
            })
            .pipe(
              Effect.timeoutOrElse({
                duration: "45 seconds",
                orElse: () => Effect.fail(transportFailure.replyLost),
              }),
              Effect.catch(
                Effect.fnUntraced(function* (error) {
                  const confirmedUnsent = firstPossibleSend && isConfirmedUnsentPeerFailure(error);
                  if (confirmedUnsent) {
                    yield* sql`
                      UPDATE orchestration_command_receipts
                      SET command_type = ${UNSENT_WAIT_RECEIPT}
                      WHERE command_id = ${job.commandId} AND aggregate_id = ${job.threadId}
                        AND command_type = ${ATTEMPTED_WAIT_RECEIPT} AND ${currentEffect}
                    `;
                  }
                  if (error.code === "orchestration_error" && options?.willRetry !== false)
                    return yield* error;
                  const detail = unconfirmedReplyDetail(error);
                  yield* (confirmedUnsent ? failedBeforeSend : failed)(
                    error.code === "orchestration_error"
                      ? `${detail === undefined ? "" : detail + " "}T3 Code could not confirm delivery to the linked environment.`
                      : error.message,
                  );
                }),
              ),
            );
        },
        (effect, job) =>
          effect.pipe(
            Effect.mapError(
              (cause) =>
                new OrchestrationEffectExecutionError({
                  effectId: job.id,
                  effectType: job.request.type,
                  cause,
                }),
            ),
          ),
      ),
    });
    // Keep retrying a sleeping peer; an ambiguous reply can be replayed with the same receiver key.
    const worker = layerWithOptions({
      workerId: `peer-report-to:${process.pid}`,
      maxAttempts: 30,
      peerReports: { awaitWork: Queue.take(wake) },
    }).pipe(
      Layer.provide(Layer.succeed(OrchestrationEffectExecutorV2, deliveryExecutor)),
      Layer.provide(Layer.succeed(EffectOutboxV2, outbox)),
    );
    return RemoteReportToDelivery.of({
      enqueue: Effect.fn("RemoteReportToDelivery.enqueue")(function* (reporter, owner, notice) {
        const reason = "send" in notice ? "send" : "cancel";
        const messageId = "send" in notice ? notice.send.messageId : notice.cancel;
        const id = peerReportEffectPrefix(owner, reason) + messageId;
        const active = "send" in notice ? notice.active : undefined;
        const holdId = active !== undefined && "holdId" in active ? active.holdId : undefined;
        const commandId =
          holdId === undefined ? CommandId.make(id) : quotaWaitNoticeCommandId(holdId);
        const job = {
          id,
          commandId,
          threadId: reporter.id,
          request: {
            type: "peer-report-to.deliver",
            environmentId: owner.environmentId,
            ownerId: owner.threadId,
            ...(owner.boundAt === undefined ? {} : { boundAt: owner.boundAt }),
            notice,
          },
        } satisfies Parameters<typeof outbox.enqueue>[0][number];
        if (holdId === undefined) {
          yield* outbox.enqueue([job]);
        } else {
          yield* sink
            .withProviderBatch(
              Effect.gen(function* () {
                // A confirmed-unsent effect can release the wait's shared receipt. Its old
                // binding must not claim the receipt again as its replay event comes through.
                if (Option.isSome(yield* outbox.get(id))) return;
                yield* sink.commitCommand({
                  commandId,
                  threadId: reporter.id,
                  commandType: UNSENT_WAIT_RECEIPT,
                  acceptedAt: yield* DateTime.now,
                  events: [],
                  effects: [job],
                });
              }),
            )
            .pipe(
              Effect.mapError(
                (cause) => new EffectOutboxError({ operation: "enqueue", effectId: id, cause }),
              ),
            );
        }
        yield* Queue.offer(wake, undefined);
      }),
      start: Effect.fn("RemoteReportToDelivery.start")(() =>
        forkParked(runDaemonWithOptions({ concurrency: 2 }).pipe(Effect.provide(worker))),
      ),
    });
  }),
);
