import { CommandId } from "@t3tools/contracts/baseSchemas";
import {
  linkOriginIsFenced,
  type OrchestrationV2AppThread,
} from "@t3tools/contracts/orchestrationV2";
import { subscriptionWithinModes } from "@t3tools/contracts/threadSubscriptionAccess.fork";
import type { ThreadReportTo } from "@t3tools/contracts/threadReportTo.fork";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Struct from "effect/Struct";
import type * as Scope from "effect/Scope";

import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import {
  EffectOutboxV2,
  peerReportEffectPrefix,
  type EffectOutboxError,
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
  recordReportToDeliveryFailure,
  reportToHoldNoticePrefix,
} from "../orchestration-v2/ReportToDeliveryFailure.fork.ts";
import { activeCodexHoldNotice, CODEX_HOLD_KEY } from "../orchestration-v2/CodexHoldNotice.fork.ts";
import { parseClaudeHoldNotice } from "../orchestration-v2/HoldNotice.fork.ts";
import { claudeHoldNoticeIsStale } from "../orchestration-v2/HoldNoticeStale.fork.ts";
import { forkParked } from "../serverActivation.ts";
import { PeerLinks } from "./PeerLinks.ts";
import { PeerMcpClient, PeerTransportFailure, unconfirmedReplyDetail } from "./PeerMcpClient.ts";
import { isSubscriptionNotice } from "../orchestration-v2/SubscriptionNotice.fork.ts";
import { Registration } from "../orchestration-v2/LinkedSubscriptions.fork.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import { PeerReportToTool, PeerSubscriptionTool } from "./reportToProtocol.fork.ts";

type Delivery = Extract<OrchestrationEffectRequestV2, { type: "peer-report-to.deliver" }>;

export class RemoteReportToDelivery extends Context.Service<
  RemoteReportToDelivery,
  {
    readonly environmentId?: Delivery["environmentId"];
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
    const outbox = yield* EffectOutboxV2;
    const threads = yield* Effect.serviceOption(ThreadManagementService);
    const wake = yield* Queue.dropping<void>(1);
    const environmentId = yield* environment.getEnvironmentId;

    const deliveryExecutor = OrchestrationEffectExecutorV2.of({
      execute: Effect.fn("RemoteReportToDelivery.execute")(
        function* (job, options) {
          const request = job.request;
          if (request.type !== "peer-report-to.deliver") return;
          const { notice } = request;
          const messageId = "send" in notice ? notice.send.messageId : notice.cancel;
          const holdPrefix = reportToHoldNoticePrefix(job.threadId);
          const codexHold = messageId.startsWith(holdPrefix + CODEX_HOLD_KEY);
          const operationalHold = isReportToHoldNotice(job.threadId, messageId);
          const reporter = yield* projections.findThread(job.threadId);
          const subscription = isSubscriptionNotice(messageId);
          const registration = reporter?.linkedSubscribers?.find(
            (row) =>
              row.threadId === request.ownerId &&
              row.environmentId === request.environmentId &&
              (!subscription || row.boundAt === request.boundAt),
          );
          const reportTo: ThreadReportTo | null | undefined = subscription
            ? registration
            : reporter?.reportTo;
          if (
            reporter == null ||
            reporter.deletedAt !== null ||
            reporter.archivedAt !== null ||
            reportTo == null ||
            (reportTo.on === "never" && !operationalHold) ||
            reportTo.threadId !== request.ownerId ||
            reportTo.environmentId !== request.environmentId ||
            (!operationalHold && reportTo.boundAt !== request.boundAt)
          )
            return;

          if (
            "send" in notice &&
            codexHold &&
            !(yield* activeCodexHoldNotice(
              projections,
              reporter.id,
              messageId.slice(holdPrefix.length),
            ))
          )
            return;
          // A wait that ended while the peer was unreachable must not reach it after its cancel.
          if ("send" in notice && (yield* claudeHoldNoticeIsStale(projections, messageId)) === true)
            return;
          // Its cancel is queued behind it, and the same wait may be back under a newer notice.
          if (
            "send" in notice &&
            Option.isSome(
              yield* outbox.get(peerReportEffectPrefix(reportTo, "cancel", codexHold) + messageId),
            )
          )
            return;
          const active = "send" in notice ? notice.active : undefined;
          if (active !== undefined && "requestId" in active) {
            const { runtimeRequests } = yield* projections.getThreadRecords(
              reporter.id,
              ["runtimeRequests"],
              { runtimeRequestStatuses: ["pending"] },
            );
            if (!runtimeRequests.some((request) => request.id === active.requestId)) return;
          }

          // A cancel that cannot be sent loses the owner no report.
          const failed = (reason: string) =>
            !subscription && "send" in notice
              ? recordReportToDeliveryFailure(projections, sink, {
                  reporterId: reporter.id,
                  ownerId: request.ownerId,
                  messageId: notice.send.messageId,
                  reason,
                })
              : Effect.void;
          if (reporter.linkOrigin !== undefined && linkOriginIsFenced(reporter.linkOrigin)) {
            yield* failed("The reporting thread cannot use links from this environment.");
            return;
          }

          const link = yield* links.get(request.environmentId);
          if (Option.isNone(link)) {
            yield* failed("The owner's environment is no longer linked.");
            return;
          }
          // Ownership and subscription can start at different times. Only pass the completion
          // time to an owner whose current registration also covered this turn.
          const subscribed =
            registration !== undefined &&
            "send" in notice &&
            notice.send.completedAt !== undefined &&
            Date.parse(registration.boundAt) <= Date.parse(notice.send.completedAt) &&
            link.value.access === "full-access" &&
            subscriptionWithinModes(registration, reporter);
          if (subscription && !subscribed) return;
          // The outbox runs this source's owner report first, including retries. Only suppress
          // the quiet copy while that same owner binding still covers the turn.
          const owner = reporter.reportTo;
          if (
            subscription &&
            "send" in notice &&
            notice.send.ownerNoticeId !== undefined &&
            owner?.environmentId === request.environmentId &&
            owner.threadId === request.ownerId &&
            owner.on !== "never"
          ) {
            const id = peerReportEffectPrefix(owner, "send") + notice.send.ownerNoticeId;
            if (Option.getOrUndefined(yield* outbox.get(id))?.status === "succeeded") return;
          }
          const tool = subscription ? PeerSubscriptionTool : PeerReportToTool;
          yield* peers
            .call({
              environmentId: request.environmentId,
              tool: tool.name,
              success: tool.successSchema,
              arguments: {
                threadId: request.ownerId,
                ...(subscription ? { action: "deliver" } : {}),
                ...("send" in notice
                  ? {
                      notice: {
                        ...(subscribed ? notice.send : Struct.omit(notice.send, ["completedAt"])),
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
                orElse: () => Effect.fail(PeerTransportFailure.from({ kind: "replyLost" })),
              }),
              Effect.tap((reply) => {
                if (
                  registration === undefined ||
                  !("subscribed" in reply) ||
                  reply.subscribed ||
                  Option.isNone(threads)
                )
                  return Effect.void;
                return threads.value
                  .dispatch({
                    type: "thread.metadata.update",
                    threadId: reporter.id,
                    commandId: CommandId.make(`server:unsubscribe:${job.id}`),
                  })
                  .pipe(
                    Effect.provideService(Registration, { entry: registration, remove: true }),
                    Effect.ignore({ log: "Warn" }),
                  );
              }),
              Effect.catch(
                Effect.fnUntraced(function* (error) {
                  if (error.code === "orchestration_error" && options?.willRetry !== false)
                    return yield* error;
                  const detail = unconfirmedReplyDetail(error);
                  yield* failed(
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
    // Keep retrying a sleeping peer for about a day; an ambiguous reply can be replayed with the
    // same receiver key. The pause doubles up to five minutes, so that sleeping peers rarely hold
    // one of the two delivery slots.
    const worker = layerWithOptions({
      workerId: `peer-report-to:${process.pid}`,
      maxAttempts: 300,
      maxRetryDelayMs: 5 * 60_000,
      peerReports: { awaitWork: Queue.take(wake) },
    }).pipe(
      Layer.provide(Layer.succeed(OrchestrationEffectExecutorV2, deliveryExecutor)),
      Layer.provide(Layer.succeed(EffectOutboxV2, outbox)),
    );
    return RemoteReportToDelivery.of({
      environmentId,
      enqueue: Effect.fn("RemoteReportToDelivery.enqueue")(function* (reporter, owner, notice) {
        const reason = "send" in notice ? "send" : "cancel";
        const messageId = "send" in notice ? notice.send.messageId : notice.cancel;
        const codexHold = messageId.startsWith(
          reportToHoldNoticePrefix(reporter.id) + CODEX_HOLD_KEY,
        );
        const id = peerReportEffectPrefix(owner, reason, codexHold) + messageId;
        // The owner cannot see a wait end while the link is down, so its delay runs here and the
        // checks above drop the notice of an ended wait. Other timed notices never go stale.
        const holdDelayMs =
          "send" in notice && (codexHold || parseClaudeHoldNotice(messageId) !== undefined)
            ? (notice.send.flushAfterMs ?? 0)
            : 0;
        yield* outbox.enqueue([
          {
            id,
            commandId: CommandId.make(id),
            threadId: reporter.id,
            ...(holdDelayMs === 0
              ? {}
              : { availableAt: DateTime.add(yield* DateTime.now, { milliseconds: holdDelayMs }) }),
            request: {
              type: "peer-report-to.deliver",
              environmentId: owner.environmentId,
              ownerId: owner.threadId,
              ...(owner.boundAt === undefined ? {} : { boundAt: owner.boundAt }),
              notice:
                "send" in notice && holdDelayMs > 0
                  ? { ...notice, send: { ...notice.send, flushAfterMs: 0 } }
                  : notice,
            },
          },
        ]);
        yield* Queue.offer(wake, undefined);
      }),
      // This worker claims peer reports whichever lane polls, so one lane with two workers
      // keeps the old two-at-a-time delivery; the others run no workers.
      start: Effect.fn("RemoteReportToDelivery.start")(() =>
        forkParked(
          runDaemonWithOptions({
            lanes: {
              control: { concurrency: 0 },
              turns: { concurrency: 0 },
              titles: { concurrency: 0 },
              housekeeping: { concurrency: 2, hardCap: 2 },
            },
          }).pipe(Effect.provide(worker)),
        ),
      ),
    });
  }),
);
