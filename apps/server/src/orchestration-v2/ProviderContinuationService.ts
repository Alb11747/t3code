import { hasBatchableText, isBatchableAgentMessage } from "./AgentMessageBatch.fork.ts";
import {
  CommandId,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  parseGoalCommand,
  type MessageId,
  type OrchestrationV2ThreadProjection,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import { projectComposerContextForProvider } from "@t3tools/shared/composerContextReferences";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import * as Stream from "effect/Stream";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { randomUuidV4 } from "@t3tools/provider-core/server/randomUuid";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import type * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import { isUndeliveredMailboxSteer } from "./NotificationMailbox.ts";
import {
  isExplicitQueue,
  isNowDelivery,
  isPassiveInboxRun,
  queuedRunsInDeliveryOrder,
} from "./QueuedRunOrder.ts";
import { compareInboxArrival, fyiNotification } from "./ReportInboxBatch.fork.ts";
import { isNativeMaintenanceCommand } from "./CommandPolicy.ts";

const CONTINUATION_MESSAGE_TEXT = "Background task completed.";

function delegatedCompletionText(taskIds: ReadonlyArray<string>): string {
  const taskList = taskIds.join(", ");
  return taskIds.length === 1
    ? `Delegated task ${taskList} reached a terminal state. Use task_status with taskId ${taskList} to read the result.`
    : `Delegated tasks ${taskList} reached terminal states. Use task_status with each taskId to read the results.`;
}

function currentDelegatedCompletionDelivery(
  projection: Pick<OrchestrationV2ThreadProjection, "messages" | "runs" | "providerTurns">,
  completion: NonNullable<
    ProviderContinuationRequests.ProviderContinuationRequest["delegatedCompletion"]
  >,
) {
  const sourceRun = projection.runs.find((candidate) => candidate.id === completion.parentRunId);
  const delivery = sourceRun?.delegatedCompletion?.delivery;
  const alreadyDispatched = projection.messages.some(
    (message) => message.id === completion.messageId,
  );
  if (
    sourceRun?.delegatedCompletion?.disposition !== "open" ||
    delivery === null ||
    delivery === undefined ||
    delivery.generation !== completion.generation ||
    delivery.messageId !== completion.messageId ||
    (alreadyDispatched && !isUndeliveredMailboxSteer(projection, completion.messageId))
  ) {
    return undefined;
  }
  return delivery;
}

function delegatedCompletionRetryKey(
  request: ProviderContinuationRequests.ProviderContinuationRequest,
  completion: NonNullable<
    ProviderContinuationRequests.ProviderContinuationRequest["delegatedCompletion"]
  >,
): string {
  return `${request.threadId}:${completion.parentRunId}:${completion.generation}:${completion.messageId}`;
}

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const ids = yield* IdAllocator.IdAllocatorV2;
    const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const retryAttempts = yield* Ref.make(new Map<string, number>());
    const continuations = yield* KeyedLock.makeRunner<ThreadId>();

    const clearRetryAttempt = (key: string) =>
      Ref.update(retryAttempts, (current) => {
        if (!current.has(key)) return current;
        const updated = new Map(current);
        updated.delete(key);
        return updated;
      });

    const nextRetryDelay = (key: string) =>
      Ref.modify(retryAttempts, (current) => {
        const attempt = current.get(key) ?? 0;
        const updated = new Map(current);
        updated.set(key, attempt + 1);
        return [Math.min(100 * 2 ** Math.min(attempt, 6), 5_000), updated] as const;
      });

    // Cancelling or stopping a queued continuation ends it unstarted; only the request can release the adapter's wake latch.
    const releaseIfNeverStarted = Effect.fn("ProviderContinuationService.releaseIfNeverStarted")(
      function* (
        request: ProviderContinuationRequests.ProviderContinuationRequest,
        messageId: MessageId,
        dispatched: Orchestrator.OrchestratorV2DispatchResult,
      ) {
        const onRunEndedWithoutStarting = request.onRunEndedWithoutStarting;
        if (onRunEndedWithoutStarting === undefined) return;
        const runId = dispatched.storedEvents.flatMap(({ event }) =>
          event.type === "run.created" && event.payload.userMessageId === messageId
            ? [event.payload.id]
            : [],
        )[0];
        if (runId === undefined) return;
        yield* threads
          .streamStoredEventsFrom({
            threadId: request.threadId,
            afterSequence: dispatched.sequence,
            eventType: "run.updated",
          })
          .pipe(
            Stream.filter(
              ({ event }) =>
                event.type === "run.updated" &&
                event.payload.id === runId &&
                ThreadManagementService.isTerminalRunStatus(event.payload.status),
            ),
            Stream.runHead,
            Effect.flatMap((ended) =>
              Option.isSome(ended) &&
              ended.value.event.type === "run.updated" &&
              ended.value.event.payload.startedAt === null
                ? onRunEndedWithoutStarting()
                : Effect.void,
            ),
            Effect.catchCause((cause) =>
              Effect.logWarning("orchestration-v2.provider-continuation.run-watch-failed", {
                threadId: request.threadId,
                providerThreadId: request.providerThreadId,
                cause,
              }),
            ),
            Effect.forkScoped,
          );
      },
    );

    const dispatchContinuation = Effect.fn("ProviderContinuationService.dispatchContinuation")(
      function* (request: ProviderContinuationRequests.ProviderContinuationRequest) {
        const projection = yield* threads.getThreadRecords(
          request.threadId,
          ["messages", "runs", "providerTurns"],
          {
            messageIds:
              request.delegatedCompletion === undefined
                ? []
                : [request.delegatedCompletion.messageId],
          },
        );
        if (projection.thread.archivedAt !== null || projection.thread.deletedAt !== null) {
          yield* Effect.logInfo("orchestration-v2.provider-continuation.thread-archived", {
            threadId: request.threadId,
            providerThreadId: request.providerThreadId,
          });
          if (request.delegatedCompletion !== undefined) {
            yield* clearRetryAttempt(
              delegatedCompletionRetryKey(request, request.delegatedCompletion),
            );
          }
          if (request.clearIfCurrent !== undefined) {
            yield* request.clearIfCurrent();
          } else if (request.dispatchIfCurrent !== undefined) {
            yield* request.dispatchIfCurrent(Effect.void);
          }
          return;
        }
        if (request.delegatedCompletion !== undefined) {
          const retryKey = delegatedCompletionRetryKey(request, request.delegatedCompletion);
          const delivery = currentDelegatedCompletionDelivery(
            projection,
            request.delegatedCompletion,
          );
          if (delivery === undefined) {
            yield* clearRetryAttempt(retryKey);
            return;
          }
          const commandId = yield* ids.allocate.command({
            fixtureName: "delegated-completion",
            commandName: "dispatch",
          });
          yield* threads
            .dispatch({
              type: "message.dispatch",
              commandId,
              threadId: request.threadId,
              messageId: delivery.messageId,
              text: delegatedCompletionText(delivery.taskIds),
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "agent",
              creationSource: "server",
              delegatedCompletion: {
                parentRunId: request.delegatedCompletion.parentRunId,
                generation: delivery.generation,
                taskIds: delivery.taskIds,
              },
            })
            .pipe(
              Effect.catchTags({
                ThreadManagementProviderInstanceDisabledError: (error) =>
                  Effect.logInfo(
                    "orchestration-v2.provider-continuation.delegated-completion-disabled",
                    {
                      threadId: request.threadId,
                      projectId: error.projectId,
                      instanceId: error.instanceId,
                    },
                  ).pipe(
                    Effect.andThen(
                      Effect.forEach(
                        delivery.taskIds,
                        (taskId) =>
                          ids.allocate
                            .command({
                              fixtureName: "delegated-completion",
                              commandName: "dispose-disabled",
                            })
                            .pipe(
                              Effect.flatMap((disposeCommandId) =>
                                threads.dispatch({
                                  type: "delegated_task.completion-delivery.dispose",
                                  commandId: disposeCommandId,
                                  parentThreadId: request.threadId,
                                  taskId,
                                }),
                              ),
                            ),
                        { discard: true },
                      ),
                    ),
                    Effect.andThen(
                      request.clearIfCurrent !== undefined
                        ? request.clearIfCurrent()
                        : request.dispatchIfCurrent !== undefined
                          ? request.dispatchIfCurrent(Effect.void)
                          : Effect.void,
                    ),
                  ),
              }),
            );
          yield* clearRetryAttempt(retryKey);
          return;
        }
        const messageId =
          request.messageId ??
          (yield* ids.allocate.message({
            threadId: request.threadId,
            ordinal: projection.messages.length + 1,
          }));
        const commandId = CommandId.make(`provider-continuation:${messageId}`);
        const dispatch = threads
          .dispatch({
            type: "message.dispatch",
            commandId,
            threadId: request.threadId,
            messageId,
            text: request.detail ?? CONTINUATION_MESSAGE_TEXT,
            notification: request.notification ?? {
              source: { kind: "background_task" },
              outcome: "updated",
              summary: "Background activity updated",
            },
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            // Only buffered wakes use creationSource "provider"; Claude would drain an empty buffer instead of prompting message_text.
            creationSource: request.delivery === "message_text" ? "server" : "provider",
          })
          .pipe(Effect.tap((dispatched) => releaseIfNeverStarted(request, messageId, dispatched)));
        // Catch after dispatchIfCurrent so adapters see raw failures first; clearIfCurrent is idempotent and covers others.
        const logInstanceDisabled = (
          error: ThreadManagementService.ThreadManagementProviderInstanceDisabledError,
        ) =>
          Effect.logInfo("orchestration-v2.provider-continuation.instance-disabled", {
            threadId: request.threadId,
            providerThreadId: request.providerThreadId,
            projectId: error.projectId,
            instanceId: error.instanceId,
          }).pipe(
            Effect.andThen(
              request.clearIfCurrent !== undefined ? request.clearIfCurrent() : Effect.void,
            ),
          );
        if (request.dispatchIfCurrent === undefined) {
          yield* dispatch.pipe(
            Effect.catchTags({
              ThreadManagementProviderInstanceDisabledError: logInstanceDisabled,
            }),
          );
          return;
        }
        yield* request.dispatchIfCurrent(dispatch).pipe(
          Effect.catchTags({
            ThreadManagementProviderInstanceDisabledError: logInstanceDisabled,
          }),
        );
      },
    );

    const claimAgentMessages: ProviderContinuationRequests.ClaimAgentMessages = Effect.fn(
      "ProviderContinuationService.claimAgentMessages",
    )(
      function* (input) {
        const unhanded: Array<ProviderContinuationRequests.AgentMessageOfferRef> = [];
        return yield* Effect.gen(function* () {
          const { runs } = yield* threads.getThreadRecords(input.threadId, ["runs"], {
            runStatuses: ["queued", "running"],
          });
          if (!runs.some((run) => run.status === "queued")) return [];
          const activeRun = runs.find((run) => run.id === input.runId);
          const { messages } = yield* threads.getThreadRecords(input.threadId, ["messages"], {
            messageIds: runs.map((run) => run.userMessageId),
          });
          const offers: Array<ProviderContinuationRequests.AgentMessageOffer> = [];
          const byId = new Map(messages.map((message) => [message.id, message]));
          const ordered = queuedRunsInDeliveryOrder({ runs, messages });
          const compare = (a: (typeof runs)[number], b: (typeof runs)[number]) => {
            const first = byId.get(a.userMessageId);
            const second = byId.get(b.userMessageId);
            return (
              (first && second ? compareInboxArrival(first, second) : 0) || a.ordinal - b.ordinal
            );
          };
          const firstSteer = ordered.find(
            (run) =>
              byId.get(run.userMessageId)?.atToolBoundary === true &&
              !isExplicitQueue(run) &&
              run.queueHeld !== true &&
              run.boundaryOffer === undefined,
          );
          const waiting = runs.filter(isPassiveInboxRun).toSorted(compare);
          const inbox =
            firstSteer === undefined
              ? waiting
              : waiting.filter((run) => compare(run, firstSteer) < 0);
          const nextPassive = waiting[inbox.length];
          const senderTitles = new Map(
            yield* Effect.forEach(
              new Set(inbox.flatMap((run) => byId.get(run.userMessageId)?.senderThreadId ?? [])),
              (id) =>
                threads
                  .getThreadShell(id)
                  .pipe(Effect.map((thread) => [id, thread?.title] as const)),
            ),
          );
          let passiveSize = 0;
          for (const run of [...inbox, ...ordered]) {
            const message = byId.get(run.userMessageId);
            const passive = isPassiveInboxRun(run);
            if (
              !passive &&
              isNowDelivery(run, message) &&
              run.queueHeld !== true &&
              (message?.atToolBoundary !== true ||
                run.boundaryOffer !== undefined ||
                (nextPassive !== undefined && compare(nextPassive, run) < 0))
            )
              break;
            if (
              message === undefined ||
              (!passive && message.atToolBoundary !== true) ||
              isExplicitQueue(run) ||
              run.boundaryOffer !== undefined ||
              run.queueHeld === true ||
              run.freshContext === true ||
              run.outputSchema !== undefined ||
              run.delegatedTaskId !== undefined ||
              (run.startupSteerAtToolBoundary === true &&
                (activeRun === undefined ||
                  !modelSelectionsEqual(run.modelSelection, activeRun.modelSelection))) ||
              (!passive &&
                (isNativeMaintenanceCommand(message) || parseGoalCommand(message) !== null))
            )
              continue;
            if (passive) {
              const size = message.text.length + 2;
              if (passiveSize + size > PROVIDER_SEND_TURN_MAX_INPUT_CHARS) break;
              passiveSize += size;
            }
            const offerId = yield* randomUuidV4;
            unhanded.push({ id: offerId, queuedRunId: run.id });
            const offered = yield* Effect.gen(function* () {
              yield* threads.dispatch({
                type: "queued-message.promote-to-steer",
                commandId: CommandId.make(`tool-boundary-offer:${offerId}`),
                threadId: input.threadId,
                queuedRunId: run.id,
                targetRunId: input.runId,
                boundaryOffer: { id: offerId, step: "offer", providerTurnId: input.providerTurnId },
              });
              const current = yield* threads.getThreadRecords(input.threadId, ["messages"], {
                messageIds: [message.id],
              });
              const committed = current.messages.find((row) => row.id === message.id)!;
              const text = projectComposerContextForProvider({
                text: committed.text,
                records: committed.context?.records ?? [],
              });
              const notice =
                committed.notification ??
                (passive && committed.creationSource === "mcp"
                  ? fyiNotification(committed)
                  : undefined);
              const senderTitle =
                committed.senderThreadId === undefined
                  ? undefined
                  : senderTitles.get(committed.senderThreadId);
              return {
                id: offerId,
                queuedRunId: run.id,
                messageId: committed.id,
                createdAt: committed.createdAt,
                text,
                attachments: committed.attachments,
                createdBy: committed.createdBy,
                creationSource: committed.creationSource,
                passive,
                ...(senderTitle === undefined ? {} : { senderTitle }),
                ...(committed.senderThreadId === undefined
                  ? {}
                  : { senderThreadId: committed.senderThreadId }),
                ...(committed.linkedSender === undefined
                  ? {}
                  : { linkedSender: committed.linkedSender }),
                ...(notice?.source.kind === "reporting_thread" ||
                notice?.source.kind === "agent_fyi"
                  ? {
                      report: {
                        createdAt: committed.createdAt,
                        notification: notice,
                      },
                    }
                  : {}),
                ...(run.keepFullHistory !== true &&
                run.afterCompactionMessageId === undefined &&
                (passive ||
                  isBatchableAgentMessage(committed) ||
                  (run.nowDelivery === true &&
                    committed.createdBy === "user" &&
                    hasBatchableText(committed))) &&
                text === committed.text
                  ? { batchable: true as const }
                  : {}),
              };
            }).pipe(
              Effect.catch((cause) =>
                Effect.gen(function* () {
                  // The offer cancelled an obsolete notice; it holds no place for later steers.
                  const { runs: rejected } = yield* threads
                    .getThreadRecords(input.threadId, ["runs"], { runIds: [run.id] })
                    .pipe(
                      Effect.catch((readCause) =>
                        Effect.logWarning(
                          "orchestration-v2.provider-continuation.rejected-offer-read-failed",
                          { threadId: input.threadId, offerId, cause: readCause },
                        ).pipe(Effect.as({ runs: [] })),
                      ),
                    );
                  if (rejected.some((row) => row.status === "cancelled")) {
                    const index = unhanded.findIndex((ref) => ref.id === offerId);
                    if (index !== -1) unhanded.splice(index, 1);
                    return null;
                  }
                  yield* Effect.logWarning(
                    "orchestration-v2.provider-continuation.agent-message-offer-failed",
                    {
                      threadId: input.threadId,
                      offerId,
                      cause,
                    },
                  );
                  // No transport has received this offer; undo it before returning the earlier batch.
                  yield* threads
                    .dispatch({
                      type: "queued-message.promote-to-steer",
                      commandId: CommandId.make(`tool-boundary-withdraw:${offerId}`),
                      threadId: input.threadId,
                      queuedRunId: run.id,
                      targetRunId: input.runId,
                      boundaryOffer: { id: offerId, step: "withdraw" },
                    })
                    .pipe(
                      Effect.catch((withdrawCause) =>
                        Effect.logWarning(
                          "orchestration-v2.provider-continuation.agent-message-withdraw-failed",
                          {
                            threadId: input.threadId,
                            offerId,
                            cause: withdrawCause,
                          },
                        ),
                      ),
                    );
                  return undefined;
                }),
              ),
            );
            if (offered === undefined) break;
            if (offered === null) continue;
            offers.push(offered);
          }
          return offers;
        }).pipe(
          Effect.onInterrupt(() =>
            settleAgentMessages("withdraw")({
              threadId: input.threadId,
              runId: input.runId,
              offers: unhanded,
            }),
          ),
        );
      },
      (effect, input) =>
        effect.pipe(
          Effect.catch((cause) =>
            Effect.logWarning("orchestration-v2.provider-continuation.agent-message-claim-failed", {
              threadId: input.threadId,
              cause,
            }).pipe(Effect.as([])),
          ),
        ),
    );

    const settleAgentMessages = (
      step: "receipt" | "withdraw" | "abandon",
    ): ProviderContinuationRequests.AcknowledgeAgentMessages =>
      Effect.fn(`ProviderContinuationService.${step}AgentMessages`)(function* (input) {
        if (step === "withdraw" && input.offers.length > 1) {
          yield* threads
            .dispatch({
              type: "boundary-offers.withdraw",
              commandId: CommandId.make(
                `tool-boundary-withdraw:${input.offers.map(({ id }) => id).join(":")}`,
              ),
              threadId: input.threadId,
              targetRunId: input.runId,
              offers: input.offers.map(({ id, queuedRunId }) => ({ id, queuedRunId })),
            })
            .pipe(
              Effect.tapError((cause) =>
                Effect.logWarning(
                  "orchestration-v2.provider-continuation.agent-message-settlement-failed",
                  { threadId: input.threadId, step, cause },
                ),
              ),
            );
          return;
        }
        for (const offer of input.offers) {
          yield* threads
            .dispatch({
              type: "queued-message.promote-to-steer",
              commandId: CommandId.make(`tool-boundary-${step}:${offer.id}`),
              threadId: input.threadId,
              queuedRunId: offer.queuedRunId,
              targetRunId: input.runId,
              boundaryOffer: {
                id: offer.id,
                step,
                reportBatch: offer.reportBatch,
                ...(input.error === undefined ? {} : { error: input.error }),
              },
            })
            .pipe(
              Effect.tapError((cause) =>
                Effect.logWarning(
                  "orchestration-v2.provider-continuation.agent-message-settlement-failed",
                  {
                    threadId: input.threadId,
                    offerId: offer.id,
                    step,
                    cause,
                  },
                ),
              ),
            );
        }
      }, Effect.orDie);
    if (requests.serveAgentMessages !== undefined) {
      yield* requests.serveAgentMessages({
        claim: claimAgentMessages,
        acknowledge: settleAgentMessages("receipt"),
        withdraw: settleAgentMessages("withdraw"),
        abandon: settleAgentMessages("abandon"),
      });
    }

    yield* requests.take.pipe(
      Effect.flatMap((request) =>
        dispatchContinuation(request).pipe(
          Effect.catchCause((cause) =>
            Effect.gen(function* () {
              yield* Effect.logWarning("orchestration-v2.provider-continuation.dispatch-failed", {
                threadId: request.threadId,
                providerThreadId: request.providerThreadId,
                cause,
              });
              if (request.delegatedCompletion !== undefined) {
                const completion = request.delegatedCompletion;
                const retryKey = delegatedCompletionRetryKey(request, completion);
                const retryDelay = yield* nextRetryDelay(retryKey);
                yield* Effect.gen(function* () {
                  yield* Effect.sleep(`${retryDelay} millis`);
                  const projection = yield* threads.getThreadRecords(
                    request.threadId,
                    ["messages", "runs", "providerTurns"],
                    {
                      messageIds:
                        request.delegatedCompletion === undefined
                          ? []
                          : [request.delegatedCompletion.messageId],
                    },
                  );
                  if (currentDelegatedCompletionDelivery(projection, completion) !== undefined) {
                    yield* requests.offer(request);
                  } else {
                    yield* clearRetryAttempt(retryKey);
                  }
                }).pipe(
                  Effect.catchCause((retryCause) =>
                    Effect.logWarning("orchestration-v2.provider-continuation.retry-check-failed", {
                      threadId: request.threadId,
                      providerThreadId: request.providerThreadId,
                      cause: retryCause,
                    }).pipe(Effect.andThen(requests.offer(request))),
                  ),
                  Effect.forkScoped,
                );
              } else if (request.clearIfCurrent !== undefined) {
                yield* request.clearIfCurrent();
              }
            }),
          ),
          // A dispatch can wait on its parent's lock, so only its own thread's later requests queue behind it.
          (handled) => continuations.run(request.threadId, handled),
        ),
      ),
      Effect.forever,
      Effect.forkScoped,
    );
  }),
);
