import { CommandId, type MessageId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { PROVIDER_SEND_TURN_MAX_INPUT_CHARS } from "@t3tools/contracts/chatAttachment";
import {
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
  parseGoalCommand,
} from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { randomUuidV4 } from "@t3tools/provider-core/server/randomUuid";
import { expandAssistantCitationsForProvider } from "@t3tools/shared/assistantCitations";
import { graphemePrefix } from "@t3tools/shared/graphemes";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import { projectComposerContextForProvider } from "@t3tools/shared/composerContextReferences";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import * as EffectOutbox from "./EffectOutbox.ts";
import type * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import { delegatedCompletionText, isUndeliveredMailboxSteer } from "./NotificationMailbox.ts";
import { isBatchableAgentMessage } from "./AgentMessageBatch.fork.ts";
import {
  canJoinTurnOf,
  continuesDelegatedTask,
  queuedRunsInDeliveryOrder,
} from "./QueuedRunOrder.ts";
import { isNativeMaintenanceCommand } from "./CommandPolicy.ts";
import { forkParked } from "../serverActivation.ts";

const CONTINUATION_MESSAGE_TEXT = "Background task completed.";

// The provider already has a buffered wake's text, so the stored copy can be cut to fit a message.
function bufferedWakeText(text: string): string {
  const expanded = expandAssistantCitationsForProvider(text);
  if (expanded.length <= PROVIDER_SEND_TURN_MAX_INPUT_CHARS) return text;
  const note = `\n\n[Shortened from ${expanded.length.toLocaleString("en-US")} characters. The agent received the full text.]`;
  return `${graphemePrefix(expanded, PROVIDER_SEND_TURN_MAX_INPUT_CHARS - note.length)}${note}`;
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
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    // The attempts of a delivery are shared by every request for it.
    const retryAttempts = new Map<string, number>();
    const delayedRetryKeys = new Set<string>();
    const continuations = yield* KeyedLock.makeRunner<ThreadId>();

    const nextRetryDelay = (key: string) => {
      const attempt = retryAttempts.get(key) ?? 0;
      retryAttempts.set(key, attempt + 1);
      return Math.min(100 * 2 ** Math.min(attempt, 6), 5_000);
    };

    // Without its own clear, a request releases the adapter's wake latch with an empty dispatch.
    const clearWake = (request: ProviderContinuationRequests.ProviderContinuationRequest) =>
      Effect.asVoid(
        request.clearIfCurrent?.() ?? request.dispatchIfCurrent?.(Effect.void) ?? Effect.void,
      );

    const followRun = Effect.fn("ProviderContinuationService.followRun")(function* (
      request: ProviderContinuationRequests.ProviderContinuationRequest,
      messageId: MessageId,
      dispatched: Orchestrator.OrchestratorV2DispatchResult,
    ) {
      const created = dispatched.storedEvents.flatMap(({ event }) =>
        event.type === "run.created" && event.payload.userMessageId === messageId
          ? [event.payload]
          : [],
      )[0];
      if (created === undefined) return;
      const onRunEndedWithoutStarting = request.onRunEndedWithoutStarting;
      // It queues when the run before it has not closed yet. A held run waits for the user.
      const isOnItsWay = (run: OrchestrationV2Run) =>
        run.status === "queued" && run.queueHeld !== true;
      let latest = created;
      const track = () => (isOnItsWay(latest) ? requests.track?.(request.threadId) : undefined);
      let settle = track();
      if (settle === undefined && onRunEndedWithoutStarting === undefined) return;
      yield* threads
        .streamStoredEventsFrom({
          threadId: request.threadId,
          afterSequence: dispatched.sequence,
          eventType: "run.updated",
        })
        .pipe(
          Stream.filterMap(({ event }) =>
            event.type === "run.updated" ? Result.succeed(event.payload) : Result.failVoid,
          ),
          Stream.map((run) => {
            if (run.id === created.id) latest = run;
            // A run queued before it can start first, and a waiting tool can go on in that one.
            const changed = settle;
            settle = track();
            changed?.();
            return latest;
          }),
          Stream.filter((run) =>
            onRunEndedWithoutStarting === undefined
              ? !isOnItsWay(run)
              : ThreadManagementService.isTerminalRunStatus(run.status),
          ),
          Stream.runHead,
          // Cancelling or stopping a queued continuation ends it unstarted; only the request can release the adapter's wake latch.
          Effect.flatMap((ended) =>
            onRunEndedWithoutStarting !== undefined &&
            Option.isSome(ended) &&
            ended.value.startedAt === null
              ? onRunEndedWithoutStarting()
              : Effect.void,
          ),
          Effect.ensuring(Effect.sync(() => settle?.())),
          Effect.catchCause((cause) =>
            Effect.logWarning("orchestration-v2.provider-continuation.run-watch-failed", {
              threadId: request.threadId,
              providerThreadId: request.providerThreadId,
              cause,
            }),
          ),
          Effect.forkScoped,
        );
    });

    const readContinuation = Effect.fn("ProviderContinuationService.readContinuation")(function* (
      request: ProviderContinuationRequests.ProviderContinuationRequest,
    ) {
      const completion = request.delegatedCompletion;
      return yield* threads.getThreadRecords(
        request.threadId,
        ["messages", "runs", "providerTurns"],
        completion === undefined
          ? { messageIds: [], runIds: [], providerTurnIds: [] }
          : {
              messageIds: [completion.messageId],
              mailboxDelivery: completion,
            },
      );
    });

    const dispatchContinuation = Effect.fn("ProviderContinuationService.dispatchContinuation")(
      function* (request: ProviderContinuationRequests.ProviderContinuationRequest) {
        // The interrupted turn is already cancelled, so a result sent now would start in its place.
        if (request.delegatedCompletion !== undefined) {
          yield* outbox.awaitRestartContinuations(request.threadId);
        }
        const projection = yield* readContinuation(request);
        if (projection.thread.archivedAt !== null || projection.thread.deletedAt !== null) {
          yield* Effect.logInfo("orchestration-v2.provider-continuation.thread-archived", {
            threadId: request.threadId,
            providerThreadId: request.providerThreadId,
          });
          if (request.delegatedCompletion !== undefined) {
            retryAttempts.delete(delegatedCompletionRetryKey(request, request.delegatedCompletion));
          }
          return yield* clearWake(request);
        }
        if (request.delegatedCompletion !== undefined) {
          const completion = request.delegatedCompletion;
          const retryKey = delegatedCompletionRetryKey(request, completion);
          const delivery = currentDelegatedCompletionDelivery(projection, completion);
          if (delivery === undefined) {
            retryAttempts.delete(retryKey);
            return;
          }
          if (delayedRetryKeys.has(retryKey)) return;
          const delayMs = request.delayMs;
          if (delayMs !== undefined && delayMs > 0) {
            delayedRetryKeys.add(retryKey);
            const { delayMs: _delay, ...readyRequest } = request;
            // dispatchContinuation re-checks the delivery when the request comes back.
            yield* Effect.sleep(`${delayMs} millis`).pipe(
              Effect.ensuring(Effect.sync(() => delayedRetryKeys.delete(retryKey))),
              Effect.andThen(requests.offer(readyRequest)),
              Effect.forkScoped,
            );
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
                    Effect.andThen(clearWake(request)),
                  ),
              }),
            );
          retryAttempts.delete(retryKey);
          return;
        }
        const messageId =
          request.messageId ??
          (yield* ids.allocate.message({
            threadId: request.threadId,
            ordinal: projection.messages.length + 1,
          }));
        const commandId = CommandId.make(`provider-continuation:${messageId}`);
        const detail = request.detail ?? CONTINUATION_MESSAGE_TEXT;
        const dispatch = threads
          .dispatch({
            type: "message.dispatch",
            commandId,
            threadId: request.threadId,
            messageId,
            text: request.delivery === "message_text" ? detail : bufferedWakeText(detail),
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
          .pipe(Effect.tap((dispatched) => followRun(request, messageId, dispatched)));
        yield* (request.dispatchIfCurrent ?? Effect.asSome)(dispatch).pipe(
          // Catch after dispatchIfCurrent so adapters see raw failures first; clearIfCurrent is idempotent and covers others.
          Effect.catchTags({
            ThreadManagementProviderInstanceDisabledError: (error) =>
              Effect.logInfo("orchestration-v2.provider-continuation.instance-disabled", {
                threadId: request.threadId,
                providerThreadId: request.providerThreadId,
                projectId: error.projectId,
                instanceId: error.instanceId,
              }).pipe(Effect.andThen(request.clearIfCurrent?.() ?? Effect.void)),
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
          for (const run of queuedRunsInDeliveryOrder({ runs, messages })) {
            const message = messages.find((row) => row.id === run.userMessageId);
            if (
              message?.atToolBoundary !== true ||
              run.boundaryOffer !== undefined ||
              run.queueHeld === true ||
              run.freshContext === true ||
              run.outputSchema !== undefined ||
              continuesDelegatedTask(run, message) ||
              !canJoinTurnOf(run, activeRun) ||
              (run.startupSteerAtToolBoundary === true &&
                (activeRun === undefined ||
                  !modelSelectionsEqual(run.modelSelection, activeRun.modelSelection))) ||
              isNativeMaintenanceCommand(message) ||
              parseGoalCommand(message) !== null
            ) {
              // A Now message that needs its own turn is a barrier for later Now steers.
              if (
                run.nowDelivery === true &&
                message?.scheduledTaskId === undefined &&
                run.queueHeld !== true &&
                run.deliveryUncertain !== true
              )
                break;
              continue;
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
              return {
                id: offerId,
                queuedRunId: run.id,
                messageId: committed.id,
                createdAt: committed.createdAt,
                text,
                attachments: committed.attachments,
                createdBy: committed.createdBy,
                creationSource: committed.creationSource,
                ...(committed.senderThreadId === undefined
                  ? {}
                  : { senderThreadId: committed.senderThreadId }),
                ...(committed.linkedSender === undefined
                  ? {}
                  : { linkedSender: committed.linkedSender }),
                ...(committed.notification?.source.kind === "reporting_thread"
                  ? {
                      report: {
                        createdAt: committed.createdAt,
                        notification: committed.notification,
                      },
                    }
                  : {}),
                ...(run.keepFullHistory !== true &&
                run.afterCompactionMessageId === undefined &&
                isBatchableAgentMessage(committed) &&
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
      step: "receipt" | "withdraw",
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
              boundaryOffer: { id: offer.id, step, reportBatch: offer.reportBatch },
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
      });
    }

    yield* requests.take.pipe(
      Effect.flatMap(({ request, release, settle }) =>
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
                const retryDelay = nextRetryDelay(retryKey);
                yield* Effect.gen(function* () {
                  yield* Effect.sleep(`${retryDelay} millis`);
                  const projection = yield* readContinuation(request);
                  if (currentDelegatedCompletionDelivery(projection, completion) !== undefined) {
                    yield* requests.offer(request);
                  } else {
                    retryAttempts.delete(retryKey);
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
          (handled) =>
            continuations
              // It only starts here; the run exists once this effect ends.
              .run(request.threadId, handled.pipe(Effect.ensuring(Effect.sync(settle))))
              .pipe(Effect.ensuring(Effect.sync(release))),
        ),
      ),
      Effect.forever,
      // Startup recovery ends by cancelling every unsettled provider start, including a wake's.
      forkParked,
    );
  }),
);
