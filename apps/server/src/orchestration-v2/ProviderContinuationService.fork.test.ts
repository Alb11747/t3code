import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  ProviderTurnId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { groupAgentReportOffers } from "./AgentMessageBatch.fork.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderContinuationService from "./ProviderContinuationService.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
const threadId = ThreadId.make("thread-provider-continuation");

const parentRunId = RunId.make("run-provider-continuation-parent");

const projection = {
  thread: { archivedAt: null, deletedAt: null },
  messages: [],
} as unknown as OrchestrationV2ThreadProjection;

import { layerTest as layerRuntime } from "./ThreadStop.fork.testkit.ts";

// The runtime graph builds the same worker layer; fresh keeps this one on the test's own queue.
const layerContinuationService = Layer.fresh(ProviderContinuationService.layer);
const layerOutbox = EffectOutbox.layer.pipe(Layer.provide(SqlitePersistence.layerMemory));
// Queued delivery order interleaves lanes by request time.
const requestedAt = (index: number) => DateTime.makeUnsafe(Date.UTC(2026, 0, 1) + index * 1_000);

function layerBoundary(
  operations: Pick<ThreadManagementService.ThreadManagementService["Service"], "dispatch"> &
    Partial<Pick<ThreadManagementService.ThreadManagementService["Service"], "getThreadRecords">>,
) {
  return Layer.effect(
    ThreadManagementService.ThreadManagementService,
    Effect.map(ThreadManagementService.ThreadManagementService, (threads) => ({
      ...threads,
      ...operations,
    })),
  ).pipe(Layer.provide(layerRuntime));
}

describe("ProviderContinuationService", () => {
  it.effect("delivers boundary reports with a context policy in separate inputs", () =>
    Effect.gen(function* () {
      const dispatched = yield* Queue.unbounded<unknown>();
      const reports = [
        { text: "After compaction", run: { afterCompactionMessageId: MessageId.make("compact") } },
        { text: "First report" },
        { text: "Second report" },
        { text: "Keep full history", run: { keepFullHistory: true } },
        { text: "Final report" },
      ];
      const runs = reports.map((report, index) => ({
        id: RunId.make(`run-boundary-${index}`),
        status: "queued",
        ordinal: index,
        queuePosition: index + 1,
        requestedAt: requestedAt(index),
        userMessageId: MessageId.make(`message-boundary-${index}`),
        ...report.run,
      }));
      const messages = runs.map((run, index) => ({
        id: run.userMessageId,
        text: reports[index]!.text,
        atToolBoundary: true,
        attachments: [],
        createdBy: "agent",
        creationSource: "server",
        notification: {
          source: { kind: "reporting_thread", childThreadId: ThreadId.make(`sender-${index}`) },
          outcome: "completed",
          summary: "Report ready",
        },
        senderThreadId: ThreadId.make(`sender-${index}`),
      }));
      yield* Effect.gen(function* () {
        const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
        const offers = yield* requests.claimAgentMessages!({
          threadId,
          runId: parentRunId,
          providerTurnId: ProviderTurnId.make("active-turn"),
        });
        assert.deepEqual(
          groupAgentReportOffers(offers).map(({ offers }) => offers.map(({ text }) => text)),
          [
            ["After compaction"],
            ["First report", "Second report"],
            ["Keep full history"],
            ["Final report"],
          ],
        );
      }).pipe(
        Effect.provide(
          layerContinuationService.pipe(
            Layer.provideMerge(
              Layer.mergeAll(
                IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
                ProviderContinuationRequests.layer,
                layerOutbox,
                layerBoundary({
                  dispatch: (command) =>
                    Queue.offer(dispatched, command).pipe(
                      Effect.as({ sequence: 1, storedEvents: [] }),
                    ),
                  getThreadRecords: () =>
                    Effect.succeed({
                      ...projection,
                      runs,
                      messages,
                    } as unknown as OrchestrationV2ThreadProjection),
                }),
              ),
            ),
          ),
        ),
      );
    }).pipe(Effect.scoped),
  );

  it.effect("an aborted boundary hook commits no further promotions", () =>
    Effect.gen(function* () {
      // Three queued agent updates. The fake dispatch stands in for the SQLite
      // commit: the first promotion commits, the second blocks until the hook
      // is aborted, and the third must never run.
      const runs = [1, 2, 3].map((ordinal) => ({
        id: RunId.make(`run-boundary-${ordinal}`),
        status: "queued",
        ordinal,
        queuePosition: ordinal,
        requestedAt: requestedAt(ordinal),
        userMessageId: MessageId.make(`message-boundary-${ordinal}`),
      }));
      const messages = runs.map((run) => ({
        id: run.userMessageId,
        text: "update",
        atToolBoundary: true,
        attachments: [],
        createdBy: "agent",
        creationSource: "mcp",
      }));
      const committed: Array<unknown> = [];
      const withdrawn: Array<ReadonlyArray<RunId>> = [];
      const blocked = yield* Deferred.make<void>();
      const layerThreads = layerBoundary({
        getThreadRecords: () =>
          Effect.succeed({
            ...projection,
            runs,
            messages,
          } as unknown as OrchestrationV2ThreadProjection),
        dispatch: (command) =>
          Effect.gen(function* () {
            if (command.type === "boundary-offers.withdraw") {
              withdrawn.push(command.offers.map(({ queuedRunId }) => queuedRunId));
              return { sequence: 1, storedEvents: [] };
            }
            if (command.type !== "queued-message.promote-to-steer")
              return { sequence: 1, storedEvents: [] };
            if (committed.length === 1) {
              yield* Deferred.succeed(blocked, undefined);
              return yield* Effect.never;
            }
            committed.push(command.queuedRunId);
            return { sequence: 1, storedEvents: [] };
          }),
      });
      const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests.pipe(
        Effect.provide(
          layerContinuationService.pipe(
            Layer.provideMerge(
              Layer.mergeAll(
                IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
                ProviderContinuationRequests.layer,
                layerOutbox,
                layerThreads,
              ),
            ),
          ),
        ),
      );
      // The Claude adapter runs the claim with the hook's AbortSignal, which
      // interrupts the claim fiber when Claude aborts the hook.
      const claim = yield* requests.claimAgentMessages!({
        threadId,
        runId: RunId.make("run-boundary-active"),
        providerTurnId: ProviderTurnId.make("provider-turn-boundary-active"),
      }).pipe(Effect.forkScoped);
      yield* Deferred.await(blocked);
      yield* Fiber.interrupt(claim);
      assert.isTrue(Exit.hasInterrupts(yield* Fiber.await(claim)));
      assert.deepEqual(committed, [runs[0]!.id]);
      assert.deepEqual(withdrawn, [[runs[0]!.id, runs[1]!.id]]);
    }).pipe(Effect.scoped),
  );

  it.effect("a receipt that fails to commit fails the transcript mirror so Claude retries it", () =>
    Effect.gen(function* () {
      const commandIds: Array<string> = [];
      const layerThreads = layerBoundary({
        dispatch: (command) =>
          Effect.gen(function* () {
            commandIds.push(command.commandId);
            if (commandIds.length === 1) {
              return yield* new Orchestrator.OrchestratorDispatchError({
                commandId: command.commandId,
                commandType: command.type,
                cause: "database is locked",
              });
            }
            return { sequence: 1, storedEvents: [] };
          }),
      });
      const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests.pipe(
        Effect.provide(
          layerContinuationService.pipe(
            Layer.provideMerge(
              Layer.mergeAll(
                IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
                ProviderContinuationRequests.layer,
                layerOutbox,
                layerThreads,
              ),
            ),
          ),
        ),
      );
      const receipt = requests.acknowledgeAgentMessages!({
        threadId,
        runId: RunId.make("run-boundary-active"),
        offers: [{ id: "offer-1", queuedRunId: RunId.make("run-boundary-1") }],
      });
      assert.isTrue(Exit.isFailure(yield* Effect.exit(receipt)));
      yield* receipt;
      // The retry reuses the receipt's command id, so a commit that did land replays.
      assert.deepEqual(commandIds, [
        "tool-boundary-receipt:offer-1",
        "tool-boundary-receipt:offer-1",
      ]);
    }).pipe(Effect.scoped),
  );

  it.effect.each(["offer", "read"] as const)(
    "returns the earlier boundary offers and withdraws the failed %s before later messages",
    (stage) =>
      Effect.gen(function* () {
        const runs = [1, 2, 3].map((ordinal) => ({
          id: RunId.make(`run-partial-${ordinal}`),
          status: "queued",
          ordinal,
          queuePosition: ordinal,
          requestedAt: requestedAt(ordinal),
          userMessageId: MessageId.make(`message-partial-${ordinal}`),
        }));
        const messages = runs.map((run, index) => ({
          id: run.userMessageId,
          text: `update ${index}`,
          atToolBoundary: true,
          attachments: [],
          createdBy: "agent",
          creationSource: "mcp",
        }));
        const commands: Array<{ readonly runId: string; readonly step: string | undefined }> = [];
        let reads = 0;
        const layerThreads = layerBoundary({
          getThreadRecords: () =>
            Effect.gen(function* () {
              reads++;
              if (stage === "read" && reads === 4) {
                return yield* new Orchestrator.OrchestratorDispatchError({
                  commandId: CommandId.make("failed-read"),
                  commandType: "queued-message.promote-to-steer",
                  cause: "database is locked",
                });
              }
              return {
                ...projection,
                runs,
                messages,
              } as unknown as OrchestrationV2ThreadProjection;
            }),
          dispatch: (command) =>
            Effect.gen(function* () {
              if (command.type !== "queued-message.promote-to-steer")
                return { sequence: 1, storedEvents: [] };
              commands.push({ runId: command.queuedRunId, step: command.boundaryOffer?.step });
              if (stage === "offer" && commands.length === 2) {
                return yield* new Orchestrator.OrchestratorDispatchError({
                  commandId: command.commandId,
                  commandType: command.type,
                  cause: "database is locked",
                });
              }
              return { sequence: 1, storedEvents: [] };
            }),
        });
        const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests.pipe(
          Effect.provide(
            layerContinuationService.pipe(
              Layer.provideMerge(
                Layer.mergeAll(
                  IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
                  ProviderContinuationRequests.layer,
                  layerOutbox,
                  layerThreads,
                ),
              ),
            ),
          ),
        );
        const claimed = yield* requests.claimAgentMessages!({
          threadId,
          runId: RunId.make("active-run"),
          providerTurnId: ProviderTurnId.make("active-turn"),
        });
        assert.deepEqual(
          claimed.map((offer) => offer.messageId),
          [runs[0]!.userMessageId],
        );
        assert.deepEqual(commands, [
          { runId: runs[0]!.id, step: "offer" },
          { runId: runs[1]!.id, step: "offer" },
          { runId: runs[1]!.id, step: "withdraw" },
        ]);
      }).pipe(Effect.scoped),
  );
});
