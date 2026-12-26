import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as JsonSchema from "effect/JsonSchema";
import * as Schema from "effect/Schema";
import * as SchemaRepresentation from "effect/SchemaRepresentation";
import {
  CommandId,
  ScheduledTaskId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  type OrchestrationV2DelegatedCompletionDelivery,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2ThreadProjection,
  withMessageSenderNote,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpThreadReadPage } from "@t3tools/contracts/orchestratorMcp";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ScheduledTask } from "@t3tools/contracts/scheduledTask";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import { PeerForwarding } from "../peer/PeerForwarding.ts";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";

import { ClaudeProviderCapabilities } from "../orchestration-v2/Adapters/ClaudeAdapterSupport.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import { threadShellFromProjection } from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ThreadSearch from "../orchestration-v2/ThreadSearch.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as McpHttpServer from "./McpHttpServer.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import {
  layerOrchestratorToolkit,
  parentThreadId,
  projectId,
  codexInstanceId,
  claudeInstanceId,
  safeSteeringInstanceId,
  codexModel,
  parentPrompt,
  delegatedPrompt,
  delegatedResult,
  cancellationPrompt,
  decodeDelegateTaskResult,
  decodeThreadInterruptResult,
  decodeThreadSendResult,
  codexSelection,
  makeProviderSnapshot,
  client,
  scheduledTaskFromUpsert,
  layerMemorySecretStore,
  declaredFailure,
  claudeModel,
  createdThreadPrompt,
  approvalCompletionPrompt,
  decodeCreateThreadsResult,
  decodeTaskCancelResult,
  decodeThreadListResult,
  decodeThreadReadResult,
  decodeThreadWaitResult,
  decodeThreadUpdateResult,
  claudeSelection,
  type CapturedTurn,
  makeDeterministicAdapter,
  waitForProjection,
} from "./OrchestratorMcpToolkit.fork.testkit.ts";

// Distinct from the caller's model, so a create that falls back to it is visible.
const projectDefaultSelection = {
  ...codexSelection,
  options: [{ id: "reasoning", value: "low" }],
};

describe("orchestrator MCP toolkit", () => {
  it.live(
    "delegates cross-provider tasks, polls and cancels children, and creates ordinary threads",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const cwd = yield* checkpointWorkspace("orchestrator-mcp-toolkit");
          const capturedTurns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
          const mcpPrompt = (senderThreadId: ThreadId, text: string) =>
            withMessageSenderNote(
              { createdBy: "agent", creationSource: "mcp", senderThreadId },
              text,
            );
          const steerReceivedGates = new Map<string, Deferred.Deferred<void>>();
          const parentTerminalGates = new Map<ThreadId, Deferred.Deferred<void>>();
          const deliveryTerminalGates = new Map<ThreadId, Deferred.Deferred<void>>();
          // Holds a delegated child whose thread id is not known until it starts.
          const promptTerminalGates = new Map<string, Deferred.Deferred<void>>();
          const layerRegistry = ProviderAdapterRegistry.layerFromAdapters([
            makeDeterministicAdapter({
              instanceId: codexInstanceId,
              driver: ProviderDriverKind.make("codex"),
              capabilities: {
                ...CodexProviderCapabilities,
                turns: { ...CodexProviderCapabilities.turns, supportsActiveSteering: false },
              },
              capturedTurns,
              shouldComplete: (turn) =>
                turn.threadId !== parentThreadId &&
                turn.message.text !== withMessageSenderNote(turn.message, cancellationPrompt),
              terminalGate: (turn) =>
                turn.message.text.startsWith("Delegated task") ||
                turn.message.text.startsWith("Delegated tasks")
                  ? deliveryTerminalGates.get(turn.threadId)
                  : (parentTerminalGates.get(turn.threadId) ??
                    promptTerminalGates.get(turn.message.text)),
              response: (turn) => `Codex completed: ${turn.message.text}`,
            }),
            makeDeterministicAdapter({
              instanceId: claudeInstanceId,
              driver: ProviderDriverKind.make("claudeAgent"),
              capabilities: ClaudeProviderCapabilities,
              capturedTurns,
              shouldComplete: (turn) =>
                turn.message.text !== withMessageSenderNote(turn.message, cancellationPrompt),
              terminalGate: (turn) =>
                turn.message.text.startsWith("Delegated task") ||
                turn.message.text.startsWith("Delegated tasks")
                  ? deliveryTerminalGates.get(turn.threadId)
                  : parentTerminalGates.get(turn.threadId),
              response: (turn) =>
                turn.message.text === withMessageSenderNote(turn.message, delegatedPrompt)
                  ? delegatedResult
                  : `Claude completed: ${turn.message.text}`,
              steerReceived: (steer) => steerReceivedGates.get(steer.message.text),
            }),
            makeDeterministicAdapter({
              instanceId: safeSteeringInstanceId,
              driver: ProviderDriverKind.make("codex"),
              capabilities: {
                ...CodexProviderCapabilities,
                turns: {
                  ...CodexProviderCapabilities.turns,
                  supportsActiveSteering: true,
                  activeSteeringInterruptsTools: false,
                },
              },
              capturedTurns,
              shouldComplete: (turn) =>
                turn.message.text !== withMessageSenderNote(turn.message, cancellationPrompt),
              response: (turn) => `Codex completed: ${turn.message.text}`,
              steerReceived: (steer) => steerReceivedGates.get(steer.message.text),
            }),
          ]);
          const approvalParentId = ThreadId.make("thread:mcp-approval-parent");
          const approvalOffered = yield* Deferred.make<void>();
          const continuationOffers = yield* Ref.make<
            ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>
          >([]);
          const offerEvents = yield* PubSub.unbounded<void>();
          const layerContinuationProbe = Layer.succeed(
            ProviderContinuationRequests.ProviderContinuationRequests,
            {
              offer: (request) =>
                Ref.update(continuationOffers, (existing) => [...existing, request]).pipe(
                  Effect.andThen(PubSub.publish(offerEvents, undefined)),
                  Effect.andThen(
                    request.threadId === approvalParentId
                      ? Deferred.succeed(approvalOffered, undefined)
                      : Effect.void,
                  ),
                ),
              take: Effect.never,
            },
          );
          const continuationReservations = (
            offers: ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>,
          ) => {
            const reservations = new Map<string, (typeof offers)[number]>();
            for (const offer of offers) {
              expect(offer.delegatedCompletion).toBeDefined();
              const key = JSON.stringify([
                offer.threadId,
                offer.providerThreadId,
                offer.delegatedCompletion,
              ]);
              const previous = reservations.get(key);
              if (previous === undefined) reservations.set(key, offer);
              else expect(offer).toEqual(previous);
            }
            return [...reservations.values()];
          };
          const waitForContinuationOffers = (count: number, distinctReservations = false) =>
            Effect.scoped(
              Effect.gen(function* () {
                const subscription = yield* PubSub.subscribe(offerEvents);
                while (true) {
                  const current = yield* Ref.get(continuationOffers);
                  const matched = distinctReservations
                    ? continuationReservations(current)
                    : current;
                  if (matched.length >= count) return matched;
                  yield* PubSub.take(subscription);
                }
              }),
            );
          const expectOffersToStay = (count: number) =>
            Effect.gen(function* () {
              const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
              yield* worker.drain();
              const offers = yield* Ref.get(continuationOffers);
              expect(offers, JSON.stringify(offers)).toHaveLength(count);
            });
          const expectDeliveryReservationsToStay = (count: number) =>
            Effect.gen(function* () {
              yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
              const offers = yield* Ref.get(continuationOffers);
              const reservations = continuationReservations(offers);
              expect(reservations, JSON.stringify(offers)).toHaveLength(count);
              return reservations;
            });
          const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
            {
              name: "orchestrator-mcp-toolkit",
              runtimePolicyOverride: {
                cwd,
                approvalPolicy: "never",
                sandboxPolicy: {
                  type: "readOnly",
                  access: { type: "fullAccess" },
                  networkAccess: false,
                },
              },
            },
            layerRegistry,
            // The harness now provides the live queue by default, which would shadow an outer probe.
            { continuationRequests: layerContinuationProbe },
          );
          const layerSettings = ServerSettings.layerTest({
            providerInstances: {
              [safeSteeringInstanceId]: { driver: "codex", enabled: true, config: {} },
            },
          });
          const layerOrchestration = Layer.merge(
            layerOrchestrator,
            ThreadManagementService.layer.pipe(
              Layer.provide(layerOrchestrator),
              Layer.provide(layerSettings),
              Layer.provide(
                CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
              ),
            ),
          );
          const layerProviderRegistry = ProviderRegistryMock.layer([
            makeProviderSnapshot({
              instanceId: codexInstanceId,
              driver: ProviderDriverKind.make("codex"),
              model: codexModel,
              optionDescriptors: [
                {
                  id: "reasoning",
                  label: "Reasoning effort",
                  type: "select",
                  options: [
                    { id: "low", label: "Low" },
                    { id: "medium", label: "Medium" },
                    { id: "high", label: "High" },
                  ],
                },
              ],
            }),
            makeProviderSnapshot({
              instanceId: claudeInstanceId,
              driver: ProviderDriverKind.make("claudeAgent"),
              model: claudeModel,
              optionDescriptors: [
                {
                  id: "effort",
                  label: "Reasoning",
                  type: "select",
                  options: [
                    { id: "high", label: "High" },
                    { id: "max", label: "Max" },
                  ],
                },
                { id: "fastMode", label: "Fast mode", type: "boolean" },
              ],
            }),
            makeProviderSnapshot({
              instanceId: safeSteeringInstanceId,
              driver: ProviderDriverKind.make("codex"),
              model: codexModel,
            }),
            makeProviderSnapshot({
              instanceId: ProviderInstanceId.make("opencode"),
              driver: ProviderDriverKind.make("opencode"),
              model: "opencode/test",
            }),
          ]);
          const scheduledStore = yield* Ref.make<ReadonlyArray<ScheduledTask>>([]);
          const layerScheduledTaskStub = Layer.succeed(
            ScheduledTaskService.ScheduledTaskService,
            ScheduledTaskService.ScheduledTaskService.of({
              list: () => Ref.get(scheduledStore).pipe(Effect.map((tasks) => ({ tasks }))),
              findByCreateCommand: () => Effect.die("unused in this test"),
              find: (id) =>
                Ref.get(scheduledStore).pipe(
                  Effect.map((tasks) => tasks.find((task) => task.id === id) ?? null),
                ),
              findSettled: (id) =>
                Ref.get(scheduledStore).pipe(
                  Effect.map((tasks) => tasks.find((task) => task.id === id) ?? null),
                ),
              subscribeList: () => Stream.empty,
              upsert: (input) =>
                Effect.gen(function* () {
                  const task = scheduledTaskFromUpsert(input);
                  yield* Ref.update(scheduledStore, (all) => [
                    ...all.filter((candidate) => candidate.id !== task.id),
                    task,
                  ]);
                  return { task };
                }),
              setEnabled: () =>
                Effect.die("ScheduledTaskService.setEnabled is unused in this test"),
              delete: (input) =>
                Ref.update(scheduledStore, (all) =>
                  all.filter((candidate) => candidate.id !== input.id),
                ).pipe(Effect.as({ id: input.id })),
              deleteForThread: () => Effect.die("unused in this test"),
              moveThreadTasks: () => Effect.die("unused in this test"),
              runNow: () => Effect.die("ScheduledTaskService.runNow is unused in this test"),
              rotateWebhookToken: () => Effect.die("unused in this test"),
              testScript: () => Effect.die("unused in this test"),
              listWebhookDeliveries: () => Effect.die("unused in this test"),
              getWebhookDelivery: () => Effect.die("unused in this test"),
              triggerWebhook: () => Effect.die("unused in this test"),
            }),
          );
          const layerTest = Layer.merge(
            layerOrchestratorToolkit,
            McpHttpServer.layerThreadToolkit,
          ).pipe(
            Layer.provide(Layer.mock(PeerForwarding)({})),
            Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
            Layer.provideMerge(layerOrchestration),
            Layer.provide(layerRegistry),
            Layer.provide(layerProviderRegistry),
            Layer.provide(layerSettings),
            Layer.provide(layerScheduledTaskStub),
            Layer.provide(Layer.mock(ThreadSearch.ThreadSearch)({})),
            Layer.provide(
              Layer.mock(ProjectService.ProjectService)({
                workspaceScanDirectory: Effect.succeed,
                getById: (id) =>
                  Effect.succeed(
                    id === projectId || id === "project:mcp-foreign"
                      ? Option.some({ id, defaultModelSelection: projectDefaultSelection } as never)
                      : Option.none(),
                  ),
              }),
            ),
            Layer.provideMerge(
              SecretRequests.layer.pipe(
                Layer.provide(layerMemorySecretStore),
                Layer.provide(Layer.mock(SecretResolver.SecretResolver)({})),
                Layer.provide(layerOrchestration),
              ),
            ),
            Layer.provide(
              ServerConfig.layerTest(process.cwd(), { prefix: "t3-orchestrator-mcp-fork-" }),
            ),
            Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          );

          yield* Effect.gen(function* () {
            const orchestrator = yield* Orchestrator.OrchestratorV2;
            const server = yield* McpServer.McpServer;
            yield* orchestrator.dispatch({
              type: "thread.create",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:mcp-parent:create"),
              threadId: parentThreadId,
              projectId,
              title: "MCP parent",
              modelSelection: codexSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: cwd,
            });
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:mcp-parent:start"),
              threadId: parentThreadId,
              messageId: MessageId.make("message:mcp-parent:start"),
              text: parentPrompt,
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "start_immediately" },
            });
            const parent = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                projection.runs.some((run) =>
                  ["starting", "running", "waiting"].includes(run.status),
                ) && projection.providerTurns.some((turn) => turn.status === "running"),
            );
            const parentRun = parent.runs[0];
            expect(parentRun?.status).toBe("running");

            const invocation: McpInvocationContext.McpInvocationScope = {
              environmentId: EnvironmentId.make("environment:mcp-orchestrator"),
              requestNamespace: "mcp-provider-session-parent",
              thread: {
                threadId: parentThreadId,
                providerSessionId: "mcp-provider-session-parent",
                providerInstanceId: codexInstanceId,
              },
              client: undefined,
              capabilities: new Set(["orchestration"]),
              issuedAt: 1,
            };
            const invokeAs = (
              callScope: McpInvocationContext.McpInvocationScope,
              name: string,
              args: Record<string, unknown>,
            ) =>
              server
                .callTool({ name, arguments: args })
                .pipe(
                  Effect.provideService(McpInvocationContext.McpInvocationContext, callScope),
                  Effect.provideService(McpSchema.McpServerClient, client),
                );
            const invoke = (name: string, args: Record<string, unknown>) =>
              invokeAs(invocation, name, args);

            const deferredSettle = yield* invoke("t3_thread_organize", { action: "settle" });
            expect(deferredSettle.isError).toBe(false);
            expect(deferredSettle.structuredContent).toEqual({ settlesWhenTurnEnds: true });
            const afterDeferredSettle = yield* orchestrator.getThreadProjection(parentThreadId);
            expect(afterDeferredSettle.thread.settledOverride).not.toBe("settled");
            expect(afterDeferredSettle.runs.find((run) => run.id === parentRun?.id)?.status).toBe(
              "running",
            );

            const pinned = yield* invoke("t3_thread_organize", { action: "pin" });
            expect(pinned.isError).toBe(false);
            expect(pinned.structuredContent).toHaveProperty("sequence");
            expect((yield* orchestrator.getThreadShell(parentThreadId))?.pinnedAt).not.toBeNull();
            yield* invoke("t3_thread_organize", { action: "unpin" });
            expect((yield* orchestrator.getThreadShell(parentThreadId))?.pinnedAt).toBeNull();

            if (parentRun === undefined || parentRun.rootNodeId === null) {
              return yield* Effect.die(new Error("Parent run missing."));
            }
            for (const action of ["edit", "cancel"]) {
              const refusedQueueMutation = yield* invoke("t3_queue", {
                action,
                queuedRunId: parentRun.id,
                ...(action === "edit" ? { text: "Keep the active turn." } : {}),
              });
              expect(refusedQueueMutation.isError).toBe(true);
              expect(refusedQueueMutation.structuredContent).toBeUndefined();
              expect(declaredFailure(refusedQueueMutation)).toEqual({
                _tag: "OrchestratorMcpFailure",
                code: "orchestration_error",
                message: `Run ${parentRun.id} is not queued.`,
              });
            }

            let parentRootNodeId = parentRun.rootNodeId;
            const queueAutomaticCompletion = (suffix: string, taskText: string) =>
              Effect.gen(function* () {
                const delegated = yield* orchestrator.dispatch({
                  type: "delegated_task.request",
                  createdBy: "agent",
                  creationSource: "mcp",
                  commandId: CommandId.make(`command:mcp-parent:${suffix}:delegate`),
                  parentThreadId,
                  parentRunId: parentRun.id,
                  parentNodeId: parentRootNodeId,
                  task: taskText,
                  modelSelection: claudeSelection,
                  runtimeMode: "full-access",
                  interactionMode: "default",
                  completionWake: "always",
                });
                const taskEvent = delegated.storedEvents.find(
                  (stored) =>
                    stored.event.type === "subagent.updated" &&
                    stored.event.payload.origin === "app_owned",
                );
                if (taskEvent?.event.type !== "subagent.updated") {
                  return yield* Effect.die(
                    new Error(`Automatic completion task ${suffix} was not created.`),
                  );
                }
                const task = taskEvent.event.payload;
                const reserved = yield* waitForProjection(
                  orchestrator,
                  parentThreadId,
                  (projection) => {
                    const delivery = projection.runs.find((run) => run.id === parentRun.id)
                      ?.delegatedCompletion?.delivery;
                    return (
                      projection.subagents.find((candidate) => candidate.id === task.id)?.status ===
                        "completed" &&
                      delivery !== undefined &&
                      delivery !== null &&
                      delivery.taskIds.includes(task.id)
                    );
                  },
                );
                const delivery = reserved.runs.find((run) => run.id === parentRun.id)
                  ?.delegatedCompletion?.delivery;
                if (delivery === undefined || delivery === null) {
                  return yield* Effect.die(
                    new Error(`Automatic completion delivery ${suffix} was not reserved.`),
                  );
                }
                yield* orchestrator.dispatch({
                  type: "message.dispatch",
                  createdBy: "agent",
                  creationSource: "server",
                  commandId: CommandId.make(`command:mcp-parent:${suffix}:dispatch`),
                  threadId: parentThreadId,
                  messageId: delivery.messageId,
                  text: "Delegated task reached a terminal state.",
                  attachments: [],
                  modelSelection: codexSelection,
                  dispatchMode: { type: "queue_after_active" },
                  delegatedCompletion: {
                    parentRunId: parentRun.id,
                    generation: delivery.generation,
                    taskIds: delivery.taskIds,
                  },
                });
                const queued = yield* waitForProjection(
                  orchestrator,
                  parentThreadId,
                  (projection) =>
                    projection.runs.some(
                      (run) => run.userMessageId === delivery.messageId && run.status === "queued",
                    ),
                );
                const queuedRun = queued.runs.find(
                  (run) => run.userMessageId === delivery.messageId,
                );
                if (queuedRun === undefined) {
                  return yield* Effect.die(
                    new Error(`Automatic completion delivery ${suffix} was not queued.`),
                  );
                }
                return { task, delivery, queuedRun };
              });

            const coalescedTask = (suffix: string) =>
              orchestrator.dispatch({
                type: "delegated_task.request",
                createdBy: "agent",
                creationSource: "mcp",
                commandId: CommandId.make(`command:mcp-parent:coalesced-${suffix}`),
                parentThreadId,
                parentRunId: parentRun.id,
                parentNodeId: parentRootNodeId,
                task: `Complete coalesced task ${suffix}.`,
                modelSelection: claudeSelection,
                runtimeMode: "full-access",
                interactionMode: "default",
                completionWake: "always",
              });
            const firstCoalesced = yield* coalescedTask("one");
            const secondCoalesced = yield* coalescedTask("two");
            const coalescedTaskIds = [firstCoalesced, secondCoalesced].map((result) => {
              const taskEvent = result.storedEvents.find(
                (stored) =>
                  stored.event.type === "subagent.updated" &&
                  stored.event.payload.origin === "app_owned",
              );
              if (taskEvent?.event.type !== "subagent.updated") {
                throw new Error("Coalesced delegated task projection missing.");
              }
              return taskEvent.event.payload.id;
            });
            const coalescedProjection = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                coalescedTaskIds.every(
                  (taskId) =>
                    projection.subagents.find((task) => task.id === taskId)?.status === "completed",
                ) &&
                projection.runs.find((run) => run.id === parentRun.id)?.delegatedCompletion !==
                  undefined,
            );
            const coalescedCohort = coalescedProjection.runs.find(
              (run) => run.id === parentRun.id,
            )?.delegatedCompletion;
            expect(coalescedCohort?.delivery?.taskIds).toEqual(
              expect.arrayContaining(coalescedTaskIds),
            );
            expect(coalescedCohort?.delivery?.taskIds).toHaveLength(2);
            const coalescedOffers = yield* waitForContinuationOffers(1);
            expect(coalescedOffers).toEqual(
              expect.arrayContaining([
                expect.objectContaining({
                  delegatedCompletion: expect.objectContaining({
                    parentRunId: parentRun.id,
                    messageId: coalescedCohort?.delivery?.messageId,
                  }),
                }),
              ]),
            );
            if (coalescedCohort?.delivery === undefined || coalescedCohort.delivery === null) {
              return yield* Effect.die(new Error("Coalesced delivery reservation missing."));
            }
            const coalescedDelivery = coalescedCohort.delivery;
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "agent",
              creationSource: "server",
              commandId: CommandId.make("command:mcp-parent:dispatch-coalesced-delivery"),
              threadId: parentThreadId,
              messageId: coalescedDelivery.messageId,
              text: "Delegated tasks reached terminal states.",
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "queue_after_active" },
              delegatedCompletion: {
                parentRunId: parentRun.id,
                generation: coalescedDelivery.generation,
                taskIds: coalescedDelivery.taskIds,
              },
            });
            const queuedCoalesced = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                projection.runs.some(
                  (run) =>
                    run.userMessageId === coalescedDelivery.messageId && run.status === "queued",
                ),
            );
            const queuedCoalescedRun = queuedCoalesced.runs.find(
              (run) => run.userMessageId === coalescedDelivery.messageId,
            );
            expect(queuedCoalescedRun?.status).toBe("queued");
            if (queuedCoalescedRun === undefined) {
              return yield* Effect.die(new Error("Queued coalesced delivery missing."));
            }

            const completionEditError = yield* orchestrator
              .dispatch({
                type: "queued-run.edit",
                commandId: CommandId.make("command:mcp-parent:edit-coalesced-delivery"),
                threadId: parentThreadId,
                runId: queuedCoalescedRun.id,
                text: "Rewrite the automatic delivery.",
              })
              .pipe(Effect.flip);
            expect(completionEditError._tag).toBe("OrchestratorCommandRejectedError");
            const completionReorderError = yield* orchestrator
              .dispatch({
                type: "queued-run.reorder",
                commandId: CommandId.make("command:mcp-parent:reorder-coalesced-delivery"),
                threadId: parentThreadId,
                runId: queuedCoalescedRun.id,
                beforeRunId: null,
              })
              .pipe(Effect.flip);
            expect(completionReorderError._tag).toBe("OrchestratorDispatchError");
            const completionSteerError = yield* orchestrator
              .dispatch({
                type: "queued-message.promote-to-steer",
                commandId: CommandId.make("command:mcp-parent:steer-coalesced-delivery"),
                threadId: parentThreadId,
                queuedRunId: queuedCoalescedRun.id,
                targetRunId: parentRun.id,
              })
              .pipe(Effect.flip);
            expect(completionSteerError._tag).toBe("OrchestratorDispatchError");

            for (const taskId of coalescedTaskIds) {
              const statusCall = yield* invoke("task_status", { taskId });
              expect(statusCall.isError).toBe(false);
            }
            const acknowledgedCoalesced = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                projection.runs.find((run) => run.id === queuedCoalescedRun.id)?.status ===
                  "cancelled" &&
                coalescedTaskIds.every(
                  (taskId) =>
                    projection.subagents.find((task) => task.id === taskId)?.completionDelivery
                      ?.state === "acknowledged",
                ),
            );
            expect(
              acknowledgedCoalesced.runs.find((run) => run.id === parentRun.id)?.delegatedCompletion
                ?.delivery,
            ).toBeNull();
            yield* Ref.set(continuationOffers, []);

            const directReadPrompt = "Complete before a parent reads this child result directly.";
            const directRead = yield* queueAutomaticCompletion(
              "direct-child-read",
              directReadPrompt,
            );
            if (directRead.task.childThreadId === null) {
              return yield* Effect.die(new Error("Direct-read child thread missing."));
            }
            const directChildThreadId = directRead.task.childThreadId;
            const directChildWaitCall = yield* invoke("t3_thread_wait", {
              threadId: directChildThreadId,
              timeoutMs: 10_000,
            });
            const directChildWait = yield* decodeThreadWaitResult(
              directChildWaitCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(directChildWait).toMatchObject({
              threadId: directChildThreadId,
              status: "completed",
              timedOut: false,
            });
            const pendingAfterWait = yield* orchestrator.getThreadProjection(parentThreadId);
            expect(
              pendingAfterWait.subagents.find((task) => task.id === directRead.task.id)
                ?.completionDelivery?.state,
            ).toBe("claimed");
            expect(
              pendingAfterWait.runs.find((run) => run.id === directRead.queuedRun.id)?.status,
            ).toBe("queued");

            const childPromptReadCall = yield* invoke("t3_thread_read", {
              threadId: directChildThreadId,
              afterPosition: -1,
              limit: 1,
            });
            const childPromptRead = yield* decodeThreadReadResult(
              childPromptReadCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(childPromptRead.items.map((item) => item.type)).toEqual(["user_message"]);
            if (childPromptRead.nextPosition === null) {
              return yield* Effect.die(new Error("Direct-read child prompt position missing."));
            }
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === directRead.task.id,
              )?.completionDelivery?.state,
            ).toBe("claimed");

            const truncatedResultReadCall = yield* invoke("t3_thread_read", {
              threadId: directChildThreadId,
              afterPosition: childPromptRead.nextPosition,
              limit: 1,
              maxCharsPerItem: 1,
            });
            const truncatedResultRead = yield* decodeThreadReadResult(
              truncatedResultReadCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(truncatedResultRead.items).toMatchObject([
              { type: "assistant_message", textTruncated: true },
            ]);
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === directRead.task.id,
              )?.completionDelivery?.state,
            ).toBe("claimed");

            const firstChunk = truncatedResultRead.items[0]!;
            expect(firstChunk.nextTextOffset).toBe(1);
            const directReadResult = `Claude completed: [T3 Code: the agent in T3 thread "${parentThreadId}" sent this message, not the user.]\n\n${directReadPrompt}`;
            const pastEndCall = yield* invoke("t3_thread_read", {
              threadId: directChildThreadId,
              itemId: firstChunk.itemId,
              textOffset: directReadResult.length,
            });
            const pastEnd = yield* decodeThreadReadResult(pastEndCall.structuredContent).pipe(
              Effect.orDie,
            );
            expect(pastEnd.items[0]?.text).toBe("");
            expect(pastEnd.items[0]).not.toHaveProperty("textTruncated");
            // Upstream now omits nextTextOffset on untruncated text instead of sending null.
            expect(pastEnd.items[0]).not.toHaveProperty("nextTextOffset");
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === directRead.task.id,
              )?.completionDelivery?.state,
            ).toBe("claimed");
            const remainderCall = yield* invoke("t3_thread_read", {
              threadId: directChildThreadId,
              itemId: firstChunk.itemId,
              textOffset: firstChunk.nextTextOffset,
              maxCharsPerItem: 50_000,
            });
            const remainder = yield* decodeThreadReadResult(remainderCall.structuredContent).pipe(
              Effect.orDie,
            );
            expect(remainder.items[0]).not.toHaveProperty("nextTextOffset");
            expect(firstChunk.text + (remainder.items[0]?.text ?? "")).toBe(directReadResult);
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === directRead.task.id,
              )?.completionDelivery?.state,
            ).toBe("acknowledged");

            const terminalResultReadCall = yield* invoke("t3_thread_read", {
              threadId: directChildThreadId,
              afterPosition: childPromptRead.nextPosition,
              limit: 1,
            });
            const terminalResultRead = yield* decodeThreadReadResult(
              terminalResultReadCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(terminalResultRead.items).toMatchObject([
              {
                type: "assistant_message",
                text: directReadResult,
              },
            ]);
            expect(terminalResultRead.items[0]).not.toHaveProperty("textTruncated");
            const longText = "界🧪\n".repeat(20_000) + "FINAL_CONSTRAINT";
            const childProjection = yield* orchestrator.getThreadProjection(directChildThreadId);
            const sourceItem = childProjection.turnItems.find(
              (item) => item.type === "user_message",
            )!;
            const oversizedItem = {
              ...sourceItem,
              id: TurnItemId.make("item:oversized-retrieval"),
              type: "assistant_message" as const,
              text: longText,
              streaming: false,
              ordinal: 999,
            };
            yield* (yield* EventSink.EventSinkV2).write({
              events: [
                {
                  id: EventId.make("event:oversized-retrieval"),
                  type: "turn-item.updated",
                  threadId: directChildThreadId,
                  occurredAt: yield* DateTime.now,
                  payload: oversizedItem,
                },
              ],
            });
            let recovered = "";
            let textOffset: number | null = 0;
            while (textOffset !== null) {
              const pageCall = yield* invoke("t3_thread_read", {
                threadId: directChildThreadId,
                itemId: oversizedItem.id,
                textOffset,
                maxCharsPerItem: 50_000,
              });
              const page: OrchestratorMcpThreadReadPage = yield* decodeThreadReadResult(
                pageCall.structuredContent,
              ).pipe(Effect.orDie);
              expect(page.items).toHaveLength(1);
              recovered += page.items[0]!.text;
              textOffset = page.items[0]!.nextTextOffset ?? null;
            }
            expect(recovered).toBe(longText);

            const acknowledgedByDirectRead = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                projection.runs.find((run) => run.id === directRead.queuedRun.id)?.status ===
                  "cancelled" &&
                projection.subagents.find((task) => task.id === directRead.task.id)
                  ?.completionDelivery?.state === "acknowledged",
            );
            expect(
              acknowledgedByDirectRead.subagents.find((task) => task.id === directRead.task.id)
                ?.completionDelivery,
            ).toMatchObject({ state: "acknowledged", observedByRunId: parentRun.id });
            yield* Ref.set(continuationOffers, []);

            const queueRace = yield* queueAutomaticCompletion(
              "queue-race",
              "Complete before a user queues follow-up work.",
            );
            const queuedUserMessageId = MessageId.make("message:mcp-parent:queue-race:user");
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:mcp-parent:queue-race:user"),
              threadId: parentThreadId,
              messageId: queuedUserMessageId,
              text: "🙂".repeat(16001),
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "queue_after_active" },
            });
            const queueRaceQueued = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                projection.runs.some((run) => run.id === queueRace.queuedRun.id) &&
                projection.runs.some(
                  (run) => run.userMessageId === queuedUserMessageId && run.status === "queued",
                ),
            );
            const queuedUserRun = queueRaceQueued.runs.find(
              (run) => run.userMessageId === queuedUserMessageId,
            );
            if (queuedUserRun === undefined) {
              return yield* Effect.die(new Error("Queued user follow-up missing."));
            }
            const queueFirstPage = yield* invoke("t3_queue", { action: "list", limit: 1 });
            expect(queueFirstPage.isError).toBe(false);
            expect(queueFirstPage.structuredContent).toMatchObject({
              items: [{ queuedRunId: queueRace.queuedRun.id }],
              nextCursor: 1,
            });
            const queueDefinition = server.tools.find(({ tool }) => tool.name === "t3_queue");
            const validateQueue = Schema.is(
              SchemaRepresentation.fromJsonSchemaDocument(
                JsonSchema.fromSchemaDraft07(
                  queueDefinition!.tool.outputSchema! as JsonSchema.JsonSchema,
                ),
              ),
            );
            expect(validateQueue(queueFirstPage.structuredContent)).toBe(true);
            const missingThreadId = ThreadId.make("00000000-0000-4000-8000-000000000000");
            const missingThreadQueue = yield* invoke("t3_queue", {
              action: "list",
              threadId: missingThreadId,
              limit: 1,
            });
            expect(missingThreadQueue.isError).toBe(true);
            expect(declaredFailure(missingThreadQueue)).toMatchObject({
              _tag: "OrchestratorMcpFailure",
              code: "thread_not_found",
              message:
                "The thread was not found. Use t3_thread_search or t3_thread_list to find the thread's current address. Thread ids belong to one environment: for a thread on a linked one, find it with `t3_environment_links` and pass its `environmentId` to a tool that takes one.",
            });
            expect(missingThreadQueue.structuredContent).toBeUndefined();
            expect(validateQueue({ items: "invalid", nextCursor: null })).toBe(false);
            const missingThreadRead = yield* invoke("t3_thread_read", {
              threadId: missingThreadId,
            });
            expect(missingThreadRead.isError).toBe(true);
            expect(declaredFailure(missingThreadRead)).toMatchObject({
              _tag: "OrchestratorMcpFailure",
            });
            const queueSecondPage = yield* invoke("t3_queue", {
              action: "list",
              cursor: 1,
              limit: 1,
            });
            const origin = {
              origin: "user",
              requestedAt: DateTime.formatIso(queuedUserRun.requestedAt),
            };
            expect(queueSecondPage.structuredContent).toEqual({
              items: [
                {
                  queuedRunId: queuedUserRun.id,
                  text: "🙂".repeat(1000),
                  truncated: true,
                  ...origin,
                },
              ],
              nextCursor: null,
            });
            const queueRead = yield* invoke("t3_queue", {
              action: "read",
              queuedRunId: queuedUserRun.id,
            });
            expect(queueRead.structuredContent).toEqual({
              queuedRunId: queuedUserRun.id,
              text: "🙂".repeat(16000),
              truncated: true,
              ...origin,
            });
            const missingQueueRead = yield* invoke("t3_queue", {
              action: "read",
              queuedRunId: parentRun.id,
            });
            expect(declaredFailure(missingQueueRead)).toMatchObject({ code: "invalid_request" });
            const queueRaceStatus = yield* invoke("task_status", { taskId: queueRace.task.id });
            expect(queueRaceStatus.isError).toBe(false);
            yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                projection.runs.find((run) => run.id === queueRace.queuedRun.id)?.status ===
                  "cancelled" &&
                projection.runs.find((run) => run.id === queuedUserRun.id)?.status === "queued" &&
                projection.subagents.find((task) => task.id === queueRace.task.id)
                  ?.completionDelivery?.state === "acknowledged",
            );
            yield* orchestrator.dispatch({
              type: "queued-run.cancel",
              commandId: CommandId.make("command:mcp-parent:queue-race:cleanup"),
              threadId: parentThreadId,
              runId: queuedUserRun.id,
            });

            const steerRace = yield* queueAutomaticCompletion(
              "steer-race",
              "Complete before a user steers the parent.",
            );
            const steerMessageId = MessageId.make("message:mcp-parent:steer-race:user");
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:mcp-parent:steer-race:user"),
              threadId: parentThreadId,
              messageId: steerMessageId,
              text: "Steer the active parent after receiving the result.",
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "steer_active", targetRunId: parentRun.id },
            });
            const steerRaceStatus = yield* invoke("task_status", { taskId: steerRace.task.id });
            expect(steerRaceStatus.isError).toBe(false);
            const acknowledgedSteerRace = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                projection.messages.some((message) => message.id === steerMessageId) &&
                projection.runs.find((run) => run.id === parentRun.id)?.status === "running" &&
                projection.runs.find((run) => run.id === steerRace.queuedRun.id)?.status ===
                  "cancelled" &&
                projection.subagents.find((task) => task.id === steerRace.task.id)
                  ?.completionDelivery?.state === "acknowledged",
            );
            expect(
              acknowledgedSteerRace.runs.find((run) => run.id === parentRun.id)?.delegatedCompletion
                ?.delivery,
            ).toBeNull();

            const restartRace = yield* queueAutomaticCompletion(
              "restart-race",
              "Complete before a user restarts the parent.",
            );
            const attemptBeforeRestart = (yield* orchestrator.getThreadProjection(
              parentThreadId,
            )).runs.find((run) => run.id === parentRun.id)?.activeAttemptId;
            const restartMessageId = MessageId.make("message:mcp-parent:restart-race:user");
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:mcp-parent:restart-race:user"),
              threadId: parentThreadId,
              messageId: restartMessageId,
              text: "Restart the active parent after receiving the result.",
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "restart_active", targetRunId: parentRun.id },
            });
            const restartedParent = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) => {
                const run = projection.runs.find((candidate) => candidate.id === parentRun.id);
                return (
                  run?.status === "running" &&
                  run.activeAttemptId !== attemptBeforeRestart &&
                  run.rootNodeId !== null
                );
              },
            );
            const currentParentRun = restartedParent.runs.find((run) => run.id === parentRun.id);
            if (currentParentRun?.rootNodeId === null || currentParentRun === undefined) {
              return yield* Effect.die(new Error("Restarted parent run missing."));
            }
            parentRootNodeId = currentParentRun.rootNodeId;
            expect(currentParentRun.delegatedCompletion?.disposition).toBe("open");
            const restartRaceStatus = yield* invoke("task_status", {
              taskId: restartRace.task.id,
            });
            expect(restartRaceStatus.isError).toBe(false);
            yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                projection.messages.some((message) => message.id === restartMessageId) &&
                projection.runs.find((run) => run.id === restartRace.queuedRun.id)?.status ===
                  "cancelled" &&
                projection.subagents.find((task) => task.id === restartRace.task.id)
                  ?.completionDelivery?.state === "acknowledged" &&
                projection.runs.find((run) => run.id === parentRun.id)?.delegatedCompletion
                  ?.disposition === "open",
            );
            yield* Ref.set(continuationOffers, []);

            const capabilitiesTool = server.tools.find(
              ({ tool }) => tool.name === "orchestrator_capabilities",
            );
            expect(capabilitiesTool?.tool.annotations?.readOnlyHint).toBe(true);
            expect(capabilitiesTool?.tool.annotations?.idempotentHint).toBe(true);
            const delegateTool = server.tools.find(({ tool }) => tool.name === "delegate_task");
            expect(delegateTool?.tool.annotations?.destructiveHint).toBe(true);
            expect(delegateTool?.tool.annotations?.openWorldHint).toBe(true);
            const taskStatusTool = server.tools.find(({ tool }) => tool.name === "task_status");
            expect(taskStatusTool?.tool.annotations?.readOnlyHint).toBe(false);
            expect(taskStatusTool?.tool.annotations?.idempotentHint).toBe(true);
            const createThreadsTool = server.tools.find(
              ({ tool }) => tool.name === "create_threads",
            );
            expect(createThreadsTool?.tool.annotations?.destructiveHint).toBe(true);
            const threadListTool = server.tools.find(({ tool }) => tool.name === "t3_thread_list");
            expect(threadListTool?.tool.annotations?.readOnlyHint).toBe(true);
            expect(threadListTool?.tool.annotations?.idempotentHint).toBe(true);
            const threadReadTool = server.tools.find(({ tool }) => tool.name === "t3_thread_read");
            expect(threadReadTool?.tool.annotations?.readOnlyHint).toBe(false);
            expect(threadReadTool?.tool.inputSchema.properties).toHaveProperty("afterPosition");
            expect(threadReadTool?.tool.inputSchema.properties).not.toHaveProperty("cursor");
            const unknownPagingParamError = yield* invoke("t3_thread_read", {
              threadId: parentThreadId,
              cursor: 90,
            }).pipe(Effect.flip);
            expect(unknownPagingParamError.message).toContain('Unknown argument "cursor"');
            const threadUpdateTool = server.tools.find(
              ({ tool }) => tool.name === "t3_thread_update",
            );
            expect(threadUpdateTool?.tool.annotations?.destructiveHint).toBe(true);
            expect(threadUpdateTool?.tool.annotations?.idempotentHint).toBe(false);
            expect(threadUpdateTool?.tool.inputSchema).toMatchObject({
              type: "object",
              properties: {
                action: expect.any(Object),
                title: expect.any(Object),
              },
            });
            const deniedThreadUpdate = yield* invokeAs(
              { ...invocation, capabilities: new Set() },
              "t3_thread_update",
              { action: "rename", title: "Denied title" },
            );
            expect(declaredFailure(deniedThreadUpdate)).toMatchObject({
              _tag: "OrchestratorMcpFailure",
              code: "capability_denied",
            });
            const threadSendTool = server.tools.find(({ tool }) => tool.name === "t3_thread_send");
            expect(threadSendTool?.tool.annotations?.destructiveHint).toBe(true);
            const threadWaitTool = server.tools.find(({ tool }) => tool.name === "t3_thread_wait");
            expect(threadWaitTool?.tool.annotations?.readOnlyHint).toBe(true);
            const threadInterruptTool = server.tools.find(
              ({ tool }) => tool.name === "t3_thread_interrupt",
            );
            expect(threadInterruptTool?.tool.annotations?.destructiveHint).toBe(true);

            const capabilities = yield* invoke("orchestrator_capabilities", {});
            expect(capabilities.isError).toBe(false);
            expect(capabilities.structuredContent).toMatchObject({
              inheritedProviderInstanceId: codexInstanceId,
              inheritedModel: codexModel,
              features: {
                appOwnedSubagents: true,
                asyncPolling: true,
                cancellation: true,
                batchThreadCreation: true,
                threadManagement: true,
                incrementalThreadRead: true,
              },
              providers: expect.arrayContaining([
                expect.objectContaining({
                  providerInstanceId: claudeInstanceId,
                  canRunCrossProviderChildTask: true,
                }),
                expect.objectContaining({
                  providerInstanceId: "opencode",
                  canRunChildTask: false,
                }),
                expect.objectContaining({
                  providerInstanceId: codexInstanceId,
                  models: [
                    expect.objectContaining({
                      id: codexModel,
                      options: [{ id: "reasoning", values: ["low", "medium", "high"] }],
                    }),
                  ],
                }),
              ]),
            });

            const scheduleTool = server.tools.find(({ tool }) => tool.name === "schedule_task");
            expect(scheduleTool?.tool.annotations?.destructiveHint).toBe(true);
            const scheduleCall = yield* invoke("schedule_task", {
              prompt: "wake up in this thread and say hello",
              schedule: { type: "interval", everyMs: 60_000 },
              clientRequestId: "schedule-hello-1",
            });
            expect(scheduleCall.isError).toBe(false);
            expect(scheduleCall.structuredContent).toMatchObject({
              boundThreadId: parentThreadId,
              projectId,
              enabled: true,
              schedule: { type: "interval", everyMs: 60_000 },
              title: "wake up in this thread and say hello",
            });
            const scheduledTaskId = (scheduleCall.structuredContent as { scheduledTaskId: string })
              .scheduledTaskId;
            const storedAfterCreate = yield* Ref.get(scheduledStore);
            expect(storedAfterCreate).toHaveLength(1);
            expect(storedAfterCreate[0]).toMatchObject({
              threadId: parentThreadId,
              projectId,
              createdBy: "agent",
              creationSource: "mcp",
              modelSelection: codexSelection,
            });

            const scheduledListCall = yield* invoke("list_scheduled_tasks", {});
            expect(scheduledListCall.isError).toBe(false);
            expect(scheduledListCall.structuredContent).toMatchObject({
              tasks: [{ scheduledTaskId, boundThreadId: parentThreadId }],
            });

            const scheduledModel = { instanceId: claudeInstanceId, model: claudeModel };
            const scheduledUpdateCall = yield* invoke("schedule_task", {
              scheduledTaskId,
              enabled: false,
              freshSession: true,
              modelSelection: scheduledModel,
            });
            expect(scheduledUpdateCall.isError).toBe(false);
            expect(scheduledUpdateCall.structuredContent).toMatchObject({
              scheduledTaskId,
              enabled: false,
              freshSession: true,
              modelSelection: scheduledModel,
            });
            const unlistedModelCall = yield* invoke("schedule_task", {
              scheduledTaskId,
              modelSelection: { instanceId: claudeInstanceId, model: "claude-unlisted-1" },
            });
            expect(unlistedModelCall.isError).toBe(true);
            expect((yield* Ref.get(scheduledStore))[0]?.modelSelection).toEqual(scheduledModel);
            for (const [requestId, modelSelection, stored] of [
              ["schedule-model-explicit", scheduledModel, scheduledModel],
              ["schedule-model-default", null, projectDefaultSelection],
            ] as const) {
              const created = yield* invoke("schedule_task", {
                prompt: "check the nightly build",
                schedule: { type: "interval", everyMs: 3_600_000 },
                modelSelection,
                clientRequestId: requestId,
              });
              expect(created.isError).toBe(false);
              const { scheduledTaskId: createdId } = created.structuredContent as {
                scheduledTaskId: string;
              };
              expect(
                (yield* Ref.get(scheduledStore)).find((task) => task.id === createdId)
                  ?.modelSelection,
              ).toEqual(stored);
              yield* invoke("delete_scheduled_task", { scheduledTaskId: createdId });
            }

            const scheduledDeleteCall = yield* invoke("delete_scheduled_task", { scheduledTaskId });
            expect(scheduledDeleteCall.isError).toBe(false);
            expect(scheduledDeleteCall.structuredContent).toMatchObject({
              scheduledTaskId,
              deleted: true,
            });
            expect(yield* Ref.get(scheduledStore)).toHaveLength(0);

            // OpenCode 1.15 has emitted this exact nested-object-as-JSON-string
            // shape. Decode it at the MCP boundary rather than failing a task
            // the model otherwise specified correctly.
            const serializedScheduleCall = yield* invoke("schedule_task", {
              prompt: "check for new pull requests",
              schedule: '{"type":"interval","everyMs":3600000}',
              clientRequestId: "schedule-opencode-compat-1",
            });
            expect(serializedScheduleCall.isError).toBe(false);
            expect(serializedScheduleCall.structuredContent).toMatchObject({
              schedule: { type: "interval", everyMs: 3_600_000 },
              boundThreadId: parentThreadId,
            });
            const serializedScheduledTaskId = (
              serializedScheduleCall.structuredContent as { scheduledTaskId: string }
            ).scheduledTaskId;
            yield* invoke("delete_scheduled_task", {
              scheduledTaskId: serializedScheduledTaskId,
            });
            expect(yield* Ref.get(scheduledStore)).toHaveLength(0);

            const secretRequests = yield* SecretRequests.SecretRequests;
            const secretFiber = yield* invoke("request_secret", {
              label: "GitHub webhook secret",
              reason: "Signs release webhooks. Enter the same value in GitHub's webhook settings.",
              placeholder: "Paste the webhook secret",
              clientRequestId: "release-webhook-secret",
            }).pipe(Effect.forkChild);
            const asked = yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
              projection.turnItems.some(
                (item) => item.type === "secret_request" && item.secretStatus === "pending",
              ),
            );
            const card = asked.turnItems.find((item) => item.type === "secret_request");
            if (card?.type !== "secret_request") {
              return yield* Effect.die(new Error("Secret request card missing."));
            }
            expect(card).toMatchObject({
              label: "GitHub webhook secret",
              placeholder: "Paste the webhook secret",
            });
            yield* orchestrator.dispatch({
              type: "secret_request.record",
              commandId: CommandId.make("command:test:secret-request-replay"),
              threadId: parentThreadId,
              runId: card.runId!,
              nodeId: card.nodeId!,
              turnItemId: card.id,
              label: "Something else",
              reason: "A different reason.",
              secretStatus: "pending",
            });
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).turnItems.find(
                (item) => item.id === card.id,
              ),
            ).toMatchObject({ label: "GitHub webhook secret", runId: card.runId });
            expect(
              (yield* orchestrator.getThreadShell(parentThreadId))?.pendingRuntimeRequest,
            ).toMatchObject({ kind: "user_input" });
            expect(threadShellFromProjection(asked).pendingRuntimeRequest).toMatchObject({
              kind: "user_input",
            });
            yield* secretRequests.answer({
              threadId: parentThreadId,
              turnItemId: card.id,
              answer: { type: "save", secret: "github-webhook-secret" },
            });
            const secretCall = yield* Fiber.join(secretFiber);
            expect(secretCall.isError).toBe(false);
            const secretResult = secretCall.structuredContent as {
              status: string;
              secretRef?: string;
            };
            expect(secretResult.status).toBe("saved");
            expect(
              (yield* orchestrator.getThreadShell(parentThreadId))?.pendingRuntimeRequest ?? null,
            ).toBeNull();
            expect(secretResult.secretRef).toMatch(/^secret-ref:[0-9a-f]{32}$/);
            const received = [
              ...secretCall.content.map((part) => ("text" in part ? part.text : "")),
              ...Object.values(secretResult),
            ];
            expect(received.some((value) => value.includes("github-webhook-secret"))).toBe(false);

            const retried = yield* invoke("request_secret", {
              label: "GitHub webhook secret",
              reason: "Signs release webhooks. Enter the same value in GitHub's webhook settings.",
              clientRequestId: "release-webhook-secret",
            });
            expect(retried.structuredContent).toEqual(secretResult);
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).turnItems.filter(
                (item) => item.type === "secret_request",
              ),
            ).toHaveLength(1);

            expect(
              yield* secretRequests.consume({
                ref: secretResult.secretRef as never,
                projectId,
              }),
            ).toBe("github-webhook-secret");
            const reused = yield* secretRequests
              .consume({ ref: secretResult.secretRef as never, projectId })
              .pipe(Effect.flip);
            expect(reused.message).toContain("already used");

            // One the agent already has gets a ref too, without a card.
            const pasted = yield* invoke("request_secret", {
              label: "Task server secret",
              reason: "For the task server entry.",
              value: "pasted-secret",
              delivery: "secretRef",
            });
            const pastedRef = (pasted.structuredContent as { secretRef: string }).secretRef;
            expect(pasted.structuredContent).toEqual({ status: "saved", secretRef: pastedRef });
            expect(yield* secretRequests.consume({ ref: pastedRef as never, projectId })).toBe(
              "pasted-secret",
            );
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).turnItems.filter(
                (item) => item.type === "secret_request",
              ),
            ).toHaveLength(1);

            const delegatedOptions = [
              { id: "effort", value: "max" },
              { id: "fastMode", value: true },
            ];
            const delegatedCall = yield* invoke("delegate_task", {
              task: delegatedPrompt,
              target: {
                providerInstanceId: claudeInstanceId,
                model: claudeModel,
                options: { effort: "max", fastMode: true },
              },
              mode: "wait",
              timeoutMs: 10_000,
              clientRequestId: "delegate-claude-1",
            });
            expect(delegatedCall.isError).toBe(false);
            const delegated = yield* decodeDelegateTaskResult(delegatedCall.structuredContent).pipe(
              Effect.orDie,
            );
            const delegatedSource = yield* orchestrator.getThreadProjection(
              delegated.childThreadId,
            );
            expect(delegatedSource.messages[0]).toMatchObject({
              senderThreadId: parentThreadId,
            });
            expect(
              delegatedSource.turnItems.find((item) => item.type === "user_message"),
            ).toMatchObject({
              senderThreadId: parentThreadId,
            });
            expect(delegated.status).toBe("completed");
            expect(delegated.summary).toBe(delegatedResult);
            expect(delegated.providerInstanceId).toBe(claudeInstanceId);
            expect(delegated.options).toEqual(delegatedOptions);

            const completedParent = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                projection.subagents.some(
                  (task) =>
                    task.id === delegated.taskId &&
                    task.status === "completed" &&
                    task.result === delegatedResult,
                ) &&
                projection.contextTransfers.some(
                  (transfer) =>
                    transfer.type === "subagent_result" &&
                    transfer.sourceThreadId === delegated.childThreadId,
                ),
            );
            const completedTask = completedParent.subagents.find(
              (task) => task.id === delegated.taskId,
            );
            expect(completedTask).toMatchObject({
              origin: "app_owned",
              createdBy: "agent",
              childThreadId: delegated.childThreadId,
              status: "completed",
              result: delegatedResult,
            });
            const child = yield* orchestrator.getThreadProjection(delegated.childThreadId);
            expect(child.thread.lineage).toEqual({
              parentThreadId,
              relationshipToParent: "subagent",
              rootThreadId: parentThreadId,
            });
            expect(child.thread).toMatchObject({
              createdBy: "agent",
              creationSource: "mcp",
            });
            expect(child.thread.modelSelection).toEqual({
              ...claudeSelection,
              options: delegatedOptions,
            });
            expect(
              child.messages
                .filter((message) => message.role === "user")
                .map((message) => message.text),
            ).toEqual([delegatedPrompt]);
            expect(
              child.contextTransfers.some(
                (transfer) =>
                  transfer.type === "subagent_spawn" && transfer.sourceThreadId === parentThreadId,
              ),
            ).toBe(true);
            const capturedAfterDelegate = yield* Ref.get(capturedTurns);
            expect(
              capturedAfterDelegate.filter((turn) => turn.threadId === delegated.childThreadId),
            ).toEqual([
              {
                instanceId: claudeInstanceId,
                threadId: delegated.childThreadId,
                text: mcpPrompt(parentThreadId, delegatedPrompt),
                modelSelection: { ...claudeSelection, options: delegatedOptions },
              },
            ]);
            expect(
              capturedAfterDelegate.some(
                (turn) =>
                  turn.threadId === delegated.childThreadId && turn.text.includes(parentPrompt),
              ),
            ).toBe(false);

            const delegatedStatusCall = yield* invoke("task_status", {
              taskId: delegated.taskId,
            });
            const delegatedStatus = yield* decodeDelegateTaskResult(
              delegatedStatusCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(delegatedStatus).toMatchObject({
              childRunId: delegated.childRunId,
              status: "completed",
              hasPendingChildRuns: false,
              latestTerminalRunId: delegated.childRunId,
              latestTerminalStatus: "completed",
              latestTerminalSummary: null,
              latestTerminalResultContextTransferId: null,
            });
            expect(delegatedStatus.resultContextTransferId).not.toBeNull();

            yield* expectOffersToStay(0);

            const childFollowupCall = yield* invoke("t3_thread_send", {
              threadId: delegated.childThreadId,
              message: "Confirm the delegated API boundary remains inspected.",
              clientRequestId: "delegated-child-followup-1",
            });
            const childFollowup = yield* decodeThreadSendResult(
              childFollowupCall.structuredContent,
            ).pipe(Effect.orDie);
            const childFollowupWaitCall = yield* invoke("t3_thread_wait", {
              threadId: delegated.childThreadId,
              runId: childFollowup.runId,
              timeoutMs: 10_000,
            });
            const childFollowupWait = yield* decodeThreadWaitResult(
              childFollowupWaitCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(childFollowupWait).toMatchObject({
              runId: childFollowup.runId,
              status: "completed",
              timedOut: false,
            });
            const delegatedStatusAfterFollowupCall = yield* invoke("task_status", {
              taskId: delegated.taskId,
            });
            const delegatedStatusAfterFollowup = yield* decodeDelegateTaskResult(
              delegatedStatusAfterFollowupCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(delegatedStatusAfterFollowup).toMatchObject({
              childRunId: delegated.childRunId,
              status: "completed",
              summary: delegatedResult,
              hasPendingChildRuns: false,
              latestTerminalRunId: childFollowup.runId,
              latestTerminalStatus: "completed",
            });
            expect(delegatedStatusAfterFollowup.latestTerminalSummary).not.toBeNull();

            const activeChildFollowupCall = yield* invoke("t3_thread_send", {
              threadId: delegated.childThreadId,
              message: cancellationPrompt,
              clientRequestId: "delegated-child-active-followup-1",
            });
            const activeChildFollowup = yield* decodeThreadSendResult(
              activeChildFollowupCall.structuredContent,
            ).pipe(Effect.orDie);
            const activeChildProjection = yield* waitForProjection(
              orchestrator,
              delegated.childThreadId,
              (projection) =>
                projection.runs.some(
                  (run) => run.id === activeChildFollowup.runId && run.status === "running",
                ),
            );
            expect(
              activeChildProjection.runs.find((run) => run.id === activeChildFollowup.runId)
                ?.nowDelivery,
            ).toBe(true);
            const delegatedStatusDuringFollowupCall = yield* invoke("task_status", {
              taskId: delegated.taskId,
            });
            const delegatedStatusDuringFollowup = yield* decodeDelegateTaskResult(
              delegatedStatusDuringFollowupCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(delegatedStatusDuringFollowup).toMatchObject({
              childRunId: delegated.childRunId,
              status: "completed",
              summary: delegatedResult,
              hasPendingChildRuns: true,
              latestTerminalRunId: childFollowup.runId,
              latestTerminalStatus: "completed",
            });
            const queuedFollowupCall = yield* invoke("t3_thread_send", {
              threadId: delegated.childThreadId,
              message: "This queued follow-up must be cancelled without running.",
              mode: "queue",
              clientRequestId: "delegated-child-queued-followup",
            });
            const queuedFollowup = yield* decodeThreadSendResult(
              queuedFollowupCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(queuedFollowup).toMatchObject({ status: "queued", taskId: expect.any(String) });
            // A stale run-bound request cannot reach either successor. The deliberate
            // unscoped Stop below still owns the entire child thread.
            for (const threadId of [delegated.childThreadId, ThreadId.make("missing-owner")]) {
              const denied = yield* invokeAs(
                {
                  ...invocation,
                  thread: { ...invocation.thread!, threadId },
                },
                "task_cancel",
                {
                  taskId: activeChildFollowup.taskId,
                  expectedRunId: activeChildFollowup.runId,
                },
              );
              expect(denied.isError).toBe(true);
            }
            for (const expectedRunId of [activeChildFollowup.runId, queuedFollowup.runId]) {
              expect(
                (yield* invoke("task_cancel", { taskId: delegated.taskId, expectedRunId })).isError,
              ).toBe(true);
            }
            for (let attempt = 0; attempt < 2; attempt++) {
              const stale = yield* invoke("task_cancel", {
                taskId: delegated.taskId,
                expectedRunId: delegated.childRunId,
              });
              expect(stale.structuredContent, JSON.stringify(stale.content)).toEqual({
                taskId: delegated.taskId,
                runId: delegated.childRunId,
                status: "completed",
              });
            }
            const survivors = (yield* orchestrator.getThreadProjection(delegated.childThreadId))
              .runs;
            expect(survivors.find((run) => run.id === activeChildFollowup.runId)?.status).toBe(
              "running",
            );
            expect(survivors.find((run) => run.id === queuedFollowup.runId)?.status).toBe("queued");
            const completedTaskCancelCall = yield* invoke("task_cancel", {
              taskId: delegated.taskId,
              reason: "Stop the child's later work too.",
              clientRequestId: "cancel-completed-delegated-task-1",
            });
            const completedTaskCancel = yield* decodeTaskCancelResult(
              completedTaskCancelCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(completedTaskCancel).toEqual({
              taskId: delegated.taskId,
              status: "completed",
            });
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === delegated.taskId,
              ),
            ).toMatchObject({
              result: delegatedResult,
              completionDelivery: { state: "acknowledged" },
            });
            yield* waitForProjection(orchestrator, delegated.childThreadId, (projection) =>
              projection.runs.some(
                (run) => run.id === activeChildFollowup.runId && run.status === "interrupted",
              ),
            );
            const delegatedStatusAfterCancelCall = yield* invoke("task_status", {
              taskId: delegated.taskId,
            });
            const delegatedStatusAfterCancel = yield* decodeDelegateTaskResult(
              delegatedStatusAfterCancelCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(delegatedStatusAfterCancel).toMatchObject({
              childRunId: delegated.childRunId,
              status: "completed",
              summary: delegatedResult,
              hasPendingChildRuns: false,
              latestTerminalRunId: activeChildFollowup.runId,
              latestTerminalStatus: "interrupted",
            });

            // The completed task's cancellation also removes follow-ups queued by its owner.
            expect(
              (yield* orchestrator.getThreadProjection(delegated.childThreadId)).runs.find(
                (run) => run.id === queuedFollowup.runId,
              ),
            ).toMatchObject({ status: "cancelled", startedAt: null });
            const parentAfterQueuedCancel = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                projection.subagents.some(
                  (task) => task.id === queuedFollowup.taskId && task.status === "cancelled",
                ),
            );
            expect(childFollowup.taskId).toBeDefined();
            expect(activeChildFollowup.taskId).toBeDefined();
            expect(
              parentAfterQueuedCancel.subagents.find((task) => task.id === queuedFollowup.taskId),
            ).toMatchObject({
              result: expect.stringContaining("The child never read this message"),
            });
            // Recovery can retry the open cohort while task_status observes it.
            const followupOffers = yield* waitForContinuationOffers(1, true);
            expect(followupOffers[0]).toMatchObject({
              threadId: parentThreadId,
              providerThreadId: parentRun.providerThreadId,
              delivery: "message_text",
              delegatedCompletion: {
                parentRunId: parentRun.id,
                generation: expect.any(Number),
                messageId: expect.any(String),
              },
            });
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).runs.find(
                (run) => run.id === parentRun.id,
              )?.delegatedCompletion?.delivery,
            ).toMatchObject({
              generation: followupOffers[0]?.delegatedCompletion?.generation,
              messageId: followupOffers[0]?.delegatedCompletion?.messageId,
              taskIds: expect.arrayContaining([
                childFollowup.taskId,
                activeChildFollowup.taskId,
                queuedFollowup.taskId,
              ]),
            });
            yield* expectDeliveryReservationsToStay(1);
            yield* invoke("task_status", { taskId: childFollowup.taskId });
            yield* invoke("task_status", { taskId: activeChildFollowup.taskId });
            const queuedFollowupStatusCall = yield* invoke("task_status", {
              taskId: queuedFollowup.taskId,
            });
            const queuedFollowupStatus = yield* decodeDelegateTaskResult(
              queuedFollowupStatusCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(queuedFollowupStatus).toMatchObject({
              status: "cancelled",
              summary: expect.stringContaining("The child never read this message"),
            });
            yield* Ref.set(continuationOffers, []);

            // A send into a child run the server started has no task to join.
            // It gets its own task only when it starts a new attempt; a steer
            // into the running attempt leaves no run that could settle one.
            const childSteerText = "Include the parent's latest guidance before finishing.";
            const steerIntoUntaskedChildRun = (
              target: { readonly providerInstanceId: ProviderInstanceId; readonly model: string },
              name: string,
            ) =>
              Effect.gen(function* () {
                const delegateCall = yield* invoke("delegate_task", {
                  task: "Inspect the steering boundary and return the result.",
                  target,
                  mode: "wait",
                  timeoutMs: 10_000,
                  clientRequestId: `${name}-delegate`,
                });
                const child = yield* decodeDelegateTaskResult(delegateCall.structuredContent).pipe(
                  Effect.orDie,
                );
                expect(child.status).toBe("completed");
                const messageId = MessageId.make(`message:mcp-child:${name}`);
                yield* orchestrator.dispatch({
                  type: "message.dispatch",
                  createdBy: "agent",
                  creationSource: "server",
                  commandId: CommandId.make(`command:mcp-child:${name}`),
                  threadId: child.childThreadId,
                  messageId,
                  text: cancellationPrompt,
                  attachments: [],
                  modelSelection: { instanceId: target.providerInstanceId, model: target.model },
                  dispatchMode: { type: "start_immediately" },
                });
                const running = yield* waitForProjection(
                  orchestrator,
                  child.childThreadId,
                  (projection) => {
                    const run = projection.runs.find((row) => row.userMessageId === messageId);
                    return (
                      run?.status === "running" &&
                      projection.providerTurns.some(
                        (turn) => turn.nodeId === run.rootNodeId && turn.status === "running",
                      )
                    );
                  },
                );
                const run = running.runs.find((row) => row.userMessageId === messageId)!;
                expect(run.delegatedTaskId).toBeUndefined();
                if (target.providerInstanceId === safeSteeringInstanceId) {
                  const management = yield* ThreadManagementService.ThreadManagementService;
                  const scheduled = yield* management.sendToThread({
                    projectId,
                    threadId: child.childThreadId,
                    commandId: CommandId.make("command:scheduled-resume"),
                    messageId: MessageId.make("message:scheduled-resume"),
                    scheduledTaskId: ScheduledTaskId.make("scheduled:resume"),
                    createdBy: "agent",
                    creationSource: "mcp",
                    text: "scheduled resume",
                    attachments: [],
                    mode: "auto",
                    modelSelection: codexSelection,
                  });
                  expect(scheduled.run.status).toBe("queued");
                  expect(scheduled.run.nowDelivery).toBeUndefined();
                }
                const sendCall = yield* invoke("t3_thread_send", {
                  threadId: child.childThreadId,
                  message: childSteerText,
                  mode: "steer",
                  clientRequestId: `${name}-steer`,
                });
                const sent = yield* decodeThreadSendResult(sendCall.structuredContent).pipe(
                  Effect.orDie,
                );
                expect(sent).toMatchObject({ runId: run.id, delivery: "steered" });
                return { child, sent };
              });
            const waitForChildRun = (
              childThreadId: ThreadId,
              runId: string,
              status: "completed" | "interrupted",
            ) =>
              waitForProjection(orchestrator, childThreadId, (projection) =>
                projection.runs.some((run) => run.id === runId && run.status === status),
              );

            // Safe native steering joins the running turn without creating a task.
            const steerReceived = yield* Deferred.make<void>();
            const expectedChildSteer = mcpPrompt(parentThreadId, childSteerText);
            steerReceivedGates.set(expectedChildSteer, steerReceived);
            const steeredSend = yield* steerIntoUntaskedChildRun(
              { providerInstanceId: safeSteeringInstanceId, model: codexModel },
              "steer-untasked-run",
            );
            // A steer that misses the turn is sent again as its own run, so
            // end the turn only once the steer reached it.
            yield* Deferred.await(steerReceived);
            steerReceivedGates.delete(expectedChildSteer);
            const queuedCall = yield* invoke("t3_thread_send", {
              threadId: steeredSend.child.childThreadId,
              message: "Promote this guidance.",
              mode: "queue",
            });
            const guidance = yield* decodeThreadSendResult(queuedCall.structuredContent).pipe(
              Effect.orDie,
            );
            expect(guidance).toMatchObject({ status: "queued", taskId: expect.any(String) });
            const promote = {
              type: "queued-message.promote-to-steer" as const,
              commandId: CommandId.make("command:promote-guidance"),
              threadId: steeredSend.child.childThreadId,
              queuedRunId: guidance.runId,
              targetRunId: steeredSend.sent.runId,
            };
            yield* orchestrator.dispatch(promote);
            yield* orchestrator.dispatch(promote);
            const promotionSummary = `Promotion completed. The message moved to run ${steeredSend.sent.runId} as a steer. Whether the child read it is unknown. The target run's result is separate.`;
            const readPromotion = Effect.gen(function* () {
              const response = yield* invoke("task_status", { taskId: guidance.taskId });
              expect(response.structuredContent).toMatchObject({
                status: "completed",
                childRunId: guidance.runId,
                summary: promotionSummary,
                latestTerminalSummary: null,
              });
            });
            yield* readPromotion;
            yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
              projection.subagents.some(
                (task) =>
                  task.id === guidance.taskId &&
                  task.status === "completed" &&
                  task.result === promotionSummary,
              ),
            );
            yield* invoke("t3_thread_interrupt", {
              threadId: steeredSend.child.childThreadId,
              runId: steeredSend.sent.runId,
              clientRequestId: "steer-untasked-run-interrupt",
            });
            yield* waitForChildRun(
              steeredSend.child.childThreadId,
              steeredSend.sent.runId,
              "interrupted",
            );
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.filter(
                (task) =>
                  task.origin === "app_owned" &&
                  task.childThreadId === steeredSend.child.childThreadId &&
                  task.status === "running",
              ),
            ).toEqual([]);
            yield* readPromotion;
            expect(steeredSend.sent.taskId).toBeUndefined();

            // This Codex session has active steering off, so the send restarts the
            // turn as a new attempt that owns the follow-up task and settles it.
            const restarted = yield* steerIntoUntaskedChildRun(
              { providerInstanceId: codexInstanceId, model: codexModel },
              "restart-untasked-run",
            );
            const restartedTaskId = restarted.sent.taskId;
            expect(restartedTaskId).toBeDefined();
            yield* waitForChildRun(
              restarted.child.childThreadId,
              restarted.sent.runId,
              "completed",
            );
            yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
              projection.subagents.some(
                (task) => task.id === restartedTaskId && task.status === "completed",
              ),
            );
            expect(
              (yield* orchestrator.getThreadProjection(restarted.child.childThreadId)).runs.find(
                (run) => run.id === restarted.sent.runId,
              )?.delegatedTaskId,
            ).toBe(restartedTaskId);
            yield* invoke("task_status", { taskId: steeredSend.child.taskId });
            yield* invoke("task_status", { taskId: restarted.child.taskId });
            yield* invoke("task_status", { taskId: restartedTaskId });
            const exactChild = yield* decodeDelegateTaskResult(
              (yield* invoke("delegate_task", {
                task: cancellationPrompt,
                target: { providerInstanceId: codexInstanceId, model: codexModel },
                mode: "async",
                clientRequestId: "exact-cancel",
              })).structuredContent,
            ).pipe(Effect.orDie);
            yield* waitForProjection(orchestrator, exactChild.childThreadId, (projection) =>
              projection.providerTurns.some((turn) => turn.status === "running"),
            );
            // Until the task has a result, its parent's follow-up continues it and gets no task ID.
            const [continuation, absorbed] = yield* Effect.forEach(
              ["Queued while the task runs", "Queued behind it"],
              (message) =>
                invoke("t3_thread_send", {
                  threadId: exactChild.childThreadId,
                  message,
                  mode: "queue",
                }).pipe(
                  Effect.flatMap((sent) => decodeThreadSendResult(sent.structuredContent)),
                  Effect.orDie,
                ),
            );
            expect(continuation!.taskId).toBeUndefined();
            const userMessageId = MessageId.make("message:user-in-exact-child");
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("user-in-exact-child"),
              threadId: exactChild.childThreadId,
              messageId: userMessageId,
              text: "A person's own request",
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "user",
              creationSource: "web",
            });
            const queuedChild = yield* orchestrator.getThreadProjection(exactChild.childThreadId);
            const userRun = queuedChild.runs.find((run) => run.userMessageId === userMessageId)!;
            const continuationRun = queuedChild.runs.find((run) => run.id === continuation!.runId)!;
            const absorbedMessage = queuedChild.messages.find(
              (message) => message.runId === absorbed!.runId,
            )!;
            const store = Effect.fnUntraced(function* (
              step: string,
              runs: ReadonlyArray<typeof userRun>,
              absorbedInto: typeof absorbedMessage.runId,
            ) {
              const scope = { threadId: exactChild.childThreadId, occurredAt: yield* DateTime.now };
              yield* (yield* EventSink.EventSinkV2).write({
                events: [
                  {
                    ...scope,
                    id: EventId.make(`event:exact-cancel:${step}`),
                    type: "message.updated",
                    payload: { ...absorbedMessage, runId: absorbedInto },
                  },
                  ...runs.map((run) => ({
                    ...scope,
                    id: EventId.make(`event:exact-cancel:${step}:${run.id}`),
                    type: "run.updated" as const,
                    runId: run.id,
                    payload: run,
                  })),
                ],
              });
            });
            const expectRefused = (runId: string) =>
              invoke("task_cancel", { taskId: exactChild.taskId, expectedRunId: runId }).pipe(
                Effect.map((refused) => expect(refused.isError, runId).toBe(true)),
              );
            yield* expectRefused(userRun.id);
            // The owner's steer restarted the person's turn, which makes it that run's prompt.
            yield* store(
              "restarted",
              [{ ...userRun, userMessageId: absorbedMessage.id }],
              userRun.id,
            );
            yield* expectRefused(userRun.id);
            // The continuation's turn took the message behind it, which leaves that run empty.
            const shared = { ...continuationRun, queuedReportMessageIds: [absorbedMessage.id] };
            yield* store("shared", [userRun, shared], continuationRun.id);
            yield* expectRefused(continuationRun.id);
            yield* expectRefused(absorbed!.runId);
            yield* store("restored", [continuationRun], absorbedMessage.runId);
            for (const status of ["cancel_requested", "cancelled"]) {
              const cancelled = yield* invoke("task_cancel", {
                taskId: exactChild.taskId,
                expectedRunId: continuationRun.id,
              });
              expect(cancelled.structuredContent, JSON.stringify(cancelled.content)).toMatchObject({
                runId: continuationRun.id,
                status,
              });
            }
            const { runs: runsAfterCancel } = yield* orchestrator.getThreadProjection(
              exactChild.childThreadId,
            );
            expect(runsAfterCancel.map((run) => run.status)).toEqual([
              "running",
              "cancelled",
              "queued",
              "queued",
            ]);
            const openTask = (yield* orchestrator.getThreadProjection(
              parentThreadId,
            )).subagents.find((task) => task.id === exactChild.taskId);
            expect(openTask?.status).toBe("running");
            expect(openTask?.completionDelivery?.state).not.toBe("disposed");
            for (const runId of [userRun.id, absorbedMessage.runId!]) {
              yield* orchestrator.dispatch({
                type: "queued-run.cancel",
                commandId: CommandId.make(`remove:${runId}`),
                threadId: exactChild.childThreadId,
                runId,
              });
            }
            const activeCancel = {
              taskId: exactChild.taskId,
              expectedRunId: exactChild.childRunId,
            };
            expect((yield* invoke("task_cancel", activeCancel)).structuredContent).toMatchObject({
              runId: exactChild.childRunId,
              status: "cancel_requested",
            });
            yield* waitForProjection(orchestrator, exactChild.childThreadId, (projection) =>
              projection.runs.some(
                (run) => run.id === exactChild.childRunId && run.status === "interrupted",
              ),
            );
            expect((yield* invoke("task_cancel", activeCancel)).structuredContent).toMatchObject({
              runId: exactChild.childRunId,
              status: "interrupted",
            });
            yield* invoke("task_status", { taskId: exactChild.taskId });
            const next = yield* decodeThreadSendResult(
              (yield* invoke("t3_thread_send", {
                threadId: exactChild.childThreadId,
                message: cancellationPrompt,
              })).structuredContent,
            ).pipe(Effect.orDie);
            yield* waitForProjection(orchestrator, exactChild.childThreadId, (projection) =>
              projection.runs.some((run) => run.id === next.runId && run.status === "running"),
            );
            const queued = yield* decodeThreadSendResult(
              (yield* invoke("t3_thread_send", {
                threadId: exactChild.childThreadId,
                message: "Queued run to cancel",
                mode: "queue",
              })).structuredContent,
            ).pipe(Effect.orDie);
            const queuedCancel = { taskId: queued.taskId, expectedRunId: queued.runId };
            expect((yield* invoke("task_cancel", queuedCancel)).structuredContent).toMatchObject({
              runId: queued.runId,
              status: "cancel_requested",
            });
            expect((yield* invoke("task_cancel", queuedCancel)).structuredContent).toMatchObject({
              runId: queued.runId,
              status: "cancelled",
            });
            yield* invoke("task_status", { taskId: queued.taskId });
            // The running turn takes in another agent's follow-up, so it is no longer only its
            // owner's to stop, and the follow-up has no turn of its own to stop.
            const otherMessageId = MessageId.make("message:other-in-exact-child");
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("other-in-exact-child"),
              threadId: exactChild.childThreadId,
              messageId: otherMessageId,
              text: "Another agent's request",
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "agent",
              creationSource: "mcp",
              senderThreadId: ThreadId.make("thread:other-agent"),
            });
            const withOther = yield* orchestrator.getThreadProjection(exactChild.childThreadId);
            const otherRun = withOther.runs.find((run) => run.userMessageId === otherMessageId)!;
            const otherMessage = withOther.messages.find((row) => row.id === otherMessageId)!;
            const joinedAt = {
              threadId: exactChild.childThreadId,
              occurredAt: yield* DateTime.now,
            };
            const nextRun = withOther.runs.find((run) => run.id === next.runId)!;
            const joinedSink = yield* EventSink.EventSinkV2;
            const promotedRun = {
              ...otherRun,
              status: "cancelled" as const,
              completedAt: joinedAt.occurredAt,
            };
            const storeJoinedRun = (step: string, run: typeof nextRun) =>
              joinedSink.write({
                events: [
                  {
                    ...joinedAt,
                    id: EventId.make(`event:exact-cancel:${step}`),
                    type: "run.updated",
                    runId: run.id,
                    payload: run,
                  },
                ],
              });
            yield* joinedSink.write({
              events: [
                {
                  ...joinedAt,
                  id: EventId.make("event:exact-cancel:other-message"),
                  type: "message.updated",
                  payload: { ...otherMessage, runId: next.runId },
                },
              ],
            });
            const cancelNext = { taskId: next.taskId, expectedRunId: next.runId };
            yield* storeJoinedRun("other-joined", { ...promotedRun, joinedRunId: next.runId });
            expect((yield* invoke("task_cancel", cancelNext)).isError).toBe(true);
            expect(
              (yield* invoke("task_cancel", {
                taskId: otherRun.delegatedTaskId,
                expectedRunId: otherRun.id,
              })).isError,
            ).toBe(true);
            // A wake of the shared turn also works for the follow-up that has no result yet.
            const wakeRun = {
              ...nextRun,
              id: RunId.make("run:shared-turn-wake"),
              ordinal: 9_000,
              userMessageId: MessageId.make("message:shared-turn-wake"),
            };
            yield* storeJoinedRun("wake", wakeRun);
            expect(
              (yield* invoke("task_cancel", { taskId: next.taskId, expectedRunId: wakeRun.id }))
                .isError,
            ).toBe(true);
            yield* storeJoinedRun("wake-undone", {
              ...wakeRun,
              status: "rolled_back",
              completedAt: joinedAt.occurredAt,
            });
            const joinedApproval: OrchestrationV2RuntimeRequest = {
              id: RuntimeRequestId.make("request:joined-approval"),
              nodeId: nextRun.rootNodeId!,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: {
                type: "live",
                providerSessionId: withOther.providerSessions[0]!.id,
              },
              createdAt: joinedAt.occurredAt,
              resolvedAt: null,
            };
            const storeJoinedApproval = (status: "pending" | "resolved") =>
              joinedSink.write({
                events: [
                  {
                    ...joinedAt,
                    id: EventId.make(`event:joined-approval:${status}`),
                    type: "runtime-request.updated",
                    payload: { ...joinedApproval, status },
                  },
                ],
              });
            yield* storeJoinedApproval("pending");
            expect(
              (yield* invoke("task_status", { taskId: otherRun.delegatedTaskId }))
                .structuredContent,
            ).toMatchObject({
              status: "running",
              summary: null,
              pendingApproval: { requestId: joinedApproval.id, runId: next.runId },
            });
            yield* storeJoinedApproval("resolved");
            const storeAnswer = (runId: RunId, ordinal: number, text: string) =>
              joinedSink.write({
                events: [
                  {
                    ...joinedAt,
                    id: EventId.make(`event:answer:${runId}`),
                    type: "turn-item.updated",
                    runId,
                    payload: {
                      id: TurnItemId.make(`item:answer:${runId}`),
                      threadId: exactChild.childThreadId,
                      runId,
                      nodeId: nextRun.rootNodeId,
                      providerThreadId: nextRun.providerThreadId,
                      providerTurnId: null,
                      nativeItemRef: null,
                      parentItemId: null,
                      ordinal,
                      status: "completed",
                      title: null,
                      startedAt: joinedAt.occurredAt,
                      completedAt: joinedAt.occurredAt,
                      updatedAt: joinedAt.occurredAt,
                      type: "assistant_message",
                      messageId: MessageId.make(`message:answer:${runId}`),
                      text,
                      streaming: false,
                    },
                  },
                ],
              });
            yield* storeAnswer(next.runId, 900, "Checked half of it.");
            yield* invoke("task_cancel", { taskId: next.taskId });
            yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
              projection.subagents.some(
                (task) => task.id === otherRun.delegatedTaskId && task.status === "interrupted",
              ),
            );
            // Reading the shared turn acknowledges the joined message's result too. Reading only
            // a later wake's answer does not.
            const deliveryAfterReading = Effect.fnUntraced(function* (limit: number) {
              const page = yield* invoke("t3_thread_read", {
                threadId: exactChild.childThreadId,
                view: "activity",
                limit,
              });
              const { subagents } = yield* orchestrator.getThreadProjection(parentThreadId);
              return {
                page: JSON.stringify(page.structuredContent),
                state: subagents.find((task) => task.id === otherRun.delegatedTaskId)
                  ?.completionDelivery?.state,
              };
            });
            yield* storeJoinedRun("wake-ended", {
              ...wakeRun,
              status: "completed",
              completedAt: DateTime.add(yield* DateTime.now, { hours: 1 }),
            });
            yield* storeAnswer(wakeRun.id, 9_000_000, "The wake's unrelated answer.");
            const unrelated = yield* deliveryAfterReading(1);
            expect(unrelated.page).toContain("The wake's unrelated answer.");
            expect(unrelated.page).not.toContain("Checked half of it.");
            expect(unrelated.state).toBe("claimed");
            expect((yield* deliveryAfterReading(50)).state).toBe("acknowledged");
            // A message promoted into the turn has no link from its own run, and Send now makes it
            // the turn's prompt. The turn is still not only its owner's.
            yield* storeJoinedRun("other-promoted", promotedRun);
            expect((yield* invoke("task_cancel", cancelNext)).isError).toBe(true);
            const { runs: endedRuns } = yield* orchestrator.getThreadProjection(
              exactChild.childThreadId,
            );
            yield* storeJoinedRun("next-restarted", {
              ...endedRuns.find((run) => run.id === next.runId)!,
              userMessageId: otherMessageId,
            });
            expect((yield* invoke("task_cancel", cancelNext)).isError).toBe(true);
            yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
            yield* Ref.set(continuationOffers, []);

            const repeatedDelegatedCall = yield* invoke("delegate_task", {
              task: delegatedPrompt,
              target: {
                providerInstanceId: claudeInstanceId,
                model: claudeModel,
              },
              mode: "async",
              clientRequestId: "delegate-claude-1",
            });
            const repeatedDelegated = yield* decodeDelegateTaskResult(
              repeatedDelegatedCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(repeatedDelegated.taskId).toBe(delegated.taskId);
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.filter(
                (task) => task.id === delegated.taskId,
              ),
            ).toHaveLength(1);

            const rejectedOptionsCall = yield* invoke("delegate_task", {
              task: cancellationPrompt,
              target: {
                providerInstanceId: codexInstanceId,
                model: codexModel,
                options: { reasoning: "extreme" },
              },
              mode: "async",
              clientRequestId: "delegate-rejected-options-1",
            });
            expect(declaredFailure(rejectedOptionsCall)).toMatchObject({
              _tag: "OrchestratorMcpFailure",
              code: "invalid_request",
              message: expect.stringContaining("rejected options"),
            });

            const duplicateOptionsCall = yield* invoke("delegate_task", {
              task: cancellationPrompt,
              target: {
                providerInstanceId: codexInstanceId,
                model: codexModel,
                options: [
                  { id: "reasoning", value: "low" },
                  { id: "reasoning", value: "high" },
                ],
              },
              mode: "async",
              clientRequestId: "delegate-duplicate-options-1",
            });
            expect(declaredFailure(duplicateOptionsCall)).toMatchObject({
              _tag: "OrchestratorMcpFailure",
              code: "invalid_request",
              message: expect.stringContaining("more than once"),
            });

            const cancellableCall = yield* invoke("delegate_task", {
              task: cancellationPrompt,
              target: {
                providerInstanceId: codexInstanceId,
                model: codexModel,
                options: { reasoning: "low" },
              },
              mode: "async",
              clientRequestId: "delegate-cancel-1",
            });
            const cancellable = yield* decodeDelegateTaskResult(
              cancellableCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(["starting", "running"]).toContain(cancellable.status);
            expect(cancellable.hasPendingChildRuns).toBe(false);
            yield* waitForProjection(orchestrator, cancellable.childThreadId, (projection) =>
              projection.providerTurns.some((turn) => turn.status === "running"),
            );
            const statusWhileOriginalRunningCall = yield* invoke("task_status", {
              taskId: cancellable.taskId,
            });
            const statusWhileOriginalRunning = yield* decodeDelegateTaskResult(
              statusWhileOriginalRunningCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(statusWhileOriginalRunning).toMatchObject({
              childRunId: cancellable.childRunId,
              status: "running",
              hasPendingChildRuns: false,
              latestTerminalRunId: null,
              latestTerminalStatus: null,
            });
            const optionedChild = yield* orchestrator.getThreadProjection(
              cancellable.childThreadId,
            );
            expect(optionedChild.thread.modelSelection).toEqual({
              instanceId: codexInstanceId,
              model: codexModel,
              options: [{ id: "reasoning", value: "low" }],
            });
            const cancelCall = yield* invoke("task_cancel", {
              taskId: cancellable.taskId,
              reason: "Parent no longer needs this work.",
              clientRequestId: "cancel-1",
            });
            const cancelResult = yield* decodeTaskCancelResult(cancelCall.structuredContent).pipe(
              Effect.orDie,
            );
            expect(cancelResult.status).toBe("cancel_requested");
            yield* waitForProjection(orchestrator, cancellable.childThreadId, (projection) =>
              projection.runs.some((run) => run.status === "interrupted"),
            );
            const cancelledStatusCall = yield* invoke("task_status", {
              taskId: cancellable.taskId,
            });
            const cancelledStatus = yield* decodeDelegateTaskResult(
              cancelledStatusCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(cancelledStatus.status).toBe("interrupted");

            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === cancellable.taskId,
              )?.completionDelivery,
            ).toMatchObject({ state: "disposed" });
            yield* expectOffersToStay(0);

            const createInput = {
              clientRequestId: "create-thread-batch-1",
              threads: [
                {
                  title: "Inherited empty thread",
                },
                {
                  title: "Claude ordinary thread",
                  prompt: createdThreadPrompt,
                  target: {
                    driverKind: "claudeAgent",
                  },
                },
              ],
            };
            const createCall = yield* invoke("create_threads", createInput);
            expect(createCall.isError).toBe(false);
            const created = yield* decodeCreateThreadsResult(createCall.structuredContent).pipe(
              Effect.orDie,
            );
            expect(created.threads).toHaveLength(2);
            const emptyThread = created.threads[0]!;
            const promptedThread = created.threads[1]!;
            expect(emptyThread).toMatchObject({
              status: "idle",
              createdBy: "agent",
              creationSource: "mcp",
              providerInstanceId: codexInstanceId,
              model: codexModel,
            });
            expect(promptedThread).toMatchObject({
              createdBy: "agent",
              creationSource: "mcp",
              providerInstanceId: claudeInstanceId,
              model: claudeModel,
            });
            const createdSource = yield* orchestrator.getThreadProjection(promptedThread.threadId);
            expect(createdSource.messages[0]).toMatchObject({
              senderThreadId: parentThreadId,
            });
            expect(
              createdSource.turnItems.find((item) => item.type === "user_message"),
            ).toMatchObject({
              senderThreadId: parentThreadId,
            });
            const emptyProjection = yield* orchestrator.getThreadProjection(emptyThread.threadId);
            expect(emptyProjection.thread.lineage).toEqual({
              parentThreadId: null,
              relationshipToParent: null,
              rootThreadId: emptyThread.threadId,
            });
            expect(emptyProjection.thread).toMatchObject({
              createdBy: "agent",
              creationSource: "mcp",
            });
            expect(emptyProjection.thread.forkedFrom).toBeNull();
            expect(emptyProjection.runs).toEqual([]);

            const defaultRenameCall = yield* invoke("t3_thread_update", {
              action: "rename",
              title: "MCP parent metadata",
              clientRequestId: "metadata-default-thread-1",
            });
            const defaultRenamed = yield* decodeThreadUpdateResult(
              defaultRenameCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(defaultRenamed).toMatchObject({
              threadId: parentThreadId,
              action: "rename",
              title: "MCP parent metadata",
            });

            const renameCall = yield* invoke("t3_thread_update", {
              threadId: emptyThread.threadId,
              action: "rename",
              title: "Metadata-managed thread",
              clientRequestId: "metadata-rename-1",
            });
            const renamed = yield* decodeThreadUpdateResult(renameCall.structuredContent).pipe(
              Effect.orDie,
            );
            expect(renamed).toMatchObject({
              threadId: emptyThread.threadId,
              action: "rename",
              title: "Metadata-managed thread",
              linkedPullRequest: null,
            });
            const repeatedRenameCall = yield* invoke("t3_thread_update", {
              threadId: emptyThread.threadId,
              action: "rename",
              title: "Metadata-managed thread",
              clientRequestId: "metadata-rename-1",
            });
            const repeatedRename = yield* decodeThreadUpdateResult(
              repeatedRenameCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(repeatedRename.commandId).toBe(renamed.commandId);
            expect(repeatedRename.sequence).toBe(renamed.sequence);

            // Legacy stored links remain readable after link management moved to dedicated tools.
            yield* orchestrator.dispatch({
              type: "thread.metadata.update",
              commandId: CommandId.make("metadata-link-1"),
              threadId: emptyThread.threadId,
              linkedPullRequest: {
                projectId,
                repository: "pingdotgg/t3code",
                number: 8689,
                url: "https://github.com/pingdotgg/t3code/pull/8689",
              },
            });
            const linked = (yield* orchestrator.getThreadProjection(emptyThread.threadId)).thread;
            expect(linked.linkedPullRequest).toEqual({
              projectId,
              repository: "pingdotgg/t3code",
              number: 8689,
              url: "https://github.com/pingdotgg/t3code/pull/8689",
            });
            const metadataReadCall = yield* invoke("t3_thread_read", {
              threadId: emptyThread.threadId,
            });
            const metadataRead = yield* decodeThreadReadResult(
              metadataReadCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(metadataRead.thread).toMatchObject({
              title: "Metadata-managed thread",
              linkedPullRequest: linked.linkedPullRequest,
            });
            const metadataListCall = yield* invoke("t3_thread_list", { limit: 100 });
            const metadataList = yield* decodeThreadListResult(
              metadataListCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(
              metadataList.threads.find((thread) => thread.threadId === emptyThread.threadId),
            ).toMatchObject({
              title: "Metadata-managed thread",
              linkedPullRequest: linked.linkedPullRequest,
              settledAt: null,
            });
            expect(metadataRead.thread).toMatchObject({ settled: false, settledAt: null });

            yield* orchestrator.dispatch({
              type: "thread.settle",
              commandId: CommandId.make("command:mcp-empty:settle"),
              threadId: emptyThread.threadId,
              settledAt: DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"),
            });
            const settledReadCall = yield* invoke("t3_thread_read", {
              threadId: emptyThread.threadId,
            });
            const settledRead = yield* decodeThreadReadResult(
              settledReadCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(settledRead.thread).toMatchObject({
              settled: true,
              settledAt: "2026-01-01T00:00:00.000Z",
            });
            const settledListCall = yield* invoke("t3_thread_list", { settled: true, limit: 100 });
            const settledList = yield* decodeThreadListResult(
              settledListCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(settledList.threads.map((thread) => thread.threadId)).toEqual([
              emptyThread.threadId,
            ]);
            expect(settledList.threads[0]).toMatchObject({
              settledAt: "2026-01-01T00:00:00.000Z",
            });
            const activeListCall = yield* invoke("t3_thread_list", { settled: false, limit: 100 });
            const activeList = yield* decodeThreadListResult(activeListCall.structuredContent).pipe(
              Effect.orDie,
            );
            expect(
              activeList.threads.some((thread) => thread.threadId === emptyThread.threadId),
            ).toBe(false);
            yield* orchestrator.dispatch({
              type: "thread.unsettle",
              commandId: CommandId.make("command:mcp-empty:unsettle"),
              threadId: emptyThread.threadId,
              reason: "user",
            });

            expect(metadataRead.thread).toMatchObject({ snoozed: false, snoozedUntil: null });
            yield* orchestrator.dispatch({
              type: "thread.snooze",
              commandId: CommandId.make("command:mcp-empty:snooze"),
              threadId: emptyThread.threadId,
              snoozedUntil: "2099-01-01T00:00:00.000Z",
            });
            const snoozedListCall = yield* invoke("t3_thread_list", { snoozed: true, limit: 100 });
            const snoozedList = yield* decodeThreadListResult(
              snoozedListCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(snoozedList.threads.map((thread) => thread.threadId)).toEqual([
              emptyThread.threadId,
            ]);
            expect(snoozedList.threads[0]).toMatchObject({
              snoozedUntil: "2099-01-01T00:00:00.000Z",
            });
            const snoozedReadCall = yield* invoke("t3_thread_read", {
              threadId: emptyThread.threadId,
            });
            const snoozedRead = yield* decodeThreadReadResult(
              snoozedReadCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(snoozedRead.thread).toMatchObject({
              snoozed: true,
              snoozedUntil: "2099-01-01T00:00:00.000Z",
            });
            yield* orchestrator.dispatch({
              type: "thread.unsnooze",
              commandId: CommandId.make("command:mcp-empty:unsnooze"),
              threadId: emptyThread.threadId,
              reason: "user",
            });

            yield* orchestrator.dispatch({
              type: "thread.metadata.update",
              commandId: CommandId.make("metadata-unlink-1"),
              threadId: emptyThread.threadId,
              linkedPullRequest: null,
            });
            const unlinked = (yield* orchestrator.getThreadProjection(emptyThread.threadId)).thread;
            expect(unlinked.linkedPullRequest).toBeNull();

            // Links added through thread.pull-request.link leave linkedPullRequest unchanged.
            yield* orchestrator.dispatch({
              type: "thread.pull-request.link",
              commandId: CommandId.make("command:mcp-empty:link-other-repository"),
              threadId: emptyThread.threadId,
              host: "github.com",
              repository: "octo/other-repo",
              number: 42,
              url: "https://github.com/octo/other-repo/pull/42",
              source: "agent",
            });
            yield* orchestrator.dispatch({
              type: "thread.pull-request.link",
              commandId: CommandId.make("command:mcp-empty:link-dismissed"),
              threadId: emptyThread.threadId,
              host: "github.com",
              repository: "octo/other-repo",
              number: 43,
              url: "https://github.com/octo/other-repo/pull/43",
              source: "stack-dismissed",
            });
            const otherRepositoryLink = {
              host: "github.com",
              repository: "octo/other-repo",
              number: 42,
              url: "https://github.com/octo/other-repo/pull/42",
              source: "agent",
              state: null,
            };
            const otherRepositoryReadCall = yield* invoke("t3_thread_read", {
              threadId: emptyThread.threadId,
            });
            const otherRepositoryRead = yield* decodeThreadReadResult(
              otherRepositoryReadCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(otherRepositoryRead.thread).toMatchObject({
              linkedPullRequest: null,
              pullRequests: [otherRepositoryLink],
            });
            const otherRepositoryListCall = yield* invoke("t3_thread_list", { limit: 100 });
            const otherRepositoryList = yield* decodeThreadListResult(
              otherRepositoryListCall.structuredContent,
            ).pipe(Effect.orDie);
            const otherRepositoryRow = otherRepositoryList.threads.find(
              (thread) => thread.threadId === emptyThread.threadId,
            );
            expect(otherRepositoryRow).toMatchObject({ pullRequests: [otherRepositoryLink] });
            // An agent's list rows leave out unset fields.
            expect(otherRepositoryRow).not.toHaveProperty("linkedPullRequest");
            const parentRow = otherRepositoryList.threads.find(
              (thread) => thread.threadId === parentThreadId,
            );
            expect(parentRow).toBeDefined();
            expect(parentRow).not.toHaveProperty("pullRequests");

            const regenerateCall = yield* invoke("t3_thread_update", {
              threadId: emptyThread.threadId,
              action: "regenerate_title",
              clientRequestId: "metadata-regenerate-title-1",
            });
            const regenerating = yield* decodeThreadUpdateResult(
              regenerateCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(regenerating).toMatchObject({
              threadId: emptyThread.threadId,
              action: "regenerate_title",
              titleRegeneration: { requestId: regenerating.commandId },
            });
            const promptedProjection = yield* waitForProjection(
              orchestrator,
              promptedThread.threadId,
              (projection) => projection.runs.some((run) => run.status === "completed"),
            );
            expect(promptedProjection.thread.lineage.parentThreadId).toBeNull();
            expect(
              promptedProjection.messages
                .filter((message) => message.role === "user")
                .map((message) => message.text),
            ).toEqual([createdThreadPrompt]);
            const createdThreadItems = (yield* orchestrator.getThreadProjection(
              parentThreadId,
            )).visibleTurnItems
              .map((row) => row.item)
              .filter((item) => item.type === "thread_created");
            expect(
              createdThreadItems.map((item) => ({
                targetThreadId: item.targetThreadId,
                targetRunId: item.targetRunId,
                title: item.title,
                providerInstanceId: item.targetProviderInstanceId,
                model: item.targetModel,
              })),
            ).toEqual([
              {
                targetThreadId: emptyThread.threadId,
                targetRunId: null,
                title: emptyThread.title,
                providerInstanceId: codexInstanceId,
                model: codexModel,
              },
              {
                targetThreadId: promptedThread.threadId,
                targetRunId: promptedThread.runId,
                title: promptedThread.title,
                providerInstanceId: claudeInstanceId,
                model: claudeModel,
              },
            ]);

            const repeatedCreateCall = yield* invoke("create_threads", createInput);
            const repeatedCreated = yield* decodeCreateThreadsResult(
              repeatedCreateCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(repeatedCreated.threads.map((thread) => thread.threadId)).toEqual(
              created.threads.map((thread) => thread.threadId),
            );
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).visibleTurnItems.filter(
                (row) => {
                  if (row.item.type !== "thread_created") return false;
                  const targetThreadId = row.item.targetThreadId;
                  return created.threads.some((thread) => thread.threadId === targetThreadId);
                },
              ),
            ).toHaveLength(2);

            const promptedReadCall = yield* invoke("t3_thread_read", {
              threadId: promptedThread.threadId,
              afterPosition: -1,
              limit: 1,
            });
            const promptedRead = yield* decodeThreadReadResult(
              promptedReadCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(promptedRead.thread.status).toBe("completed");
            expect(promptedRead.thread).toMatchObject({
              createdBy: "agent",
              creationSource: "mcp",
            });
            expect(promptedRead.items.map((item) => item.type)).toEqual(["user_message"]);
            expect(promptedRead.items[0]).toMatchObject({
              createdBy: "agent",
              creationSource: "mcp",
            });
            expect(promptedRead.hasMore).toBe(true);
            const promptedReadNextCall = yield* invoke("t3_thread_read", {
              threadId: promptedThread.threadId,
              afterPosition: promptedRead.nextPosition,
              limit: 1,
            });
            const promptedReadNext = yield* decodeThreadReadResult(
              promptedReadNextCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(promptedReadNext.items.map((item) => item.type)).toEqual(["assistant_message"]);
            expect(promptedReadNext.items[0]?.text).toBe(
              `Claude completed: ${mcpPrompt(parentThreadId, createdThreadPrompt)}`,
            );

            const forkedThreadId = ThreadId.make("thread:mcp-orchestrator-inherited-read");
            yield* orchestrator.dispatch({
              type: "thread.fork",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:mcp-orchestrator-inherited-read"),
              sourceThreadId: promptedThread.threadId,
              targetThreadId: forkedThreadId,
              sourcePoint: { type: "latest_stable" },
              title: "Inherited read thread",
            });
            const forkedProjection = yield* orchestrator.getThreadProjection(forkedThreadId);
            expect(forkedProjection.messages).toEqual([]);
            expect(
              forkedProjection.visibleTurnItems.some(
                (row) =>
                  row.sourceThreadId === promptedThread.threadId &&
                  row.item.type === "user_message",
              ),
            ).toBe(true);

            const forkedReadCall = yield* invoke("t3_thread_read", {
              threadId: forkedThreadId,
            });
            const forkedRead = yield* decodeThreadReadResult(forkedReadCall.structuredContent).pipe(
              Effect.orDie,
            );
            expect(
              forkedRead.items.find((item) => item.text === createdThreadPrompt),
            ).toMatchObject({
              sourceThreadId: promptedThread.threadId,
              createdBy: "agent",
              creationSource: "mcp",
            });

            const timedUpdate = {
              threadId: forkedThreadId,
              message: "Timed update",
              deliverWithinMinutes: 60,
            };
            expect(declaredFailure(yield* invoke("t3_thread_send", timedUpdate))).toMatchObject({
              code: "invalid_request",
            });
            const saved = yield* invoke("t3_thread_send", { ...timedUpdate, priority: "fyi" });
            const receipt = yield* decodeThreadSendResult(saved.structuredContent).pipe(
              Effect.orDie,
            );
            const inbox = yield* orchestrator.getThreadProjection(forkedThreadId);
            const timed = inbox.runs.find((run) => run.userMessageId === receipt.messageId);
            expect(timed?.inboxOnly).toBe(true);
            expect(timed?.inboxFlushAt).toBeDefined();
            const ordinaryLoopPrompt = "Run an ordinary thread loop iteration.";
            const sendCall = yield* invoke("t3_thread_send", {
              threadId: emptyThread.threadId,
              message: ordinaryLoopPrompt,
              clientRequestId: "ordinary-loop-send-1",
            });
            const sent = yield* decodeThreadSendResult(sendCall.structuredContent).pipe(
              Effect.orDie,
            );
            const sentSource = yield* orchestrator.getThreadProjection(emptyThread.threadId);
            expect(
              sentSource.messages.find((message) => message.id === sent.messageId),
            ).toMatchObject({
              senderThreadId: parentThreadId,
            });
            expect(
              sentSource.turnItems.find(
                (item) => item.type === "user_message" && item.messageId === sent.messageId,
              ),
            ).toMatchObject({
              senderThreadId: parentThreadId,
            });
            expect(sent.delivery).toBe("started");
            const waitCall = yield* invoke("t3_thread_wait", {
              threadId: emptyThread.threadId,
              runId: sent.runId,
              timeoutMs: 10_000,
            });
            const waited = yield* decodeThreadWaitResult(waitCall.structuredContent).pipe(
              Effect.orDie,
            );
            expect(waited).toMatchObject({
              runId: sent.runId,
              status: "completed",
              timedOut: false,
            });
            const repeatedSendCall = yield* invoke("t3_thread_send", {
              threadId: emptyThread.threadId,
              message: ordinaryLoopPrompt,
              clientRequestId: "ordinary-loop-send-1",
            });
            const repeatedSend = yield* decodeThreadSendResult(
              repeatedSendCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(repeatedSend.runId).toBe(sent.runId);
            expect(
              (yield* orchestrator.getThreadProjection(emptyThread.threadId)).runs,
            ).toHaveLength(1);

            const activeThreadCall = yield* invoke("create_threads", {
              threads: [{ prompt: cancellationPrompt, title: "Managed active thread" }],
              clientRequestId: "managed-active-thread-1",
            });
            const activeThread = (yield* decodeCreateThreadsResult(
              activeThreadCall.structuredContent,
            ).pipe(Effect.orDie)).threads[0]!;
            const activeThreadItem = (yield* orchestrator.getThreadProjection(
              parentThreadId,
            )).visibleTurnItems
              .map((row) => row.item)
              .find(
                (item) =>
                  item.type === "thread_created" && item.targetThreadId === activeThread.threadId,
              );
            expect(activeThreadItem).toMatchObject({
              type: "thread_created",
              title: "Managed active thread",
              targetThreadId: activeThread.threadId,
              targetRunId: activeThread.runId,
              targetProviderInstanceId: codexInstanceId,
              targetModel: codexModel,
            });
            const activeProjection = yield* waitForProjection(
              orchestrator,
              activeThread.threadId,
              (projection) =>
                projection.runs.some((run) => run.status === "running") &&
                projection.providerTurns.some((turn) => turn.status === "running"),
            );
            const activeRun = activeProjection.runs[0]!;
            const activeTimeoutCall = yield* invoke("t3_thread_wait", {
              threadId: activeThread.threadId,
              runId: activeRun.id,
              timeoutMs: 1,
            });
            const activeTimeout = yield* decodeThreadWaitResult(
              activeTimeoutCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(activeTimeout).toMatchObject({
              runId: activeRun.id,
              status: "running",
              timedOut: true,
            });
            const steerCall = yield* invoke("t3_thread_send", {
              threadId: activeThread.threadId,
              message: "Include the latest parent guidance before finishing.",
              mode: "steer",
              clientRequestId: "managed-active-steer-1",
            });
            const steered = yield* decodeThreadSendResult(steerCall.structuredContent).pipe(
              Effect.orDie,
            );
            expect(steered).toMatchObject({
              runId: activeRun.id,
              delivery: "steered",
            });
            const steeredSource = yield* orchestrator.getThreadProjection(activeThread.threadId);
            expect(
              steeredSource.messages.find((message) => message.id === steered.messageId),
            ).toMatchObject({
              senderThreadId: parentThreadId,
            });
            expect(
              steeredSource.turnItems.find(
                (item) => item.type === "user_message" && item.messageId === steered.messageId,
              ),
            ).toMatchObject({
              senderThreadId: parentThreadId,
            });
            const interruptCall = yield* invoke("t3_thread_interrupt", {
              threadId: activeThread.threadId,
              reason: "The orchestration loop has enough evidence.",
              clientRequestId: "managed-active-interrupt-1",
            });
            const interrupted = yield* decodeThreadInterruptResult(
              interruptCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(interrupted).toMatchObject({
              runId: activeRun.id,
              status: "interrupt_requested",
            });
            const interruptedWaitCall = yield* invoke("t3_thread_wait", {
              threadId: activeThread.threadId,
              runId: activeRun.id,
              timeoutMs: 10_000,
            });
            const interruptedWait = yield* decodeThreadWaitResult(
              interruptedWaitCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(interruptedWait.status).toBe("interrupted");
            const repeatedInterruptCall = yield* invoke("t3_thread_interrupt", {
              threadId: activeThread.threadId,
              runId: activeRun.id,
            });
            const repeatedInterrupt = yield* decodeThreadInterruptResult(
              repeatedInterruptCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(repeatedInterrupt.status).toBe("interrupted");

            const foreignThreadId = ThreadId.make("thread:mcp-foreign-project");
            yield* orchestrator.dispatch({
              type: "thread.create",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:mcp-foreign-project:create"),
              threadId: foreignThreadId,
              projectId: ProjectId.make("project:mcp-foreign"),
              title: "Foreign project thread",
              modelSelection: codexSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: cwd,
            });
            const foreignOrganizeCall = yield* invoke("t3_thread_organize", {
              threadId: foreignThreadId,
              action: "pin",
            });
            expect(foreignOrganizeCall.isError).toBe(false);
            expect((yield* orchestrator.getThreadShell(foreignThreadId))?.pinnedAt).not.toBeNull();

            const foreignReadCall = yield* invoke("t3_thread_read", {
              threadId: foreignThreadId,
            });
            expect(foreignReadCall.structuredContent).toMatchObject({
              thread: { threadId: foreignThreadId, projectId: "project:mcp-foreign" },
            });
            const foreignUpdateCall = yield* invoke("t3_thread_update", {
              threadId: foreignThreadId,
              action: "rename",
              title: "Renamed from another project",
            });
            expect(foreignUpdateCall.structuredContent).toMatchObject({
              threadId: foreignThreadId,
              title: "Renamed from another project",
            });
            const foreignListCall = yield* invoke("t3_thread_list", {
              projectId: "project:mcp-foreign",
            });
            const foreignListed = yield* decodeThreadListResult(
              foreignListCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(foreignListed.threads.map((thread) => thread.threadId)).toEqual([
              foreignThreadId,
            ]);
            const listCall = yield* invoke("t3_thread_list", {
              includeSubagents: false,
              limit: 100,
            });
            const listed = yield* decodeThreadListResult(listCall.structuredContent).pipe(
              Effect.orDie,
            );
            expect(listed.projectId).toBe(projectId);
            expect(listed.threads.map((thread) => thread.threadId)).toEqual(
              expect.arrayContaining([
                parentThreadId,
                emptyThread.threadId,
                promptedThread.threadId,
                activeThread.threadId,
              ]),
            );
            expect(
              listed.threads.find((thread) => thread.threadId === emptyThread.threadId),
            ).toMatchObject({
              createdBy: "agent",
              creationSource: "mcp",
            });
            expect(listed.threads.some((thread) => thread.threadId === foreignThreadId)).toBe(
              false,
            );
            expect(
              listed.threads.some((thread) => thread.relationshipToParent === "subagent"),
            ).toBe(false);

            const upgradedCall = yield* invoke("delegate_task", {
              task: cancellationPrompt,
              target: {
                providerInstanceId: codexInstanceId,
                model: codexModel,
              },
              mode: "wait",
              timeoutMs: 1,
              clientRequestId: "delegate-wait-upgrade-1",
            });
            const upgradedDelegated = yield* decodeDelegateTaskResult(
              upgradedCall.structuredContent,
            ).pipe(Effect.orDie);
            expect(["starting", "running"]).toContain(upgradedDelegated.status);
            yield* waitForProjection(orchestrator, upgradedDelegated.childThreadId, (projection) =>
              projection.providerTurns.some((turn) => turn.status === "running"),
            );
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === upgradedDelegated.taskId,
              )?.completionWake,
            ).toBe("always");
            const upgradeCancelCall = yield* invoke("task_cancel", {
              taskId: upgradedDelegated.taskId,
              reason: "Terminalize while the parent run is live.",
              clientRequestId: "cancel-wait-upgrade-1",
            });
            expect(upgradeCancelCall.isError).toBe(false);
            yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
              projection.subagents.some(
                (task) => task.id === upgradedDelegated.taskId && task.status === "interrupted",
              ),
            );
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === upgradedDelegated.taskId,
              )?.completionDelivery,
            ).toMatchObject({ state: "disposed" });
            yield* expectOffersToStay(0);

            const questionWait = yield* invoke("delegate_task", {
              task: cancellationPrompt,
              title: "Wait question",
              target: { providerInstanceId: codexInstanceId, model: codexModel },
              mode: "wait",
              timeoutMs: 30_000,
              clientRequestId: "delegate-wait-question-1",
            }).pipe(Effect.forkChild);
            const question = (yield* waitForProjection(orchestrator, parentThreadId, (p) =>
              p.subagents.some(
                (task) => task.title === "Wait question" && task.childThreadId !== null,
              ),
            )).subagents.find((task) => task.title === "Wait question")!;
            const asking = yield* waitForProjection(orchestrator, question.childThreadId!, (p) =>
              p.providerTurns.some((turn) => turn.status === "running"),
            );
            const askedAt = yield* DateTime.now;
            yield* (yield* EventSink.EventSinkV2).write({
              events: [
                {
                  id: EventId.make("event:wait-question:live"),
                  type: "runtime-request.updated",
                  threadId: question.childThreadId!,
                  occurredAt: askedAt,
                  payload: {
                    id: RuntimeRequestId.make("request:wait-question"),
                    nodeId: question.id,
                    providerTurnId: null,
                    nativeRequestRef: null,
                    kind: "user_input",
                    status: "pending",
                    responseCapability: {
                      type: "live",
                      providerSessionId: asking.providerSessions[0]!.id,
                    },
                    createdAt: askedAt,
                    resolvedAt: null,
                  },
                },
              ],
            });
            expect((yield* Fiber.join(questionWait)).structuredContent).toMatchObject({
              status: "running",
              hasPendingQuestion: true,
              waitTimedOut: false,
            });
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === question.id,
              )?.completionWake,
            ).toBe("always");
            yield* invoke("task_cancel", {
              taskId: question.id,
              clientRequestId: "cancel-wait-question-1",
            });
            yield* waitForProjection(orchestrator, parentThreadId, (p) =>
              p.subagents.some((task) => task.id === question.id && task.status === "interrupted"),
            );

            // Stop disposes delivery even if a live approval record survives it.
            yield* (yield* EventSink.EventSinkV2).write({
              events: [
                {
                  id: EventId.make("event:approval-after-stop"),
                  type: "runtime-request.updated",
                  threadId: question.childThreadId!,
                  occurredAt: askedAt,
                  payload: {
                    id: RuntimeRequestId.make("request:approval-after-stop"),
                    nodeId: asking.nodes.find((node) => node.runId === asking.runs[0]!.id)!.id,
                    providerTurnId: null,
                    nativeRequestRef: null,
                    kind: "command",
                    status: "pending",
                    responseCapability: {
                      type: "live",
                      providerSessionId: asking.providerSessions[0]!.id,
                    },
                    createdAt: askedAt,
                    resolvedAt: null,
                  },
                },
              ],
            });
            expect(
              (yield* invoke("task_status", { taskId: question.id })).structuredContent,
            ).toMatchObject({
              status: "interrupted",
              pendingApproval: null,
            });
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === question.id,
              )?.completionDelivery,
            ).toMatchObject({ state: "disposed" });

            const terminalUpgrade = yield* orchestrator.dispatch({
              type: "delegated_task.wake-policy",
              commandId: CommandId.make("command:mcp-parent:wake-policy-terminal"),
              parentThreadId,
              taskId: delegated.taskId,
              completionWake: "always",
            });
            expect(
              terminalUpgrade.storedEvents.some(
                (stored) =>
                  stored.event.type === "subagent.updated" &&
                  stored.event.payload.id === delegated.taskId &&
                  stored.event.payload.completionWake === "always",
              ),
            ).toBe(true);
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === delegated.taskId,
              )?.completionWake,
            ).toBe("always");
            yield* expectOffersToStay(0);

            const legacyDispatch = yield* orchestrator.dispatch({
              type: "delegated_task.request",
              createdBy: "agent",
              creationSource: "mcp",
              commandId: CommandId.make("command:mcp-parent:delegate-legacy"),
              parentThreadId,
              parentRunId: parentRun.id,
              parentNodeId: parentRootNodeId,
              task: cancellationPrompt,
              modelSelection: codexSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
            });
            const legacyTaskEvent = legacyDispatch.storedEvents.find(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.origin === "app_owned",
            );
            if (legacyTaskEvent?.event.type !== "subagent.updated") {
              return yield* Effect.die(new Error("Legacy delegated task projection missing."));
            }
            const legacyTask = legacyTaskEvent.event.payload;
            expect(legacyTask.completionWake).toBeUndefined();
            if (legacyTask.childThreadId === null) {
              return yield* Effect.die(new Error("Legacy delegated task child thread missing."));
            }
            const legacyChildThreadId = legacyTask.childThreadId;
            yield* waitForProjection(orchestrator, legacyChildThreadId, (projection) =>
              projection.providerTurns.some((turn) => turn.status === "running"),
            );
            yield* expectOffersToStay(0);

            const stopQueuedDispatch = yield* orchestrator.dispatch({
              type: "delegated_task.request",
              createdBy: "agent",
              creationSource: "mcp",
              commandId: CommandId.make("command:mcp-parent:stop-queued-delivery"),
              parentThreadId,
              parentRunId: parentRun.id,
              parentNodeId: parentRootNodeId,
              task: "Complete the stop barrier delivery task.",
              modelSelection: claudeSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              completionWake: "always",
            });
            const stopQueuedTaskEvent = stopQueuedDispatch.storedEvents.find(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.origin === "app_owned",
            );
            if (stopQueuedTaskEvent?.event.type !== "subagent.updated") {
              return yield* Effect.die(
                new Error("Stop barrier delegated task projection missing."),
              );
            }
            const stopQueuedTaskId = stopQueuedTaskEvent.event.payload.id;
            const stopQueuedProjection = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                projection.subagents.find((task) => task.id === stopQueuedTaskId)?.status ===
                  "completed" &&
                projection.runs.find((run) => run.id === parentRun.id)?.delegatedCompletion
                  ?.delivery !== null &&
                projection.runs.find((run) => run.id === parentRun.id)?.delegatedCompletion
                  ?.delivery !== undefined,
            );
            const stopQueuedDelivery = stopQueuedProjection.runs.find(
              (run) => run.id === parentRun.id,
            )?.delegatedCompletion?.delivery;
            if (stopQueuedDelivery === undefined || stopQueuedDelivery === null) {
              return yield* Effect.die(new Error("Stop barrier delivery reservation missing."));
            }
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "agent",
              creationSource: "server",
              commandId: CommandId.make("command:mcp-parent:dispatch-stop-queued-delivery"),
              threadId: parentThreadId,
              messageId: stopQueuedDelivery.messageId,
              text: "Delegated task reached a terminal state.",
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "queue_after_active" },
              delegatedCompletion: {
                parentRunId: parentRun.id,
                generation: stopQueuedDelivery.generation,
                taskIds: stopQueuedDelivery.taskIds,
              },
            });
            const queuedStopDelivery = yield* waitForProjection(
              orchestrator,
              parentThreadId,
              (projection) =>
                projection.runs.some(
                  (run) =>
                    run.userMessageId === stopQueuedDelivery.messageId && run.status === "queued",
                ),
            );
            const queuedStopDeliveryRun = queuedStopDelivery.runs.find(
              (run) => run.userMessageId === stopQueuedDelivery.messageId,
            );
            if (queuedStopDeliveryRun === undefined) {
              return yield* Effect.die(new Error("Queued stop barrier delivery missing."));
            }
            yield* Ref.set(continuationOffers, []);

            const parentStop = yield* orchestrator.dispatch({
              type: "run.interrupt",
              commandId: CommandId.make("command:mcp-parent:interrupt-wake"),
              threadId: parentThreadId,
              runId: parentRun.id,
              reason: "Settle the parent before the legacy child terminalizes.",
            });
            yield* waitForProjection(orchestrator, parentThreadId, (projection) =>
              projection.runs.every(
                (run) =>
                  run.status !== "preparing" &&
                  run.status !== "starting" &&
                  run.status !== "running",
              ),
            );
            const stoppedParent = yield* orchestrator.getThreadProjection(parentThreadId);
            expect(stoppedParent.runs.some((run) => run.id === parentRun.id)).toBe(true);
            expect(
              parentStop.storedEvents.some(
                (stored) =>
                  stored.event.type === "run.updated" &&
                  stored.event.payload.id === parentRun.id &&
                  stored.event.payload.delegatedCompletion?.disposition === "stopped",
              ),
            ).toBe(true);
            expect(
              stoppedParent.runs.find((run) => run.id === parentRun.id)?.delegatedCompletion,
            ).toMatchObject({ disposition: "stopped", delivery: null });
            expect(
              stoppedParent.runs.find((run) => run.id === queuedStopDeliveryRun.id)?.status,
            ).toBe("cancelled");
            expect(
              stoppedParent.subagents.find((task) => task.id === legacyTask.id)?.completionDelivery,
            ).toMatchObject({ state: "disposed" });
            const legacyChildRun = (yield* orchestrator.getThreadProjection(
              legacyChildThreadId,
            )).runs.find((run) => run.status === "running");
            if (legacyChildRun === undefined) {
              return yield* Effect.die(
                new Error("Still-running child was missing after parent Stop."),
              );
            }
            yield* orchestrator.dispatch({
              type: "run.interrupt",
              commandId: CommandId.make("command:mcp-parent:interrupt-legacy-after-parent-stop"),
              threadId: legacyChildThreadId,
              runId: legacyChildRun.id,
              reason: "Terminalize after the parent Stop barrier.",
            });
            yield* waitForProjection(orchestrator, legacyChildThreadId, (projection) =>
              projection.runs.some((run) => run.status === "interrupted"),
            );
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === legacyTask.id,
              )?.completionDelivery,
            ).toMatchObject({ state: "disposed" });
            yield* expectOffersToStay(0);

            const settledUpgrade = yield* orchestrator.dispatch({
              type: "delegated_task.wake-policy",
              commandId: CommandId.make("command:mcp-parent:wake-policy-settled"),
              parentThreadId,
              taskId: legacyTask.id,
              completionWake: "always",
            });
            expect(
              settledUpgrade.storedEvents.some(
                (stored) =>
                  stored.event.type === "subagent.updated" &&
                  stored.event.payload.id === legacyTask.id &&
                  stored.event.payload.completionWake === "always",
              ),
            ).toBe(true);
            expect(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
                (task) => task.id === legacyTask.id,
              )?.completionWake,
            ).toBe("always");
            yield* expectOffersToStay(0);

            const lateParentThreadId = ThreadId.make("thread:mcp-late-completion-parent");
            const lateParentGate = yield* Deferred.make<void>();
            const lateDeliveryGate = yield* Deferred.make<void>();
            parentTerminalGates.set(lateParentThreadId, lateParentGate);
            deliveryTerminalGates.set(lateParentThreadId, lateDeliveryGate);
            yield* Ref.set(continuationOffers, []);
            yield* orchestrator.dispatch({
              type: "thread.create",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:mcp-late-parent:create"),
              threadId: lateParentThreadId,
              projectId,
              title: "Late completion parent",
              modelSelection: codexSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: cwd,
            });
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:mcp-late-parent:start"),
              threadId: lateParentThreadId,
              messageId: MessageId.make("message:mcp-late-parent:start"),
              text: "Hold this parent until its completion delivery is queued.",
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "start_immediately" },
            });
            const lateParentProjection = yield* waitForProjection(
              orchestrator,
              lateParentThreadId,
              (projection) =>
                projection.runs.some((run) => run.status === "running") &&
                projection.providerTurns.some((turn) => turn.status === "running"),
            );
            const lateParentRun = lateParentProjection.runs.find((run) => run.status === "running");
            if (lateParentRun?.rootNodeId === null || lateParentRun === undefined) {
              return yield* Effect.die(new Error("Late completion parent run missing."));
            }
            const earlyLateDelivery = yield* orchestrator.dispatch({
              type: "delegated_task.request",
              createdBy: "agent",
              creationSource: "mcp",
              commandId: CommandId.make("command:mcp-late-parent:early-task"),
              parentThreadId: lateParentThreadId,
              parentRunId: lateParentRun.id,
              parentNodeId: lateParentRun.rootNodeId,
              task: "Complete before the first delivery starts.",
              modelSelection: claudeSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              completionWake: "always",
            });
            const lateChild = yield* orchestrator.dispatch({
              type: "delegated_task.request",
              createdBy: "agent",
              creationSource: "mcp",
              commandId: CommandId.make("command:mcp-late-parent:late-task"),
              parentThreadId: lateParentThreadId,
              parentRunId: lateParentRun.id,
              parentNodeId: lateParentRun.rootNodeId,
              task: cancellationPrompt,
              modelSelection: codexSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              completionWake: "always",
            });
            const taskFromDispatch = (result: typeof earlyLateDelivery) => {
              const taskEvent = result.storedEvents.find(
                (stored) =>
                  stored.event.type === "subagent.updated" &&
                  stored.event.payload.origin === "app_owned",
              );
              if (taskEvent?.event.type !== "subagent.updated") {
                throw new Error("Late completion delegated task projection missing.");
              }
              return taskEvent.event.payload;
            };
            const earlyLateTask = taskFromDispatch(earlyLateDelivery);
            const lateTask = taskFromDispatch(lateChild);
            const thirdLateChild = yield* orchestrator.dispatch({
              type: "delegated_task.request",
              createdBy: "agent",
              creationSource: "mcp",
              commandId: CommandId.make("command:mcp-late-parent:third-late-task"),
              parentThreadId: lateParentThreadId,
              parentRunId: lateParentRun.id,
              parentNodeId: lateParentRun.rootNodeId,
              task: cancellationPrompt,
              modelSelection: codexSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              completionWake: "always",
            });
            const thirdLateTask = taskFromDispatch(thirdLateChild);
            const fourthLateTask = taskFromDispatch(
              yield* orchestrator.dispatch({
                type: "delegated_task.request",
                createdBy: "agent",
                creationSource: "mcp",
                commandId: CommandId.make("command:mcp-late-parent:fourth-late-task"),
                parentThreadId: lateParentThreadId,
                parentRunId: lateParentRun.id,
                parentNodeId: lateParentRun.rootNodeId,
                task: cancellationPrompt,
                modelSelection: codexSelection,
                runtimeMode: "full-access",
                interactionMode: "default",
                completionWake: "always",
              }),
            );
            if (
              lateTask.childThreadId === null ||
              thirdLateTask.childThreadId === null ||
              fourthLateTask.childThreadId === null
            ) {
              return yield* Effect.die(new Error("Late completion child thread missing."));
            }
            const beforeFirstDelivery = yield* waitForProjection(
              orchestrator,
              lateParentThreadId,
              (projection) =>
                projection.subagents.find((task) => task.id === earlyLateTask.id)?.status ===
                  "completed" &&
                projection.subagents.find((task) => task.id === lateTask.id)?.status ===
                  "running" &&
                projection.runs.find((run) => run.id === lateParentRun.id)?.delegatedCompletion
                  ?.delivery !== null &&
                projection.runs.find((run) => run.id === lateParentRun.id)?.delegatedCompletion
                  ?.delivery !== undefined,
            );
            const firstLateDelivery = beforeFirstDelivery.runs.find(
              (run) => run.id === lateParentRun.id,
            )?.delegatedCompletion?.delivery;
            if (firstLateDelivery === undefined || firstLateDelivery === null) {
              return yield* Effect.die(new Error("First late completion delivery missing."));
            }
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "agent",
              creationSource: "server",
              commandId: CommandId.make("command:mcp-late-parent:dispatch-first-delivery"),
              threadId: lateParentThreadId,
              messageId: firstLateDelivery.messageId,
              text: "Delegated task reached a terminal state.",
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "queue_after_active" },
              delegatedCompletion: {
                parentRunId: lateParentRun.id,
                generation: firstLateDelivery.generation,
                taskIds: firstLateDelivery.taskIds,
              },
            });
            yield* Deferred.succeed(lateParentGate, undefined);
            const activeFirstDelivery = yield* waitForProjection(
              orchestrator,
              lateParentThreadId,
              (projection) =>
                projection.runs.some(
                  (run) =>
                    run.userMessageId === firstLateDelivery.messageId && run.status === "running",
                ),
            );
            const activeFirstDeliveryRun = activeFirstDelivery.runs.find(
              (run) => run.userMessageId === firstLateDelivery.messageId,
            );
            if (activeFirstDeliveryRun === undefined) {
              return yield* Effect.die(new Error("First late completion delivery did not start."));
            }
            const lateChildProjection = yield* orchestrator.getThreadProjection(
              lateTask.childThreadId,
            );
            const lateChildRun = lateChildProjection.runs[0];
            if (lateChildRun === undefined) {
              return yield* Effect.die(new Error("Late completion child run missing."));
            }
            yield* orchestrator.dispatch({
              type: "run.interrupt",
              commandId: CommandId.make("command:mcp-late-parent:interrupt-late-child"),
              threadId: lateTask.childThreadId,
              runId: lateChildRun.id,
              reason: "Terminalize after the first completion delivery started.",
            });
            yield* waitForProjection(
              orchestrator,
              lateParentThreadId,
              (projection) =>
                projection.subagents.find((task) => task.id === lateTask.id)?.completionDelivery
                  ?.state === "pending",
            );
            yield* Deferred.succeed(lateDeliveryGate, undefined);
            const successorReserved = yield* waitForProjection(
              orchestrator,
              lateParentThreadId,
              (projection) => {
                const delivery = projection.runs.find((run) => run.id === lateParentRun.id)
                  ?.delegatedCompletion?.delivery;
                return (
                  delivery !== undefined &&
                  delivery !== null &&
                  delivery.generation === firstLateDelivery.generation + 1 &&
                  delivery.taskIds.length === 1 &&
                  delivery.taskIds[0] === lateTask.id
                );
              },
            );
            const successorDelivery = successorReserved.runs.find(
              (run) => run.id === lateParentRun.id,
            )?.delegatedCompletion?.delivery;
            expect(successorDelivery).toMatchObject({
              generation: firstLateDelivery.generation + 1,
              taskIds: [lateTask.id],
            });
            const lateOffers = yield* waitForContinuationOffers(2, true);
            expect(lateOffers).toHaveLength(2);
            expect(
              successorReserved.runs.filter((run) => {
                const message = successorReserved.messages.find(
                  (candidate) => candidate.id === run.userMessageId,
                );
                return message?.delegatedCompletion?.parentRunId === lateParentRun.id;
              }),
            ).toHaveLength(1);
            if (successorDelivery === undefined || successorDelivery === null) {
              return yield* Effect.die(new Error("Late completion successor delivery missing."));
            }

            const successorGate = yield* Deferred.make<void>();
            deliveryTerminalGates.set(lateParentThreadId, successorGate);
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "agent",
              creationSource: "server",
              commandId: CommandId.make("command:mcp-late-parent:dispatch-successor-delivery"),
              threadId: lateParentThreadId,
              messageId: successorDelivery.messageId,
              text: "Delegated task reached a terminal state.",
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "queue_after_active" },
              delegatedCompletion: {
                parentRunId: lateParentRun.id,
                generation: successorDelivery.generation,
                taskIds: successorDelivery.taskIds,
              },
            });
            const activeSuccessor = yield* waitForProjection(
              orchestrator,
              lateParentThreadId,
              (projection) =>
                projection.runs.some(
                  (run) =>
                    run.userMessageId === successorDelivery.messageId && run.status === "running",
                ),
            );
            const activeSuccessorRun = activeSuccessor.runs.find(
              (run) => run.userMessageId === successorDelivery.messageId,
            );
            if (activeSuccessorRun === undefined) {
              return yield* Effect.die(new Error("Late completion successor did not start."));
            }
            expect(activeSuccessor.turnItems).toEqual(
              expect.arrayContaining([
                expect.objectContaining({
                  type: "notification",
                  runId: activeSuccessorRun.id,
                  source: {
                    kind: "delegated_task",
                    taskIds: successorDelivery.taskIds,
                    childThreadId: lateTask.childThreadId,
                  },
                  outcome: "cancelled",
                  summary: `Delegated task "${cancellationPrompt}" stopped`,
                }),
              ]),
            );
            expect(
              activeSuccessor.turnItems.some(
                (item) =>
                  item.type === "user_message" && item.messageId === successorDelivery.messageId,
              ),
            ).toBe(false);
            for (const [label, childThreadId] of [
              ["third", thirdLateTask.childThreadId],
              ["fourth", fourthLateTask.childThreadId],
            ] as const) {
              const childProjection = yield* waitForProjection(
                orchestrator,
                childThreadId,
                (projection) =>
                  projection.runs.some((run) => run.status === "running") &&
                  projection.providerTurns.some((turn) => turn.status === "running"),
              );
              const childRun = childProjection.runs.find((run) => run.status === "running");
              if (childRun === undefined) {
                return yield* Effect.die(new Error(`${label} late completion child run missing.`));
              }
              yield* orchestrator.dispatch({
                type: "run.interrupt",
                commandId: CommandId.make(`command:mcp-late-parent:interrupt-${label}-late-child`),
                threadId: childThreadId,
                runId: childRun.id,
                reason: "Terminalize while the successor delivery is running.",
              });
            }
            const pendingDuringSuccessor = yield* waitForProjection(
              orchestrator,
              lateParentThreadId,
              (projection) =>
                [thirdLateTask.id, fourthLateTask.id].every(
                  (taskId) =>
                    projection.subagents.find((task) => task.id === taskId)?.completionDelivery
                      ?.state === "pending",
                ),
            );
            expect(
              pendingDuringSuccessor.runs.find((run) => run.id === lateParentRun.id)
                ?.delegatedCompletion?.delivery,
            ).toMatchObject({
              generation: successorDelivery.generation,
              taskIds: successorDelivery.taskIds,
            });
            yield* expectDeliveryReservationsToStay(2);
            yield* Deferred.succeed(successorGate, undefined);
            const batchedReserved = yield* waitForProjection(
              orchestrator,
              lateParentThreadId,
              (projection) => {
                const delivery = projection.runs.find((run) => run.id === lateParentRun.id)
                  ?.delegatedCompletion?.delivery;
                return (
                  delivery !== undefined &&
                  delivery !== null &&
                  delivery.generation === successorDelivery.generation + 1 &&
                  projection.runs.find((run) => run.id === activeSuccessorRun.id)?.status ===
                    "completed"
                );
              },
            );
            const batchedDelivery = batchedReserved.runs.find((run) => run.id === lateParentRun.id)
              ?.delegatedCompletion?.delivery;
            if (batchedDelivery === undefined || batchedDelivery === null) {
              return yield* Effect.die(new Error("Batched late completion delivery missing."));
            }
            expect([...batchedDelivery.taskIds].toSorted()).toEqual(
              [thirdLateTask.id, fourthLateTask.id].toSorted(),
            );
            expect(
              [lateTask.id, thirdLateTask.id, fourthLateTask.id].map(
                (taskId) =>
                  batchedReserved.subagents.find((task) => task.id === taskId)?.completionDelivery
                    ?.state,
              ),
            ).toEqual(["delivered", "claimed", "claimed"]);
            yield* waitForContinuationOffers(3, true);
            yield* expectDeliveryReservationsToStay(3);
            expect(
              batchedReserved.runs.filter((run) => {
                const message = batchedReserved.messages.find(
                  (candidate) => candidate.id === run.userMessageId,
                );
                return (
                  message?.delegatedCompletion?.parentRunId === lateParentRun.id &&
                  run.status !== "completed"
                );
              }),
            ).toHaveLength(0);
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "agent",
              creationSource: "server",
              commandId: CommandId.make("command:mcp-late-parent:dispatch-batched-delivery"),
              threadId: lateParentThreadId,
              messageId: batchedDelivery.messageId,
              text: "Delegated tasks reached terminal states.",
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "queue_after_active" },
              delegatedCompletion: {
                parentRunId: lateParentRun.id,
                generation: batchedDelivery.generation,
                taskIds: batchedDelivery.taskIds,
              },
            });
            const drainedCohort = yield* waitForProjection(
              orchestrator,
              lateParentThreadId,
              (projection) =>
                projection.runs.find((run) => run.id === lateParentRun.id)?.delegatedCompletion
                  ?.delivery === null &&
                projection.runs.some(
                  (run) =>
                    run.userMessageId === batchedDelivery.messageId && run.status === "completed",
                ),
            );
            expect(
              [earlyLateTask.id, lateTask.id, thirdLateTask.id, fourthLateTask.id].map(
                (taskId) =>
                  drainedCohort.subagents.find((task) => task.id === taskId)?.completionDelivery
                    ?.state,
              ),
            ).toEqual(["delivered", "delivered", "delivered", "delivered"]);
            yield* expectDeliveryReservationsToStay(3);

            const removeParentGate = yield* Deferred.make<void>();
            parentTerminalGates.set(lateParentThreadId, removeParentGate);
            const removeParentMessageId = MessageId.make("message:mcp-late-parent:remove-start");
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:mcp-late-parent:remove-start"),
              threadId: lateParentThreadId,
              messageId: removeParentMessageId,
              text: "Keep the parent active while removing automatic delivery.",
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "start_immediately" },
            });
            const removeParentProjection = yield* waitForProjection(
              orchestrator,
              lateParentThreadId,
              (projection) =>
                projection.runs.some(
                  (run) => run.userMessageId === removeParentMessageId && run.status === "running",
                ),
            );
            const removeParentRun = removeParentProjection.runs.find(
              (run) => run.userMessageId === removeParentMessageId,
            );
            if (removeParentRun?.rootNodeId === null || removeParentRun === undefined) {
              return yield* Effect.die(new Error("Queue Remove parent run missing."));
            }
            const removeDelegation = yield* orchestrator.dispatch({
              type: "delegated_task.request",
              createdBy: "agent",
              creationSource: "mcp",
              commandId: CommandId.make("command:mcp-late-parent:remove-delegate"),
              parentThreadId: lateParentThreadId,
              parentRunId: removeParentRun.id,
              parentNodeId: removeParentRun.rootNodeId,
              task: "Complete before Queue Remove disposes this automatic delivery.",
              modelSelection: claudeSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              completionWake: "always",
            });
            const removeTaskEvent = removeDelegation.storedEvents.find(
              (stored) =>
                stored.event.type === "subagent.updated" &&
                stored.event.payload.origin === "app_owned",
            );
            if (removeTaskEvent?.event.type !== "subagent.updated") {
              return yield* Effect.die(
                new Error("Queue Remove delegated task projection missing."),
              );
            }
            const removeTask = removeTaskEvent.event.payload;
            const removeReserved = yield* waitForProjection(
              orchestrator,
              lateParentThreadId,
              (projection) =>
                projection.subagents.find((task) => task.id === removeTask.id)?.status ===
                  "completed" &&
                projection.runs.find((run) => run.id === removeParentRun.id)?.delegatedCompletion
                  ?.delivery !== null &&
                projection.runs.find((run) => run.id === removeParentRun.id)?.delegatedCompletion
                  ?.delivery !== undefined,
            );
            const removeDelivery = removeReserved.runs.find((run) => run.id === removeParentRun.id)
              ?.delegatedCompletion?.delivery;
            if (removeDelivery === undefined || removeDelivery === null) {
              return yield* Effect.die(new Error("Queue Remove delivery reservation missing."));
            }
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "agent",
              creationSource: "server",
              commandId: CommandId.make("command:mcp-late-parent:remove-dispatch"),
              threadId: lateParentThreadId,
              messageId: removeDelivery.messageId,
              text: "Delegated task reached a terminal state.",
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "queue_after_active" },
              delegatedCompletion: {
                parentRunId: removeParentRun.id,
                generation: removeDelivery.generation,
                taskIds: removeDelivery.taskIds,
              },
            });
            const removeQueued = yield* waitForProjection(
              orchestrator,
              lateParentThreadId,
              (projection) =>
                projection.runs.some(
                  (run) =>
                    run.userMessageId === removeDelivery.messageId && run.status === "queued",
                ),
            );
            const removeQueuedRun = removeQueued.runs.find(
              (run) => run.userMessageId === removeDelivery.messageId,
            );
            if (removeQueuedRun === undefined) {
              return yield* Effect.die(new Error("Queue Remove delivery did not queue."));
            }
            yield* Ref.set(continuationOffers, []);
            yield* orchestrator.dispatch({
              type: "queued-run.cancel",
              commandId: CommandId.make("command:mcp-late-parent:remove-queued-delivery"),
              threadId: lateParentThreadId,
              runId: removeQueuedRun.id,
            });
            const removedDelivery = yield* waitForProjection(
              orchestrator,
              lateParentThreadId,
              (projection) =>
                projection.runs.find((run) => run.id === removeParentRun.id)?.delegatedCompletion
                  ?.disposition === "disposed" &&
                projection.runs.find((run) => run.id === removeQueuedRun.id)?.status ===
                  "cancelled" &&
                projection.subagents.find((task) => task.id === removeTask.id)?.completionDelivery
                  ?.state === "disposed",
            );
            expect(
              removedDelivery.runs.find((run) => run.id === removeParentRun.id)
                ?.delegatedCompletion,
            ).toMatchObject({ disposition: "disposed", delivery: null });
            expect(
              removedDelivery.subagents.find((task) => task.id === removeTask.id),
            ).toMatchObject({ result: expect.any(String), status: "completed" });
            yield* expectOffersToStay(0);

            const fanoutParentThreadId = ThreadId.make("thread:mcp-fanout-parent");
            const fanoutParentGate = yield* Deferred.make<void>();
            const firstFanoutDeliveryGate = yield* Deferred.make<void>();
            const secondFanoutDeliveryGate = yield* Deferred.make<void>();
            parentTerminalGates.set(fanoutParentThreadId, fanoutParentGate);
            deliveryTerminalGates.set(fanoutParentThreadId, firstFanoutDeliveryGate);
            yield* Ref.set(continuationOffers, []);
            yield* orchestrator.dispatch({
              type: "thread.create",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:mcp-fanout-parent:create"),
              threadId: fanoutParentThreadId,
              projectId,
              title: "Fan-out parent",
              modelSelection: codexSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: cwd,
            });
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:mcp-fanout-parent:start"),
              threadId: fanoutParentThreadId,
              messageId: MessageId.make("message:mcp-fanout-parent:start"),
              text: "Fan out twelve review agents.",
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "start_immediately" },
            });
            const fanoutStarted = yield* waitForProjection(
              orchestrator,
              fanoutParentThreadId,
              (projection) =>
                projection.runs.some((run) => run.status === "running") &&
                projection.providerTurns.some((turn) => turn.status === "running"),
            );
            const fanoutRun = fanoutStarted.runs.find((run) => run.status === "running");
            if (fanoutRun === undefined || fanoutRun.rootNodeId === null) {
              return yield* Effect.die(new Error("Fan-out parent run missing."));
            }
            const fanoutRootNodeId = fanoutRun.rootNodeId;
            const fanoutTasks = yield* Effect.forEach(
              Array.from({ length: 12 }, (_, index) => index),
              (index) =>
                orchestrator
                  .dispatch({
                    type: "delegated_task.request",
                    createdBy: "agent",
                    creationSource: "mcp",
                    commandId: CommandId.make(`command:mcp-fanout-parent:task-${index}`),
                    parentThreadId: fanoutParentThreadId,
                    parentRunId: fanoutRun.id,
                    parentNodeId: fanoutRootNodeId,
                    task: cancellationPrompt,
                    modelSelection: codexSelection,
                    runtimeMode: "full-access",
                    interactionMode: "default",
                    completionWake: "always",
                  })
                  .pipe(Effect.map(taskFromDispatch)),
            );
            type FanoutTask = (typeof fanoutTasks)[number];
            const finishFanoutChildren = (tasks: ReadonlyArray<FanoutTask>) =>
              Effect.forEach(
                tasks,
                (task) =>
                  Effect.gen(function* () {
                    const childThreadId = task.childThreadId;
                    if (childThreadId === null) {
                      return yield* Effect.die(new Error("Fan-out child thread missing."));
                    }
                    const child = yield* waitForProjection(
                      orchestrator,
                      childThreadId,
                      (projection) =>
                        projection.runs.some((run) => run.status === "running") &&
                        projection.providerTurns.some((turn) => turn.status === "running"),
                    );
                    const childRun = child.runs.find((run) => run.status === "running");
                    if (childRun === undefined) {
                      return yield* Effect.die(new Error("Fan-out child run missing."));
                    }
                    yield* orchestrator.dispatch({
                      type: "run.interrupt",
                      commandId: CommandId.make(`command:mcp-fanout-parent:finish-${task.id}`),
                      threadId: childThreadId,
                      runId: childRun.id,
                      reason: "Finish this fan-out child.",
                    });
                  }),
                { discard: true },
              );
            const fanoutDelivery = (projection: OrchestrationV2ThreadProjection) =>
              projection.runs.find((run) => run.id === fanoutRun.id)?.delegatedCompletion
                ?.delivery ?? null;
            const fanoutDeliveryRuns = (projection: OrchestrationV2ThreadProjection) =>
              projection.runs.filter(
                (run) =>
                  projection.messages.find((message) => message.id === run.userMessageId)
                    ?.delegatedCompletion?.parentRunId === fanoutRun.id,
              );
            const expectAtMostOneOutstandingDelivery = (
              projection: OrchestrationV2ThreadProjection,
            ) =>
              expect(
                fanoutDeliveryRuns(projection).filter(
                  (run) =>
                    run.status !== "completed" &&
                    run.status !== "failed" &&
                    run.status !== "cancelled" &&
                    run.status !== "interrupted",
                ).length,
              ).toBeLessThanOrEqual(1);
            const deliveryStates = (
              projection: OrchestrationV2ThreadProjection,
              tasks: ReadonlyArray<FanoutTask>,
            ) =>
              tasks.map(
                (task) =>
                  projection.subagents.find((candidate) => candidate.id === task.id)
                    ?.completionDelivery?.state,
              );
            const sortedIds = (ids: ReadonlyArray<string>) => [...ids].toSorted();
            const idsOf = (tasks: ReadonlyArray<FanoutTask>) =>
              sortedIds(tasks.map((task) => task.id));
            const dispatchFanoutDelivery = (
              label: string,
              delivery: OrchestrationV2DelegatedCompletionDelivery,
            ) =>
              orchestrator.dispatch({
                type: "message.dispatch",
                createdBy: "agent",
                creationSource: "server",
                commandId: CommandId.make(`command:mcp-fanout-parent:dispatch-${label}`),
                threadId: fanoutParentThreadId,
                messageId: delivery.messageId,
                text: "Delegated tasks reached terminal states.",
                attachments: [],
                modelSelection: codexSelection,
                dispatchMode: { type: "queue_after_active" },
                delegatedCompletion: {
                  parentRunId: fanoutRun.id,
                  generation: delivery.generation,
                  taskIds: delivery.taskIds,
                },
              });
            const deliveryRunStatus = (
              projection: OrchestrationV2ThreadProjection,
              delivery: OrchestrationV2DelegatedCompletionDelivery,
            ) => projection.runs.find((run) => run.userMessageId === delivery.messageId)?.status;

            const beforeFirstStarts = fanoutTasks.slice(0, 2);
            const duringFirst = fanoutTasks.slice(2, 7);
            const beforeSecondStarts = fanoutTasks.slice(7, 10);
            const duringSecond = fanoutTasks.slice(10, 12);

            yield* finishFanoutChildren(beforeFirstStarts);
            const firstReserved = yield* waitForProjection(
              orchestrator,
              fanoutParentThreadId,
              (projection) =>
                deliveryStates(projection, beforeFirstStarts).every(
                  (state) => state === "claimed",
                ) && fanoutDelivery(projection)?.taskIds.length === 2,
            );
            const firstFanoutDelivery = fanoutDelivery(firstReserved);
            if (firstFanoutDelivery === null) {
              return yield* Effect.die(new Error("First fan-out delivery missing."));
            }
            expect(sortedIds(firstFanoutDelivery.taskIds)).toEqual(idsOf(beforeFirstStarts));
            yield* dispatchFanoutDelivery("first", firstFanoutDelivery);
            yield* Deferred.succeed(fanoutParentGate, undefined);
            yield* waitForProjection(
              orchestrator,
              fanoutParentThreadId,
              (projection) => deliveryRunStatus(projection, firstFanoutDelivery) === "running",
            );

            yield* finishFanoutChildren(duringFirst);
            const pendingDuringFirst = yield* waitForProjection(
              orchestrator,
              fanoutParentThreadId,
              (projection) =>
                deliveryStates(projection, duringFirst).every((state) => state === "pending"),
            );
            expect(fanoutDelivery(pendingDuringFirst)).toEqual(firstFanoutDelivery);
            expectAtMostOneOutstandingDelivery(pendingDuringFirst);

            deliveryTerminalGates.set(fanoutParentThreadId, secondFanoutDeliveryGate);
            yield* Deferred.succeed(firstFanoutDeliveryGate, undefined);
            const secondReserved = yield* waitForProjection(
              orchestrator,
              fanoutParentThreadId,
              (projection) =>
                deliveryRunStatus(projection, firstFanoutDelivery) === "completed" &&
                fanoutDelivery(projection)?.generation === firstFanoutDelivery.generation + 1,
            );
            expect(sortedIds(fanoutDelivery(secondReserved)?.taskIds ?? [])).toEqual(
              idsOf(duringFirst),
            );
            expect(deliveryStates(secondReserved, beforeFirstStarts)).toEqual([
              "delivered",
              "delivered",
            ]);

            yield* finishFanoutChildren(beforeSecondStarts);
            const secondJoined = yield* waitForProjection(
              orchestrator,
              fanoutParentThreadId,
              (projection) =>
                deliveryStates(projection, beforeSecondStarts).every(
                  (state) => state === "claimed",
                ) && fanoutDelivery(projection)?.taskIds.length === 8,
            );
            const secondFanoutDelivery = fanoutDelivery(secondJoined);
            if (secondFanoutDelivery === null) {
              return yield* Effect.die(new Error("Second fan-out delivery missing."));
            }
            expect(sortedIds(secondFanoutDelivery.taskIds)).toEqual(
              idsOf([...duringFirst, ...beforeSecondStarts]),
            );
            expectAtMostOneOutstandingDelivery(secondJoined);
            yield* dispatchFanoutDelivery("second", secondFanoutDelivery);
            yield* waitForProjection(
              orchestrator,
              fanoutParentThreadId,
              (projection) => deliveryRunStatus(projection, secondFanoutDelivery) === "running",
            );

            yield* finishFanoutChildren(duringSecond);
            const pendingDuringSecond = yield* waitForProjection(
              orchestrator,
              fanoutParentThreadId,
              (projection) =>
                deliveryStates(projection, duringSecond).every((state) => state === "pending"),
            );
            expectAtMostOneOutstandingDelivery(pendingDuringSecond);

            deliveryTerminalGates.delete(fanoutParentThreadId);
            yield* Deferred.succeed(secondFanoutDeliveryGate, undefined);
            const thirdReserved = yield* waitForProjection(
              orchestrator,
              fanoutParentThreadId,
              (projection) =>
                deliveryRunStatus(projection, secondFanoutDelivery) === "completed" &&
                fanoutDelivery(projection)?.generation === secondFanoutDelivery.generation + 1,
            );
            const thirdFanoutDelivery = fanoutDelivery(thirdReserved);
            if (thirdFanoutDelivery === null) {
              return yield* Effect.die(new Error("Third fan-out delivery missing."));
            }
            expect(sortedIds(thirdFanoutDelivery.taskIds)).toEqual(idsOf(duringSecond));
            yield* dispatchFanoutDelivery("third", thirdFanoutDelivery);
            const fanoutDrained = yield* waitForProjection(
              orchestrator,
              fanoutParentThreadId,
              (projection) =>
                deliveryRunStatus(projection, thirdFanoutDelivery) === "completed" &&
                fanoutDelivery(projection) === null,
            );
            expect(deliveryStates(fanoutDrained, fanoutTasks)).toEqual(
              fanoutTasks.map(() => "delivered"),
            );
            expect(
              fanoutTasks.map(
                (task) =>
                  fanoutDrained.subagents.find((candidate) => candidate.id === task.id)?.status,
              ),
            ).toEqual(fanoutTasks.map(() => "interrupted"));
            const drainedDeliveryRuns = fanoutDeliveryRuns(fanoutDrained);
            expect(drainedDeliveryRuns.map((run) => run.status)).toEqual([
              "completed",
              "completed",
              "completed",
            ]);
            const deliveredTaskIds = drainedDeliveryRuns.flatMap(
              (run) =>
                fanoutDrained.messages.find((message) => message.id === run.userMessageId)
                  ?.delegatedCompletion?.taskIds ?? [],
            );
            expect(sortedIds(deliveredTaskIds)).toEqual(idsOf(fanoutTasks));
            const offeredDeliveries = new Set(
              (yield* Ref.get(continuationOffers)).map(
                (offer) => offer.delegatedCompletion?.messageId,
              ),
            );
            expect(offeredDeliveries).toEqual(
              new Set([
                firstFanoutDelivery.messageId,
                secondFanoutDelivery.messageId,
                thirdFanoutDelivery.messageId,
              ]),
            );

            // Keep completion delivery separate from the earlier fan-out cohorts.
            const approvalParentGate = yield* Deferred.make<void>();
            const approvalChildGate = yield* Deferred.make<void>();
            parentTerminalGates.set(approvalParentId, approvalParentGate);
            const approvalProviderPrompt = mcpPrompt(approvalParentId, approvalCompletionPrompt);
            const approvalCompletionText = `Codex completed: ${approvalProviderPrompt}`;
            promptTerminalGates.set(approvalProviderPrompt, approvalChildGate);
            yield* Ref.set(continuationOffers, []);
            const approvalStart = (yield* orchestrator.dispatch({
              type: "thread.create",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:approval-parent:create"),
              threadId: approvalParentId,
              projectId,
              title: "Approval parent",
              modelSelection: codexSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: cwd,
            })).sequence;
            const awaitApprovalEvent = (
              threadId: ThreadId,
              matches: (event: OrchestrationV2DomainEvent) => boolean,
            ) =>
              orchestrator.streamStoredEventsFrom({ threadId, afterSequence: approvalStart }).pipe(
                Stream.filter((stored) => matches(stored.event)),
                Stream.runHead,
                Effect.flatMap(
                  Option.match({
                    onNone: () => Effect.die("Approval scenario event stream ended."),
                    onSome: () => Effect.void,
                  }),
                ),
              );
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              createdBy: "user",
              creationSource: "web",
              commandId: CommandId.make("command:approval-parent:start"),
              threadId: approvalParentId,
              messageId: MessageId.make("message:approval-parent:start"),
              text: "Hold this parent while its child asks for approval.",
              attachments: [],
              modelSelection: codexSelection,
              dispatchMode: { type: "start_immediately" },
            });
            yield* awaitApprovalEvent(
              approvalParentId,
              (event) =>
                event.type === "provider-turn.updated" && event.payload.status === "running",
            );
            const approvalScope = {
              ...invocation,
              requestNamespace: "mcp-approval-parent",
              thread: { ...invocation.thread!, threadId: approvalParentId },
            };
            const delegateApproval = invokeAs(approvalScope, "delegate_task", {
              task: approvalCompletionPrompt,
              title: "Approval completion",
              target: { providerInstanceId: codexInstanceId, model: codexModel },
              mode: "wait",
              timeoutMs: 30_000,
              clientRequestId: "delegate-approval-completion",
            });
            const approvalWait = yield* delegateApproval.pipe(Effect.forkChild);
            yield* awaitApprovalEvent(
              approvalParentId,
              (event) => event.type === "subagent.updated" && event.payload.childThreadId !== null,
            );
            const approvalTask = (yield* orchestrator.getThreadProjection(approvalParentId))
              .subagents[0]!;
            const approvalChildId = approvalTask.childThreadId!;
            yield* awaitApprovalEvent(
              approvalChildId,
              (event) =>
                event.type === "provider-turn.updated" && event.payload.status === "running",
            );
            const approvalChild = yield* orchestrator.getThreadProjection(approvalChildId);
            const approvalRun = approvalChild.runs[0]!;
            const approvalNode = approvalChild.nodes.find((node) => node.runId === approvalRun.id)!;
            const approvalAskedAt = yield* DateTime.now;
            const approvalRequest = (
              id: string,
              overrides: Partial<OrchestrationV2RuntimeRequest> = {},
            ): OrchestrationV2RuntimeRequest => ({
              id: RuntimeRequestId.make(`request:approval:${id}`),
              nodeId: approvalNode.id,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "command",
              status: "pending",
              responseCapability: {
                type: "live",
                providerSessionId: approvalChild.providerSessions[0]!.id,
              },
              createdAt: approvalAskedAt,
              resolvedAt: null,
              ...overrides,
            });
            const eventSink = yield* EventSink.EventSinkV2;
            let approvalEventId = 0;
            const persistApprovalEvent = (event: OrchestrationV2DomainEvent) =>
              eventSink.write({ events: [event] });
            const persistRequest = (
              request: OrchestrationV2RuntimeRequest,
              threadId = approvalChildId,
            ) =>
              persistApprovalEvent({
                id: EventId.make(`event:approval:${++approvalEventId}`),
                type: "runtime-request.updated",
                threadId,
                occurredAt: approvalAskedAt,
                payload: request,
              });
            const readApprovalStatus = () =>
              invokeAs(approvalScope, "task_status", { taskId: approvalTask.id }).pipe(
                Effect.flatMap((result) => decodeDelegateTaskResult(result.structuredContent)),
                Effect.orDie,
              );

            // These durable records must not make the parent's wait return an approval.
            for (const request of [
              approvalRequest("resolved", { status: "resolved", resolvedAt: approvalAskedAt }),
              approvalRequest("expired", { status: "expired", resolvedAt: approvalAskedAt }),
              approvalRequest("cancelled", { status: "cancelled", resolvedAt: approvalAskedAt }),
              approvalRequest("message", { responseCapability: { type: "message" } }),
              approvalRequest("not-live", {
                responseCapability: { type: "not_resumable", reason: "Session ended." },
              }),
              approvalRequest("question", {
                kind: "user_input",
                responseCapability: { type: "message" },
              }),
              approvalRequest("auth", { kind: "auth_refresh" }),
              approvalRequest("tool", { kind: "dynamic_tool_call" }),
              approvalRequest("missing-node", { nodeId: NodeId.make("node:missing-approval") }),
            ]) {
              yield* persistRequest(request);
            }
            expect((yield* readApprovalStatus()).pendingApproval).toBeNull();

            // An unrelated untagged turn must not inherit the task's approval ownership.
            const { delegatedTaskId: _, ...legacyRun } = approvalRun;
            const foreignRun = {
              ...legacyRun,
              id: RunId.make("run:foreign-approval"),
              ordinal: 2,
            };
            const foreignNode = {
              ...approvalNode,
              id: NodeId.make("node:foreign-approval"),
              runId: foreignRun.id,
            };
            yield* eventSink.write({
              events: [
                {
                  id: EventId.make("event:foreign-approval-run"),
                  type: "run.updated",
                  threadId: approvalChildId,
                  occurredAt: approvalAskedAt,
                  payload: foreignRun,
                },
                {
                  id: EventId.make("event:foreign-approval-node"),
                  type: "node.updated",
                  threadId: approvalChildId,
                  occurredAt: approvalAskedAt,
                  payload: foreignNode,
                },
              ],
            });
            yield* persistRequest(approvalRequest("foreign", { nodeId: foreignNode.id }));
            expect((yield* readApprovalStatus()).pendingApproval).toBeNull();

            const liveApproval = approvalRequest("live");
            yield* persistRequest(liveApproval);
            const approvalResult = yield* decodeDelegateTaskResult(
              (yield* Fiber.join(approvalWait)).structuredContent,
            ).pipe(Effect.orDie);
            const expectedApproval = {
              requestId: liveApproval.id,
              kind: "command",
              runId: approvalRun.id,
            };
            expect(approvalResult).toMatchObject({
              taskId: approvalTask.id,
              status: "running",
              hasPendingQuestion: false,
              pendingApproval: expectedApproval,
              waitTimedOut: false,
            });
            expect(approvalResult.pendingApproval).toEqual(expectedApproval);
            // A retry sees the persisted approval in its initial snapshot.
            expect((yield* delegateApproval).structuredContent).toMatchObject({
              taskId: approvalTask.id,
              status: "running",
              pendingApproval: expectedApproval,
              waitTimedOut: false,
            });
            const earlierApproval = approvalRequest("earlier", {
              createdAt: DateTime.subtract(approvalAskedAt, { seconds: 1 }),
            });
            yield* persistRequest(earlierApproval);
            expect((yield* readApprovalStatus()).pendingApproval?.requestId).toBe(
              earlierApproval.id,
            );
            yield* persistRequest({
              ...earlierApproval,
              status: "resolved",
              resolvedAt: approvalAskedAt,
            });

            // Legacy ownership falls back to the original run, never the other run.
            yield* persistApprovalEvent({
              id: EventId.make("event:approval-legacy"),
              type: "run.updated",
              threadId: approvalChildId,
              occurredAt: approvalAskedAt,
              payload: legacyRun,
            });
            expect((yield* readApprovalStatus()).pendingApproval).toEqual(expectedApproval);
            yield* persistRequest({
              ...liveApproval,
              status: "resolved",
              resolvedAt: approvalAskedAt,
            });
            expect((yield* readApprovalStatus()).pendingApproval).toBeNull();
            // Finish the synthetic foreign run before releasing the real child.
            yield* eventSink.write({
              events: [
                {
                  id: EventId.make("event:approval-modern"),
                  type: "run.updated",
                  threadId: approvalChildId,
                  occurredAt: approvalAskedAt,
                  payload: approvalRun,
                },
                {
                  id: EventId.make("event:foreign-approval-done"),
                  type: "run.updated",
                  threadId: approvalChildId,
                  occurredAt: approvalAskedAt,
                  payload: { ...foreignRun, status: "completed", completedAt: approvalAskedAt },
                },
              ],
            });
            yield* Deferred.succeed(approvalChildGate, undefined);
            yield* awaitApprovalEvent(
              approvalParentId,
              (event) =>
                event.type === "subagent.updated" &&
                event.payload.id === approvalTask.id &&
                event.payload.status === "completed",
            );
            const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
            yield* Deferred.await(approvalOffered);
            yield* worker.drain();
            const approvalCompletedTask = (yield* orchestrator.getThreadProjection(
              approvalParentId,
            )).subagents[0]!;
            expect(approvalCompletedTask).toMatchObject({
              status: "completed",
              completionWake: "always",
              result: approvalCompletionText,
            });
            const offers = continuationReservations(
              (yield* Ref.get(continuationOffers)).filter(
                (offer) => offer.threadId === approvalParentId,
              ),
            );
            expect(offers).toHaveLength(1);
            const approvalParent = yield* orchestrator.getThreadProjection(approvalParentId);
            const approvalDelivery = approvalParent.runs[0]!.delegatedCompletion?.delivery;
            expect(approvalDelivery?.taskIds).toEqual([approvalTask.id]);
            expect(offers[0]?.delegatedCompletion?.messageId).toBe(approvalDelivery?.messageId);
            expect(yield* readApprovalStatus()).toMatchObject({
              status: "completed",
              summary: approvalCompletionText,
              pendingApproval: null,
              waitTimedOut: false,
            });
            // Durable live records may outlast a terminal run or a stopped/disposed task.
            yield* persistRequest(approvalRequest("after-completion"));
            expect((yield* readApprovalStatus()).pendingApproval).toBeNull();
            yield* worker.drain();
            expect(
              continuationReservations(
                (yield* Ref.get(continuationOffers)).filter(
                  (offer) => offer.threadId === approvalParentId,
                ),
              ),
            ).toHaveLength(1);
            yield* Deferred.succeed(approvalParentGate, undefined);
          }).pipe(Effect.provide(layerTest));
        }),
      ),
  );
});
