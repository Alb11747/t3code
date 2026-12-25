import type * as Cause from "effect/Cause";
const retryStallScenarios = [
  "codex",
  "matching Claude hold",
  "matching keep-warm hold",
  "other Claude turn",
  "older Claude hold",
] as const;
import { assert, it } from "@effect/vitest";
import {
  CALM_HOST_PRESSURE,
  type ModelSelection,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderThread,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  type ProviderSessionId,
  ProviderThreadId,
  RunId,
  ThreadId,
  ServerSettingsError,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { TestClock } from "effect/testing";
import { ClaudeKeepWarm, QUOTA_PIN_HOLD_GRACE_MS } from "../provider/ClaudeKeepWarm.fork.ts";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as McpSessionRegistry from "../mcp/McpSessionRegistry.ts";
import * as McpGateway from "../mcp/McpGateway.ts";
import * as McpProviderSession from "@t3tools/provider-core/server/mcpSession";
import { HostResources } from "../resourceTelemetry/HostResources.ts";
import * as IdleWaitingThreads from "./IdleWaitingThreads.fork.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as EventSink from "./EventSink.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  makeProviderFailure,
  makeProviderRetryTurnItem,
} from "@t3tools/provider-core/server/failure";

export function runProviderSessionManagerForkSuite<
  State extends {
    readonly interruptCount: number;
    readonly resumeCount: number;
    readonly closeCount: number;
    readonly unloadedNativeThreadIds: ReadonlyArray<string>;
    readonly eventQueues: ReadonlyMap<
      string,
      Queue.Queue<ProviderAdapter.ProviderAdapterEvent, Cause.Done>
    >;
  },
  E,
  F,
>({
  CODEX_DRIVER,
  emptyState,
  modelSelection,
  runtimePolicy,
  CodexCapabilities,
  ExclusiveCapabilities,
  layerTest,
  makeThreadCreatedEvent,
  makeProviderThread,
}: {
  CODEX_DRIVER: ProviderDriverKind;
  emptyState: State;
  modelSelection: ModelSelection;
  runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy;
  CodexCapabilities: OrchestrationV2ProviderCapabilities;
  ExclusiveCapabilities: OrchestrationV2ProviderCapabilities;
  layerTest: (input: {
    state: Ref.Ref<State>;
    idleTimeoutMs?: number;
    maxIdlePinMs?: number;
    driver?: ProviderDriverKind;
    capabilities?: OrchestrationV2ProviderCapabilities;
    serverSettingsLayer?: ReturnType<typeof ServerSettings.layerTest>;
    hostResourcesLayer?: Layer.Layer<HostResources>;
    secondInstanceId?: ProviderInstanceId;
    canResumeAfterRestart?: boolean;
    runtimeIdleTimeoutMs?: number;
    startTurn?: (
      input: Pick<ProviderAdapter.ProviderAdapterTurnInput, "preparePrompt">,
    ) => Effect.Effect<void, ProviderAdapter.ProviderAdapterProtocolError>;
    interruptTurn?: Effect.Effect<void>;
    mcpConfigs?: Ref.Ref<ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>>;
    hasPendingBackgroundWork?: Effect.Effect<boolean>;
    owesBackgroundWake?: Effect.Effect<boolean>;
    superseded?: Deferred.Deferred<void>;
  }) => Layer.Layer<
    | EventSink.EventSinkV2
    | IdAllocator.IdAllocatorV2
    | McpProviderSessions.McpProviderSessions
    | McpSessionRegistry.McpSessionRegistry
    | ProjectionStore.ProjectionStoreV2
    | ProviderSessionManager.ProviderSessionManagerV2,
    E
  >;
  makeThreadCreatedEvent: (input: {
    idAllocator: IdAllocator.IdAllocatorV2["Service"];
    threadId: ThreadId;
    now: DateTime.Utc;
    projectId?: ProjectId;
  }) => Effect.Effect<Extract<OrchestrationV2DomainEvent, { type: "thread.created" }>, F>;
  makeProviderThread: (input: {
    idAllocator: IdAllocator.IdAllocatorV2["Service"];
    threadId: ThreadId;
    providerSessionId: ProviderSessionId;
    now: DateTime.Utc;
    driver?: ProviderDriverKind;
    nativeThreadId?: string;
  }) => OrchestrationV2ProviderThread;
}) {
  it.effect("reports provider start bursts by instance and clears them on success or expiry", () =>
    Effect.sync(() => {
      const health = ProviderSessionManager.makeProviderStartHealth();
      const codex = ProviderInstanceId.make("codex");
      const claude = ProviderInstanceId.make("claudeAgent");
      const failure = new ProviderAdapter.ProviderAdapterProtocolError({
        driver: CODEX_DRIVER,
        detail: "The provider did not answer the turn start",
      });
      health.failed(codex, 0, failure);
      health.failed(codex, 1, failure);
      health.failed(claude, 2, failure);
      const providerThreadId = ProviderThreadId.make("provider-thread:health");
      for (const cause of [
        new ProviderAdapter.ProviderAdapterThreadInUseError({
          driver: CODEX_DRIVER,
          providerThreadId,
          detail: "Another client owns the conversation",
          cause: "test conflict",
        }),
        new ProviderAdapter.ProviderAdapterProtocolError({
          driver: CODEX_DRIVER,
          detail: "The previous turn is running",
          reason: "previous_turn_active",
        }),
        new ProviderAdapter.ProviderAdapterProtocolError({
          driver: CODEX_DRIVER,
          detail: "The attachment could not be read",
          reason: "attachment_unreadable",
        }),
      ]) {
        health.failed(
          codex,
          2,
          new ProviderAdapter.ProviderAdapterTurnStartError({
            driver: CODEX_DRIVER,
            threadId: ThreadId.make("thread:health"),
            providerThreadId,
            runId: RunId.make("run:health"),
            cause,
          }),
        );
      }
      assert.isFalse(health.degraded(2));
      health.failed(codex, 3, failure);
      assert.isTrue(health.degraded(3));
      health.succeeded(claude);
      assert.isTrue(health.degraded(3));
      assert.isFalse(health.degraded(300_000));
      health.failed(codex, 300_001, failure);
      health.failed(codex, 300_002, failure);
      health.failed(codex, 300_003, failure);
      assert.isTrue(health.degraded(300_003));
      health.succeeded(codex);
      assert.isFalse(health.degraded(300_003));
    }),
  );

  it.effect.each([
    {
      policy: "native resume",
      driver: "codex",
      supportsNativeResume: true,
      settings: { claudeIdleCloseMinutes: 5 },
      minutes: 2,
    },
    {
      policy: "no native resume",
      driver: "codex",
      supportsNativeResume: false,
      settings: {},
      minutes: 30,
    },
    {
      policy: "Claude default",
      driver: "claudeAgent",
      supportsNativeResume: true,
      settings: {},
      minutes: 60,
    },
    {
      policy: "Claude configured",
      driver: "claudeAgent",
      supportsNativeResume: true,
      settings: { claudeIdleCloseMinutes: 5 },
      minutes: 5,
    },
    {
      policy: "turn resume but no restart resume",
      driver: "codex",
      supportsNativeResume: true,
      canResumeAfterRestart: false,
      settings: {},
      minutes: 30,
    },
    {
      policy: "restart resume and its own idle timeout",
      driver: "codex",
      settings: {},
      supportsNativeResume: true,
      canResumeAfterRestart: true,
      runtimeIdleTimeoutMs: 30 * 60_000,
      minutes: 30,
    },
  ])(
    "ProviderSessionManagerV2 releases a session with $policy after $minutes minutes outside startup",
    ({
      driver,
      supportsNativeResume,
      canResumeAfterRestart,
      settings,
      runtimeIdleTimeoutMs,
      minutes,
    }) =>
      Effect.gen(function* () {
        const state = yield* Ref.make(emptyState);
        const capabilities = {
          ...CodexCapabilities,
          turns: { ...CodexCapabilities.turns, supportsNativeResume },
        };
        yield* Effect.gen(function* () {
          const eventSink = yield* EventSink.EventSinkV2;
          const idAllocator = yield* IdAllocator.IdAllocatorV2;
          const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
          const threadId = ThreadId.make("thread-default-idle-timeout");
          const providerSessionId = yield* idAllocator.allocate.providerSession({
            providerInstanceId: modelSelection.instanceId,
            threadId,
          });
          yield* eventSink.write({
            events: [
              yield* makeThreadCreatedEvent({ idAllocator, threadId, now: yield* DateTime.now }),
            ],
          });
          yield* Effect.scoped(
            Effect.gen(function* () {
              yield* manager.open({
                threadId,
                providerSessionId,
                modelSelection,
                runtimePolicy,
                startupScope: yield* Effect.scope,
              });
              yield* TestClock.adjust(minutes * 60_000);
              assert.isTrue(yield* manager.isLive(providerSessionId));
            }),
          );
          yield* TestClock.adjust(minutes * 60_000 - 1_000);
          assert.isTrue(yield* manager.isLive(providerSessionId));
          yield* TestClock.adjust("1 second");
          assert.isFalse(yield* manager.isLive(providerSessionId));
        }).pipe(
          Effect.provide(
            layerTest({
              state,
              capabilities,
              ...(canResumeAfterRestart === undefined ? {} : { canResumeAfterRestart }),
              ...(runtimeIdleTimeoutMs === undefined ? {} : { runtimeIdleTimeoutMs }),
              driver: ProviderDriverKind.make(driver),
              serverSettingsLayer: ServerSettings.layerTest(settings),
            }),
          ),
        );
      }),
  );

  it.effect(
    "releases the least recently used Claude session under memory pressure after two idle minutes",
    () =>
      Effect.gen(function* () {
        const state = yield* Ref.make(emptyState);
        const availableMemoryBytes = yield* Ref.make(18);
        const hostResourcesLayer = Layer.succeed(HostResources, {
          read: Ref.get(availableMemoryBytes).pipe(
            Effect.map((availableMemoryBytes) => ({
              availableMemoryBytes,
              totalMemoryBytes: 100,
              sampledAt: 0,
              cpuUtilization: null,
              cpuCount: 1,
            })),
          ),
          pressure: Stream.empty,
          readPressure: Effect.succeed(CALM_HOST_PRESSURE),
        });
        yield* Effect.gen(function* () {
          const eventSink = yield* EventSink.EventSinkV2;
          const idAllocator = yield* IdAllocator.IdAllocatorV2;
          const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
          const openSession = Effect.fnUntraced(function* (
            name: string,
            startupScope?: Scope.Scope,
          ) {
            const threadId = ThreadId.make(name);
            const providerSessionId = yield* idAllocator.allocate.providerSession({
              providerInstanceId: modelSelection.instanceId,
              threadId,
            });
            yield* eventSink.write({
              events: [
                yield* makeThreadCreatedEvent({ idAllocator, threadId, now: yield* DateTime.now }),
              ],
            });
            yield* manager.open({
              threadId,
              providerSessionId,
              modelSelection,
              runtimePolicy,
              ...(startupScope === undefined ? {} : { startupScope }),
            });
            return providerSessionId;
          });

          const boundary = yield* openSession("memory-pressure-floor");
          yield* TestClock.adjust(119_999);
          assert.isTrue(yield* manager.isLive(boundary));
          yield* TestClock.adjust(1);
          assert.isFalse(yield* manager.isLive(boundary));

          const starting = yield* Effect.scoped(
            Effect.gen(function* () {
              const starting = yield* openSession("slow-start", yield* Effect.scope);
              yield* TestClock.adjust("3 minutes");
              assert.isTrue(yield* manager.isLive(starting));
              return starting;
            }),
          );
          yield* TestClock.adjust("2 minutes");
          assert.isFalse(yield* manager.isLive(starting));

          yield* Ref.set(availableMemoryBytes, 30);
          const recent = yield* openSession("memory-pressure-recent");
          yield* TestClock.adjust("15 seconds");
          const oldest = yield* openSession("memory-pressure-oldest");
          yield* TestClock.adjust("15 seconds");
          assert.isTrue(Option.isSome(yield* manager.get(recent)));
          yield* TestClock.adjust("2 minutes");

          yield* Ref.set(availableMemoryBytes, 18);
          yield* TestClock.adjust("15 seconds");
          assert.isFalse(yield* manager.isLive(oldest));
          assert.isTrue(yield* manager.isLive(recent));

          yield* Ref.set(availableMemoryBytes, 30);
          yield* TestClock.adjust("15 seconds");
          assert.isTrue(yield* manager.isLive(recent));
        }).pipe(
          Effect.provide(
            layerTest({
              state,
              driver: ProviderDriverKind.make("claudeAgent"),
              hostResourcesLayer,
              serverSettingsLayer: ServerSettings.layerTest({
                claudeIdleCloseMemoryThresholdPercent: 20,
              }),
            }),
          ),
        );
      }),
  );

  it.effect.each(retryStallScenarios)(
    "retry watchdog respects its own quota hold (%s)",
    (scenario) =>
      Effect.gen(function* () {
        const state = yield* Ref.make(emptyState);
        const interrupted = yield* Deferred.make<void>();
        const driver = scenario === "codex" ? CODEX_DRIVER : ProviderDriverKind.make("claudeAgent");
        const keepWarm = yield* ClaudeKeepWarm;
        const pinHold = yield* Ref.make<Effect.Success<ReturnType<typeof keepWarm.find>>>(null);
        const effect = Effect.gen(function* () {
          const eventSink = yield* EventSink.EventSinkV2;
          const idAllocator = yield* IdAllocator.IdAllocatorV2;
          const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
          const now = yield* DateTime.now;
          const threadId = ThreadId.make("thread-provider-session-manager-retry-stall");
          const providerSessionId = yield* idAllocator.allocate.providerSession({
            providerInstanceId: modelSelection.instanceId,
            threadId,
          });
          const providerThread = makeProviderThread({
            idAllocator,
            threadId,
            providerSessionId,
            now,
            driver,
          });
          const created = yield* makeThreadCreatedEvent({ idAllocator, threadId, now });
          yield* eventSink.write({
            events: [
              {
                ...created,
                payload: { ...created.payload, activeProviderThreadId: providerThread.id },
              },
              {
                id: yield* idAllocator.allocate.event({ threadId }),
                type: "provider-thread.updated",
                threadId,
                occurredAt: now,
                payload: providerThread,
              },
            ],
          });
          const runtime = yield* manager.open({
            threadId,
            providerSessionId,
            modelSelection,
            runtimePolicy,
          });
          const subscription = yield* runtime.subscribeEvents!();
          const published = yield* Queue.unbounded<void>();
          // The pump updates the stall watch before it publishes a turn item.
          const collected = yield* subscription.events.pipe(
            Stream.tap((event) =>
              event.type === "turn_item.updated" ? Queue.offer(published, undefined) : Effect.void,
            ),
            Stream.runCollect,
            Effect.forkScoped,
          );
          const adapterQueue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
          assert.isDefined(adapterQueue);
          const providerTurnId = idAllocator.derive.providerTurn({
            driver,
            nativeTurnId: "retry-stall-turn",
          });
          if (scenario !== "codex") {
            const turn = {
              threadId,
              runId: idAllocator.derive.run({ threadId, ordinal: 1 }),
              providerTurnId:
                scenario === "other Claude turn"
                  ? idAllocator.derive.providerTurn({ driver, nativeTurnId: "other-turn" })
                  : providerTurnId,
              session: "native-thread",
              startedAt: DateTime.toEpochMillis(now),
              hold: {
                ...(scenario === "matching keep-warm hold" ? {} : { kind: "pin" as const }),
                quotaWaitSince: DateTime.formatIso(
                  scenario === "older Claude hold" ? DateTime.subtract(now, { seconds: 30 }) : now,
                ),
                resetAt: DateTime.formatIso(DateTime.add(now, { minutes: 40 })),
                releaseAt: DateTime.formatIso(DateTime.add(now, { minutes: 35 })),
              },
            };
            yield* Ref.set(pinHold, {
              turn,
              session: {
                turn: Effect.succeed(turn),
                show: () => Effect.void,
                restore: () => Effect.void,
                pause: () => Effect.void,
              },
            });
          }
          const failure = makeProviderFailure({
            message: "Rate limit exceeded",
            code: "rate_limited",
            class: "usage_limit",
            retryable: true,
          });
          const retry = { attempt: 2, maxAttempts: 5, retryDelayMs: 60_000 };
          const retryItem = (status: "running" | "interrupted") =>
            makeProviderRetryTurnItem({
              driver,
              threadId,
              runId: null,
              nodeId: null,
              providerThreadId: providerThread.id,
              providerTurnId,
              itemOrdinal: 3,
              failure,
              retry,
              status,
              startedAt: now,
              updatedAt: now,
            });
          yield* Queue.offer(adapterQueue!, {
            type: "turn_item.updated",
            driver,
            turnItem: retryItem("running"),
          });
          yield* Queue.take(published);
          const offerOutput = (outputThreadId: ThreadId) =>
            Queue.offer(adapterQueue!, {
              type: "turn_item.updated",
              driver,
              turnItem: {
                id: idAllocator.derive.turnItemFromProviderItem({
                  driver,
                  nativeItemId: `retry-stall-output-${outputThreadId}`,
                }),
                threadId: outputThreadId,
                runId: null,
                nodeId: null,
                providerThreadId: providerThread.id,
                providerTurnId,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 4,
                type: "compaction",
                driver,
                status: "running",
                title: "Compacting context",
                startedAt: now,
                completedAt: null,
                updatedAt: now,
              },
            }).pipe(Effect.andThen(Queue.take(published)));
          // The stall window is 15 minutes plus the provider's announced retry delay.
          yield* TestClock.adjust("15 minutes");
          assert.equal((yield* Ref.get(state)).interruptCount, 0);
          // Output on the retry's thread proves the provider is alive, so a new window starts.
          yield* offerOutput(threadId);
          yield* TestClock.adjust("1 minute");
          // Another thread's output lets the timer start its next wait and does not count.
          yield* offerOutput(ThreadId.make("thread-provider-session-manager-retry-stall-other"));
          yield* TestClock.adjust("15 minutes");
          assert.equal((yield* Ref.get(state)).interruptCount, 0);
          yield* TestClock.adjust("1 minute");
          if (scenario === "matching Claude hold" || scenario === "matching keep-warm hold") {
            // The silent retry crosses its normal deadline at minute 32, with a hold until minute 35.
            yield* TestClock.adjust(3 * 60_000 + QUOTA_PIN_HOLD_GRACE_MS - 1_000);
            assert.equal((yield* Ref.get(state)).interruptCount, 0);
            yield* TestClock.adjust("1 second");
            // Silence while the router held the request does not spend the next provider window.
            yield* TestClock.adjust("15 minutes");
            assert.equal((yield* Ref.get(state)).interruptCount, 0);
            yield* TestClock.adjust("1 minute");
          }
          yield* Deferred.await(interrupted);
          yield* Queue.offer(adapterQueue!, {
            type: "turn_item.updated",
            driver,
            turnItem: retryItem("interrupted"),
          });
          yield* Queue.offer(adapterQueue!, {
            type: "provider_turn.updated",
            driver,
            threadId,
            providerTurn: {
              id: providerTurnId,
              providerThreadId: providerThread.id,
              nodeId: idAllocator.derive.rootNode({
                runId: idAllocator.derive.run({ threadId, ordinal: 1 }),
              }),
              runAttemptId: null,
              nativeTurnRef: null,
              ordinal: 1,
              status: "interrupted",
              startedAt: now,
              completedAt: now,
            },
          });
          yield* Queue.offer(adapterQueue!, {
            type: "turn.terminal",
            driver,
            providerThreadId: providerThread.id,
            providerTurnId,
            runOrdinal: 1,
            status: "interrupted",
            failure: null,
            threadDisposition: "reusable",
          });
          yield* Queue.offer(adapterQueue!, {
            type: "provider_session.updated",
            driver,
            providerSession: { ...runtime.providerSession, status: "stopped", updatedAt: now },
          });
          yield* Queue.end(adapterQueue!);

          const events = Array.from(yield* Fiber.join(collected));
          const terminal = events.find((event) => event.type === "turn.terminal");
          const providerTurn = events.find((event) => event.type === "provider_turn.updated");
          assert.equal(
            providerTurn?.type === "provider_turn.updated"
              ? providerTurn.providerTurn.status
              : null,
            "failed",
          );
          assert.deepEqual(terminal, {
            type: "turn.terminal",
            driver,
            providerThreadId: providerThread.id,
            providerTurnId,
            runOrdinal: 1,
            failureItemOrdinal: 3,
            failureItemId: retryItem("running").id,
            status: "failed",
            failure: { ...failure, retryable: false },
            retry,
            retryStartedAt: now,
            threadDisposition: "reusable",
          });
        });

        yield* effect.pipe(
          Effect.provide(
            layerTest({
              state,
              driver,
              idleTimeoutMs: 60 * 60_000,
              interruptTurn: Deferred.succeed(interrupted, undefined).pipe(Effect.asVoid),
            }),
          ),
          Effect.provideService(ClaudeKeepWarm, { ...keepWarm, find: () => Ref.get(pinHold) }),
        );
      }),
  );

  it.effect.each([false, true] as const)(
    "ProviderSessionManagerV2 keeps disabled skills and MCP servers across switches (source detached: %s)",
    (detachSource) =>
      Effect.gen(function* () {
        const state = yield* Ref.make(emptyState);
        const settingsUnavailable = yield* Ref.make(false);
        const projectId = ProjectId.make("project-disabled-skills-switch");
        const serverSettingsLayer = Layer.effect(
          ServerSettings.ServerSettingsService,
          Effect.gen(function* () {
            const service = yield* ServerSettings.ServerSettingsService;
            return ServerSettings.ServerSettingsService.of({
              ...service,
              getSettings: Ref.get(settingsUnavailable).pipe(
                Effect.flatMap((unavailable) =>
                  unavailable
                    ? Effect.fail(
                        new ServerSettingsError({
                          settingsPath: "settings.json",
                          operation: "read-secret",
                        }),
                      )
                    : service.getSettings,
                ),
              ),
            });
          }),
        ).pipe(
          Layer.provide(
            ServerSettings.layerTest({
              disabledSkills: ["environment-review"],
              disabledAgentMcpServers: ["figma"],
              projectSettingsOverrides: {
                [projectId]: { disabledSkills: { "project-review": true } },
              },
            }),
          ),
        );
        const otherSelection = {
          instanceId: ProviderInstanceId.make("claudeAgent"),
          model: "claude-sonnet-5-5",
        } satisfies ModelSelection;
        const effect = Effect.gen(function* () {
          const eventSink = yield* EventSink.EventSinkV2;
          const idAllocator = yield* IdAllocator.IdAllocatorV2;
          const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
          const registry = yield* McpSessionRegistry.McpSessionRegistry;
          const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
          const now = yield* DateTime.now;
          const threadId = ThreadId.make("thread-provider-session-manager-switch-back");
          const firstSessionId = yield* idAllocator.allocate.providerSession({
            providerInstanceId: modelSelection.instanceId,
            threadId,
          });
          const otherSessionId = yield* idAllocator.allocate.providerSession({
            providerInstanceId: otherSelection.instanceId,
            threadId,
          });
          const tokenFor = (selection: ModelSelection) =>
            mcpSessions
              .read(threadId, selection.instanceId)
              .pipe(
                Effect.map((config) => config?.authorizationHeader.replace(/^Bearer\s+/, "") ?? ""),
              );

          yield* eventSink.write({
            events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now, projectId })],
          });
          yield* manager.open({
            threadId,
            providerSessionId: firstSessionId,
            modelSelection,
            runtimePolicy,
          });
          const firstToken = yield* tokenFor(modelSelection);
          yield* Ref.set(settingsUnavailable, true);
          if (detachSource) {
            yield* manager.detach({ threadId, providerSessionId: firstSessionId });
            assert.isUndefined(yield* mcpSessions.read(threadId, modelSelection.instanceId));
            assert.isUndefined(yield* registry.resolve(firstToken));
          }
          yield* manager.open({
            threadId,
            providerSessionId: otherSessionId,
            modelSelection: otherSelection,
            runtimePolicy,
          });
          const otherToken = yield* tokenFor(otherSelection);
          assert.equal(yield* tokenFor(modelSelection), detachSource ? "" : firstToken);
          const tools = (yield* mcpSessions.read(threadId, otherSelection.instanceId))?.tools;
          assert.deepEqual(tools?.disabledSkills, ["environment-review", "project-review"]);
          assert.deepEqual(tools?.disabledAgentMcpServers, ["figma"]);

          assert.equal(
            (yield* registry.resolve(firstToken))?.thread.providerInstanceId,
            detachSource ? undefined : modelSelection.instanceId,
          );
          assert.equal(
            (yield* registry.resolve(otherToken))?.thread.providerInstanceId,
            otherSelection.instanceId,
          );

          // Releasing the other provider revokes only its own credential.
          yield* manager.closeInstance(otherSelection.instanceId);

          assert.isUndefined(yield* registry.resolve(otherToken));
          assert.isUndefined(yield* mcpSessions.read(threadId, otherSelection.instanceId));
          assert.equal(
            (yield* registry.resolve(firstToken))?.thread.providerInstanceId,
            detachSource ? undefined : modelSelection.instanceId,
          );
        });

        yield* effect.pipe(
          Effect.provide(
            layerTest({
              state,
              idleTimeoutMs: 1_000,
              capabilities: ExclusiveCapabilities,
              secondInstanceId: otherSelection.instanceId,
              serverSettingsLayer,
            }),
          ),
        );
      }),
  );

  // An agent may edit `customModels`, which replaces the instance under every open session.
  it.effect.each([
    { driver: "codex", loads: 1 },
    { driver: "claudeAgent", loads: 2 },
  ])("loads a $driver thread $loads time(s) when only its router marks change", (testCase) =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const driver = ProviderDriverKind.make(testCase.driver);
      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread-router-marks");
        const providerSessionId = idAllocator.derive.providerSession({
          providerInstanceId: modelSelection.instanceId,
        });
        yield* eventSink.write({
          events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
        });
        const runtime = yield* manager.open({
          threadId,
          providerSessionId,
          modelSelection,
          runtimePolicy,
        });
        const providerThread = makeProviderThread({
          idAllocator,
          threadId,
          providerSessionId,
          now,
          driver,
        });
        for (const routerDelegate of [true, false]) {
          yield* runtime.resumeThread({
            providerThread,
            runtimePolicy: {
              ...runtimePolicy,
              routerWorker: true,
              ...(routerDelegate ? { routerDelegate } : {}),
            },
          });
        }
        assert.equal((yield* Ref.get(state)).resumeCount, testCase.loads);
      }).pipe(Effect.provide(layerTest({ state, driver })));
    }),
  );

  it.effect.each(["in a turn", "after the idle close time"] as const)(
    "a model-list edit keeps a background command until its result reached the agent (ends %s)",
    (ends) =>
      Effect.gen(function* () {
        const state = yield* Ref.make(emptyState);
        const superseded = yield* Deferred.make<void>();
        const commandRuns = yield* Ref.make(true);
        const wakeOwed = yield* Ref.make(false);
        yield* Effect.gen(function* () {
          const eventSink = yield* EventSink.EventSinkV2;
          const idAllocator = yield* IdAllocator.IdAllocatorV2;
          const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
          const now = yield* DateTime.now;
          const threadId = ThreadId.make("thread-model-list-edit-background-command");
          const providerSessionId = idAllocator.derive.providerSession({
            providerInstanceId: modelSelection.instanceId,
          });
          yield* eventSink.write({
            events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
          });
          const input = { threadId, providerSessionId, modelSelection, runtimePolicy };
          const runtime = yield* manager.open(input);
          const providerThread = makeProviderThread({
            idAllocator,
            threadId,
            providerSessionId,
            now,
          });
          yield* runtime.resumeThread({ providerThread });
          const turn = <A, E2, R2>(runOrdinal: number, during: Effect.Effect<A, E2, R2>) =>
            manager.holdForTurnStart(
              { providerSessionId, providerThreadId: providerThread.id, runOrdinal },
              during,
            );
          yield* turn(1, Deferred.succeed(superseded, undefined));

          assert.strictEqual(yield* manager.open(input), runtime);
          assert.equal((yield* Ref.get(state)).closeCount, 0);

          // The command ended, but only this process can wake the agent with its result.
          const end = Ref.set(commandRuns, false).pipe(Effect.andThen(Ref.set(wakeOwed, true)));
          if (ends === "in a turn") yield* turn(2, end);
          else {
            // The idle check at two minutes runs before the end was reported as activity.
            yield* TestClock.adjust("90 seconds");
            yield* end;
            yield* TestClock.adjust("30 seconds");
          }
          yield* TestClock.adjust("59 seconds");
          assert.equal((yield* Ref.get(state)).closeCount, 0, "idle close lost the wake");
          assert.strictEqual(yield* manager.open(input), runtime);

          // The wake's turn took the result, so the next turn opens on the new list.
          yield* turn(3, Ref.set(wakeOwed, false));
          assert.notStrictEqual(yield* manager.open(input), runtime);
          assert.equal((yield* Ref.get(state)).closeCount, 1);
        }).pipe(
          Effect.provide(
            layerTest({
              state,
              idleTimeoutMs: 60_000,
              maxIdlePinMs: 60_000,
              hasPendingBackgroundWork: Ref.get(commandRuns),
              owesBackgroundWake: Ref.get(wakeOwed),
              superseded,
            }),
          ),
        );
      }),
  );

  it.effect("ProviderSessionManagerV2 duplicate detach preserves replacement MCP credentials", () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const mcpConfigs = yield* Ref.make<
        ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
      >([]);
      const revokedRoutes: Array<string> = [];
      const effect = Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const registry = yield* McpSessionRegistry.McpSessionRegistry;
        const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
        const now = yield* DateTime.now;
        const threadId = ThreadId.make("thread-provider-session-manager-replacement-mcp");
        const oldSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        const replacementSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });

        yield* eventSink.write({
          events: [yield* makeThreadCreatedEvent({ idAllocator, threadId, now })],
        });
        yield* manager.open({
          threadId,
          providerSessionId: oldSessionId,
          modelSelection,
          runtimePolicy,
        });
        const original = (yield* Ref.get(mcpConfigs)).at(-1);
        yield* manager.detach({ providerSessionId: oldSessionId, threadId });
        // The detached attachment's gateway routes end with it.
        assert.deepStrictEqual([...new Set(revokedRoutes)], [original?.providerSessionId]);
        yield* manager.open({
          threadId,
          providerSessionId: replacementSessionId,
          modelSelection,
          runtimePolicy,
        });

        const replacement = (yield* Ref.get(mcpConfigs)).at(-1);
        assert.isDefined(replacement);
        const replacementToken = replacement?.authorizationHeader.replace(/^Bearer\s+/, "");
        assert.isDefined(replacementToken);
        assert.equal(
          (yield* mcpSessions.read(threadId, modelSelection.instanceId))?.providerSessionId,
          replacement?.providerSessionId,
        );

        yield* manager.detach({ providerSessionId: oldSessionId, threadId });

        assert.equal(
          (yield* mcpSessions.read(threadId, modelSelection.instanceId))?.providerSessionId,
          replacement?.providerSessionId,
        );
        assert.equal((yield* registry.resolve(replacementToken!))?.thread.threadId, threadId);
        // A late duplicate of the old detach leaves the replacement's gateway routes alone.
        assert.deepStrictEqual([...new Set(revokedRoutes)], [original?.providerSessionId]);
      });

      yield* effect.pipe(
        Effect.provide(
          layerTest({
            state,
            idleTimeoutMs: 1_000,
            capabilities: ExclusiveCapabilities,
            mcpConfigs,
          }).pipe(
            Layer.provide(
              Layer.mock(McpGateway.McpGateway)({
                route: (input) => Effect.succeed(input.tools),
                forgetThread: () => Effect.void,
                revokeCredential: (credentialId) =>
                  Effect.sync(() => void revokedRoutes.push(credentialId)),
              }),
            ),
          ),
        ),
      );
    }),
  );

  // Handed over directly, the server's headers would sit in the agent's config.
  it.effect("keeps a callerIdentity server from a session that has no gateway", () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const mcpConfigs = yield* Ref.make<
        ReadonlyArray<McpProviderSession.McpProviderSessionConfig | undefined>
      >([]);
      const server = (callerIdentity: object) => ({
        enabled: true,
        transport: {
          type: "http" as const,
          url: "https://tasks.example/mcp",
          headers: [{ name: "Authorization", value: "Bearer s", sensitive: true }],
          ...callerIdentity,
        },
      });
      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const threadId = ThreadId.make("thread-provider-session-manager-caller-identity");
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId, now: yield* DateTime.now }),
          ],
        });
        yield* manager.open({
          threadId,
          providerSessionId: yield* idAllocator.allocate.providerSession({
            providerInstanceId: modelSelection.instanceId,
            threadId,
          }),
          modelSelection,
          runtimePolicy,
        });
        const servers = (yield* Ref.get(mcpConfigs)).at(-1)?.tools?.servers;
        assert.deepStrictEqual(
          servers?.map(({ name }) => name),
          ["plain"],
        );
      }).pipe(
        Effect.provide(
          layerTest({
            state,
            mcpConfigs,
            serverSettingsLayer: ServerSettings.layerTest({
              mcpGatewayEnabled: true,
              mcpServers: { plain: server({}), tasks: server({ callerIdentity: true }) },
            }),
          }),
        ),
      );
    }),
  );

  // Threads in idle compaction's waiting tier keep their provider an hour from idle start.
  const IDLE_MS = 2 * 60_000;
  const HOUR_MS = 60 * 60_000;
  const withWaiting = <A, E2, R>(
    state: Ref.Ref<State>,
    body: (waiting: Ref.Ref<ReadonlySet<ThreadId>>) => Effect.Effect<A, E2, R>,
  ) =>
    Effect.gen(function* () {
      const waiting = yield* Ref.make<ReadonlySet<ThreadId>>(new Set());
      return yield* Effect.gen(function* () {
        (yield* IdleWaitingThreads.IdleWaitingThreads).register((threadId) =>
          Ref.get(waiting).pipe(Effect.map((ids) => ids.has(threadId))),
        );
        return yield* body(waiting);
      }).pipe(
        Effect.provide(
          layerTest({ state, idleTimeoutMs: IDLE_MS }).pipe(
            Layer.provideMerge(IdleWaitingThreads.layer),
          ),
        ),
      );
    });

  it.effect.each([
    { name: "waiting", waits: true, closesAtMs: HOUR_MS },
    { name: "not waiting", waits: false, closesAtMs: IDLE_MS },
  ])("keeps an idle provider for a $name thread until $closesAtMs ms", ({ waits, closesAtMs }) =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      yield* withWaiting(state, (waiting) =>
        Effect.gen(function* () {
          const eventSink = yield* EventSink.EventSinkV2;
          const idAllocator = yield* IdAllocator.IdAllocatorV2;
          const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
          const threadId = ThreadId.make("thread-waiting-idle-release");
          if (waits) yield* Ref.set(waiting, new Set([threadId]));
          const providerSessionId = yield* idAllocator.allocate.providerSession({
            providerInstanceId: modelSelection.instanceId,
            threadId,
          });
          yield* eventSink.write({
            events: [
              yield* makeThreadCreatedEvent({ idAllocator, threadId, now: yield* DateTime.now }),
            ],
          });
          yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });
          yield* TestClock.adjust(closesAtMs - 1_000);
          assert.isTrue(yield* manager.isLive(providerSessionId));
          yield* TestClock.adjust("1 second");
          assert.isFalse(yield* manager.isLive(providerSessionId));
        }),
      );
    }),
  );

  it.effect("releases a held provider at the next check once its thread stops waiting", () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      yield* withWaiting(state, (waiting) =>
        Effect.gen(function* () {
          const eventSink = yield* EventSink.EventSinkV2;
          const idAllocator = yield* IdAllocator.IdAllocatorV2;
          const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
          const threadId = ThreadId.make("thread-waiting-idle-changed");
          yield* Ref.set(waiting, new Set([threadId]));
          const providerSessionId = yield* idAllocator.allocate.providerSession({
            providerInstanceId: modelSelection.instanceId,
            threadId,
          });
          yield* eventSink.write({
            events: [
              yield* makeThreadCreatedEvent({ idAllocator, threadId, now: yield* DateTime.now }),
            ],
          });
          yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });
          yield* TestClock.adjust("10 minutes");
          assert.isTrue(yield* manager.isLive(providerSessionId));
          yield* Ref.set(waiting, new Set());
          yield* TestClock.adjust(IDLE_MS - 1_000);
          assert.isTrue(yield* manager.isLive(providerSessionId));
          yield* TestClock.adjust("1 second");
          assert.isFalse(yield* manager.isLive(providerSessionId));
        }),
      );
    }),
  );

  it.effect(
    "holds only a waiting thread's current native thread on a shared provider, and the process with it",
    () =>
      Effect.gen(function* () {
        const state = yield* Ref.make(emptyState);
        yield* withWaiting(state, (waiting) =>
          Effect.gen(function* () {
            const eventSink = yield* EventSink.EventSinkV2;
            const idAllocator = yield* IdAllocator.IdAllocatorV2;
            const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
            const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
            const now = yield* DateTime.now;
            const waitingThread = ThreadId.make("thread-waiting-shared-a");
            const openThread = ThreadId.make("thread-waiting-shared-b");
            yield* Ref.set(waiting, new Set([waitingThread]));
            const providerSessionId = idAllocator.derive.providerSession({
              providerInstanceId: modelSelection.instanceId,
            });
            yield* eventSink.write({
              events: [
                yield* makeThreadCreatedEvent({ idAllocator, threadId: waitingThread, now }),
                yield* makeThreadCreatedEvent({ idAllocator, threadId: openThread, now }),
              ],
            });
            const runtime = yield* manager.open({
              threadId: waitingThread,
              providerSessionId,
              modelSelection,
              runtimePolicy,
            });
            yield* manager.open({
              threadId: openThread,
              providerSessionId,
              modelSelection,
              runtimePolicy,
            });
            const queue = (yield* Ref.get(state)).eventQueues.get(String(providerSessionId));
            assert.isDefined(queue);
            const runTurn = (threadId: ThreadId, ordinal: number, nativeThreadId: string) =>
              Effect.gen(function* () {
                const providerThread = makeProviderThread({
                  idAllocator,
                  threadId,
                  providerSessionId,
                  now,
                  nativeThreadId,
                });
                // Loading records which native thread is the app thread's current one.
                yield* runtime.resumeThread({
                  providerThread,
                  threadId,
                  modelSelection,
                  runtimePolicy,
                });
                const runId = idAllocator.derive.run({ threadId, ordinal });
                yield* runtime.startTurn({
                  appThread: (yield* projectionStore.getThreadProjection(threadId)).thread,
                  threadId,
                  runId,
                  runOrdinal: ordinal,
                  providerTurnOrdinal: ordinal,
                  attemptId: idAllocator.derive.runAttempt({ runId, attemptOrdinal: 1 }),
                  rootNodeId: idAllocator.derive.rootNode({ runId }),
                  providerThread,
                  message: {
                    createdBy: "user",
                    creationSource: "web",
                    messageId: yield* idAllocator.allocate.message({ threadId, ordinal }),
                    text: "turn",
                    attachments: [],
                  },
                  modelSelection,
                  runtimePolicy,
                });
                const subscription = yield* runtime.subscribeEvents!();
                const terminal = yield* subscription.events.pipe(
                  Stream.filter((event) => event.type === "turn.terminal"),
                  Stream.runHead,
                  Effect.forkScoped,
                );
                yield* Queue.offer(queue!, {
                  type: "turn.terminal",
                  driver: CODEX_DRIVER,
                  providerThreadId: providerThread.id,
                  providerTurnId: idAllocator.derive.providerTurn({
                    driver: CODEX_DRIVER,
                    nativeTurnId: `${nativeThreadId}-turn`,
                  }),
                  runOrdinal: ordinal,
                  status: "completed",
                  failure: null,
                  threadDisposition: "reusable",
                });
                yield* Fiber.join(terminal);
              });
            // The waiting thread's first native thread is replaced by a fresh one and keeps its
            // own timer; only the replacement is the thread's loaded one.
            yield* runTurn(waitingThread, 1, "native-waiting-stale");
            yield* runTurn(waitingThread, 2, "native-waiting-current");
            yield* runTurn(openThread, 1, "native-open");

            yield* TestClock.adjust(IDLE_MS);
            assert.deepEqual([...(yield* Ref.get(state)).unloadedNativeThreadIds].toSorted(), [
              "native-open",
              "native-waiting-stale",
            ]);
            yield* TestClock.adjust(HOUR_MS - IDLE_MS - 1_000);
            assert.isTrue(yield* manager.isLive(providerSessionId));
            assert.notInclude(
              (yield* Ref.get(state)).unloadedNativeThreadIds,
              "native-waiting-current",
            );
            yield* TestClock.adjust("1 second");
            assert.include(
              (yield* Ref.get(state)).unloadedNativeThreadIds,
              "native-waiting-current",
            );
            assert.isFalse(yield* manager.isLive(providerSessionId));
          }),
        );
      }),
  );

  it.effect("ignores the waiting hold under memory pressure", () =>
    Effect.gen(function* () {
      const state = yield* Ref.make(emptyState);
      const waiting = yield* Ref.make<ReadonlySet<ThreadId>>(new Set());
      yield* Effect.gen(function* () {
        (yield* IdleWaitingThreads.IdleWaitingThreads).register((threadId) =>
          Ref.get(waiting).pipe(Effect.map((ids) => ids.has(threadId))),
        );
        const eventSink = yield* EventSink.EventSinkV2;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
        const threadId = ThreadId.make("thread-waiting-memory-pressure");
        yield* Ref.set(waiting, new Set([threadId]));
        const providerSessionId = yield* idAllocator.allocate.providerSession({
          providerInstanceId: modelSelection.instanceId,
          threadId,
        });
        yield* eventSink.write({
          events: [
            yield* makeThreadCreatedEvent({ idAllocator, threadId, now: yield* DateTime.now }),
          ],
        });
        yield* manager.open({ threadId, providerSessionId, modelSelection, runtimePolicy });
        // The Claude timer alone would keep it for an hour; the pressure sweep runs every 15 seconds.
        yield* TestClock.adjust(IDLE_MS + 15_000);
        assert.isFalse(yield* manager.isLive(providerSessionId));
      }).pipe(
        Effect.provide(
          layerTest({
            state,
            driver: ProviderDriverKind.make("claudeAgent"),
            serverSettingsLayer: ServerSettings.layerTest({
              claudeIdleCloseMemoryThresholdPercent: 20,
            }),
            hostResourcesLayer: Layer.succeed(HostResources, {
              read: Effect.succeed({
                availableMemoryBytes: 18,
                totalMemoryBytes: 100,
                sampledAt: 0,
                cpuUtilization: null,
                cpuCount: 1,
              }),
              pressure: Stream.empty,
              readPressure: Effect.succeed(CALM_HOST_PRESSURE),
            }),
          }).pipe(Layer.provideMerge(IdleWaitingThreads.layer)),
        ),
      );
    }),
  );
}
