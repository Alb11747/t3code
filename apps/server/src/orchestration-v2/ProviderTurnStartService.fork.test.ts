import { AcpTransportError } from "effect-acp/errors";
import { CODEX_USAGE_RECHECK_MS } from "@t3tools/shared/usageLimits";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "vite-plus/test";
import { it as effectIt } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { PROVIDER_SEND_TURN_MAX_INPUT_CHARS } from "@t3tools/contracts/chatAttachment";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import {
  expandAssistantCitationsForProvider,
  serializeAssistantCitation,
} from "@t3tools/shared/assistantCitations";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as ServerSettings from "../serverSettings.ts";
import * as ClaudeKeepWarm from "../provider/ClaudeKeepWarm.fork.ts";
import * as ThreadAccountRouting from "../provider/ThreadAccountRouting.fork.ts";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import * as CodexLaunchRoutes from "../usage/CodexLaunchRoutes.fork.ts";
import { codexRouteKey } from "../usage/CodexRouteAdmission.fork.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import * as HostPowerMonitor from "../background/HostPowerMonitor.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as ProviderTurnStart from "./ProviderTurnStartService.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";

import {
  nextTurnSelectionHarness,
  runSelection,
} from "./SteeringCompletion.integration.fork.testkit.ts";

type ReplayOptions = NonNullable<Parameters<typeof nextTurnSelectionHarness>[1]>;

const prepareStart = Effect.fn("prepareStart")(function* ({
  messageId = MessageId.make("message"),
  prepareTurn,
  check,
  quotaWait = "until-reset",
  text = "Resume when quota returns.",
  prepareThread,
  freshSchedule,
  ...options
}: ReplayOptions & {
  /** Replaces the default plan-only setup and returns the thread to start. */
  prepareThread?: (
    created: ThreadId,
  ) => Effect.Effect<
    ThreadId,
    Orchestrator.OrchestratorV2Error | EventSink.EventSinkV2Error,
    Orchestrator.OrchestratorV2 | EventSink.EventSinkV2
  >;
  freshSchedule?: boolean;
  messageId?: MessageId;
  prepareTurn?: (typeof ThreadAccountRouting.ThreadAccountRouting.Service)["prepareTurn"];
  check?: (typeof ThreadUsage.ThreadUsageCheck.Service)["check"];
  quotaWait?: "default" | "until-reset" | "return-error";
  text?: string;
} = {}) {
  const routing = yield* ThreadAccountRouting.ThreadAccountRouting;
  const usage = yield* ThreadUsage.ThreadUsageCheck;
  const { layer, createThread, started, databaseLayer, events, eventsByInstance } =
    yield* nextTurnSelectionHarness("provider-start", {
      beforePrompt: (turn) => turn.beforeCodexSubmission?.() ?? Effect.void,
      ...options,
    });
  const runtime = yield* Layer.build(
    ProviderRuntimeRecovery.layer.pipe(
      Layer.provide(IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom))),
      Layer.provide(
        ProjectionStore.layer.pipe(Layer.provide(Layer.merge(databaseLayer, NodeCrypto.layer))),
      ),
      Layer.provideMerge(layer),
      Layer.provide(
        Layer.succeed(ThreadAccountRouting.ThreadAccountRouting, {
          ...routing,
          prepareTurn: prepareTurn ?? routing.prepareTurn,
        }),
      ),
      Layer.provide(
        Layer.succeed(ThreadUsage.ThreadUsageCheck, { ...usage, check: check ?? usage.check }),
      ),
      Layer.provide(databaseLayer),
    ),
  );
  return yield* Effect.gen(function* () {
    const created = yield* createThread;
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    const settings = yield* ServerSettings.ServerSettingsService;
    const threadId = prepareThread === undefined ? created : yield* prepareThread(created);
    if (prepareThread === undefined)
      yield* orchestrator.dispatch({
        type: "thread.metadata.update",
        threadId,
        commandId: CommandId.make("plan"),
        planUsageOnly: true,
        codexQuotaWait: quotaWait,
      });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      threadId,
      commandId: CommandId.make("dispatch"),
      messageId,
      ...(freshSchedule
        ? { freshContext: true, scheduledTaskId: ScheduledTaskId.make("scheduled-task:retry") }
        : {}),
      text,
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    const service = yield* ProviderTurnStart.ProviderTurnStartServiceV2;
    const projection = orchestrator.getThreadProjection(threadId);
    const read = projection.pipe(Effect.map((p) => p.runs[0]!));
    const runId = (yield* read).id;
    // Direct calls bypass the worker's per-attempt fiber. An early return (e.g. login mismatch)
    // can leave the baseline writing Git objects when the test scope removes the workspace.
    const startAttempt = (input: Parameters<typeof service.start>[0]) =>
      Effect.awaitAllChildren(service.start(input));
    const start = startAttempt({ threadId, runId });
    const replay = (
      held: OrchestrationV2ThreadProjection["runs"][number],
      revision?: number,
      willRetry = false,
    ) =>
      startAttempt({
        threadId,
        runId,
        willRetry,
        codexHoldToken: held.codexUsageHold!.token,
        ...(revision === undefined ? {} : { codexWakeRevision: revision }),
      });
    const save = Effect.fn("save")(function* (
      runs: OrchestrationV2ThreadProjection["runs"],
      messages: OrchestrationV2ThreadProjection["messages"] = [],
    ) {
      const occurredAt = yield* DateTime.now;
      yield* sink.write({
        events: [
          ...runs.map((payload) => ({
            type: "run.updated" as const,
            runId: payload.id,
            id: EventId.make("run:" + payload.id),
            threadId,
            occurredAt,
            payload,
          })),
          ...messages.map((payload) => ({
            type: "message.updated" as const,
            id: EventId.make("message:" + payload.id),
            threadId,
            occurredAt,
            payload,
          })),
        ],
      });
    });
    return {
      read,
      projection,
      start,
      startAttempt,
      replay,
      started,
      sink,
      settings,
      save,
      orchestrator,
      threadId,
      runtime,
      events,
      eventsByInstance,
      sessions: yield* ProviderSessionManager.ProviderSessionManagerV2,
    };
  }).pipe(Effect.provide(runtime));
});
const withHold = Effect.fn("withHold")(function* (
  check: (typeof ThreadUsage.ThreadUsageCheck.Service)["check"],
  quotaWait: "default" | "until-reset" = "until-reset",
) {
  const { start, read, replay, started, sink } = yield* prepareStart({ check, quotaWait });
  const runId = (yield* read).id;
  yield* start;
  const held = yield* read;
  expect(held.id).toBe(runId);
  expect(started).toHaveLength(0);
  return {
    held,
    read,
    replay: (revision?: number, willRetry = false) => replay(held, revision, willRetry),
    started,
    sink,
    start,
  };
});

effectIt.effect("keeps a held default run held on a new reset-less limit at its deadline", () =>
  Effect.gen(function* () {
    const now = Date.parse("2026-12-02T12:00:00Z");
    const first = DateTime.formatIso(DateTime.makeUnsafe(now + 30 * 60_000));
    yield* TestClock.setTime(now);
    const context = {
      instanceId: ProviderInstanceId.make("codex"),
      model: runSelection.model,
      route: "hub" as const,
      funding: "plan-only" as const,
      generation: "first",
    };
    let wake = false;
    const { held, read, replay, started } = yield* withHold(
      () =>
        Effect.sync(() =>
          wake
            ? {
                status: "limited",
                resetAt: null,
                evidenceExpiresAt: DateTime.formatIso(DateTime.makeUnsafe(now + 45 * 60_000)),
                context,
              }
            : { status: "limited", resetAt: first, evidenceExpiresAt: first, context },
        ),
      "default",
    );
    expect(held.codexUsageHold).toMatchObject({ reason: "usage-limit", resetAt: first });
    wake = true;
    yield* TestClock.setTime(Date.parse(first));
    yield* replay();
    expect((yield* read)?.status).toBe("starting");
    expect((yield* read)?.codexUsageHold).toMatchObject({ resetAt: null });
    expect(started).toHaveLength(0);
  }),
);

effectIt.effect.each(["until-reset", "default"] as const)(
  "skips T3's turn-end compaction while Codex has no usage left (%s)",
  (quotaWait) =>
    Effect.gen(function* () {
      const { start, read, started } = yield* prepareStart({
        // Its text would fail this empty thread before admission.
        messageId: MessageId.make("idle-compact:turn-end:run"),
        quotaWait,
        check: () => Effect.succeed({ status: "limited", resetAt: null }),
      });
      yield* start;
      // Never started, so the turn before it stays the latest and the queue goes on.
      expect(yield* read).toMatchObject({ status: "cancelled", startedAt: null });
      expect((yield* read).codexUsageHold ?? null).toBeNull();
      expect(started).toHaveLength(0);
    }),
);

effectIt.effect("releases a plan-only hold when its windowless backend flag expires", () =>
  Effect.gen(function* () {
    const now = Date.parse("2026-12-02T12:00:00Z");
    const expiry = DateTime.makeUnsafe(now + CODEX_USAGE_RECHECK_MS);
    const evidenceExpiresAt = DateTime.formatIso(expiry);
    yield* TestClock.setTime(now);
    let unavailable = false;
    const { held, read, replay, started } = yield* withHold(() =>
      Effect.sync(() =>
        unavailable
          ? { status: "unknown" }
          : {
              status: "limited",
              resetAt: null,
              evidenceExpiresAt,
              context: {
                instanceId: ProviderInstanceId.make("codex"),
                model: runSelection.model,
                route: "native" as const,
                funding: "plan-only" as const,
                generation: "first",
              },
            },
      ),
    );
    const hold = held.codexUsageHold!;
    expect(hold).toMatchObject({ reason: "usage-limit", resetAt: null, evidenceExpiresAt });

    const startHeld = replay();
    unavailable = true;
    yield* TestClock.setTime(DateTime.toEpochMillis(expiry) - 1);
    expect(yield* startHeld).toMatchObject({ availableAt: expiry });
    expect((yield* read)?.codexUsageHold).toEqual(hold);
    expect(started).toHaveLength(0);

    yield* TestClock.setTime(DateTime.toEpochMillis(expiry));
    yield* startHeld;
    expect(started).toHaveLength(1);
    expect((yield* read)?.codexUsageHold).toBeNull();
  }),
);

effectIt.effect.each([false, true])(
  "keeps a direct hold to its deadline, but releases one from the former admission (old: %s)",
  (old) =>
    Effect.gen(function* () {
      const now = Date.parse("2026-12-02T12:00:00Z");
      const until = DateTime.makeUnsafe(now + CODEX_USAGE_RECHECK_MS);
      const at = DateTime.formatIso(until);
      yield* TestClock.setTime(now);
      let unavailable = false;
      const stable = {
        instanceId: ProviderInstanceId.make("codex"),
        model: runSelection.model,
        route: "native",
        funding: "plan-only",
        generation: "direct",
      } as const;
      const saved = old ? { ...stable, generation: "a1b2", credentialEpoch: "epoch" } : stable;
      const { held, read, replay, started } = yield* withHold(() =>
        Effect.sync(() =>
          unavailable
            ? {
                status: "unknown",
                context: stable,
              }
            : { status: "limited", resetAt: at, evidenceExpiresAt: at, context: saved },
        ),
      );
      const hold = held.codexUsageHold!;
      expect(hold).toMatchObject({ admissionContext: saved, evidenceExpiresAt: at });
      unavailable = true;
      yield* TestClock.setTime(DateTime.toEpochMillis(until) - 1);
      yield* replay();
      expect(started).toHaveLength(old ? 1 : 0);
      if (!old) expect((yield* read)?.codexUsageHold).toEqual(hold);
      yield* TestClock.setTime(DateTime.toEpochMillis(until));
      yield* replay();
      expect(started).toHaveLength(1);
    }),
);

effectIt.effect("parks a waking router hold and stores a new credential at the same deadline", () =>
  Effect.gen(function* () {
    const now = DateTime.makeUnsafe("2026-12-02T12:00:00Z");
    yield* TestClock.setTime(DateTime.toEpochMillis(now));
    const at = DateTime.formatIso(DateTime.add(now, { minutes: 15 }));
    let generation = "first";
    const { read, replay } = yield* withHold(() =>
      Effect.sync(() => {
        return {
          status: "limited",
          resetAt: at,
          evidenceExpiresAt: at,
          context: {
            instanceId: ProviderInstanceId.make("codex"),
            model: runSelection.model,
            route: "hub",
            funding: "plan-only",
            generation,
          },
        };
      }),
    );
    generation = "replacement";
    const delayed = yield* replay(3);
    expect({
      delay: delayed,
      generation: (yield* read)?.codexUsageHold?.admissionContext?.generation,
    }).toMatchObject({
      delay: { availableAt: DateTime.makeUnsafe(at) },
      generation: "replacement",
    });
  }),
);

effectIt.effect(
  "does not inherit a cache TTL across native sessions that reuse the provider thread ID",
  () =>
    Effect.gen(function* () {
      const { layer, startFirstTurn } = yield* nextTurnSelectionHarness("cache-ttl");
      const projection = yield* Effect.gen(function* () {
        const id = yield* startFirstTurn;
        return yield* (yield* Orchestrator.OrchestratorV2).getThreadProjection(id);
      }).pipe(Effect.provide(layer));
      const providerThread = projection.providerThreads[0]!;
      const attempt = { ...projection.attempts[0]!, nativeThreadId: "previous-native" };
      const history = {
        attempts: [attempt],
        providerTurns: [
          {
            id: ProviderTurnId.make("previous-native-turn"),
            providerThreadId: providerThread.id,
            nodeId: attempt.rootNodeId,
            runAttemptId: attempt.id,
            nativeTurnRef: null,
            ordinal: 1,
            status: "completed" as const,
            startedAt: projection.updatedAt,
            completedAt: projection.updatedAt,
            tokenUsage: {
              usedTokens: 100,
              updatedAt: DateTime.formatIso(projection.updatedAt),
              promptCacheTtlMs: 300_000,
            },
          },
        ],
      };
      const previous = {
        ...providerThread,
        nativeThreadRef: {
          driver: providerThread.driver,
          nativeId: "previous-native",
          strength: "strong" as const,
        },
      };
      const replacement = {
        ...previous,
        nativeThreadRef: { ...previous.nativeThreadRef, nativeId: "replacement-native" },
      };

      expect(ProviderTurnStart.previousNativePromptCacheTtl(history, previous)).toBe(300_000);
      expect(ProviderTurnStart.previousNativePromptCacheTtl(history, replacement)).toBeUndefined();
    }),
);
effectIt.effect.each([undefined, "inherit", "plan-only"] as const)(
  "starts with credits while the block is off and keeps the saved choice (%s)",
  (codexFunding) =>
    Effect.gen(function* () {
      const checks: unknown[] = [];
      const { start, projection, started, settings, orchestrator, threadId } = yield* prepareStart({
        check: ({ planUsageOnly, allowCodexCredits }) =>
          Effect.sync(() => {
            checks.push({ planUsageOnly, allowCodexCredits });
            return { status: "unknown" };
          }),
      });
      if (codexFunding !== undefined)
        yield* orchestrator.dispatch({
          type: "thread.metadata.update",
          threadId,
          commandId: CommandId.make("funding"),
          codexFunding,
        });
      const saved = (yield* projection).thread;
      yield* settings.updateSettings({ codexCreditBlockDisabled: true });
      yield* start;
      const credits = { planUsageOnly: false, allowCodexCredits: true };
      expect(checks).toEqual([credits]);
      expect(started).toHaveLength(1);
      expect(started[0]!.runtimePolicy).toMatchObject(credits);
      const { thread } = yield* projection;
      expect([thread.codexFunding, thread.planUsageOnly]).toEqual([
        saved.codexFunding,
        saved.planUsageOnly,
      ]);
    }),
);

const plan = { planUsageOnly: true, allowCodexCredits: false };
const credits = { planUsageOnly: false, allowCodexCredits: true };
const unmarked = { planUsageOnly: false, allowCodexCredits: false };

// The parent is plan-only, and new threads may spend credits by default.
effectIt.effect.each([
  { funding: { codexFunding: "allow-credits" }, first: credits },
  { funding: { codexFunding: "inherit" }, first: unmarked },
  { funding: { codexQuotaWait: "return-error" }, first: plan },
  { funding: {}, first: plan },
] as const)("a new child's first check uses $funding", ({ funding, first }) =>
  Effect.gen(function* () {
    const checks: unknown[] = [];
    const { projection, settings, orchestrator, threadId, startAttempt, started } =
      yield* prepareStart({
        check: ({ planUsageOnly, allowCodexCredits }) =>
          Effect.sync(() => {
            checks.push({ planUsageOnly, allowCodexCredits });
            return { status: "unknown" };
          }),
      });
    yield* settings.updateSettings({ codexPlanUsageOnly: false });
    const parent = (yield* projection).runs[0]!;
    const commandId = CommandId.make("delegate");
    yield* orchestrator.dispatch({
      type: "delegated_task.request",
      commandId,
      parentThreadId: threadId,
      parentRunId: parent.id,
      parentNodeId: parent.rootNodeId!,
      task: "Review the diff.",
      modelSelection: runSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      createdBy: "agent",
      creationSource: "mcp",
      ...funding,
    });
    const child = yield* orchestrator.getThreadProjection(
      IdAllocator.derive.delegatedTaskThread({ commandId }),
    );
    expect(checks).toEqual([]);
    yield* startAttempt({ threadId: child.thread.id, runId: child.runs[0]!.id });
    expect(checks).toEqual([first]);
    expect(started.at(-1)?.runtimePolicy).toMatchObject(first);
  }),
);

const claude = {
  instanceId: ProviderInstanceId.make("claudeAgent"),
  driver: ProviderDriverKind.make("claudeAgent"),
};
const claudeSelection = { instanceId: claude.instanceId, model: "claude-opus-5-6" };

effectIt.effect(
  "a stale Claude worker cannot queue under the replacement attempt or settle after Stop",
  () =>
    Effect.gen(function* () {
      const checking = yield* Deferred.make<void>();
      const finish = yield* Deferred.make<void>();
      let checkingOwner = false;
      const { projection, orchestrator, threadId, startAttempt, started, sink } =
        yield* prepareStart({
          switchTargets: [claude],
          check: () =>
            Effect.gen(function* () {
              expect(checkingOwner).toBe(true);
              yield* Deferred.succeed(checking, undefined);
              yield* Deferred.await(finish);
              return { status: "limited", resetAt: "2030-01-01T00:00:00Z" } as const;
            }),
        });
      const parent = (yield* projection).runs[0]!;
      const commandId = CommandId.make("delegate-claude");
      yield* orchestrator.dispatch({
        type: "delegated_task.request",
        commandId,
        parentThreadId: threadId,
        parentRunId: parent.id,
        parentNodeId: parent.rootNodeId!,
        task: "Review.",
        modelSelection: claudeSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        createdBy: "agent",
        creationSource: "mcp",
        planUsageOnly: true,
      });
      const childId = IdAllocator.derive.delegatedTaskThread({ commandId });
      const child = orchestrator.getThreadProjection(childId);
      const initial = yield* child;
      const run = initial.runs[0]!;
      let released = 0;
      yield* startAttempt({
        threadId: childId,
        runId: run.id,
        attemptId: RunAttemptId.make("superseded"),
        launchSlot: {
          capacity: 1,
          release: Effect.sync(() => {
            released++;
          }),
        },
      });
      expect(released).toBe(0);
      // Normal start effects can omit attemptId. Replace the attempt exactly
      // when acquire releases the worker slot, before it returns a permit.
      const attemptId = RunAttemptId.make("replacement");
      const event = { threadId: childId, runId: run.id, occurredAt: yield* DateTime.now };
      const restart = sink
        .write({
          events: [
            {
              ...event,
              id: EventId.make("replacement-attempt"),
              type: "run-attempt.updated",
              payload: { ...initial.attempts[0]!, id: attemptId, attemptOrdinal: 2 },
            },
            {
              ...event,
              id: EventId.make("restart"),
              type: "run.updated",
              payload: { ...run, activeAttemptId: attemptId },
            },
          ],
        })
        .pipe(Effect.orDie);
      yield* startAttempt({
        threadId: childId,
        runId: run.id,
        launchSlot: { capacity: 1, release: restart },
      });
      expect((yield* child).runs[0]?.activeAttemptId).toBe(attemptId);
      checkingOwner = true;
      const owner = { threadId: childId, runId: run.id, attemptId };
      const waiting = yield* startAttempt(owner).pipe(Effect.forkScoped);
      yield* Deferred.await(checking);
      yield* orchestrator.dispatch({
        type: "run.interrupt",
        threadId: childId,
        runId: run.id,
        commandId: CommandId.make("stop"),
      });
      const stopped = (yield* child).runs[0]!;
      expect(stopped.status).not.toBe("starting");
      yield* Deferred.succeed(finish, undefined);
      yield* Fiber.join(waiting);
      yield* startAttempt(owner);
      expect((yield* child).runs[0]).toEqual(stopped);
      expect(started).toHaveLength(0);
    }),
);

effectIt.effect(
  "continues on Claude after Codex runs out of quota without asking Codex for a summary",
  () =>
    Effect.gen(function* () {
      const { start, read, started, startAttempt, threadId, orchestrator, projection } =
        yield* prepareStart({
          switchTargets: [claude],
          quotaWait: "return-error",
          check: ({ modelSelection }) =>
            Effect.succeed(
              modelSelection.instanceId === claude.instanceId
                ? { status: "available" }
                : { status: "limited", resetAt: null },
            ),
        });
      yield* start;
      expect((yield* read).status).toBe("failed");
      expect(started).toHaveLength(0);
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        threadId,
        commandId: CommandId.make("escape"),
        messageId: MessageId.make("message:escape"),
        text: "Continue from the handoff note.",
        attachments: [],
        modelSelection: claudeSelection,
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const runId = (yield* projection).runs.at(-1)!.id;
      yield* startAttempt({ threadId, runId });
      expect(started).toHaveLength(1);
      expect(started[0]?.providerThread.providerInstanceId).toBe(claude.instanceId);
      expect(started[0]?.message.text.split("Continue from the handoff note.")).toHaveLength(2);
      const notices = (yield* projection).turnItems.filter(
        (entry) => entry.type === "system_notice" && entry.title === "Conversation context",
      );
      expect(notices).toEqual([]);
    }),
);

type SavedFunding = Pick<
  OrchestrationV2ThreadProjection["thread"],
  "planUsageOnly" | "codexFunding" | "codexQuotaWait"
>;
type FundingStep =
  | { readonly saved: SavedFunding }
  | { readonly set: SavedFunding }
  | { readonly to: "claude" | "codex" };
const applyFundingStep = Effect.fn("applyFundingStep")(function* (
  threadId: ThreadId,
  step: FundingStep,
  key: string,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const commandId = CommandId.make(`funding:${key}`);
  if ("set" in step) {
    yield* orchestrator.dispatch({
      type: "thread.metadata.update",
      commandId,
      threadId,
      ...step.set,
    });
  } else if ("to" in step) {
    yield* orchestrator.dispatch({
      type: "thread.model-selection.set",
      commandId,
      threadId,
      modelSelection: step.to === "claude" ? claudeSelection : runSelection,
    });
  } else {
    // As a thread an older T3 Code wrote, not through today's commands.
    const { thread } = yield* orchestrator.getThreadProjection(threadId);
    yield* (yield* EventSink.EventSinkV2).write({
      events: [
        {
          type: "thread.metadata-updated",
          id: EventId.make(`funding:${key}`),
          threadId,
          occurredAt: yield* DateTime.now,
          payload: {
            ...thread,
            planUsageOnly: undefined,
            codexFunding: undefined,
            codexQuotaWait: undefined,
            ...step.saved,
          },
        },
      ],
    });
  }
});

// rules.md#codex-credit-limits. Credits are allowed by default, so a lost limit spends them.
effectIt.effect.each([
  { name: "a thread saved with the old flag alone", steps: [{ saved: { planUsageOnly: true } }] },
  { name: "a thread created with the old flag", create: { planUsageOnly: true }, steps: [] },
  {
    name: "plan-only, on Claude with the flag turned on and off",
    steps: [
      { set: { codexFunding: "plan-only" } },
      { to: "claude" },
      { set: { planUsageOnly: true } },
      { set: { planUsageOnly: false } },
      { to: "codex" },
    ],
    waits: false,
  },
  {
    name: "created with the flag, on Claude with it turned off",
    create: { planUsageOnly: true },
    steps: [{ to: "claude" }, { set: { planUsageOnly: false } }, { to: "codex" }],
  },
  {
    name: "a task's plan-only saved again with the flag",
    create: { planUsageOnly: true, codexFunding: "plan-only" },
    steps: [],
  },
  {
    name: "a task's plan-only saved again without the flag",
    create: { codexFunding: "plan-only" },
    steps: [],
    waits: false,
  },
  {
    name: "credits allowed, on Claude with the flag turned on",
    steps: [
      { set: { codexFunding: "allow-credits" } },
      { to: "claude" },
      { set: { planUsageOnly: true } },
      { to: "codex" },
    ],
  },
] as ReadonlyArray<{
  readonly name: string;
  readonly create?: SavedFunding;
  readonly steps: ReadonlyArray<FundingStep>;
  readonly waits?: false;
}>)("stays on plan quota at its first check: $name", ({ create, steps, waits = true }) =>
  Effect.gen(function* () {
    const now = Date.parse("2026-12-02T12:00:00Z");
    yield* TestClock.setTime(now);
    const resetAt = DateTime.formatIso(DateTime.makeUnsafe(now + 3 * 24 * 60 * 60_000));
    const checks: unknown[] = [];
    const { start, read, started, settings } = yield* prepareStart({
      switchTargets: [claude],
      prepareThread: (created) =>
        Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          let threadId = created;
          if (create !== undefined) {
            const { projectId, worktreePath } = (yield* orchestrator.getThreadProjection(created))
              .thread;
            threadId = ThreadId.make("thread:created-with-funding");
            yield* orchestrator.dispatch({
              type: "thread.create",
              commandId: CommandId.make("funding:create"),
              threadId,
              projectId,
              title: "Funding",
              modelSelection: runSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath,
              createdBy: "agent",
              creationSource: "mcp",
              ...create,
            });
          }
          for (const [index, step] of steps.entries())
            yield* applyFundingStep(threadId, step, String(index));
          return threadId;
        }),
      check: ({ planUsageOnly, allowCodexCredits }) =>
        Effect.sync(() => {
          checks.push({ planUsageOnly, allowCodexCredits });
          return { status: "limited", resetAt };
        }),
    });
    yield* settings.updateSettings({ codexPlanUsageOnly: false });
    yield* start;
    expect(checks).toEqual([plan]);
    expect(started).toHaveLength(0);
    expect((yield* read).codexUsageHold?.reason).toBe(waits ? "usage-limit" : undefined);
  }),
);

effectIt.effect(
  "the old flag set on Codex follows the thread to Claude until it is turned off",
  () =>
    Effect.gen(function* () {
      const limits: Array<unknown> = [];
      yield* prepareStart({
        switchTargets: [claude],
        prepareThread: (threadId) =>
          Effect.gen(function* () {
            const orchestrator = yield* Orchestrator.OrchestratorV2;
            const steps: ReadonlyArray<FundingStep> = [
              { set: { planUsageOnly: true } },
              { to: "claude" },
              { to: "codex" },
              { set: { planUsageOnly: false } },
              { to: "claude" },
            ];
            for (const [index, step] of steps.entries()) {
              yield* applyFundingStep(threadId, step, String(index));
              const { thread } = yield* orchestrator.getThreadProjection(threadId);
              limits.push([thread.planUsageOnly, thread.codexFunding, thread.codexQuotaWait]);
            }
            return threadId;
          }),
        check: () => Effect.succeed({ status: "unknown" }),
      });
      const on = [true, "plan-only", "until-reset"];
      const off = [false, "inherit", "until-reset"];
      expect(limits).toEqual([on, on, on, off, off]);
    }),
);

effectIt.effect.each([true, false])(
  "a Claude child given the old flag (%s) keeps a plan-only parent's limit on Codex",
  (planUsageOnly) =>
    Effect.gen(function* () {
      const checks: unknown[] = [];
      const { projection, settings, orchestrator, threadId, startAttempt, sink, runtime } =
        yield* prepareStart({
          switchTargets: [claude],
          check: ({ planUsageOnly, allowCodexCredits }) =>
            Effect.sync(() => {
              checks.push({ planUsageOnly, allowCodexCredits });
              return { status: "unknown" };
            }),
        });
      yield* settings.updateSettings({ codexPlanUsageOnly: false });
      const parent = (yield* projection).runs[0]!;
      const commandId = CommandId.make("delegate");
      yield* orchestrator.dispatch({
        type: "delegated_task.request",
        commandId,
        parentThreadId: threadId,
        parentRunId: parent.id,
        parentNodeId: parent.rootNodeId!,
        task: "Review the diff.",
        modelSelection: claudeSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        createdBy: "agent",
        creationSource: "mcp",
        planUsageOnly,
      });
      const childId = IdAllocator.derive.delegatedTaskThread({ commandId });
      const child = orchestrator.getThreadProjection(childId);
      // Its Claude run ends before it starts, so the next message is its first on Codex.
      const run = (yield* child).runs[0]!;
      const occurredAt = yield* DateTime.now;
      yield* sink.write({
        events: [
          {
            type: "run.updated",
            runId: run.id,
            id: EventId.make("child-run-ended"),
            threadId: childId,
            occurredAt,
            payload: { ...run, status: "cancelled", completedAt: occurredAt },
          },
        ],
      });
      yield* applyFundingStep(childId, { to: "codex" }, "child").pipe(Effect.provide(runtime));
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        threadId: childId,
        commandId: CommandId.make("child-message"),
        messageId: MessageId.make("child-message"),
        text: "Go on with Codex.",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "agent",
        creationSource: "mcp",
      });
      yield* startAttempt({ threadId: childId, runId: (yield* child).runs.at(-1)!.id });
      expect(checks).toEqual([plan]);
    }),
);

effectIt.effect.each([
  { route: "native", release: "a positive reading" },
  { route: "hub", release: "a positive reading" },
  { route: "hub", release: "its deadline" },
  { route: "hub", release: "a credit grant for the run" },
] as const)(
  "turning the credit block off keeps a $route hold until $release",
  ({ route, release }) =>
    Effect.gen(function* () {
      const sourceId = UsageLimitSourceId.make("hub");
      const now = Date.parse("2026-12-02T12:00:00Z");
      const at = DateTime.formatIso(DateTime.makeUnsafe(now + CODEX_USAGE_RECHECK_MS));
      yield* TestClock.setTime(now);
      let status: "limited" | "unknown" | "available" = "limited";
      const { start, read, replay, started, settings, orchestrator, threadId } =
        yield* prepareStart({
          quotaWait: "until-reset",
          check: ({ allowCodexCredits }) =>
            Effect.sync(() => {
              const context = {
                instanceId: ProviderInstanceId.make("codex"),
                model: runSelection.model,
                route,
                funding: allowCodexCredits ? ("credit-enabled" as const) : ("plan-only" as const),
                generation: "first",
                ...(route === "hub"
                  ? {
                      sourceId,
                      sourceIdentity: "identity",
                      ...(allowCodexCredits ? { grant: true as const } : {}),
                    }
                  : { credentialEpoch: "epoch" }),
              };
              return status === "limited"
                ? { status, resetAt: at, evidenceExpiresAt: at, context }
                : { status, context };
            }),
        });
      yield* settings.updateSettings({
        usageLimitSources: {
          [sourceId]: {
            kind: "cliproxy",
            url: "https://hub.test",
            managementKey: "k",
            enabled: true,
          },
        },
      });
      yield* start;
      const held = yield* read;
      expect(held.codexUsageHold).toMatchObject({ reason: "usage-limit" });
      yield* settings.updateSettings({ codexCreditBlockDisabled: true });
      status = "unknown";
      yield* replay(held);
      expect(started).toHaveLength(0);
      expect((yield* read).codexUsageHold).toMatchObject({ reason: "usage-limit", resetAt: at });
      if (release === "its deadline") yield* TestClock.setTime(Date.parse(at));
      else if (release === "a positive reading") status = "available";
      else
        yield* orchestrator.dispatch({
          type: "thread.metadata.update",
          threadId,
          commandId: CommandId.make("grant"),
          allowCodexCreditsForRunId: held.id,
        });
      yield* replay(yield* read);
      expect(started).toHaveLength(1);
      expect(started[0]!.runtimePolicy.allowCodexCredits).toBe(true);
    }),
);

describe("restored Codex hub holds", () => {
  const held = {
    instanceId: ProviderInstanceId.make("codex"),
    model: "gpt-5",
    funding: "plan-only",
    route: "hub",
    generation: "router-1",
    sourceId: UsageLimitSourceId.make("hub"),
    sourceIdentity: "identity-a",
  } as const;
  const sources = {
    [held.sourceId]: {
      kind: "cliproxy",
      url: "https://hub.test",
      managementKey: "k",
      enabled: true,
    },
  } as unknown as Parameters<typeof ProviderTurnStart.keepsCodexHold>[2];

  it.each([
    ["a failed launch read", { status: "unknown" }, sources, true],
    [
      "an unknown preview on the same source",
      { status: "unknown", route: "hub", context: { ...held, generation: "unverified" } },
      sources,
      true,
    ],
    [
      "an unreadable pool",
      { status: "unknown", route: "hub", context: { ...held, sourceIdentity: undefined } },
      sources,
      true,
    ],
    ["a source missing from a snapshot", { status: "unknown", route: "other" }, sources, true],
    [
      "a repointed source",
      { status: "unknown", route: "hub", context: { ...held, sourceIdentity: "identity-b" } },
      sources,
      false,
    ],
    ["a workspace now on native Codex", { status: "unknown", route: "native" }, sources, false],
    ["settings without the source", { status: "unknown" }, {}, false],
  ] as const)("only positive evidence releases one: %s", (_name, reading, configured, kept) => {
    expect(
      ProviderTurnStart.keepsCodexHold(
        held,
        reading as ThreadUsage.UsageVerdict,
        configured as never,
      ),
    ).toBe(kept);
  });
});

effectIt.effect("starts one provider turn with the queued reports in delivery order", () =>
  Effect.gen(function* () {
    const {
      start,
      projection: readProjection,
      started,
      save,
    } = yield* prepareStart({ text: "First report." });
    const projection = yield* readProjection;
    const run = projection.runs[0]!;
    const first = {
      ...projection.messages[0]!,
      createdBy: "agent" as const,
      creationSource: "mcp" as const,
      senderThreadId: ThreadId.make("sender:first"),
    };
    const second = {
      ...first,
      id: MessageId.make("message:second"),
      senderThreadId: ThreadId.make("sender:second"),
      text: "Second report.",
    };
    const restored = {
      ...second,
      id: MessageId.make("message:restored"),
      runId: RunId.make("run:restored"),
      text: "Restored to the queue.",
    };
    yield* save(
      [
        {
          ...run,
          queuedReportMessageIds: [second.id, restored.id],
        },
      ],
      [restored, second, first],
    );

    yield* start;

    expect(started).toHaveLength(1);
    expect(started[0]!.message.text).toBe(
      [
        '[T3 Code: the agent in T3 thread "sender:first" sent this message, not the user.]',
        "First report.",
        '[T3 Code: the agent in T3 thread "sender:second" sent this message, not the user.]',
        "Second report.",
      ].join("\n\n"),
    );
  }),
);

effectIt.effect("names the user again when a turn restarts with its recorded FYI", () =>
  Effect.gen(function* () {
    const {
      start,
      projection: readProjection,
      started,
      save,
    } = yield* prepareStart({ text: "Pick option A." });
    const projection = yield* readProjection;
    const run = projection.runs[0]!;
    const fyi = {
      ...projection.messages[0]!,
      id: MessageId.make("message:fyi"),
      createdBy: "agent" as const,
      creationSource: "mcp" as const,
      senderThreadId: ThreadId.make("sender:fyi"),
      text: "Build finished.",
    };
    yield* save([{ ...run, queuedReportMessageIds: [fyi.id] }], [fyi]);

    yield* start;

    const { text, literalTextBefore } = started[0]!.message;
    const prompt = "[T3 Code: the user sent this message.]\n\nPick option A.";
    expect(text).toBe(
      [
        '[T3 Code: the agent in T3 thread "sender:fyi" sent this message, not the user.]',
        "Build finished.",
        prompt,
      ].join("\n\n"),
    );
    expect(text.slice(literalTextBefore)).toBe(prompt);
  }),
);

effectIt.effect(
  "rebuilds a combined report with its passive FYI when starting a recorded batch",
  () =>
    Effect.gen(function* () {
      const {
        start,
        projection: readProjection,
        started,
        save,
      } = yield* prepareStart({ text: "Read pending messages." });
      const projection = yield* readProjection;
      const run = projection.runs[0]!;
      const lead = {
        ...projection.messages[0]!,
        createdBy: "agent" as const,
        creationSource: "mcp" as const,
        senderThreadId: ThreadId.make("sender:lead"),
      };
      const reporter = ThreadId.make("sender:reporter");
      const fyi = {
        ...lead,
        id: MessageId.make("message:fyi"),
        senderThreadId: reporter,
        text: "Build finished.",
        createdBy: "agent" as const,
        creationSource: "mcp" as const,
      };
      const report = {
        ...lead,
        id: MessageId.make("message:report"),
        notification: {
          source: { kind: "reporting_thread" as const, childThreadId: reporter },
          summary: "Reporter finished",
          outcome: "completed" as const,
        },
        text: "[T3 Code: Reporter finished.]\n\nIts final message:\nLatest answer.",
      };
      yield* save(
        [
          { ...run, queuedReportMessageIds: [fyi.id, report.id] },
          {
            ...run,
            id: RunId.make("run:fyi"),
            ordinal: run.ordinal + 1,
            userMessageId: fyi.id,
            status: "cancelled",
            inboxOnly: true,
          },
        ],
        [lead, fyi, report],
      );

      yield* start;

      const prompt = started[0]!.message.text;
      expect(prompt).toContain("finished 1 turn and sent 1 FYI");
      expect(prompt).toContain("FYI: Build finished.");
      expect(prompt).toContain("Latest answer.");
      expect(prompt?.endsWith("Read pending messages.")).toBe(true);
      expect(prompt?.match(/Build finished\./gu)).toHaveLength(1);
    }),
);

effectIt.effect("rejects citation expansion before opening a provider session", () =>
  Effect.gen(function* () {
    const marker = serializeAssistantCitation({
      version: 1,
      environmentId: EnvironmentId.make("env"),
      threadId: ThreadId.make("thread"),
      messageId: MessageId.make("assistant"),
      text: "\u0001".repeat(8_000),
      start: 0,
      end: 8_000,
      prefix: "",
      suffix: "",
    });
    const text = "x".repeat(80_000) + marker;
    expect(text.length).toBeLessThan(PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
    expect(expandAssistantCitationsForProvider(text).length).toBeGreaterThan(
      PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
    );
    const { start, projection: readProjection, started, save } = yield* prepareStart();
    yield* save([], [{ ...(yield* readProjection).messages[0]!, text }]);
    yield* start;
    expect((yield* readProjection).providerSessions).toHaveLength(0);
    expect(started).toHaveLength(0);
    expect((yield* readProjection).runs.at(-1)?.status).toBe("failed");
    expect((yield* readProjection).turnItems.filter((item) => item.type === "error")).toMatchObject(
      [
        {
          type: "error",
          failure: { class: "validation_error", message: expect.stringContaining("120,000") },
        },
      ],
    );
    expect((yield* readProjection).messages[0]?.text).toBe(text);
  }),
);

for (const previousMessages of [[], ["/compact", " /COMPACT "]]) {
  effectIt.effect(
    `rejects compaction without conversation context after ${previousMessages.length} prior compactions`,
    () =>
      Effect.gen(function* () {
        const { start, projection, started, save } = yield* prepareStart({ text: "/compact" });
        const message = (yield* projection).messages[0]!;
        if (previousMessages.length)
          yield* save(
            [],
            previousMessages.map((text, index) => ({
              ...message,
              id: MessageId.make("prior:" + index),
              runId: null,
              text,
            })),
          );

        yield* start;
        const saved = yield* projection;
        expect(started).toHaveLength(0);
        expect(saved.providerSessions).toHaveLength(0);
        expect(saved.runs.at(-1)?.status).toBe("failed");
        expect(saved.turnItems.filter((item) => item.type === "error")).toMatchObject([
          {
            type: "error",
            failure: {
              class: "validation_error",
              message: "Start a conversation before compacting this thread.",
            },
          },
        ]);
      }),
  );
}

function intercept<S extends object, K extends keyof S>(service: S, key: K, run: S[K]) {
  const original = service[key];
  service[key] = run;
  return {
    [Symbol.dispose]() {
      service[key] = original;
    },
  };
}
effectIt.effect(
  "holds the original Codex start across failed reads and executes it once when quota returns",
  () =>
    Effect.gen(function* () {
      const resetAt = "2026-12-03T12:00:00.000Z";
      yield* TestClock.setTime(Date.parse(resetAt) - 86_400_000);
      let usage: ThreadUsage.UsageVerdict = {
        status: "limited",
        resetAt,
        context: {
          instanceId: ProviderInstanceId.make("codex"),
          model: runSelection.model,
          route: "native",
          funding: "plan-only",
          generation: "first",
          credentialEpoch: "epoch",
        },
      };
      const { start, replay, read, sink, held, started } = yield* withHold(() =>
        Effect.sync(() => usage),
      );
      expect(held.codexUsageHold).toMatchObject({ reason: "usage-limit", resetAt });
      usage = { status: "unknown" };
      yield* TestClock.setTime(Date.parse(resetAt) - 1);
      expect(yield* replay()).toMatchObject({ availableAt: expect.anything() });
      expect((yield* read).codexUsageHold).toEqual(held.codexUsageHold);
      yield* TestClock.setTime(Date.parse(resetAt));
      usage = { status: "available" };
      yield* start;
      expect(started).toHaveLength(0);
      {
        const write = sink.writeIfRunCurrent;
        using _failure = intercept(sink, "writeIfRunCurrent", (input) =>
          input.events.some(
            (event) => event.type === "run.updated" && event.payload.status === "running",
          )
            ? Effect.fail(
                new EventSink.EventSinkWriteError({
                  eventCount: input.events.length,
                  cause: "transient write failure",
                }),
              )
            : write(input),
        );
        yield* Effect.flip(replay(undefined, true));
      }
      expect((yield* read).codexUsageHold).toEqual(held.codexUsageHold);
      expect(started).toHaveLength(0);
      yield* replay();
      yield* replay();
      expect(started).toHaveLength(1);
      expect(yield* read).toMatchObject({ id: held.id, codexUsageHold: null });
    }),
);

effectIt.effect("holds a Codex run when paused during provider setup", () =>
  Effect.gen(function* () {
    let pause = Effect.void;
    const { settings, start, read, replay, started } = yield* prepareStart({
      beforePrompt: (turn) => pause.pipe(Effect.andThen(() => turn.beforeCodexSubmission!())),
    });
    pause = settings.updateSettings({ codexPaused: true }).pipe(Effect.orDie, Effect.asVoid);
    yield* start;
    const run = yield* read;
    expect(run).toMatchObject({ status: "starting", codexUsageHold: { reason: "paused" } });
    expect(started).toHaveLength(0);
    pause = Effect.void;
    yield* settings.updateSettings({ codexPaused: false });
    yield* replay(run);
    expect(started).toHaveLength(1);
  }),
);

effectIt.effect(
  "restores the same Codex hold when pause lands during the submission marker commit",
  () =>
    Effect.gen(function* () {
      const { settings, start, read, replay, started, sink } = yield* prepareStart();
      yield* settings.updateSettings({ codexPaused: true });
      yield* start;
      const held = yield* read;
      expect(held.codexUsageHold?.reason).toBe("paused");
      yield* settings.updateSettings({ codexPaused: false });
      {
        const write = sink.writeIfRunCurrent;
        using _pause = intercept(sink, "writeIfRunCurrent", (input) =>
          input.events.some(
            (event) =>
              event.type === "run.updated" && event.payload.codexSubmissionAttemptId !== undefined,
          )
            ? settings
                .updateSettings({ codexPaused: true })
                .pipe(Effect.orDie, Effect.andThen(write(input)))
            : write(input),
        );
        expect(yield* replay(held)).toMatchObject({ availableAt: expect.anything() });
      }
      const parked = yield* read;
      expect(parked).toMatchObject({ status: "starting", codexUsageHold: held.codexUsageHold });
      expect(parked.codexSubmissionAttemptId).toBeUndefined();
      yield* replay(held);
      expect(started).toHaveLength(0);
      yield* settings.updateSettings({ codexPaused: false });
      yield* replay(held);
      expect(started).toHaveLength(1);
    }),
);

effectIt.effect(
  "reclaims an admitted Codex start after process loss during prompt preparation",
  () =>
    Effect.gen(function* () {
      const preparing = yield* Deferred.make<void>();
      let block = true;
      const { settings, start, read, replay, started, runtime } = yield* prepareStart({
        beforePrompt: (turn) =>
          block
            ? Deferred.succeed(preparing, undefined).pipe(Effect.andThen(Effect.never))
            : turn.beforeCodexSubmission!(),
      });
      yield* settings.updateSettings({ codexPaused: true });
      yield* start;
      const held = yield* read;
      yield* settings.updateSettings({ codexPaused: false });
      const process = yield* replay(held).pipe(Effect.forkChild);
      yield* Deferred.await(preparing);
      expect(yield* read).toMatchObject({ status: "running", codexUsageHold: held.codexUsageHold });
      yield* Fiber.interrupt(process);
      expect(started).toHaveLength(0);
      block = false;
      yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService.use((service) =>
        service.reconcile("startup"),
      ).pipe(Effect.provide(runtime));
      expect(yield* read).toMatchObject({
        status: "starting",
        codexUsageHold: held.codexUsageHold,
      });
      yield* replay(held);
      yield* replay(held);
      expect(started).toHaveLength(1);
    }),
);

const hubSettings = (sourceId: UsageLimitSourceId) =>
  ServerSettings.layerTest({
    usageLimitSources: {
      [sourceId]: {
        kind: "cliproxy",
        enabled: true,
        url: "https://fixture.test",
        managementKey: "",
      },
    },
  }).pipe(Layer.orDie);

effectIt.effect(
  "rechecks a parked gateway refusal at its evidence deadline and keeps the default retry held",
  () =>
    Effect.gen(function* () {
      const now = Date.parse("2026-12-02T12:00:00Z");
      const resetAt = "2026-12-03T12:00:00.000Z";
      yield* TestClock.setTime(now);
      const sourceId = UsageLimitSourceId.make("hub");
      const context = {
        instanceId: ProviderInstanceId.make("codex"),
        model: runSelection.model,
        route: "hub" as const,
        funding: "plan-only" as const,
        generation: "unverified",
        sourceId,
        sourceIdentity: "identity-a",
      };

      let attempts = 0;
      const { started, start, read, orchestrator, threadId, replay } = yield* prepareStart({
        settingsLayer: hubSettings(sourceId),
        check: () => Effect.succeed({ status: "unknown", route: "hub", context }),
        beforePrompt: (turn) =>
          Effect.gen(function* () {
            attempts++;
            yield* turn.beforeCodexSubmission!();
            yield* turn.parkCodexSubmission!({ resetAt });
          }),
      });
      yield* start;
      const held = yield* read;
      const deadline = DateTime.makeUnsafe(now + CODEX_USAGE_RECHECK_MS);
      expect(held.codexUsageHold).toMatchObject({
        reason: "usage-limit",
        admissionContext: context,
        resetAt,
        evidenceExpiresAt: DateTime.formatIso(deadline),
      });

      yield* orchestrator.dispatch({
        type: "thread.metadata.update",
        threadId,
        commandId: CommandId.make("default"),
        codexQuotaWait: "default",
      });
      yield* TestClock.adjust("5 minutes");
      expect(yield* replay(held)).toMatchObject({ availableAt: deadline });
      expect(attempts).toBe(1);
      yield* TestClock.setTime(DateTime.toEpochMillis(deadline));
      const nextDeadline = DateTime.makeUnsafe(now + 2 * CODEX_USAGE_RECHECK_MS);
      expect(yield* replay(held)).toMatchObject({ availableAt: nextDeadline });
      expect(attempts).toBe(2);
      expect(started).toHaveLength(0);
      expect((yield* read)?.codexUsageHold).toMatchObject({
        token: held.codexUsageHold!.token,
        resetAt,
        evidenceExpiresAt: DateTime.formatIso(nextDeadline),
      });
    }),
);

// The router's answer, the usage check, the hold and the outbox are real here: tests of each alone
// miss a `codex_admission` that one of them drops, which would start the run into a spent account
// or leave it waiting.
effectIt.effect("holds a start the quota router limits and starts it when the limit ends", () =>
  Effect.gen(function* () {
    const now = Date.parse("2026-12-02T12:00:00Z");
    const limitEnds = DateTime.makeUnsafe(now + 2 * 60 * 60_000);
    const expiresAt = DateTime.formatIso(limitEnds);
    yield* TestClock.setTime(now);
    const url = "https://hub.test";
    const sourceId = UsageLimitSourceId.make("hub");
    const config = { openai_base_url: url };
    let state: "limited" | "available" = "limited";
    const httpClient = HttpClient.make((request) =>
      Effect.sync(() =>
        HttpClientResponse.fromWeb(
          request,
          Response.json(
            new URL(request.url).pathname.endsWith("/control/next")
              ? {
                  codex_admission: {
                    version: 1,
                    state,
                    generation: "router-1",
                    ...(state === "limited" ? { expires_at: expiresAt } : {}),
                  },
                }
              : { files: [] },
          ),
        ),
      ),
    );
    const usageContext = yield* Layer.build(
      ThreadUsage.layer.pipe(
        Layer.provideMerge(
          Layer.mergeAll(
            CodexLaunchRoutes.layer,
            Layer.effect(UsageLimitSources.UsageLimitSources, UsageLimitSources.make),
            ProviderRegistryMock.layer([
              {
                instanceId: runSelection.instanceId,
                driver: "codex",
                auth: { status: "authenticated", type: "customEndpoint", endpoint: url },
              } as ServerProvider,
            ]),
          ),
        ),
        Layer.provide(
          BackgroundPolicy.layer.pipe(
            Layer.provide(Layer.effect(HostPowerMonitor.HostPowerMonitor, HostPowerMonitor.make())),
          ),
        ),
        Layer.provide(
          Layer.mergeAll(
            ServerSettings.layerTest({
              usageLimitSources: {
                [sourceId]: { kind: "cliproxy", enabled: true, url, managementKey: "test" },
              },
            }),
            Layer.succeed(SecretResolver.SecretResolver, {
              label: (provider) => Effect.succeed(provider),
              read: (references) => Effect.succeed(references.map(() => undefined)),
              invalidate: () => Effect.void,
            }),
            Layer.succeed(HttpClient.HttpClient, httpClient),
            NodeCrypto.layer,
          ),
        ),
      ),
    );
    const usage = yield* Effect.gen(function* () {
      yield* (yield* CodexLaunchRoutes.CodexLaunchRoutes).register(runSelection.instanceId, () =>
        Effect.succeed(config),
      );
      yield* (yield* UsageLimitSources.UsageLimitSources).firstRefreshDone;
      return yield* ThreadUsage.ThreadUsageCheck;
    }).pipe(Effect.provide(usageContext));
    const { read, started, runtime } = yield* prepareStart({
      check: usage.check,
      sessionOverrides: () => ({
        codexRoute: () => Effect.succeed({ route: codexRouteKey(config) }),
      }),
    });
    // Only the worker acts from here on, as after a real dispatch.
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(Effect.provide(runtime));
    const work = Effect.awaitAllChildren(worker.drain());

    yield* work;
    const held = yield* read;
    expect(held).toMatchObject({
      status: "starting",
      codexUsageHold: {
        reason: "usage-limit",
        resetAt: expiresAt,
        admissionContext: { route: "hub", sourceId, generation: "router-1" },
      },
    });
    expect(yield* worker.nextClaimableAt()).toEqual(Option.some(limitEnds));
    yield* TestClock.setTime(DateTime.toEpochMillis(limitEnds) - 1);
    yield* work;
    expect(started).toHaveLength(0);

    state = "available";
    yield* TestClock.setTime(DateTime.toEpochMillis(limitEnds));
    yield* work;
    expect(yield* read).toMatchObject({ id: held.id, status: "running", codexUsageHold: null });
    expect(started.map((turn) => turn.runId)).toEqual([held.id]);
  }),
);

const directRefusal =
  (resetAt: string | null) => (turn: ProviderAdapter.ProviderAdapterTurnInput) =>
    Effect.gen(function* () {
      // Codex refuses the start itself; the adapter offers to park it before failing.
      yield* turn.parkCodexSubmission!({ resetAt });
      return yield* new ProviderAdapter.ProviderAdapterProtocolError({
        driver: ProviderDriverKind.make("codex"),
        detail: "Codex refused the turn with a usage limit before accepting it.",
        usageLimit: { resetAt, directLogin: true },
      });
    });

effectIt.effect.each(["default", "until-reset"] as const)(
  "parks a direct login's refused start only when the thread waits for the reset (%s)",
  (quotaWait) =>
    Effect.gen(function* () {
      const now = Date.parse("2026-12-02T12:00:00Z");
      // Within the hour a router's limit would hold a default thread too.
      const resetAt = DateTime.formatIso(DateTime.makeUnsafe(now + 45 * 60_000));
      yield* TestClock.setTime(now);
      let refuse = true;
      let attempts = 0;
      const { start, read, replay, started } = yield* prepareStart({
        quotaWait,
        check: () =>
          Effect.succeed({
            status: "unknown",
            route: "native",
            nativeRoute: true,
            context: {
              instanceId: ProviderInstanceId.make("codex"),
              model: runSelection.model,
              route: "native",
              funding: "plan-only",
              generation: "direct",
            },
          }),
        beforePrompt: (turn) => {
          attempts++;
          return turn.beforeCodexSubmission!().pipe(
            Effect.andThen(refuse ? directRefusal(resetAt)(turn) : Effect.void),
          );
        },
      });
      yield* start;
      const run = yield* read;
      if (quotaWait === "default") {
        expect(run.status).toBe("failed");
        expect(run.codexUsageHold ?? null).toBeNull();
        return;
      }
      expect(run).toMatchObject({
        status: "starting",
        codexUsageHold: { reason: "usage-limit", resetAt, evidenceExpiresAt: resetAt },
      });
      refuse = false;
      // Not resent every recheck interval: the refusal lasts to its reset.
      yield* TestClock.setTime(Date.parse(resetAt) - 1);
      expect(yield* replay(run)).toMatchObject({ availableAt: DateTime.makeUnsafe(resetAt) });
      expect(attempts).toBe(1);
      yield* TestClock.setTime(Date.parse(resetAt));
      yield* replay(run);
      expect(started).toHaveLength(1);
    }),
);

// The history of another provider's run goes inside the prompt, so its handoff is marked as offered
// before Codex answers. A mark left by a refusal would move the thread to a new Codex conversation.
effectIt.effect.each(["until-reset", "default", "return-error"] as const)(
  "sends a refused direct start's history exactly once when the limit ends (%s)",
  (quotaWait) =>
    Effect.gen(function* () {
      const now = Date.parse("2026-12-02T12:00:00Z");
      const resetAt = DateTime.formatIso(DateTime.makeUnsafe(now + 45 * 60_000));
      yield* TestClock.setTime(now);
      const codex = { ...runSelection, instanceId: ProviderInstanceId.make("codex-direct") };
      const firstText = "Written before the switch.";
      let refuse = true;
      const attempts: Array<ProviderAdapter.ProviderAdapterTurnInput> = [];
      const offers: Array<string | undefined> = [];
      let handoffStatus: Effect.Effect<string | undefined> = Effect.undefined;
      const { orchestrator, threadId, projection, started, events, runtime } = yield* prepareStart({
        text: firstText,
        quotaWait,
        providerDriver: ProviderDriverKind.make("claudeAgent"),
        switchTargets: [{ instanceId: codex.instanceId, driver: ProviderDriverKind.make("codex") }],
        replacementNativeThreadId: "replacement-thread",
        check: () =>
          Effect.succeed({
            status: "unknown",
            route: "native",
            nativeRoute: true,
            context: {
              instanceId: codex.instanceId,
              model: codex.model,
              route: "native",
              funding: "plan-only",
              generation: "direct",
            },
          }),
        beforePrompt: (turn) =>
          Effect.gen(function* () {
            if (turn.providerThread.driver !== "codex") return;
            attempts.push(turn);
            // The adapter's order: the submission gate, the offer, then Codex's answer.
            yield* turn.beforeCodexSubmission!();
            yield* turn.onPromptOffer!;
            offers.push(yield* handoffStatus);
            if (!refuse) return;
            return yield* directRefusal(resetAt)(turn);
          }),
      });
      handoffStatus = projection.pipe(
        // Every run prepares its own handoff; the held run keeps the one it has.
        Effect.map(({ contextHandoffs, runs }) => {
          expect(contextHandoffs).toHaveLength(runs.length - 1);
          return contextHandoffs.find((handoff) => handoff.targetRunId === runs.at(-1)!.id)!
            .delivery?.status;
        }),
        Effect.orDie,
      );
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(Effect.provide(runtime));
      const work = Effect.awaitAllChildren(worker.drain());

      yield* work;
      const first = started[0]!;
      const completed = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(
          (event) => event.type === "run.updated" && event.payload.status === "completed",
        ),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped({ startImmediately: true }),
      );
      yield* Queue.offer(events, {
        type: "turn.terminal",
        driver: first.providerThread.driver,
        providerThreadId: first.providerThread.id,
        providerTurnId: ProviderTurnId.make(`provider-turn:${first.attemptId}`),
        runOrdinal: first.runOrdinal,
        status: "completed",
        failure: null,
        threadDisposition: "reusable",
      });
      yield* Fiber.join(completed);
      yield* work;

      yield* orchestrator.dispatch({
        type: "message.dispatch",
        threadId,
        commandId: CommandId.make("switch-to-codex"),
        messageId: MessageId.make("message:codex"),
        text: "Continue on Codex.",
        attachments: [],
        modelSelection: codex,
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const codexRun = projection.pipe(Effect.map(({ runs }) => runs[1]!));
      yield* work;
      const held = yield* codexRun;
      if (quotaWait !== "until-reset") {
        // Nothing waits here: the run ends with the limit, and recovery reads its reset.
        expect(held).toMatchObject({ status: "failed" });
        expect(held.codexUsageHold ?? null).toBeNull();
        expect(
          (yield* projection).turnItems.find(
            (item) => item.type === "error" && item.runId === held.id,
          ),
        ).toMatchObject({ failure: { class: "usage_limit", resetAt, directLogin: true } });
        expect(offers).toEqual(["pending"]);
        expect(yield* handoffStatus).toBeUndefined();
        const store = yield* ProjectionStore.ProjectionStoreV2.pipe(Effect.provide(runtime));
        const candidates = yield* store.getLimitRecoveryCandidates({
          now: yield* DateTime.now,
          autoResume: true,
          snooze: false,
        });
        expect(candidates).toMatchObject(
          quotaWait === "default"
            ? [{ latestRunId: held.id, usageLimitResetAt: resetAt, codexDirectLogin: true }]
            : [],
        );

        refuse = false;
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          threadId,
          commandId: CommandId.make("next-turn"),
          messageId: MessageId.make("message:next"),
          text: "Try again.",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* work;
        expect(attempts).toHaveLength(2);
        expect(attempts[1]!.providerThread.nativeThreadRef?.nativeId).toBe("native-thread");
        expect(attempts[1]!.message.text.split(firstText)).toHaveLength(2);
        // The refused message was never sent either.
        expect(attempts[1]!.message.text.split("Continue on Codex.")).toHaveLength(2);
        expect(yield* handoffStatus).toBe("inline");
        return;
      }
      expect(held).toMatchObject({ status: "starting", codexUsageHold: { resetAt } });
      expect(offers).toEqual(["pending"]);
      expect(yield* handoffStatus).toBeUndefined();

      refuse = false;
      yield* TestClock.setTime(Date.parse(resetAt) - 1);
      yield* work;
      expect(attempts).toHaveLength(1);
      yield* TestClock.setTime(Date.parse(resetAt));
      yield* work;
      yield* work;
      expect(yield* codexRun).toMatchObject({ status: "running", codexUsageHold: null });
      expect(started.map((turn) => turn.runId)).toEqual([first.runId, held.id]);
      expect(attempts).toHaveLength(2);
      expect(attempts[1]!.providerThread.nativeThreadRef?.nativeId).toBe("native-thread");
      expect(attempts[1]!.message.text).toBe(attempts[0]!.message.text);
      expect(attempts[1]!.message.text.split(firstText)).toHaveLength(2);
      expect(yield* handoffStatus).toBe("inline");
    }),
);

// No router, and the account's last reading shows no plan usage left.
effectIt.effect("runs a direct login into its limit and resumes it after the reset", () =>
  Effect.gen(function* () {
    const now = Date.parse("2026-12-02T12:00:00Z");
    const resetAt = DateTime.formatIso(DateTime.makeUnsafe(now + 2 * 60 * 60_000));
    yield* TestClock.setTime(now);
    const usageContext = yield* Layer.build(
      ThreadUsage.layer.pipe(
        Layer.provideMerge(
          Layer.mergeAll(
            CodexLaunchRoutes.layer,
            Layer.effect(UsageLimitSources.UsageLimitSources, UsageLimitSources.make),
            ProviderRegistryMock.layer([
              {
                instanceId: runSelection.instanceId,
                driver: "codex",
                auth: { status: "authenticated", type: "chatgpt" },
                usageLimits: {
                  checkedAt: DateTime.formatIso(DateTime.makeUnsafe(now)),
                  windows: [
                    {
                      id: "primary",
                      kind: "session",
                      label: "5h",
                      usedPercent: 100,
                      resetsAt: resetAt,
                    },
                  ],
                  rateLimitReached: true,
                },
              } as unknown as ServerProvider,
            ]),
          ),
        ),
        Layer.provide(
          BackgroundPolicy.layer.pipe(
            Layer.provide(Layer.effect(HostPowerMonitor.HostPowerMonitor, HostPowerMonitor.make())),
          ),
        ),
        Layer.provide(
          Layer.mergeAll(
            ServerSettings.layerTest(),
            Layer.succeed(SecretResolver.SecretResolver, {
              label: (provider) => Effect.succeed(provider),
              read: (references) => Effect.succeed(references.map(() => undefined)),
              invalidate: () => Effect.void,
            }),
            Layer.succeed(
              HttpClient.HttpClient,
              HttpClient.make(() => Effect.die("a direct login asks no router")),
            ),
            NodeCrypto.layer,
          ),
        ),
      ),
    );
    const usage = yield* Effect.gen(function* () {
      yield* (yield* CodexLaunchRoutes.CodexLaunchRoutes).register(runSelection.instanceId, () =>
        Effect.succeed({}),
      );
      return yield* ThreadUsage.ThreadUsageCheck;
    }).pipe(Effect.provide(usageContext));
    const { start, read, started, events, orchestrator, threadId, projection, runtime, settings } =
      yield* prepareStart({
        check: usage.check,
        quotaWait: "default",
        sessionOverrides: () => ({
          codexRoute: () => Effect.succeed({ route: codexRouteKey({}) }),
        }),
      });
    yield* settings.updateSettings({ autoResumeLimitedThreads: true });
    yield* start;
    expect(started).toHaveLength(1);
    expect(started[0]!.runtimePolicy).toMatchObject({
      planUsageOnly: true,
      codexAdmission: { nativeRoute: true },
    });

    const turn = started[0]!;
    const failed = yield* orchestrator.streamDomainEvents.pipe(
      Stream.filter((event) => event.type === "run.updated" && event.payload.status === "failed"),
      Stream.take(1),
      Stream.runDrain,
      Effect.forkScoped({ startImmediately: true }),
    );
    yield* Queue.offer(events, {
      type: "turn.terminal",
      driver: ProviderDriverKind.make("codex"),
      providerThreadId: turn.providerThread.id,
      providerTurnId: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
      runOrdinal: turn.runOrdinal,
      status: "failed",
      failure: makeProviderFailure({
        class: "usage_limit",
        code: "usageLimitExceeded",
        message: "You've hit your usage limit.",
        resetAt,
      }),
      failureItemOrdinal: 1,
      threadDisposition: "reusable",
    });
    yield* Fiber.join(failed);
    expect(yield* read).toMatchObject({ status: "failed" });

    yield* Layer.build(
      UsageLimitRecoveryWorker.layer.pipe(
        Layer.provide(Scheduler.layer),
        Layer.provide(Layer.succeed(ThreadUsage.ThreadUsageCheck, usage)),
        Layer.provide(Layer.succeedContext(runtime)),
      ),
    );
    yield* TestClock.setTime(Date.parse(resetAt) - 60_000);
    yield* TestClock.adjust("30 seconds");
    expect((yield* projection).runs).toHaveLength(1);
    expect((yield* projection).thread.limitRecovery).toMatchObject({ resetAt, autoResume: true });
    yield* TestClock.adjust("2 minutes");
    const resumed = (yield* projection).runs[1]!;
    expect(resumed).toBeDefined();
    const service = yield* ProviderTurnStart.ProviderTurnStartServiceV2.pipe(
      Effect.provide(runtime),
    );
    yield* Effect.awaitAllChildren(service.start({ threadId, runId: resumed.id }));
    expect(started.map((entry) => entry.runId)).toEqual([turn.runId, resumed.id]);
  }),
);

effectIt.effect.each([
  { name: "reported deadline", saved: "2026-12-03T12:00:00.000Z" },
  { name: "malformed evidence deadline", saved: "invalid" },
  { name: "no deadline", saved: null },
])("rechecks a restored legacy hub refusal with $name", ({ saved }) =>
  Effect.gen(function* () {
    const now = Date.parse("2026-12-02T12:00:00Z");
    const resetAt = "2026-12-03T12:00:00.000Z";
    yield* TestClock.setTime(now);
    const sourceId = UsageLimitSourceId.make("hub");
    const context = {
      instanceId: ProviderInstanceId.make("codex"),
      model: runSelection.model,
      route: "hub" as const,
      sourceId,
      funding: "plan-only" as const,
      generation: "unverified",
    };

    const { started, save, read, replay } = yield* prepareStart({
      settingsLayer: hubSettings(sourceId),
      check: () => Effect.succeed({ status: "unknown", route: "hub", context }),
    });
    yield* save([
      {
        ...(yield* read),
        codexUsageHold: {
          token: EventId.make("legacy-hold"),
          reason: "usage-limit",
          resetAt: saved === null ? null : resetAt,
          ...(saved === null ? {} : { evidenceExpiresAt: saved }),
          admissionContext: context,
        },
      },
    ]);
    const held = yield* read;
    const start = replay(held);
    const expiry = DateTime.makeUnsafe(now + CODEX_USAGE_RECHECK_MS);

    if (saved === null) {
      yield* start;
      expect(started).toHaveLength(1);
      expect((yield* read)?.codexUsageHold).toBeNull();
      return;
    }
    expect(yield* start).toMatchObject({ availableAt: expiry });
    expect((yield* read)?.codexUsageHold).toMatchObject({
      resetAt,
      evidenceExpiresAt: DateTime.formatIso(expiry),
    });
    yield* TestClock.adjust("5 minutes");
    expect(yield* start).toMatchObject({ availableAt: expiry });
    expect(started).toHaveLength(0);
    yield* TestClock.setTime(DateTime.toEpochMillis(expiry));
    yield* start;
    expect(started).toHaveLength(1);
  }),
);

effectIt.effect.each([
  { name: "reopens a cached session on another route", reports: ["a", "b"], opens: 2, started: 1 },
  {
    name: "fails visibly when the fresh runtime still differs",
    reports: ["a", "a"],
    opens: 2,
    started: 0,
  },
  { name: "starts on a session that matches", reports: ["b"], opens: 1, started: 1 },
  {
    name: "fails without reopening while another thread still uses the runtime",
    reports: ["a"],
    opens: 1,
    started: 0,
    kept: true,
  },
  {
    name: "rereads a busy runtime once after an unreadable route",
    reports: [[null, "b"]],
    opens: 1,
    started: 1,
    kept: true,
  },
] as ReadonlyArray<{
  readonly name: string;
  readonly reports: ReadonlyArray<"a" | "b" | ReadonlyArray<"a" | "b" | null>>;
  readonly opens: number;
  readonly started: number;
  readonly kept?: boolean;
}>)("checks the selected Codex session's route before starting: $name", (scenario) =>
  Effect.gen(function* () {
    // Admission checked route B; a runtime from before a reconfiguration can still use route A.
    const config = { openai_base_url: "https://b.test/v1" };
    const routes = {
      a: codexRouteKey({ openai_base_url: "https://a.test/v1" }),
      b: codexRouteKey(config),
    };

    let opens = 0;
    let checks = 0;
    const { start, read, started, sessions } = yield* prepareStart({
      sessionOverrides: () => {
        const reports = scenario.reports[opens++]!;
        const reads = typeof reports === "string" ? [reports] : [...reports];
        return {
          codexRoute: () =>
            Effect.sync(() => {
              const route = reads.length > 1 ? reads.shift() : reads[0];
              return route == null ? undefined : { route: routes[route] };
            }),
        };
      },
      check: () =>
        Effect.succeed({
          status: "available",
          config,
          route: "other",
        }),
    });

    const release = sessions.releaseUnlessBusy;
    using _busy = intercept(sessions, "releaseUnlessBusy", (input) => {
      return release({
        ...input,
        // Stop a self-invalidating read on its second pass so a regression fails without exhausting memory.
        keepIf: Effect.suspend(() =>
          ++checks > 1 || scenario.kept ? Effect.succeed(true) : input.keepIf!,
        ),
      });
    });
    yield* start;
    const firstMatches = [scenario.reports[0]].flat().includes("b");
    expect(checks).toBe(firstMatches ? 0 : 1);
    expect(opens).toBe(scenario.opens);
    expect(started).toHaveLength(scenario.started);
    if (scenario.started === 0) {
      expect((yield* read)?.status).toBe("failed");
    }
  }),
);

effectIt.effect("shows a refused stall pin on the thread without dispatching the turn", () =>
  Effect.gen(function* () {
    const { start, started, projection } = yield* prepareStart({
      providerDriver: ProviderDriverKind.make("claudeAgent"),
      prepareTurn: ({ appThread }) =>
        Effect.fail(new ThreadAccountRouting.RouterStallPinError({ threadId: appThread.id })),
    });
    yield* start;
    const saved = yield* projection;
    expect(started).toHaveLength(0);
    expect(saved.runs.at(-1)).toMatchObject({ status: "failed", startedAt: null });
    expect(saved.turnItems).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          type: "error",
          failure: expect.objectContaining({
            code: "RouterStallPinError",
            message: expect.stringContaining("could not confirm the waiting account pin"),
          }),
        }),
      ]),
    );
  }),
);

effectIt.effect("does not publish or dispatch a replacement session when its stall pin fails", () =>
  Effect.gen(function* () {
    const driver = ProviderDriverKind.make("claudeAgent");
    const replacementNativeThreadId = "replacement-waiting-account";
    const pins: (string | null)[] = [];
    const { start, started, projection } = yield* prepareStart({
      providerDriver: driver,
      replacementNativeThreadId,
      prepareTurn: ({ appThread, stallOnly, providerThread }) => {
        if (!stallOnly) return Effect.succeed(false);
        pins.push(providerThread.nativeThreadRef!.nativeId);
        return Effect.fail(
          new ThreadAccountRouting.RouterStallPinError({ threadId: appThread.id }),
        );
      },
      beforePrompt: (turn) =>
        Effect.fail(
          new ProviderAdapter.ProviderAdapterTurnStartError({
            driver,
            threadId: turn.threadId,
            providerThreadId: turn.providerThread.id,
            runId: turn.runId,
            cause: new AcpTransportError({ cause: "lost session" }),
          }),
        ),
    });
    yield* start;
    expect(pins).toEqual([replacementNativeThreadId]);
    expect(started).toHaveLength(0);
    const saved = yield* projection;
    expect(saved.providerThreads.map((thread) => thread.nativeThreadRef?.nativeId)).not.toContain(
      replacementNativeThreadId,
    );
    expect(saved.turnItems).toContainEqual(
      expect.objectContaining({
        type: "error",
        failure: expect.objectContaining({ code: "RouterStallPinError" }),
      }),
    );
  }),
);

effectIt.effect(
  "carries a hold release to each new native session before its first request",
  () => {
    const driver = ProviderDriverKind.make("claudeAgent");
    const steps: string[] = [];
    return Effect.gen(function* () {
      const { start, projection, sink, threadId } = yield* prepareStart({
        providerDriver: driver,
        replacementNativeThreadId: "replacement",
        beforePrompt: (turn) =>
          Effect.suspend(() => {
            const session = turn.providerThread.nativeThreadRef!.nativeId!;
            steps.push(`start ${session}`);
            return session === "replacement"
              ? Effect.void
              : Effect.fail(
                  new ProviderAdapter.ProviderAdapterTurnStartError({
                    driver,
                    threadId: turn.threadId,
                    providerThreadId: turn.providerThread.id,
                    runId: turn.runId,
                    cause: new AcpTransportError({ cause: "lost session" }),
                  }),
                );
          }),
      });
      const attempt = (yield* projection).attempts[0]!;
      const occurredAt = yield* DateTime.now;
      yield* sink.write({
        events: [
          {
            id: EventId.make("earlier-attempt"),
            threadId,
            runId: attempt.runId,
            occurredAt,
            type: "run-attempt.updated",
            payload: {
              ...attempt,
              id: RunAttemptId.make("earlier-attempt"),
              attemptOrdinal: attempt.attemptOrdinal + 1,
              nativeThreadId: "earlier",
              status: "completed",
              startedAt: occurredAt,
              completedAt: occurredAt,
            },
          },
        ],
      });
      yield* start;
      expect(steps).toEqual([
        "earlier -> native-thread",
        "start native-thread",
        "native-thread -> replacement",
        "start replacement",
      ]);
    }).pipe(
      Effect.provideService(ClaudeKeepWarm.ClaudeKeepWarm, {
        ...ClaudeKeepWarm.ClaudeKeepWarm.defaultValue(),
        carryRelease: ({ from, to }) => Effect.sync(() => void steps.push(`${from} -> ${to}`)),
      }),
    );
  },
);

effectIt.effect.each([false, true])(
  "explicit thinking recovery preserves native history when resume fails: %s",
  (resumeFails) =>
    Effect.gen(function* () {
      const { start, started, projection, sink, threadId } = yield* prepareStart({
        sessionOverrides: () => ({
          resumeThread: ({ providerThread }) =>
            resumeFails
              ? Effect.fail(
                  new ProviderAdapter.ProviderAdapterEventStreamError({
                    driver: providerThread.driver,
                    providerSessionId: providerThread.providerSessionId!,
                    cause: "native thread is gone",
                  }),
                )
              : Effect.succeed(providerThread),
        }),
      });
      const before = yield* projection;
      const thread = before.providerThreads[0]!;
      const attempt = before.attempts[0]!;
      const occurredAt = yield* DateTime.now;
      yield* sink.write({
        events: [
          {
            id: EventId.make("attempt"),
            threadId,
            runId: attempt.runId,
            occurredAt,
            type: "run-attempt.updated",
            payload: { ...attempt, recovery: "drop_thinking" },
          },
          {
            id: EventId.make("thread"),
            threadId,
            occurredAt,
            type: "provider-thread.updated",
            payload: {
              ...thread,
              nativeThreadRef: {
                driver: thread.driver,
                nativeId: "existing-session",
                strength: "strong",
              },
            },
          },
        ],
      });
      yield* start;
      const saved = yield* projection;
      expect(saved.messages).toEqual(before.messages);
      expect(saved.providerThreads[0]?.nativeThreadRef?.nativeId).toBe("existing-session");
      if (resumeFails) {
        expect(started).toHaveLength(0);
        expect(saved.runs[0]?.status).toBe("failed");
      } else {
        expect(started).toHaveLength(1);
        expect(started[0]).toMatchObject({
          message: { text: "Continue from where you stopped.", attachments: [] },
          providerThread: { nativeThreadRef: { nativeId: "existing-session" } },
        });
      }
    }),
);

effectIt.effect.each([
  "success",
  "codex",
  "expired",
  "router",
  "accountMove",
  "unrelated",
] as const)("starts idle compaction with the scheduler's latest cache evidence (%s)", (scenario) =>
  Effect.gen(function* () {
    const driver = ProviderDriverKind.make(scenario === "codex" ? "codex" : "claudeAgent");
    const calls: ProviderAdapter.ProviderAdapterTurnInput[] = [];
    const { start, projection, sink, threadId, save } = yield* prepareStart({
      text: "/compact",
      ...(scenario === "accountMove"
        ? { messageId: MessageId.make("account-move-compact:provider-start:1") }
        : {}),
      providerDriver: driver,
      beforePrompt: (turn) => {
        calls.push(turn);
        if (scenario === "success") return Effect.void;
        const refusal = new ProviderAdapter.ProviderAdapterProtocolError({
          driver,
          detail: "test startup refusal",
          ...(scenario === "unrelated" ? {} : { reason: "idle_compaction_skipped" }),
        });
        return Effect.fail(
          scenario === "router"
            ? new ProviderAdapter.ProviderAdapterTurnStartError({
                driver,
                threadId: turn.threadId,
                runId: turn.runId,
                providerThreadId: turn.providerThread.id,
                cause: refusal,
              })
            : refusal,
        );
      },
    });
    const before = yield* projection;
    const lead = before.messages[0]!;
    const now = yield* DateTime.now;
    const expiry = DateTime.add(now, { hours: 1 });
    yield* save(
      [],
      [
        { ...lead, createdBy: "agent", idleCompaction: "beforeCacheExpires" },
        {
          ...lead,
          id: MessageId.make("prior"),
          text: "Continue the work",
          runId: null,
          createdAt: DateTime.subtract(now, { minutes: 1 }),
        },
      ],
    );
    yield* sink.write({
      events: [
        {
          id: EventId.make("usage"),
          threadId,
          occurredAt: now,
          type: "provider-turn.updated",
          payload: {
            id: ProviderTurnId.make("cache"),
            providerThreadId: before.providerThreads[0]!.id,
            nodeId: before.nodes[0]!.id,
            runAttemptId: null,
            nativeTurnRef: null,
            ordinal: 1,
            status: "completed",
            startedAt: now,
            completedAt: now,
            tokenUsage: {
              usedTokens: 150_000,
              updatedAt: DateTime.formatIso(now),
              promptCacheExpiresAt: DateTime.formatIso(expiry),
            },
          },
        },
      ],
    });
    yield* start;
    expect(calls).toHaveLength(scenario === "codex" ? 0 : 1);
    if (scenario !== "codex") expect(calls[0]?.idleCompaction).toBe(true);
    if (scenario === "success") {
      expect(calls[0]?.promptCacheExpiresAt).toEqual(expiry);
      return;
    }
    const saved = yield* projection;
    const cancelled = scenario === "expired" || scenario === "router";
    expect(saved.runs[0]?.status).toBe(cancelled ? "cancelled" : "failed");
    const notices = saved.turnItems.filter((item) => item.type === "system_notice");
    if (cancelled) {
      expect(saved.runs[0]?.startedAt).toEqual(now);
      expect(notices).toContainEqual(
        expect.objectContaining({
          level: "warning",
          message: "Automatic compaction was skipped. test startup refusal",
        }),
      );
    } else expect(notices).toHaveLength(0);
    expect(saved.turnItems.some((item) => item.type === "error")).toBe(!cancelled);
  }),
);

const switchCases = [
  "retry",
  "edit",
  "concurrent goal",
  "return",
  "older failure",
  "during",
  "after",
  "restore plan",
];
effectIt.effect.each(switchCases)(
  "parks a Claude provider switch and preserves delivery across changes (%s)",
  (scenario) =>
    Effect.gen(function* () {
      const codex = { ...runSelection, instanceId: ProviderInstanceId.make("other-codex") };
      const third = { ...runSelection, instanceId: ProviderInstanceId.make("third") };
      let refuse = false;
      const older = scenario === "older failure";
      let blockedThread: ProviderAdapter.ProviderAdapterTurnInput["providerThread"] | undefined;
      const restore = Effect.fnUntraced(function* () {
        const rejected = yield* orchestrator
          .dispatch({
            type: "thread.tool-overrides.set",
            threadId,
            commandId: CommandId.make("restore-tools"),
            toolOverrides: { mcpServers: { original: true } },
          })
          .pipe(Effect.result);
        expect(rejected).toMatchObject({
          _tag: "Failure",
          failure: { cause: "Tools can change once the thread's current work finishes." },
        });
        yield* orchestrator.dispatch({
          type: "thread.interaction-mode.set",
          commandId: CommandId.make("mode"),
          threadId,
          interactionMode: "plan",
        });
      });
      const { orchestrator, threadId, projection, started, eventsByInstance, runtime, sink } =
        yield* prepareStart({
          providerDriver: ProviderDriverKind.make("claudeAgent"),
          sessionOverrides: () => ({
            workBlockingReplacement: () =>
              Effect.sync(() =>
                blockedThread
                  ? {
                      providerThreadId: blockedThread.id,
                      nativeThreadId: "native",
                      work: ["shell"],
                    }
                  : undefined,
              ),
          }),
          switchTargets: [
            { instanceId: codex.instanceId, driver: ProviderDriverKind.make("codex") },
            { instanceId: third.instanceId, driver: ProviderDriverKind.make("opencode") },
          ],
          beforePrompt: (turn) =>
            Effect.gen(function* (): Effect.fn.Return<void, ProviderAdapter.ProviderAdapterError> {
              if (refuse) {
                blockedThread = turn.providerThread;
                if (scenario === "during") {
                  refuse = false;
                  yield* restore().pipe(Effect.orDie);
                }
                if (scenario === "concurrent goal") {
                  yield* sink
                    .write({
                      events: [
                        {
                          type: "provider-thread.updated",
                          id: EventId.make("goal"),
                          threadId: turn.threadId,
                          occurredAt: yield* DateTime.now,
                          payload: {
                            ...turn.providerThread,
                            goal: { objective: "new goal", status: "active" },
                          },
                        },
                      ],
                    })
                    .pipe(Effect.orDie);
                }
                return yield* new ProviderAdapter.ProviderAdapterTurnStartError({
                  driver: turn.providerThread.driver,
                  threadId: turn.threadId,
                  runId: turn.runId,
                  providerThreadId: turn.providerThread.id,
                  cause: { _tag: "ClaudeBackgroundWorkBlocksQueryReplacementError" },
                });
              }
              yield* turn.beforeCodexSubmission?.() ?? Effect.void;
              yield* turn.onPromptOffer ?? Effect.void;
            }),
        });
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(Effect.provide(runtime));
      const drain = Effect.awaitAllChildren(worker.drain());
      const finish = Effect.fnUntraced(function* () {
        yield* drain;
        const t = started.at(-1)!;
        const done = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (e) =>
              e.type === "run.updated" &&
              e.payload.status === (older ? "failed" : "completed") &&
              e.payload.id === t.runId,
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* Queue.offer(eventsByInstance.get(t.modelSelection.instanceId)!, {
          type: "turn.terminal",
          driver: t.providerThread.driver,
          providerThreadId: t.providerThread.id,
          providerTurnId: ProviderTurnId.make("provider-turn:" + t.attemptId),
          runOrdinal: t.runOrdinal,
          ...(older
            ? {
                status: "failed" as const,
                failure: makeProviderFailure({
                  class: "provider_error",
                  code: "providerError",
                  message: "provider failed",
                }),
                failureItemOrdinal: 1,
              }
            : { status: "completed" as const, failure: null }),
          threadDisposition: "reusable",
        });
        yield* Fiber.join(done);
        yield* drain;
      });
      const send = (text: string, modelSelection: typeof codex) =>
        orchestrator.dispatch({
          type: "message.dispatch",
          threadId,
          commandId: CommandId.make(text),
          messageId: MessageId.make("switch-" + modelSelection.instanceId),
          text,
          attachments: [],
          modelSelection,
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
      yield* finish();
      const setPlanOnly = (planUsageOnly: boolean) =>
        orchestrator.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("plan-" + planUsageOnly),
          threadId,
          planUsageOnly,
        });
      if (scenario === "restore plan") yield* setPlanOnly(false);
      if (!older) {
        yield* send("CODEX_HISTORY_MARK", codex);
        yield* finish();
      }
      refuse = true;
      yield* send("back", runSelection);
      yield* drain;
      if (scenario === "during") {
        yield* orchestrator.resumeQueuedRuns;
        yield* drain;
        expect(started).toHaveLength(3);
        return;
      }
      const parked = yield* projection;
      const run = parked.runs.at(-1)!;
      expect(run.status).toBe("queued");
      if (scenario === "concurrent goal") {
        expect(
          parked.providerThreads.find((t) => t.id === run.providerThreadId)?.goal?.objective,
        ).toBe("new goal");
        return;
      }
      refuse = false;
      if (older || scenario === "after" || scenario === "restore plan") {
        if (older) {
          blockedThread = undefined;
          yield* orchestrator.resumeQueuedRuns;
          yield* orchestrator.resumeQueuedRuns;
        } else {
          yield* orchestrator.dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make("rename"),
            threadId,
            title: "Updated title",
          });
          expect((yield* projection).runs.at(-1)?.status).toBe("queued");
          if (scenario === "restore plan") {
            expect(parked.thread.planUsageOnly).toBe(false);
            yield* setPlanOnly(true);
          } else yield* restore();
        }
        yield* drain;
        expect(started.map((t) => t.runId).filter((id) => id === run.id)).toHaveLength(1);
        return;
      }
      if (scenario === "edit" || scenario === "return")
        yield* orchestrator.dispatch({
          type: "queued-run.edit",
          threadId,
          commandId: CommandId.make("edit"),
          runId: run.id,
          text: "edited",
          modelSelection: scenario === "return" ? codex : third,
        });
      else
        yield* orchestrator.dispatch({
          type: "queued-run.start",
          threadId,
          commandId: CommandId.make("retry"),
          runId: run.id,
        });
      yield* drain;
      expect(started).toHaveLength(3);
      if (scenario === "return") {
        expect(started[2]?.modelSelection.instanceId).toBe(codex.instanceId);
        expect(started[2]?.message.text).not.toContain("CODEX_HISTORY_MARK");
        expect(
          (yield* projection).contextHandoffs.find((h) => h.id === run.contextHandoffId)?.status,
        ).toBe("superseded");
        return;
      }
      expect(started[2]?.modelSelection.instanceId).toBe(
        scenario === "edit" ? third.instanceId : runSelection.instanceId,
      );
      const after = yield* projection;
      expect(
        after.contextHandoffs.filter(
          (h) => h.targetRunId === run.id && h.delivery?.status === "inline",
        ),
      ).toHaveLength(1);
      expect(after.contextHandoffs.find((h) => h.id === run.contextHandoffId)?.status).toBe(
        "superseded",
      );
      expect(started[2]?.message.text.match(/CODEX_HISTORY_MARK/g)).toHaveLength(1);
    }),
);

// A roster event during parking can precede registration of the waiter. The first read
// after the write must suffice even when nothing else ever happens on this thread.
effectIt.effect.each(["before park", "during read", "after read"])(
  "releases a Claude refusal once when work ends %s",
  (when) =>
    Effect.gen(function* () {
      const checked = yield* Deferred.make<void>();
      const ended = yield* Deferred.make<void>();
      const freshSchedule = when === "before park";
      let blocked = !freshSchedule;
      let refused: ProviderAdapter.ProviderAdapterTurnInput | undefined;
      const { orchestrator, threadId, started, runtime, sink, projection } = yield* prepareStart({
        freshSchedule,
        providerDriver: ProviderDriverKind.make("claudeAgent"),
        sessionOverrides: () => ({
          workBlockingReplacement: () =>
            Effect.gen(function* () {
              yield* Deferred.succeed(checked, undefined);
              if (when === "during read") yield* Deferred.await(ended);
              return blocked
                ? {
                    providerThreadId: refused!.providerThread.id,
                    nativeThreadId: "native",
                    work: ["shell"],
                  }
                : undefined;
            }),
        }),
        beforePrompt: (turn) => {
          if (refused) return turn.onPromptOffer ?? Effect.void;
          refused = turn;
          return Effect.fail(
            new ProviderAdapter.ProviderAdapterTurnStartError({
              driver: turn.providerThread.driver,
              threadId: turn.threadId,
              runId: turn.runId,
              providerThreadId: turn.providerThread.id,
              cause: { _tag: "ClaudeBackgroundWorkBlocksQueryReplacementError" },
            }),
          );
        },
      });
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(Effect.provide(runtime));
      const starting = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter((e) => e.type === "run.updated" && e.payload.status === "starting"),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped({ startImmediately: true }),
      );
      yield* worker.drain();
      yield* Deferred.await(checked);
      if (when === "after read") {
        const provider = (yield* projection).providerThreads[0]!;
        const before = yield* sink.latestSequence({ threadId });
        for (let i = 0; i < 5; i++) {
          yield* sink.write({
            events: [
              {
                id: EventId.make("progress-" + i),
                threadId,
                type: "provider-thread.updated",
                occurredAt: yield* DateTime.now,
                payload: provider,
              },
            ],
          });
          yield* orchestrator.resumeQueuedRuns;
        }
        expect(yield* sink.latestSequence({ threadId })).toBe(before + 5);
        expect(started).toHaveLength(0);
      }
      blocked = false;
      yield* Deferred.succeed(ended, undefined);
      if (when === "after read") {
        const provider = (yield* projection).providerThreads[0]!;
        yield* sink.write({
          events: [
            {
              type: "provider-thread.updated",
              threadId,
              id: EventId.make("roster-end"),
              occurredAt: yield* DateTime.now,
              payload: provider,
            },
          ],
        });
      }
      yield* Fiber.join(starting);
      yield* worker.drain();
      expect(started.map((t) => t.runId)).toEqual([refused!.runId]);
      expect((yield* projection).runs).toHaveLength(1);
      if (freshSchedule) expect((yield* projection).runs[0]?.freshContext).toBe(true);
    }),
);
