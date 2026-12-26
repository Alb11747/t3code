import { assert, describe, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ServerCommand } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";
import { limitRecoveryCommand } from "./UsageLimitRecoveryWorker.ts";
const HOUR_MS = 60 * 60 * 1000;
const nowMs = Date.parse("2026-10-19T12:00:00.000Z");

const failedThread = (failedAgoMs: number, resetAgoMs: number) => {
  const failedAt = DateTime.makeUnsafe(nowMs - failedAgoMs);
  const candidate: ProjectionStore.ProjectionLimitRecoveryCandidate & {
    readonly latestRunModel: string;
  } = {
    id: ThreadId.make("thread:limited"),
    providerInstanceId: ProviderInstanceId.make("codex"),
    latestRunModel: "gpt-5",
    status: "failed",
    lastErrorClass: "usage_limit",
    usageLimitResetAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs - resetAgoMs)),
    latestRunId: RunId.make("run:limited"),
    latestRunCompletedAt: failedAt,
    updatedAt: failedAt,
    archivedAt: null,
    settledOverride: null,
    pendingRuntimeRequest: null,
    limitRecovery: null,
    snoozedUntil: null,
  };
  return candidate;
};

import { makePolicyWake } from "./RouterPolicyWake.fork.ts";
import { CommandId, ProjectId } from "@t3tools/contracts/baseSchemas";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { EventId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import { ROUTER_WORK_QUOTA_PAUSE } from "@t3tools/contracts/claudeKeepWarm.fork";
import { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import * as EventSink from "./EventSink.ts";
import { createWatchingThread, delegate, layerTest, send } from "./ThreadStop.fork.testkit.ts";
describe("limitRecoveryCommand arming", () => {
  it("arms Until Reset without inventing a reset and leaves Return Error disarmed", () => {
    const thread = {
      ...failedThread(HOUR_MS, 0),
      codex: true,
      usageLimitResetAt: null,
    };
    const command = limitRecoveryCommand({ ...thread, codexQuotaWait: "until-reset" }, true, nowMs);
    assert.equal(command?.type, "thread.metadata.update");
    if (command?.type === "thread.metadata.update") {
      assert.isTrue(command.limitRecovery?.resetUnknown);
      assert.isAbove(Date.parse(command.limitRecovery?.resetAt ?? ""), nowMs);
    }
    assert.isNull(limitRecoveryCommand({ ...thread, codexQuotaWait: "return-error" }, true, nowMs));
  });

  it("arms auto-resume for a turn paused until its reset even with the setting off", () => {
    const thread = failedThread(HOUR_MS, -HOUR_MS);
    assert.isNull(limitRecoveryCommand(thread, false, nowMs));
    const arm = limitRecoveryCommand({ ...thread, pausedUntilReset: true }, false, nowMs);
    assert.deepInclude(arm?.type === "thread.metadata.update" ? arm.limitRecovery : null, {
      autoResume: true,
    });
  });
});
describe("usage recovery checks", () => {
  it.effect("shares a held hub watch and rechecks once per attempt on change and reconnect", () =>
    Effect.gen(function* () {
      const id = UsageLimitSourceId.make("hub");
      const requests = yield* Queue.unbounded<string | undefined>();
      const replies = yield* Queue.unbounded<string | null>();
      const changes = yield* Queue.unbounded<void>();
      const watch = yield* makePolicyWake(
        {
          sources: {
            hub: () => Effect.succeed({ url: "http://test", managementKey: "key" }),
            policyGeneration: (_, since) =>
              Queue.offer(requests, since).pipe(Effect.andThen(Queue.take(replies))),
          },
        },
        Queue.offer(changes, undefined).pipe(Effect.asVoid),
      );
      yield* watch.register(id, "a");
      assert.isUndefined(yield* Queue.take(requests));
      for (const generation of ["first", "next", "next"]) {
        yield* Queue.offer(replies, generation);
        yield* Queue.take(changes);
        const check = yield* watch.register(id, "a");
        assert.equal(check?.generation, generation);
        watch.seen.set("a", check!.revision);
        assert.isUndefined(yield* watch.register(id, "a"));
        assert.equal((yield* watch.register(id, "b"))?.revision, check!.revision);
        watch.finish();
        assert.equal(yield* Queue.take(requests), generation);
        if (generation === "next" && check!.revision === 2) {
          yield* Queue.offer(replies, null);
          yield* Queue.take(changes);
          yield* TestClock.adjust("30 seconds");
          assert.isUndefined(yield* Queue.take(requests));
        }
      }
      watch.finish();
      yield* Queue.offer(replies, "ignored");
      yield* TestClock.adjust(1);
      assert.equal(yield* Queue.size(changes), 0);
    }).pipe(Effect.provide(layerTest)),
  );
  it.effect("a Codex generation change leaves Claude paused until its original deadline", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(nowMs);
      const failure = failedThread(HOUR_MS, -30000);
      const resetAt = failure.usageLimitResetAt!;
      const instanceId = ProviderInstanceId.make("claude");
      const candidate = {
        ...failure,
        providerInstanceId: instanceId,
        latestRunModel: "opus",
        modelSelection: { instanceId, model: "opus" },
        nativeSession: "original",
        routerQuotaPause: true as const,
        limitRecovery: { runId: failure.latestRunId!, resetAt, autoResume: true, snooze: false },
      };
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const management = yield* ThreadManagement.ThreadManagementService;
      const engine = yield* Orchestrator.OrchestratorV2;
      const updates = yield* Queue.unbounded<string>();
      const commands: OrchestrationV2ServerCommand[] = [];
      let checks = 0;
      let rescheduled = false;
      let queriedEarly = false;
      const layer = UsageLimitRecoveryWorker.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Scheduler.layer,
            Layer.succeed(EffectOutbox.EffectOutboxV2, {
              ...outbox,
              routerHolds: Effect.succeed([
                {
                  effect_id: "codex",
                  source_id: UsageLimitSourceId.make("hub"),
                  status: "pending",
                },
              ]),
              recheckRouterHold: () =>
                Effect.sync(() => {
                  checks++;
                  return true;
                }),
            }),
            Layer.succeed(ThreadUsage.ThreadUsageCheck, {
              refreshCodexCreditPolicies: Effect.void,
              changes: Stream.never,
              check: () => Effect.die("unexpected usage check"),
              routerPolicy: {
                sources: {
                  hub: () => Effect.succeed({ url: "http://test", managementKey: "key" }),
                  policyGeneration: () => Queue.take(updates),
                },
              } as unknown as NonNullable<
                (typeof ThreadUsage.ThreadUsageCheck)["Service"]["routerPolicy"]
              >,
            }),
            Layer.succeed(ProjectionStore.ProjectionStoreV2, {
              ...store,
              getLimitRecoveryCandidates: (options) =>
                Effect.sync(() => {
                  if ("includeRouterWaiting" in options && options.includeRouterWaiting)
                    queriedEarly = true;
                  return [candidate];
                }),
              getLimitRecoveryWakeAt: () => Effect.succeed(Date.parse(resetAt)),
            }),
            Layer.succeed(ThreadManagement.ThreadManagementService, {
              ...management,
              dispatch: (command) =>
                Effect.sync(() => {
                  commands.push(command);
                  return { sequence: 1, storedEvents: [] };
                }),
            }),
            Layer.succeed(Orchestrator.OrchestratorV2, {
              ...engine,
              streamReactorEvents: () => Stream.never,
              autoArmLimitRecovery: () =>
                Effect.sync(() => {
                  rescheduled = true;
                }),
            }),
            ServerSettings.layerTest({ autoResumeLimitedThreads: true }),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        yield* Queue.offer(updates, "first");
        yield* TestClock.adjust("10 seconds");
        yield* Queue.offer(updates, "changed");
        yield* TestClock.adjust("19 seconds");
        assert.equal(checks, 2);
        assert.isFalse(queriedEarly);
        assert.isFalse(rescheduled);
        assert.deepEqual(commands, []);
        yield* TestClock.adjust("1 second");
        assert.lengthOf(commands, 1);
        assert.deepInclude(commands[0], {
          type: "message.dispatch",
          threadId: failure.id,
          usageLimitContinuationOfRunId: candidate.limitRecovery.runId,
        });
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.provide(layerTest)),
  );
  it.effect("retries a lost claim when the same hold returns before the next tick", () =>
    Effect.gen(function* () {
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      let checks = 0;
      const layer = UsageLimitRecoveryWorker.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Scheduler.layer,
            Layer.succeed(EffectOutbox.EffectOutboxV2, {
              ...outbox,
              routerHolds: Effect.succeed([
                { effect_id: "held", source_id: UsageLimitSourceId.make("hub"), status: "pending" },
              ]),
              recheckRouterHold: () => Effect.sync(() => ++checks > 1),
            }),
            Layer.succeed(ThreadUsage.ThreadUsageCheck, {
              refreshCodexCreditPolicies: Effect.void,
              changes: Stream.never,
              check: () => Effect.die("unexpected usage check"),
              routerPolicy: {
                sources: {
                  hub: () => Effect.succeed({ url: "http://test", managementKey: "key" }),
                  policyGeneration: (_: unknown, since?: string) =>
                    since ? Effect.never : Effect.succeed("generation"),
                },
              } as unknown as NonNullable<
                (typeof ThreadUsage.ThreadUsageCheck)["Service"]["routerPolicy"]
              >,
            }),
          ),
        ),
      );
      yield* TestClock.adjust("20 seconds").pipe(Effect.provide(layer));
      assert.equal(checks, 2);
    }).pipe(Effect.provide(layerTest)),
  );
  it.effect.each([
    { name: "moves a due wait to a new reset", early: false, status: "limited" as const },
    {
      name: "checks a plan-only thread with credits while the credit block is off",
      early: false,
      status: "limited" as const,
      creditBlockDisabled: true,
    },
    // Regression: a limit with no reset sent "Continue" into a known-limited account.
    {
      name: "waits out a reset-less limit's evidence instead of continuing",
      early: false,
      status: "limited" as const,
      resetless: true,
    },
    { name: "dispatches when a due refresh fails", early: false, status: "unknown" as const },
    {
      name: "wakes a recovery snooze on an early reading",
      early: true,
      status: "available" as const,
    },
  ] as ReadonlyArray<{
    readonly name: string;
    readonly early: boolean;
    readonly status: "limited" | "unknown" | "available";
    readonly resetless?: boolean;
    readonly creditBlockDisabled?: boolean;
  }>)("$name", ({ early, status, resetless, creditBlockDisabled = false }) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(nowMs);
      const failure = failedThread(HOUR_MS, early ? -HOUR_MS : 0);
      const failureReset = failure.usageLimitResetAt!;
      const nextResetAt = DateTime.formatIso(DateTime.makeUnsafe(nowMs + 2 * HOUR_MS));
      const candidate = {
        ...failure,
        codex: true,
        codexFunding: "plan-only" as const,
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
        snoozedUntil: early ? DateTime.makeUnsafe(failureReset) : null,
        limitRecovery: {
          runId: failure.latestRunId!,
          resetAt: failureReset,
          autoResume: true,
          snooze: early,
        },
      };
      const changes = yield* Queue.unbounded<void>();
      const events = yield* Ref.make<ReadonlyArray<string>>([]);
      const dispatches = yield* Ref.make<ReadonlyArray<OrchestrationV2ServerCommand>>([]);

      const engine = yield* Orchestrator.OrchestratorV2;
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const management = yield* ThreadManagement.ThreadManagementService;
      yield* engine.dispatch({
        type: "thread.create",
        createdBy: "user",
        creationSource: "web",
        commandId: CommandId.make("command:limited"),
        threadId: candidate.id,
        projectId: ProjectId.make("project:limited"),
        title: "Limited",
        modelSelection: candidate.modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: "/workspace/override",
      });
      const layer = UsageLimitRecoveryWorker.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Scheduler.layer,
            Layer.succeed(ThreadUsage.ThreadUsageCheck, {
              refreshCodexCreditPolicies: Effect.void,
              changes: Stream.fromQueue(changes),
              check: (input) =>
                Effect.sync(() => {
                  assert.equal(input.cwd, "/workspace/override");
                  assert.equal(input.planUsageOnly, !creditBlockDisabled);
                  assert.equal(input.allowCodexCredits, creditBlockDisabled);
                }).pipe(
                  Effect.andThen(
                    Ref.update(events, (all) => [...all, input.refresh ? "refresh" : "cached"]),
                  ),
                  Effect.as(
                    status === "limited"
                      ? resetless
                        ? { status, resetAt: null, evidenceExpiresAt: nextResetAt }
                        : { status, resetAt: nextResetAt }
                      : { status },
                  ),
                ),
            }),
            Layer.succeed(ProjectionStore.ProjectionStoreV2, {
              ...store,
              getLimitRecoveryCandidates: ({ includeWaiting }) =>
                Effect.succeed(early && !includeWaiting ? [] : [candidate]),
              getLimitRecoveryWakeAt: () => Effect.succeed(Date.parse(failureReset)),
            }),
            Layer.succeed(ThreadManagement.ThreadManagementService, {
              ...management,
              getThreadRecords: (id, keys, options) => {
                assert.equal(id, candidate.id);
                return management.getThreadRecords(id, keys, options);
              },
              dispatch: (command) =>
                Ref.update(dispatches, (all) => [...all, command]).pipe(
                  Effect.as({ sequence: 1, storedEvents: [] }),
                ),
            }),
            Layer.succeed(Orchestrator.OrchestratorV2, {
              ...engine,
              streamReactorEvents: () => Stream.never,
              autoArmLimitRecovery: ({ limitRecovery }) =>
                Ref.update(events, (all) => [
                  ...all,
                  "rescheduled to " + limitRecovery.nextCheckAt,
                ]),
            }),
            ServerSettings.layerTest({
              autoResumeLimitedThreads: true,
              codexCreditBlockDisabled: creditBlockDisabled,
            }),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        if (early) {
          yield* Queue.offer(changes, undefined);
          yield* TestClock.adjust("5 seconds");
        } else {
          yield* TestClock.adjust(1);
        }
        const observed = yield* Ref.get(events);
        const sent = yield* Ref.get(dispatches);
        if (status === "limited") {
          assert.deepEqual(observed, ["refresh", "rescheduled to " + nextResetAt]);
          assert.deepEqual(sent, []);
        } else {
          assert.deepEqual(observed, [early ? "cached" : "refresh"]);
          assert.lengthOf(sent, 1);
          assert.equal(sent[0]?.type, "message.dispatch");
          if (sent[0]?.type === "message.dispatch") {
            assert.equal(sent[0].usageLimitReady, early ? true : undefined);
          }
        }
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.provide(layerTest)),
  );
});

it.effect.each([
  { name: "a router's near reset resumes", codexDirectLogin: false, wait: undefined, arms: true },
  {
    name: "a direct login's near reset does not",
    codexDirectLogin: true,
    wait: undefined,
    arms: false,
  },
  {
    name: "a direct login that waits resumes",
    codexDirectLogin: true,
    wait: "until-reset",
    arms: true,
  },
  {
    name: "a direct login's thread saved with the old flag resumes",
    codexDirectLogin: true,
    wait: undefined,
    planUsageOnly: true,
    arms: true,
  },
] as const)("with auto-resume off, $name", ({ codexDirectLogin, wait, arms, ...saved }) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(nowMs);
    const armed = yield* Ref.make(0);
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const engine = yield* Orchestrator.OrchestratorV2;
    const candidate = {
      ...failedThread(60_000, -30 * 60_000),
      ...("planUsageOnly" in saved ? { planUsageOnly: saved.planUsageOnly } : {}),
      codex: true,
      codexDirectLogin,
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
      ...(wait === undefined ? {} : { codexQuotaWait: wait }),
    };
    yield* Layer.build(
      UsageLimitRecoveryWorker.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Scheduler.layer,
            Layer.succeed(ThreadUsage.ThreadUsageCheck, {
              refreshCodexCreditPolicies: Effect.void,
              changes: Stream.never,
              // The failure names its route, which a launch config read could no longer prove.
              check: () => Effect.die("arming reads no launch config"),
            }),
            Layer.succeed(ProjectionStore.ProjectionStoreV2, {
              ...store,
              getLimitRecoveryCandidates: () => Effect.succeed([candidate]),
              getLimitRecoveryWakeAt: () => Effect.succeed(nowMs),
            }),
            Layer.succeed(Orchestrator.OrchestratorV2, {
              ...engine,
              streamReactorEvents: () => Stream.never,
              autoArmLimitRecovery: () => Ref.update(armed, (count) => count + 1),
            }),
            ServerSettings.layerTest({
              autoResumeLimitedThreads: false,
              snoozeLimitedThreads: false,
            }),
          ),
        ),
      ),
    );
    yield* TestClock.adjust("1 minute");
    assert.equal((yield* Ref.get(armed)) > 0, arms);
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect.each([
  {
    name: "the credit block switch as the first change after boot wakes only holds with context",
    first: { codexCreditBlockDisabled: true },
    woken: { skipHub: false, withContext: true },
  },
  {
    name: "any other first change after boot still wakes every hold",
    first: { snoozeLimitedThreads: true },
    woken: undefined,
  },
])("$name", ({ first, woken }) =>
  Effect.gen(function* () {
    const wakes = yield* Queue.unbounded<unknown>();
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const settings = yield* ServerSettings.ServerSettingsService;
    yield* Layer.build(
      UsageLimitRecoveryWorker.layerCodexHoldWake.pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.succeed(EffectOutbox.EffectOutboxV2, {
              ...outbox,
              hasCodexQuotaHolds: Effect.succeed(false),
              wakeCodexHolds: (_thread, _instances, options) =>
                Queue.offer(wakes, options).pipe(Effect.asVoid),
            }),
            Layer.succeed(Orchestrator.OrchestratorV2, {
              ...orchestrator,
              streamDomainEvents: Stream.never,
            }),
            Layer.succeed(ServerSettings.ServerSettingsService, settings),
          ),
        ),
      ),
    );
    // The boot wake, then time for the settings watch to subscribe.
    assert.isUndefined(yield* Queue.take(wakes));
    yield* TestClock.adjust(1);
    yield* settings.updateSettings(first);
    yield* TestClock.adjust(1);
    assert.deepEqual(yield* Queue.clear(wakes), [woken]);
    yield* settings.updateSettings({ codexPaused: true });
    yield* TestClock.adjust(1);
    assert.deepEqual(yield* Queue.clear(wakes), [undefined]);
  }).pipe(Effect.scoped, Effect.provide(Layer.merge(layerTest, ServerSettings.layerTest()))),
);

const accountChoice = (account: string, stall = true) => ({
  sourceId: UsageLimitSourceId.make("hub"),
  account: RouterAccountAlias.make(`account-${account.repeat(16)}`),
  stall,
});

// Regression: a delegated Claude thread that the router paused slept until its old account's reset after
// it was moved to an account with room.
it.effect.each<{
  readonly name: string;
  readonly choices: ReadonlyArray<ReturnType<typeof accountChoice> | null>;
  readonly wakes: boolean;
  readonly hold?:
    | "provider"
    | "codex"
    | "stopped"
    | "user-snooze"
    | "earlier-user-snooze"
    | "recovery-snooze";
  readonly replaces?: boolean;
}>([
  { name: "another account resumes it once", choices: [accountChoice("b")], wakes: true },
  {
    name: "two quick changes resume it once",
    choices: [accountChoice("b"), accountChoice("c")],
    wakes: true,
  },
  { name: "Automatic resumes it once", choices: [null], wakes: true },
  {
    name: "another account ends the snooze of the wait",
    choices: [accountChoice("b")],
    wakes: true,
    hold: "recovery-snooze",
  },
  { name: "the same account changes nothing", choices: [accountChoice("a")], wakes: false },
  {
    name: "T3's own replacement changes nothing",
    choices: [accountChoice("b")],
    wakes: false,
    replaces: true,
  },
  ...(["user-snooze", "earlier-user-snooze"] as const).map((hold) => ({
    name: `another account resumes it once after the ${hold}`,
    choices: [accountChoice("b")],
    wakes: true,
    hold,
  })),
  ...(["provider", "codex", "stopped"] as const).map((hold) => ({
    name: `a ${hold} hold stays`,
    choices: [accountChoice("b")],
    wakes: false,
    hold,
  })),
])("an account change on a router-paused thread: $name", ({ choices, wakes, hold, replaces }) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(nowMs);
    const engine = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    const parentId = ThreadId.make("thread:account-parent");
    yield* createWatchingThread(parentId, 1);
    yield* send(parentId, "work", "start_immediately");
    const threadId = yield* delegate(parentId, "paused work");
    const { thread, runs, providerThreads } = yield* engine.getThreadProjection(threadId);
    const run = runs[0]!;
    const now = yield* DateTime.now;
    const resetAt = DateTime.formatIso(DateTime.add(now, { hours: 48 }));
    yield* sink.write({
      events: [
        {
          id: EventId.make("event:account:choice"),
          type: "thread.metadata-updated",
          threadId,
          occurredAt: now,
          payload: { ...thread, accountChoice: accountChoice("a") },
        },
        {
          id: EventId.make("event:account:run"),
          type: "run.updated",
          threadId,
          runId: run.id,
          occurredAt: now,
          payload: {
            ...run,
            status: "failed",
            // The adapter here is Codex; without its provider thread the run counts as Claude's.
            providerThreadId: hold === "codex" ? providerThreads[0]!.id : null,
            completedAt: now,
          },
        },
        {
          id: EventId.make("event:account:error"),
          type: "turn-item.updated",
          threadId,
          occurredAt: now,
          payload: {
            id: TurnItemId.make("item:account:error"),
            type: "error",
            threadId,
            runId: run.id,
            nodeId: run.rootNodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 2,
            status: "failed",
            title: "Usage limit reached",
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            failure: {
              class: "usage_limit",
              message: "Plan limit reached.",
              code: hold === "provider" ? "usageLimitExceeded" : ROUTER_WORK_QUOTA_PAUSE,
              retryable: null,
              resetAt,
            },
          },
        },
      ],
    });
    const userSnoozes = hold === "user-snooze" || hold === "earlier-user-snooze";
    const snoozedUntil = DateTime.add(now, { hours: 24 });
    const snooze = engine.dispatch({
      type: "thread.snooze",
      commandId: CommandId.make("command:account:snooze"),
      threadId,
      snoozedUntil: DateTime.formatIso(snoozedUntil),
    });
    // Before the worker arms the wait, whose own snooze must not replace this one.
    if (hold === "earlier-user-snooze") yield* snooze;
    yield* Layer.build(
      UsageLimitRecoveryWorker.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Scheduler.layer,
            Layer.succeed(ThreadUsage.ThreadUsageCheck, {
              refreshCodexCreditPolicies: Effect.void,
              changes: Stream.never,
              check: () => Effect.succeed({ status: "unknown" }),
            }),
            ServerSettings.layerTest({
              autoResumeLimitedThreads: true,
              snoozeLimitedThreads: hold === "recovery-snooze" || hold === "earlier-user-snooze",
            }),
          ),
        ),
      ),
    );
    const read = engine.getThreadProjection(threadId);
    yield* TestClock.adjust("1 minute");
    assert.isTrue((yield* read).thread.limitRecovery?.autoResume);
    assert.deepEqual(
      (yield* read).thread.snoozedUntil ?? null,
      hold === "recovery-snooze"
        ? DateTime.makeUnsafe(resetAt)
        : hold === "earlier-user-snooze"
          ? snoozedUntil
          : null,
    );
    if (hold === "stopped") {
      yield* engine.dispatch({
        type: "thread.stop",
        commandId: CommandId.make("command:account:stop"),
        threadId,
      });
    }
    if (hold === "user-snooze") yield* snooze;
    const before = (yield* read).thread;
    for (const [index, choice] of choices.entries()) {
      yield* engine.dispatch({
        type: "thread.account-choice.set",
        commandId: CommandId.make(`command:account:set:${index}`),
        threadId,
        accountChoice:
          // Each pick of a one-time move carries its own stamp.
          choice && {
            ...choice,
            movePin: { threadId, sentAt: DateTime.formatIso(yield* DateTime.now) },
          },
        ...(replaces ? { replaces: before.accountChoice ?? null } : {}),
      });
    }
    yield* TestClock.adjust("1 minute");
    if (userSnoozes) {
      const snoozed = yield* read;
      assert.lengthOf(snoozed.runs, 1);
      assert.deepEqual(snoozed.thread.snoozedUntil, snoozedUntil);
      yield* TestClock.adjust("24 hours");
    }
    const after = yield* read;
    assert.lengthOf(after.runs, wakes ? 2 : 1);
    if (wakes) {
      assert.equal(after.runs[1]?.usageLimitContinuationOfRunId, run.id);
      assert.isNull(after.thread.snoozedUntil ?? null);
      yield* TestClock.adjust("49 hours");
      assert.lengthOf((yield* read).runs, 2);
    } else {
      assert.deepEqual(after.thread.limitRecovery, before.limitRecovery);
      assert.deepEqual(after.thread.snoozedUntil, before.snoozedUntil);
    }
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);
