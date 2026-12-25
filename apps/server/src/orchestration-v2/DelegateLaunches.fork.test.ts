import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  ProjectId,
  RunAttemptId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import type {
  DelegateStartHold,
  OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import type { ServerProvider } from "@t3tools/contracts/server";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as DateTime from "effect/DateTime";
import { freshDelegateWindows } from "../usage/DelegateQuota.fork.ts";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Deferred from "effect/Deferred";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import * as OrchestratorMcpService from "../mcp/OrchestratorMcpService.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import * as DelegateLaunches from "./DelegateLaunches.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";

// The usage T3 reads for a used-up plan replaces the hold a refusal started.
const planReadAfterRefusal = Layer.effect(
  ProviderRegistry.ProviderRegistry,
  Effect.map(ProviderRegistry.ProviderRegistry, (base) =>
    ProviderRegistry.ProviderRegistry.of({
      ...base,
      streamChanges: Stream.fromEffect(
        Effect.gen(function* () {
          yield* Effect.sleep("30 seconds");
          const now = yield* DateTime.now;
          const window = {
            id: "secondary",
            label: "Weekly",
            kind: "weekly",
            usedPercent: 100,
            resetsAt: DateTime.formatIso(DateTime.add(now, { days: 1 })),
          };
          return [
            {
              instanceId: ProviderInstanceId.make("codex"),
              driver: "codex",
              auth: { status: "authenticated" },
              usageLimits: { checkedAt: DateTime.formatIso(now), windows: [window] },
            } as unknown as ServerProvider,
          ];
        }),
      ),
    }),
  ),
).pipe(Layer.provide(ProviderRegistry.layerEmpty));

it.effect.each([
  "verified",
  "unverified",
  "changed",
  "new failure",
  "later evidence",
  "preview refresh",
  "repeated refusals",
] as const)("keeps pooled quota recovery scoped to the waiting attempt: %s", (scenario) =>
  Effect.gen(function* () {
    const launches = yield* DelegateLaunches.DelegateLaunches;
    const instance = ProviderInstanceId.make("codex");
    const now = yield* DateTime.now;
    // T3 can miss which proxy a refused run used, such as right after a restart, so a refusal never
    // names one. That used to leave every other run waiting for the plan reset.
    const fail = (at: DateTime.Utc) =>
      launches.observe(
        instance,
        {
          id: TurnItemId.make("limit"),
          status: "failed",
          startedAt: now,
          updatedAt: at,
          providerThreadId: null,
          failure: {
            class: "usage_limit",
            code: "usageLimitExceeded",
            message: "usage limit",
            retryable: false,
            resetAt: DateTime.formatIso(DateTime.add(now, { days: 1 })),
          },
        },
        { timedRetries: new Map(), model: "gpt-6.1-terra" },
      );
    yield* fail(now);
    if (scenario === "repeated refusals") yield* fail(now);
    yield* TestClock.adjust("1 minute");
    const foreground = RunAttemptId.make("foreground");
    yield* launches.accepted(foreground);
    yield* launches.finish(foreground, true);
    let available =
      scenario !== "preview refresh" && scenario !== "later evidence" && scenario !== "unverified";
    const checked = yield* Deferred.make<void>();
    let checks = 0;
    const started: string[] = [];
    const launch = (id: string) =>
      Effect.gen(function* () {
        const grant = yield* launches.acquire(
          instance,
          ThreadId.make("parent"),
          RunAttemptId.make(id),
          { capacity: 2, release: Effect.void },
          "gpt-6.3-astra",
          undefined,
          (after) =>
            Effect.gen(function* () {
              if (id !== "child") return;
              const readAfter = scenario === "repeated refusals" ? 30_000 : 0;
              assert.strictEqual(after, DateTime.toEpochMillis(now) + readAfter);
              const ready = available;
              yield* Deferred.succeed(checked, undefined);
              if (!ready) return;
              checks++;
              if (checks === 2 && scenario === "new failure") yield* fail(yield* DateTime.now);
              return checks === 2 && scenario === "changed" ? "other" : "route";
            }),
        );
        if (yield* grant.valid) started.push(id);
      }).pipe(Effect.scoped, Effect.forkScoped);
    if (scenario !== "unverified") yield* launch("sibling");
    const child = yield* launch("child");
    yield* Deferred.await(checked);
    if (scenario === "later evidence" || scenario === "preview refresh") {
      assert.deepEqual(started, []);
      available = true;
      if (scenario === "preview refresh") yield* TestClock.adjust("15 minutes");
      else yield* launches.finish(foreground, true, instance);
    }
    if (available) yield* Fiber.join(child);
    else yield* TestClock.adjust("15 minutes");
    assert.deepEqual(
      started,
      scenario === "verified" ||
        scenario === "later evidence" ||
        scenario === "preview refresh" ||
        scenario === "repeated refusals"
        ? ["child"]
        : [],
    );
    if (scenario === "new failure" || scenario === "changed") assert.strictEqual(checks, 2);
    if (scenario === "unverified") {
      // Missing short-window proof prevents early release only.
      yield* TestClock.adjust("24 hours");
      yield* Fiber.join(child);
      assert.deepEqual(started, ["child"]);
    }
  }).pipe(
    Effect.provide(
      DelegateLaunches.layer.pipe(
        Layer.provide(ProviderInstanceRegistry.layerEmpty),
        Layer.provide(scenario === "repeated refusals" ? planReadAfterRefusal : Layer.empty),
      ),
    ),
  ),
);

it.effect("a proved route does not skip the first usage check after a restart", () =>
  Effect.gen(function* () {
    const launches = yield* DelegateLaunches.DelegateLaunches;
    const instance = ProviderInstanceId.make("codex");
    const now = yield* DateTime.now;
    const resetAt = DateTime.formatIso(DateTime.add(now, { days: 1 }));
    // What startup restores from a run the plan limit had stopped.
    yield* launches.observe(instance, { resetAt, updatedAt: now, model: "gpt-6.3-astra" });
    const child = yield* launches
      .acquire(
        instance,
        ThreadId.make("parent"),
        RunAttemptId.make("child"),
        { capacity: 2, release: Effect.void },
        "gpt-6.3-astra",
        undefined,
        () => Effect.succeed("route"),
      )
      .pipe(Effect.scoped, Effect.forkScoped);
    yield* TestClock.adjust("29 seconds");
    assert.isUndefined(child.pollUnsafe());
    yield* TestClock.adjust("2 minutes");
    yield* Fiber.join(child);
  }).pipe(
    Effect.provide(
      DelegateLaunches.layer.pipe(
        Layer.provide(
          Layer.effect(
            ProviderInstanceRegistry.ProviderInstanceRegistry,
            Effect.map(ProviderInstanceRegistry.ProviderInstanceRegistry, (base) =>
              ProviderInstanceRegistry.ProviderInstanceRegistry.of({
                ...base,
                getInstance: (instanceId) =>
                  Effect.succeed({
                    instanceId,
                    driverKind: ProviderDriverKind.make("codex"),
                    snapshot: { isAwaitingFirstCheck: Effect.succeed(true) },
                  } as unknown as ProviderInstance),
              }),
            ),
          ).pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty)),
        ),
      ),
    ),
  ),
);

it("requires both window observations after the refusal and within the two-minute freshness bound", () => {
  const now = Date.parse("2026-12-20T00:10:00Z");
  const recent = "2026-12-20T00:08:00Z";
  const pair = { "5h": recent, "7d": recent };
  const ok = (windows: unknown) => freshDelegateWindows(windows, now - 180_000, now);
  assert.isTrue(ok(pair));
  assert.isFalse(freshDelegateWindows(pair, now - 120_000, now));
  for (const key of ["5h", "7d"]) {
    for (const value of [
      undefined,
      null,
      "invalid",
      "2026-12-20T00:07:59Z",
      "2026-12-20T00:10:01Z",
    ]) {
      assert.isFalse(ok({ ...pair, [key]: value }));
    }
  }
  assert.isFalse(ok({ primary: { window_minutes: 10080, used_percent: 5, plan: "pro" } }));
});

// 2026-12-20, found in review: the router reads usage every 15 minutes and vouches for a reading for
// 2 minutes. Checks on the same period but 5 minutes apart always missed it, so a held run waited
// for the reported reset although the plan had room again.
it.effect("a held run starts soon after the first reading that shows an early reset", () =>
  Effect.gen(function* () {
    const launches = yield* DelegateLaunches.DelegateLaunches;
    const instance = ProviderInstanceId.make("codex");
    const now = yield* DateTime.now;
    const start = DateTime.toEpochMillis(now);
    const minute = Effect.map(DateTime.now, (at) =>
      Math.floor((DateTime.toEpochMillis(at) - start) / 60_000),
    );
    yield* launches.observe(
      instance,
      {
        id: TurnItemId.make("limit"),
        status: "failed",
        startedAt: now,
        updatedAt: now,
        providerThreadId: null,
        failure: {
          class: "usage_limit",
          code: "usageLimitExceeded",
          message: "usage limit",
          retryable: false,
          resetAt: DateTime.formatIso(DateTime.add(now, { days: 3 })),
        },
      },
      { timedRetries: new Map(), model: "gpt-6.3-astra" },
    );
    const fullChecks: number[] = [];
    const checked = yield* Deferred.make<void>();
    let startedAt: number | undefined;
    yield* Effect.gen(function* () {
      const grant = yield* launches.acquire(
        instance,
        ThreadId.make("parent"),
        RunAttemptId.make("child"),
        { capacity: 2, release: Effect.void },
        "gpt-6.3-astra",
        undefined,
        (after, full) =>
          Effect.gen(function* () {
            const at = yield* minute;
            if (full) fullChecks.push(at);
            yield* Deferred.succeed(checked, undefined);
            // Readings at minutes 5, 20, 35 and so on. The plan reset at minute 10.
            const read = Math.floor((at - 5) / 15) * 15 + 5;
            if (read < 10) return;
            const observed = DateTime.formatIso(DateTime.add(now, { minutes: read }));
            const current = DateTime.toEpochMillis(yield* DateTime.now);
            return freshDelegateWindows({ "5h": observed, "7d": observed }, after, current)
              ? "route"
              : undefined;
          }),
      );
      if (yield* grant.valid) startedAt = yield* minute;
      return yield* Effect.never;
    }).pipe(Effect.scoped, Effect.forkScoped);
    yield* Deferred.await(checked);
    yield* TestClock.adjust("1 minute").pipe(Effect.repeat({ times: 59 }));
    assert.include([20, 21], startedAt);
    // Full checks keep their own interval. The last one confirms the route at the launch.
    assert.deepEqual(fullChecks, [0, 15, startedAt]);
  }).pipe(
    Effect.provide(DelegateLaunches.layer.pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty))),
  ),
);

// 2026-12-22: the quota router paused one Claude worker, and T3 then held every
// Claude delegate until that reset though the router had another account for them.
it.effect.each([
  { driver: "claudeAgent", code: "router_work_quota_pause", refused: "delegate", waits: false },
  { driver: "claudeAgent", code: "quota_admission_limited", refused: "foreground", waits: false },
  { driver: "claudeAgent", code: "api_error_429", refused: "delegate", waits: true },
  { driver: "codex", code: "quota_admission_limited", refused: "foreground", waits: true },
  // 2026-12-22: a Codex subagent hit the plan limit, was allowed to use credits and got a follow-up,
  // which T3 then held for the plan reset four days away.
  {
    driver: "codex",
    code: "usageLimitExceeded",
    refused: "delegate",
    waits: true,
    credits: "enough",
  },
  // Permission alone starts nothing. Codex outside the proxy, for one, cannot show its credits.
  {
    driver: "codex",
    code: "usageLimitExceeded",
    refused: "delegate",
    waits: true,
    credits: "unproven",
  },
  // 2026-12-22: a follow-up to a limited subagent waited 5 minutes and answered only "still-starting".
  { driver: "codex", code: "usageLimitExceeded", refused: "delegate", waits: true, followUp: true },
] as const)("after $driver $code on a $refused run, the next one waits: $waits", (scenario) =>
  Effect.gen(function* () {
    const driver = ProviderDriverKind.make(scenario.driver);
    const instanceId = ProviderInstanceId.make(scenario.driver);
    const modelSelection = { instanceId, model: "test-model" };
    const cwd = yield* checkpointWorkspace("delegate-router-refusal");
    const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
    const creditsChecked = yield* Deferred.make<void>();
    const environmentId = EnvironmentId.make("environment:refusal");
    const base = McpToolkitSupport.makeMcpTestBaseLayer({
      prefix: "t3-delegate-router-refusal-",
      name: "delegate-router-refusal",
      adapterRegistry: ProviderAdapterRegistry.layerSingle(
        McpToolkitSupport.makeScriptedProviderAdapter({
          instanceId,
          driver,
          model: modelSelection.model,
          cwd,
          capabilities: ClaudeProviderCapabilities,
          turns,
        }),
      ),
      environmentDescriptor: descriptorOf(environmentId, "Refusal"),
    }).pipe(
      Layer.provide(
        "credits" in scenario
          ? Layer.succeed(ThreadUsage.ThreadUsageCheck, {
              changes: Stream.never,
              refreshCodexCreditPolicies: Effect.void,
              check: Effect.fnUntraced(function* ({ recoverAfter, allowCodexCredits }) {
                const asked = recoverAfter !== undefined && allowCodexCredits;
                if (asked) yield* Deferred.succeed(creditsChecked, undefined);
                const recovered = asked && scenario.credits === "enough";
                return {
                  ...(recovered
                    ? { status: "available" as const, recovered: "credits" }
                    : { status: "unknown" as const }),
                  context: {
                    route: "hub" as const,
                    instanceId,
                    model: modelSelection.model,
                    funding: allowCodexCredits
                      ? ("credit-enabled" as const)
                      : ("plan-only" as const),
                    generation: "unverified",
                    sourceId: UsageLimitSourceId.make("hub"),
                    // The refused run started before T3 had read the proxy's accounts.
                    ...(recovered ? { sourceIdentity: "pool" } : {}),
                  },
                };
              }),
            })
          : Layer.empty,
      ),
    );
    const layer = OrchestratorMcpService.layer.pipe(Layer.provideMerge(base));
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const sink = yield* EventSink.EventSinkV2;
      const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
        sink
          .latestSequence()
          .pipe(
            Effect.flatMap((after) =>
              orchestrator
                .streamDomainEventsFrom(after)
                .pipe(Stream.filter(predicate), Stream.take(1), Stream.runDrain, Effect.forkScoped),
            ),
          );
      const turnRunning = watch(
        (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
      );
      // Runs one start as the daemon does, returning once it holds no worker slot.
      const startNext = Effect.gen(function* () {
        const released = yield* Deferred.make<void>();
        const fiber = yield* worker
          .runOnce({ launchSlot: { capacity: 4, release: Deferred.succeed(released, undefined) } })
          .pipe(Effect.forkScoped);
        yield* Effect.raceFirst(Deferred.await(released), Fiber.join(fiber));
      });
      const openThread = Effect.fnUntraced(function* (id: string) {
        const threadId = ThreadId.make(`thread:${id}`);
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make(`create:${id}`),
          threadId,
          projectId: ProjectId.make("project:refusal"),
          title: id,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
          createdBy: "user",
          creationSource: "web",
        });
        const running = yield* turnRunning;
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`start:${id}`),
          threadId,
          messageId: MessageId.make(`message:${id}`),
          text: "Start",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* startNext;
        yield* Fiber.join(running);
        return threadId;
      });
      const parentThreadId = yield* openThread("parent");
      const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
      const delegate = (id: string) =>
        orchestrator.dispatch({
          type: "delegated_task.request",
          commandId: CommandId.make(id),
          parentThreadId,
          parentRunId: parentRun.id,
          parentNodeId: parentRun.rootNodeId!,
          task: "Review",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          completionWake: "always",
          createdBy: "agent",
          creationSource: "mcp",
        });
      if (scenario.refused === "foreground") yield* openThread("foreground");
      else {
        const running = yield* turnRunning;
        yield* delegate("refused");
        yield* startNext;
        yield* Fiber.join(running);
      }
      assert.lengthOf(turns, 2);

      const { turn, events } = turns[1]!;
      const [providerTurn] = (yield* orchestrator.getThreadProjection(turn.threadId)).providerTurns;
      const now = yield* DateTime.now;
      const resetAt = DateTime.formatIso(DateTime.add(now, { hours: 3 }));
      const failed = yield* watch(
        (event) =>
          event.type === "run.updated" &&
          event.payload.id === turn.runId &&
          event.payload.status === "failed",
      );
      yield* Queue.offer(events, {
        type: "turn.terminal",
        driver,
        providerThreadId: providerTurn!.providerThreadId,
        providerTurnId: providerTurn!.id,
        runOrdinal: turn.runOrdinal,
        failureItemOrdinal: 1,
        status: "failed",
        failure: {
          class: "usage_limit",
          code: scenario.code,
          message: "Usage limit reached.",
          retryable: true,
          resetAt,
        },
        threadDisposition: "reusable",
      });
      yield* Fiber.join(failed);
      yield* worker.drain();

      const followUp = "followUp" in scenario;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      const providerSessionId = "provider-session:refusal";
      const scope: McpInvocationScope = {
        environmentId,
        requestNamespace: providerSessionId,
        thread: {
          threadId: parentThreadId,
          providerSessionId,
          providerInstanceId: instanceId,
        },
        client: undefined,
        capabilities: new Set(["orchestration"]),
        issuedAt: 1,
      };
      const running = yield* turnRunning;
      const queued = yield* watch(
        (event) => event.type === "run.created" && event.payload.status === "starting",
      );
      const sent = followUp
        ? yield* service
            .sendToThread(scope, { threadId: turn.threadId, message: "Try again" })
            .pipe(Effect.forkScoped)
        : undefined;
      if (!followUp) yield* delegate("next");
      yield* Fiber.join(queued);
      yield* startNext;
      if ("credits" in scenario) {
        yield* orchestrator.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("allow-credits"),
          threadId: turn.threadId,
          codexFunding: "allow-credits",
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("follow-up"),
          threadId: turn.threadId,
          messageId: MessageId.make("message:follow-up"),
          text: "Try again",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "agent",
          creationSource: "mcp",
        });
        yield* startNext;
        yield* Deferred.await(creditsChecked);
        if (scenario.credits === "unproven") {
          yield* TestClock.adjust("1 hour");
          assert.lengthOf(turns, 2);
          return;
        }
        yield* Fiber.join(running);
        assert.lengthOf(turns, 3);
        assert.strictEqual(turns[2]!.turn.threadId, turn.threadId);
        assert.isTrue(turns[2]!.turn.runtimePolicy.allowCodexCredits);
        // The sibling without credits still waits, and the follow-up started only once.
        yield* TestClock.adjust("1 hour");
        assert.lengthOf(turns, 3);
        return;
      }
      const task = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.find(
        ({ childThreadId }) => (childThreadId === turn.threadId) === followUp,
      )!;
      // Every place an agent can look, and the row the clients list.
      const shown = Effect.gen(function* () {
        const status = yield* service.taskStatus(scope, task.id);
        const read = yield* service.readThread(scope, { threadId: task.childThreadId! });
        const { threads } = yield* service.listThreads(scope, {});
        const listed = threads.find(({ threadId }) => threadId === task.childThreadId);
        return {
          status: status.status,
          next: status.next,
          startHeld: [status, read.thread, read.recentRuns[0], listed].map(
            (from) => from?.startHeld,
          ),
        };
      });
      const nothing = [undefined, undefined, undefined, undefined];
      if (scenario.waits) {
        const reported = yield* watch(
          (event) => event.type === "run.updated" && event.payload.startHeld != null,
        );
        yield* TestClock.adjust("4 seconds");
        assert.deepEqual((yield* shown).startHeld, nothing);
        yield* TestClock.adjust("1 second");
        yield* Fiber.join(reported);
        const waiting = yield* shown;
        const hold: DelegateStartHold = { reason: "usage_limit", until: resetAt };
        assert.deepEqual(waiting.startHeld, [hold, hold, hold, hold]);
        if (sent === undefined) {
          assert.strictEqual(waiting.status, "starting");
          assert.include(waiting.next, resetAt);
        } else {
          yield* TestClock.adjust("10 seconds");
          const { startOutcome } = yield* Fiber.join(sent);
          assert.strictEqual(startOutcome?.state, "still-starting");
          assert.include(startOutcome?.reason, resetAt);
        }
        yield* TestClock.adjust("179 minutes");
        assert.lengthOf(turns, 2);
        yield* TestClock.adjust("2 minutes");
      }
      yield* Fiber.join(running);
      assert.lengthOf(turns, 3);
      assert.deepEqual((yield* shown).startHeld, nothing);
      if (scenario.waits) return;
      // Only a refused start slows the ones after it, not the refusal of a thread already at work.
      const secondRunning = yield* turnRunning;
      const secondHeld = yield* watch(
        (event) => event.type === "run.updated" && event.payload.startHeld != null,
      );
      yield* delegate("second");
      yield* startNext;
      yield* TestClock.adjust("5 seconds");
      const first = yield* Effect.raceFirst(
        Fiber.join(secondHeld).pipe(Effect.as("held")),
        Fiber.join(secondRunning).pipe(Effect.as("running")),
      );
      assert.strictEqual(first, scenario.refused === "delegate" ? "held" : "running");
      yield* TestClock.adjust("1 minute");
      yield* Fiber.join(secondRunning);
      assert.lengthOf(turns, 4);
    }).pipe(Effect.provide(layer));
  }),
);

it.effect.each([
  { late: "0 seconds", soon: 7, recentStart: true, atOnce: 1 },
  // The queue wakes for the reset itself, so an idle one is not still ramping up later.
  { late: "10 minutes", soon: 11, recentStart: true, atOnce: 1 },
  // Refusals of running threads used to keep every later start at one per 34 seconds.
  { late: "0 seconds", soon: 7, recentStart: false, atOnce: 2 },
] as const)("a router refusal holds no launch and ramps up $late after its reset", (scenario) =>
  Effect.gen(function* () {
    const launches = yield* DelegateLaunches.DelegateLaunches;
    const instance = ProviderInstanceId.make("claudeAgent");
    const now = yield* DateTime.now;
    const resetAt = DateTime.formatIso(DateTime.add(now, { hours: 3 }));
    const refused = RunAttemptId.make("refused");
    if (scenario.recentStart) {
      const grant = yield* launches.acquire(
        instance,
        ThreadId.make("parent:refused"),
        refused,
        { capacity: 19, release: Effect.void },
        "test-model",
      );
      assert.isTrue(yield* grant.valid);
      yield* launches.accepted(refused);
    }
    yield* launches.observe(
      instance,
      {
        id: TurnItemId.make("refusal"),
        status: "failed",
        startedAt: now,
        updatedAt: now,
        providerThreadId: null,
        failure: {
          class: "usage_limit",
          code: "quota_admission_limited",
          message: "Usage limit reached",
          retryable: true,
          resetAt,
        },
      },
      {
        timedRetries: new Map(),
        routerRefused: true,
        attemptId: refused,
        // An earlier account event can leave a cooldown on the refused turn.
        modelCooldown: { model: "test-model", resetAt, accountResetAt: resetAt },
      },
    );
    yield* launches.finish(refused, false);
    const started: string[] = [];
    const launch = (id: string) =>
      Effect.gen(function* () {
        const attempt = RunAttemptId.make(id);
        const grant = yield* launches.acquire(
          instance,
          ThreadId.make(`parent:${id}`),
          attempt,
          { capacity: 19, release: Effect.void },
          "test-model",
        );
        while (!(yield* grant.valid)) yield* grant.retry;
        started.push(id);
        yield* launches.accepted(attempt);
        return yield* Effect.never;
      }).pipe(Effect.scoped, Effect.forkScoped);
    // One long jump would return before a granted launch ran.
    const seconds = (count: number) =>
      TestClock.adjust("1 second").pipe(Effect.repeat({ times: count - 1 }));
    yield* Effect.forEach(["first sibling", "second sibling"], launch);
    yield* seconds(1);
    assert.lengthOf(started, scenario.atOnce);
    // The refusal's own pacing ends once the queue has been quiet for a while.
    yield* TestClock.adjust("1 hour");
    yield* Effect.forEach(["a", "b", "c", "d"], launch);
    yield* seconds(5);
    assert.lengthOf(started, 6);
    // Refused runs resume together at the reset.
    yield* TestClock.adjust("2 hours");
    yield* TestClock.adjust(scenario.late);
    yield* seconds(5);
    yield* Effect.forEach(["e", "f", "g", "h", "i"], launch);
    yield* seconds(20);
    assert.lengthOf(started, scenario.soon);
    yield* seconds(60);
    assert.lengthOf(started, 11);
  }).pipe(
    Effect.provide(DelegateLaunches.layer.pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty))),
  ),
);

it.effect.each([
  { name: "one account behind the proxy", source: "http://127.0.0.1:8317", starts: true },
  { name: "a proxy T3 has no accounts for", source: undefined, starts: false },
  {
    name: "every account for the model",
    source: "http://127.0.0.1:8317",
    cooldown: "test-model",
    starts: false,
  },
  {
    // A leftover weekly reset of one account used to hold every model until then.
    name: "every account for another model",
    source: "http://127.0.0.1:8317",
    cooldown: "other-model",
    starts: true,
  },
] as const)("a Claude 429 of $name lets the next delegate start: $starts", (scenario) => {
  const instanceId = ProviderInstanceId.make("claudeAgent");
  const provider = {
    instanceId,
    driver: "claudeAgent",
    checkedAt: "2026-01-01T00:00:00.000Z",
    auth: { status: "authenticated", type: "customEndpoint", endpoint: "http://127.0.0.1:8317" },
  } as unknown as ServerProvider;
  return Effect.gen(function* () {
    const launches = yield* DelegateLaunches.DelegateLaunches;
    const now = yield* DateTime.now;
    const resetAt = DateTime.formatIso(DateTime.add(now, { hours: 3 }));
    yield* launches.observe(
      instanceId,
      {
        id: TurnItemId.make("limited"),
        status: "failed",
        startedAt: now,
        updatedAt: now,
        providerThreadId: null,
        failure: {
          class: "usage_limit",
          code: "api_error_429",
          message: "Claude API rate limit reached. Try again later.",
          retryable: true,
          resetAt,
        },
      },
      {
        timedRetries: new Map(),
        attemptId: RunAttemptId.make("limited"),
        ...("cooldown" in scenario
          ? { modelCooldown: { model: scenario.cooldown, resetAt, accountResetAt: resetAt } }
          : {}),
      },
    );
    const started = yield* Deferred.make<void>();
    yield* launches
      .acquire(
        instanceId,
        ThreadId.make("parent"),
        RunAttemptId.make("next"),
        { capacity: 4, release: Effect.void },
        "test-model",
      )
      .pipe(Effect.andThen(Deferred.succeed(started, undefined)), Effect.forkScoped);
    yield* TestClock.adjust("1 minute");
    assert.strictEqual(yield* Deferred.isDone(started), scenario.starts);
    yield* TestClock.adjust("3 hours");
    yield* Deferred.await(started);
  }).pipe(
    Effect.provide(
      DelegateLaunches.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            ProviderInstanceRegistry.layerEmpty,
            Layer.effect(
              ProviderRegistry.ProviderRegistry,
              Effect.map(ProviderRegistry.ProviderRegistry, (base) =>
                ProviderRegistry.ProviderRegistry.of({
                  ...base,
                  getProviders: Effect.succeed([provider]),
                }),
              ),
            ).pipe(Layer.provide(ProviderRegistry.layerEmpty)),
            ServerSettings.layerTest({
              usageLimitSources:
                scenario.source === undefined
                  ? {}
                  : {
                      [UsageLimitSourceId.make("hub")]: {
                        kind: "cliproxy",
                        url: scenario.source,
                        managementKey: "",
                        enabled: true,
                      },
                    },
            }),
          ),
        ),
      ),
    ),
    Effect.scoped,
  );
});

it.effect.each(["usage_limit", "provider_busy", "checkout_busy", "start_slots"] as const)(
  "names a wait for %s once it lasts, and clears it at the launch",
  (reason) =>
    Effect.gen(function* () {
      const launches = yield* DelegateLaunches.DelegateLaunches;
      const instance = ProviderInstanceId.make("claudeAgent");
      const now = yield* DateTime.now;
      const limited = reason === "usage_limit";
      const queued = reason === "checkout_busy" || reason === "start_slots";
      const resetAt = DateTime.formatIso(DateTime.add(now, { minutes: 10 }));
      if (!queued)
        yield* launches.observe(
          instance,
          {
            id: TurnItemId.make("limit"),
            status: limited ? "failed" : "running",
            startedAt: now,
            updatedAt: now,
            providerThreadId: null,
            ...(limited ? {} : { retry: { attempt: 1, maxAttempts: null, retryDelayMs: 600_000 } }),
            failure: {
              class: limited ? "usage_limit" : "provider_error",
              code: "429",
              message: "Too many requests",
              retryable: true,
              resetAt: limited ? resetAt : null,
            },
          },
          {
            timedRetries: new Map(),
            ...(limited ? { modelCooldown: { model: "test-model", resetAt } } : {}),
          },
        );
      const launch = (id: string, stored?: DelegateStartHold) =>
        Effect.gen(function* () {
          const reports = yield* Queue.unbounded<DelegateStartHold | null>();
          yield* Effect.gen(function* () {
            const grant = yield* launches.acquire(
              instance,
              ThreadId.make(`parent:${id}`),
              RunAttemptId.make(id),
              { capacity: reason === "start_slots" ? 1 : 4, release: Effect.void },
              "test-model",
              "/worktree",
              undefined,
              { stored, report: (hold) => Queue.offer(reports, hold) },
            );
            // An unused grant keeps the worktree; a used one keeps only a start slot.
            if (reason !== "checkout_busy") while (!(yield* grant.valid)) yield* grant.retry;
            return yield* Effect.never;
          }).pipe(Effect.scoped, Effect.forkScoped);
          return reports;
        });
      const hold: DelegateStartHold = { reason, until: queued ? null : resetAt };
      // Whatever a crash left on an attempt is cleared even when it now starts at once.
      if (queued) assert.isNull(yield* Queue.take(yield* launch("ahead", hold)));
      const waiting = yield* launch("waiting");
      yield* TestClock.adjust("4 seconds");
      assert.strictEqual(yield* Queue.size(waiting), 0);
      yield* TestClock.adjust("1 second");
      assert.deepEqual(yield* Queue.take(waiting), hold);
      yield* TestClock.adjust("20 seconds");
      assert.strictEqual(yield* Queue.size(waiting), 0);
      if (queued) yield* launches.finish(RunAttemptId.make("ahead"), true);
      else yield* TestClock.adjust("10 minutes");
      yield* TestClock.adjust("1 second").pipe(Effect.repeat({ times: 9 }));
      assert.isNull(yield* Queue.take(waiting));
    }).pipe(
      Effect.provide(
        DelegateLaunches.layer.pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty)),
      ),
    ),
);
