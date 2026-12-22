import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  RunAttemptId,
  ThreadId,
  TurnItemId,
  UsageLimitSourceId,
  type OrchestrationV2DomainEvent,
  type ServerProvider,
} from "@t3tools/contracts";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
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
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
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
  "mixed refusals",
  "native",
] as const)("keeps pooled quota recovery scoped to the waiting attempt: %s", (scenario) =>
  Effect.gen(function* () {
    const launches = yield* DelegateLaunches.DelegateLaunches;
    const instance = ProviderInstanceId.make("codex");
    const now = yield* DateTime.now;
    const fail = (at: DateTime.Utc, delegateHubIdentity: string | undefined = "pool") =>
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
        {
          timedRetries: new Map(),
          ...(scenario === "native" || !delegateHubIdentity ? {} : { delegateHubIdentity }),
          model: "gpt-6.1-terra",
        },
      );
    yield* fail(now);
    if (scenario === "mixed refusals") {
      // One proxy looks like another, or like none, to a run that starts while T3 cannot read its
      // accounts. Their refusals used to leave the hold with no early release at all.
      yield* fail(now, "pool-without-aliases");
      yield* fail(now, "");
    }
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
          (identities, after) =>
            Effect.gen(function* () {
              if (id !== "child") return;
              assert.isTrue(identities.has("pool"));
              const readAfter = scenario === "mixed refusals" ? 30_000 : 0;
              assert.strictEqual(after, DateTime.toEpochMillis(now) + readAfter);
              yield* Deferred.succeed(checked, undefined);
              if (!available) return;
              checks++;
              if (checks === 2 && scenario === "new failure") yield* fail(yield* DateTime.now);
              return checks === 2 && scenario === "changed" ? "other" : "route";
            }),
        );
        if (yield* grant.valid) started.push(id);
      }).pipe(Effect.scoped, Effect.forkScoped);
    if (scenario !== "unverified") yield* launch("sibling");
    const child = yield* launch("child");
    if (scenario === "native") yield* TestClock.adjust("15 minutes");
    else yield* Deferred.await(checked);
    if (scenario === "later evidence" || scenario === "preview refresh") {
      assert.deepEqual(started, []);
      available = true;
      if (scenario === "preview refresh") yield* TestClock.adjust("15 minutes");
      else yield* launches.finish(foreground, true, "pool");
    }
    if (available && scenario !== "native") yield* Fiber.join(child);
    else yield* TestClock.adjust("15 minutes");
    assert.deepEqual(
      started,
      scenario === "verified" ||
        scenario === "later evidence" ||
        scenario === "preview refresh" ||
        scenario === "mixed refusals"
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
        Layer.provide(scenario === "mixed refusals" ? planReadAfterRefusal : Layer.empty),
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
    credits: "pool",
  },
  // Credits on another proxy say nothing about the one that refused.
  {
    driver: "codex",
    code: "usageLimitExceeded",
    refused: "delegate",
    waits: true,
    credits: "other",
  },
] as const)("after $driver $code on a $refused run, another delegate waits: $waits", (scenario) =>
  Effect.gen(function* () {
    const driver = ProviderDriverKind.make(scenario.driver);
    const instanceId = ProviderInstanceId.make(scenario.driver);
    const modelSelection = { instanceId, model: "test-model" };
    const cwd = yield* checkpointWorkspace("delegate-router-refusal");
    const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
    const creditsChecked = yield* Deferred.make<void>();
    const layer = McpToolkitSupport.makeMcpTestBaseLayer({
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
      environmentDescriptor: descriptorOf(EnvironmentId.make("environment:refusal"), "Refusal"),
    }).pipe(
      Layer.provide(
        "credits" in scenario
          ? Layer.succeed(ThreadUsage.ThreadUsageCheck, {
              changes: Stream.never,
              refreshCodexCreditPolicies: Effect.void,
              check: Effect.fnUntraced(function* ({ recoverAfter, allowCodexCredits }) {
                const recovered = recoverAfter !== undefined && allowCodexCredits;
                if (recovered) yield* Deferred.succeed(creditsChecked, undefined);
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
                    sourceIdentity: recovered ? scenario.credits : "pool",
                  },
                };
              }),
            })
          : Layer.empty,
      ),
    );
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
          resetAt: DateTime.formatIso(DateTime.add(now, { hours: 3 })),
        },
        threadDisposition: "reusable",
      });
      yield* Fiber.join(failed);
      yield* worker.drain();

      const running = yield* turnRunning;
      yield* delegate("next");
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
        if (scenario.credits === "other") {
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
      if (scenario.waits) {
        yield* TestClock.adjust("179 minutes");
        assert.lengthOf(turns, 2);
        yield* TestClock.adjust("2 minutes");
      }
      yield* Fiber.join(running);
      assert.lengthOf(turns, 3);
    }).pipe(Effect.provide(layer));
  }),
);

it.effect.each([
  { late: "0 seconds", soon: 7 },
  // The queue wakes for the reset itself, so an idle one is not still ramping up later.
  { late: "10 minutes", soon: 11 },
] as const)("a router refusal holds no launch and ramps up $late after its reset", (scenario) =>
  Effect.gen(function* () {
    const launches = yield* DelegateLaunches.DelegateLaunches;
    const instance = ProviderInstanceId.make("claudeAgent");
    const now = yield* DateTime.now;
    const resetAt = DateTime.formatIso(DateTime.add(now, { hours: 3 }));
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
        // An earlier account event can leave a cooldown on the refused turn.
        modelCooldown: { model: "test-model", resetAt, accountResetAt: resetAt },
      },
    );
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
    assert.lengthOf(started, 1);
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
