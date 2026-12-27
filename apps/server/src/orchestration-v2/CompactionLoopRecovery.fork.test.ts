import { assert, describe, it } from "@effect/vitest";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { CODEX_COMPACTION_LOOP_CODE } from "./Adapters/CodexCompactionLoop.fork.ts";
import { checkCompactionLoop } from "./CompactionLoopRecovery.fork.ts";
import { codexRouteKey } from "../usage/CodexRouteAdmission.fork.ts";
import { ThreadUsageCheck } from "../usage/ThreadUsageCheck.fork.ts";

/** A CLIProxy hub launch config as admission reads it. */
const hubConfig = {
  model_provider: "cliproxy",
  model_providers: { cliproxy: { name: "cliproxy", base_url: "https://hub.example/v1" } },
};
const hubRoute = codexRouteKey(hubConfig);

const threadId = ThreadId.make("thread:loop");
const runId = RunId.make("run:loop");
const at = DateTime.makeUnsafe("2026-12-17T05:00:00.000Z");

/** Only the fields the check reads; the rest of each record does not matter here. */
const fixture = (options: { readonly delegated?: boolean; readonly newerRun?: boolean } = {}) => {
  const run = {
    id: runId,
    threadId,
    ordinal: 3,
    status: "failed",
    startedAt: at,
    completedAt: at,
    userMessageId: "message:work",
    providerThreadId: "provider-thread:loop",
    providerInstanceId: "codex",
    activeAttemptId: "attempt:loop",
    rootNodeId: "node:loop",
    modelSelection: { instanceId: "codex", model: "gpt-6.3-astra" },
  };
  const turnItems: Array<OrchestrationV2TurnItem> = [
    {
      id: "turn-item:failure",
      type: "error",
      status: "failed",
      runId,
      nodeId: "node:loop",
      ordinal: 9,
      updatedAt: at,
      failure: {
        class: "provider_error",
        code: CODEX_COMPACTION_LOOP_CODE,
        message: "Codex is stuck.",
        retryable: false,
      },
    } as never,
  ];
  const runs = options.newerRun
    ? [run, { ...run, id: "run:newer", ordinal: 4, status: "running", completedAt: null }]
    : [run];
  return {
    turnItems,
    records: {
      thread: {
        modelSelection: { ...run.modelSelection },
        pendingModelSelection: undefined as typeof run.modelSelection | undefined,
        id: threadId,
        archivedAt: null,
        deletedAt: null,
        lineage: { relationshipToParent: options.delegated ? "subagent" : null },
        delegatedFrom: null,
        planUsageOnly: false,
        accountChoice: null,
      },
      runs,
      runtimeRequests: [],
      messages: [{ id: "message:work", createdBy: "user", creationSource: "web" }],
      providerThreads: [
        {
          id: "provider-thread:loop",
          providerSessionId: "provider-session:loop",
          nativeThreadRef: { nativeId: "native-thread" },
        },
      ],
      providerTurns: [
        {
          providerThreadId: "provider-thread:loop",
          runAttemptId: "attempt:loop",
          ordinal: 1,
          nativeTurnRef: { nativeId: "native-turn" },
          tokenUsage: { usedTokens: 239_574, maxTokens: 258_400, updatedAt: "now" },
        },
      ],
    },
  };
};

const harness = (
  check: ProviderAdapter.CompactionLoopRecoveryCheck,
  options: Parameters<typeof fixture>[0] & {
    readonly planOnly?: boolean;
    readonly reportedRoute?: string;
    readonly switchDuringSample?: "current" | "pending";
    /** Runs while the adapter waits for the native close, before it asks to sample. */
    readonly duringWait?: (state: { paused: boolean; config: object }) => void;
  } = {},
) => {
  const state = { paused: false, config: hubConfig as object };
  const { records, turnItems } = fixture(options);
  const checks: Array<unknown> = [];
  const forgotten: Array<unknown> = [];
  const usageChecks: Array<{
    readonly planUsageOnly?: boolean | undefined;
    readonly allowCodexCredits?: boolean | undefined;
  }> = [];
  const runtime = {
    codexRoute: () => Effect.succeed({ route: options.reportedRoute ?? hubRoute }),
    checkCompactionLoopRecovery: (input: {
      readonly beforeSample?: Effect.Effect<string | undefined>;
    }) =>
      Effect.gen(function* () {
        checks.push(input);
        options.duringWait?.(state);
        const changed = yield* input.beforeSample ?? Effect.undefined;
        if (options.switchDuringSample === "current") records.thread.modelSelection.model = "other";
        if (options.switchDuringSample === "pending") {
          records.thread.pendingModelSelection = {
            ...records.thread.modelSelection,
            instanceId: "other",
          };
        }
        return changed === undefined ? check : { ok: false as const, reason: changed };
      }),
  } as unknown as ProviderAdapter.ProviderAdapterSessionRuntime;
  const deps = {
    projectionStore: {
      getThreadRecords: () => Effect.succeed({ ...records, turnItems: [...turnItems] }),
      hasRunInterruptRequest: () => Effect.succeed(false),
    } as never,
    providerSessions: {
      get: () => Effect.succeedSome(runtime),
      forgetLoadedProviderThread: (input: unknown) =>
        Effect.sync(() => {
          forgotten.push(input);
        }),
    } as never,
    runtimePolicy: {
      resolve: () =>
        Effect.succeed({ runtimeMode: "full-access", interactionMode: "default", cwd: "/w" }),
    } as never,
    serverSettings: {
      getSettings: Effect.sync(() => ({
        ...DEFAULT_SERVER_SETTINGS,
        codexPaused: state.paused,
        codexPlanUsageOnly: options.planOnly ?? true,
      })),
    } as never,
    eventSink: {
      write: (input: {
        readonly events: ReadonlyArray<OrchestrationV2DomainEvent>;
        readonly onlyIf?: Effect.Effect<boolean>;
      }) =>
        Effect.gen(function* () {
          if (input.onlyIf !== undefined && !(yield* input.onlyIf)) return [];
          for (const event of input.events) {
            if (event.type === "turn-item.updated") turnItems.push(event.payload);
          }
          return input.events;
        }),
    } as never,
  };
  const usage = {
    changes: undefined as never,
    refreshCodexCreditPolicies: Effect.void,
    check: (input: (typeof usageChecks)[number]) =>
      Effect.sync(() => {
        usageChecks.push(input);
        return {
          status: "available" as const,
          route: "hub" as const,
          config: state.config as Record<string, unknown>,
        };
      }),
  };
  const run = checkCompactionLoop(deps, { threadId, runId }).pipe(
    Effect.provideService(ThreadUsageCheck, usage as never),
  );
  return { run, checks, forgotten, usageChecks, turnItems };
};

const notices = (items: ReadonlyArray<OrchestrationV2TurnItem>) =>
  items.flatMap((item) => (item.type === "system_notice" ? [item.title] : []));

// rules.md#compaction-loop
describe("compaction loop recovery check", () => {
  it.effect("verifies a default plan-only thread once, after its own admission", () =>
    Effect.gen(function* () {
      const ok = { ok: true, inputTokens: 116_000, window: 258_400, detail: "Normal." } as const;
      const { run, checks, usageChecks, turnItems } = harness(ok);
      assert.equal(yield* run, "verified");
      assert.lengthOf(checks, 1);
      assert.deepInclude(usageChecks[0], { planUsageOnly: true, allowCodexCredits: false });
      const input = checks[0] as {
        readonly runtimePolicy: { readonly planUsageOnly?: boolean };
        readonly expectedNativeTurnId: string;
        readonly recordedWindow: number;
      };
      assert.equal(input.runtimePolicy.planUsageOnly, true);
      assert.equal(input.expectedNativeTurnId, "native-turn");
      assert.equal(input.recordedWindow, 258_400);
      assert.deepEqual(notices(turnItems), [
        "Checking the context before continuing",
        "Context is back to a normal size",
      ]);
      // One attempt: the notice from the first check ends any later trigger.
      assert.equal(yield* run, "skipped");
      assert.lengthOf(checks, 1);
    }),
  );

  it.effect("compares the session's serialized route with the admitted config", () =>
    Effect.gen(function* () {
      const ok = { ok: true, inputTokens: 1, window: 258_400, detail: "" } as const;
      const { run, checks, turnItems } = harness(ok, {
        reportedRoute: codexRouteKey({ model_provider: "openai" }),
      });
      assert.equal(yield* run, "held");
      assert.isEmpty(checks, "no sample on a route admission did not check");
      assert.deepEqual(notices(turnItems), ["Automatic recovery is not available"]);
    }),
  );

  // 2026-12-26 ET: fresh Codex config/read processes reorder object keys.
  it.effect("accepts the same admission in a different key order after unload", () =>
    Effect.gen(function* () {
      const ok = { ok: true, inputTokens: 1, window: 258_400, detail: "" } as const;
      const { run } = harness(ok, {
        duringWait: (state) => {
          state.config = {
            model_providers: hubConfig.model_providers,
            model_provider: hubConfig.model_provider,
          };
        },
      });
      assert.equal(yield* run, "verified");
    }),
  );

  it.effect.each([
    {
      name: "the account profile changes on the same route",
      change: (state: { config: object }) => (state.config = { ...hubConfig, profile: "other" }),
    },
    { name: "Codex is paused", change: (state: { paused: boolean }) => (state.paused = true) },
    {
      name: "the route changes",
      change: (state: { config: object }) =>
        (state.config = { ...hubConfig, model_provider: "openai" }),
    },
  ])("refuses the sample when $name during the wait", ({ change }) =>
    Effect.gen(function* () {
      const ok = { ok: true, inputTokens: 1, window: 258_400, detail: "" } as const;
      const { run, turnItems } = harness(ok, { duringWait: change as never });
      assert.equal(yield* run, "held");
      assert.include(notices(turnItems), "Automatic recovery stopped");
    }),
  );

  it.effect.each(["current", "pending"] as const)(
    "holds recovery when the %s selection changes during a successful sample",
    (switchDuringSample) =>
      Effect.gen(function* () {
        const { run, turnItems } = harness(
          { ok: true, inputTokens: 1, window: 258_400, detail: "" },
          { switchDuringSample },
        );
        assert.equal(yield* run, "held");
        assert.include(notices(turnItems), "Automatic recovery stopped");
      }),
  );

  it.effect("keeps a failed check held and drops the stale native load", () =>
    Effect.gen(function* () {
      const { run, forgotten, turnItems } = harness({ ok: false, reason: "Still 239000." });
      assert.equal(yield* run, "held");
      assert.lengthOf(forgotten, 1);
      assert.include(notices(turnItems), "Automatic recovery stopped");
    }),
  );

  it.effect("leaves a delegated task to its owner without sampling", () =>
    Effect.gen(function* () {
      const ok = { ok: true, inputTokens: 1, window: 258_400, detail: "" } as const;
      const { run, checks, turnItems } = harness(ok, { delegated: true });
      assert.equal(yield* run, "held");
      assert.isEmpty(checks);
      assert.deepEqual(notices(turnItems), ["Automatic recovery is not available"]);
    }),
  );

  it.effect("does nothing once a newer run has started", () =>
    Effect.gen(function* () {
      const ok = { ok: true, inputTokens: 1, window: 258_400, detail: "" } as const;
      const { run, checks } = harness(ok, { newerRun: true });
      assert.equal(yield* run, "skipped");
      assert.isEmpty(checks);
    }),
  );
});
