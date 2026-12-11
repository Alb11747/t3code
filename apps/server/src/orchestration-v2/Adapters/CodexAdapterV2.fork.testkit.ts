import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  CodexSettings,
  EnvironmentId,
  type OrchestrationV2ProviderThread,
  RunAttemptId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type * as CodexClient from "effect-codex-app-server/client";
import { CodexAppServerRequestError } from "effect-codex-app-server/errors";
import type * as CodexReplay from "effect-codex-app-server/replay";
import type * as Digest from "effect/crypto/Digest";
import type * as SecureRandom from "effect/crypto/SecureRandom";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import type * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import type * as Path from "effect/Path";
import * as Random from "effect/Random";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { FetchHttpClient } from "effect/http";
import { TestClock } from "effect/testing";

import * as HubModelAliases from "../../provider/HubModelAliases.fork.ts";
import * as CodexAdapterV2 from "./CodexAdapterV2.ts";
import type { withCodexReplayChildMetadata } from "./CodexAdapterV2.testkit.ts";

type ReplayEntry = CodexReplay.CodexAppServerReplayEntry;
const decodeCodexSettings = Schema.decodeSync(CodexSettings);

export interface CodexAdapterForkSuiteInput {
  readonly makeCodexReplayHarness: (
    transcript: CodexReplay.CodexAppServerReplayTranscript,
    onEvent?: (event: ProviderAdapter.ProviderAdapterV2Event) => Effect.Effect<unknown>,
    onRequest?: (method: string, params: unknown) => Effect.Effect<void>,
    readChildMetadata?: Parameters<typeof withCodexReplayChildMetadata>[2],
    adapterOptions?: Partial<Pick<CodexAdapterV2.CodexAdapterV2Options, "settings">>,
    decorateClient?: (
      client: CodexClient.CodexAppServerClient["Service"],
    ) => CodexClient.CodexAppServerClient["Service"],
    beforeEmitInbound?: undefined,
    onUsageLimits?: undefined,
    labsPromptSuggestions?: Effect.Effect<boolean>,
  ) => Effect.Effect<
    {
      readonly runtime: ProviderAdapter.ProviderAdapterV2SessionRuntime;
      readonly providerThread: OrchestrationV2ProviderThread;
      readonly threadId: ThreadId;
      readonly events: ReadonlyArray<ProviderAdapter.ProviderAdapterV2Event>;
      readonly continuationRequests: ReadonlyArray<unknown>;
      readonly terminalEvents: () => ReadonlyArray<
        Extract<ProviderAdapter.ProviderAdapterV2Event, { type: "turn.terminal" }>
      >;
      readonly hasPendingBackgroundWork: Effect.Effect<boolean>;
      readonly firstTerminal: Effect.Effect<void>;
      readonly until: (predicate: () => boolean) => Effect.Effect<void>;
    },
    ProviderAdapter.ProviderAdapterV2Error,
    | Digest.Digest
    | SecureRandom.SecureRandom
    | FileSystem.FileSystem
    | IdAllocator.IdAllocatorV2
    | McpProviderSessions.McpProviderSessions
    | Path.Path
    | Scope.Scope
  >;
  readonly makeCodexReplayTranscript: (input: {
    readonly scenario: string;
    readonly entries: ReadonlyArray<ReplayEntry>;
  }) => CodexReplay.CodexAppServerReplayTranscript;
  readonly codexReplayPreamble: (input: {
    readonly nativeThreadId: string;
    readonly nativeTurnId: string;
    readonly prompt: string;
    readonly sentPrompt?: string;
  }) => Array<ReplayEntry>;
  readonly makeCodexReplayTurn: (input: {
    readonly id: string;
    readonly status: "inProgress" | "completed" | "interrupted" | "failed";
  }) => Record<string, unknown>;
  readonly makeCodexTestTurnInput: (input: {
    readonly threadId: ThreadId;
    readonly providerThread: OrchestrationV2ProviderThread;
    readonly now: DateTime.Utc;
    readonly attemptId: RunAttemptId;
    readonly text: string;
  }) => ProviderAdapter.ProviderAdapterV2TurnInput;
  readonly withReplayRequestId: (entry: ReplayEntry, id: number) => ReplayEntry;
}

/**
 * Fork-only Codex adapter cases (abandoned turn starts, overload
 * retries), registered inside the upstream suite so they share its replay harness.
 */
export function runCodexAdapterForkSuite(input: CodexAdapterForkSuiteInput) {
  const {
    makeCodexReplayHarness,
    makeCodexReplayTranscript,
    codexReplayPreamble,
    makeCodexReplayTurn,
    makeCodexTestTurnInput,
    withReplayRequestId,
  } = input;

  it.effect.each(["native-shaped", "tagged"] as const)(
    "parks a %s gateway refusal before the app-server accepts a turn",
    (shape) =>
      Effect.gen(function* () {
        const prompt = "Wait for the router.";
        const nativeThreadId = "gateway-limited-thread";
        const resetAt = "2099-05-19T12:03:00.000Z";
        const preamble = codexReplayPreamble({ nativeThreadId, nativeTurnId: "unused", prompt });
        const transcript = makeCodexReplayTranscript({
          scenario: "pre-acceptance-gateway-limit",
          entries: preamble.slice(0, -2),
        });
        const harness = yield* makeCodexReplayHarness(
          transcript,
          undefined,
          undefined,
          undefined,
          undefined,
          (client) => ({
            ...client,
            request: (method, params, onEnqueued) =>
              method === "turn/start"
                ? Effect.fail(
                    new CodexAppServerRequestError({
                      code: -32000,
                      errorMessage:
                        shape === "native-shaped"
                          ? `Usage limit reached (7d); resets at ${resetAt}. Retry after this reset. CLIProxyQuotaRouter refused the request: usage credits are draining.`
                          : `quota_admission_limited: Usage limit reached (7d); resets at ${resetAt}.`,
                      data: { codexErrorInfo: "usageLimitExceeded" },
                    }),
                  )
                : client.request(method, params, onEnqueued),
          }),
        );
        const turn = makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("gateway-refused-attempt"),
          text: prompt,
        });
        const parked: Array<string | null> = [];
        const exit = yield* Effect.exit(
          harness.runtime.startTurn({
            ...turn,
            runtimePolicy: {
              ...turn.runtimePolicy,
              codexAdmission: { nativeRoute: false },
            },
            parkCodexSubmission: ({ resetAt }) =>
              Effect.sync(() => {
                parked.push(resetAt);
              }),
          }),
        );
        if (!Exit.isFailure(exit)) return assert.fail("Expected gateway refusal");
        assert.deepEqual(parked, [resetAt], Cause.pretty(exit.cause));
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer,
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
  );

  it.effect("skips two cancelled queued starts and waits for an abandoned turn to complete", () =>
    Effect.gen(function* () {
      const nativeThreadId = "queued-cancel-thread";
      const abandonedTurnId = "abandoned-turn";
      const retriedTurnId = "successful-retry-turn";
      const prompt = "Run a command.";
      const preamble = codexReplayPreamble({ nativeThreadId, nativeTurnId: retriedTurnId, prompt });
      const transcript = makeCodexReplayTranscript({
        scenario: "queued-cancelled-starts",
        entries: [
          ...preamble.slice(0, -2),
          {
            type: "emit_inbound",
            afterMs: 1000,
            frame: {
              method: "turn/started",
              params: {
                threadId: nativeThreadId,
                turn: makeCodexReplayTurn({ id: abandonedTurnId, status: "inProgress" }),
              },
            },
          },
          {
            type: "expect_outbound",
            frame: {
              id: 4,
              method: "turn/interrupt",
              params: {
                threadId: nativeThreadId,
                turnId: abandonedTurnId,
              },
            },
          },
          { type: "emit_inbound", frame: { id: 4, result: {} } },
          {
            type: "emit_inbound",
            afterMs: 1000,
            frame: {
              method: "turn/completed",
              params: {
                threadId: nativeThreadId,
                turn: makeCodexReplayTurn({ id: abandonedTurnId, status: "interrupted" }),
              },
            },
          },
          withReplayRequestId(preamble.at(-3)!, 5),
          withReplayRequestId(preamble.at(-2)!, 5),
          preamble.at(-1)!,
        ],
      });
      const requests: Array<string> = [];
      const registeredTurns = new Set<string>();
      const interrupted = yield* Deferred.make<void>();
      const retryRegistered = yield* Deferred.make<void>();
      const harness = yield* makeCodexReplayHarness(
        transcript,
        (event) =>
          Effect.gen(function* () {
            if (event.type === "provider_turn.updated") {
              const id = event.providerTurn.nativeTurnRef?.nativeId;
              if (id != null) registeredTurns.add(id);
              if (id === retriedTurnId) yield* Deferred.succeed(retryRegistered, undefined);
            }
          }),
        (method) =>
          Effect.sync(() => requests.push(method)).pipe(
            Effect.andThen(
              method === "turn/interrupt"
                ? Deferred.succeed(interrupted, undefined).pipe(Effect.asVoid)
                : Effect.void,
            ),
          ),
      );
      const turnInput = (attempt: string) =>
        Effect.map(DateTime.now, (now) =>
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make(attempt),
            text: prompt,
          }),
        );
      const first = yield* harness.runtime
        .startTurn(yield* turnInput("first"))
        .pipe(Effect.forkScoped);
      yield* TestClock.adjust("0 millis");
      for (const attempt of ["queued-one", "queued-two"]) {
        const queued = yield* harness.runtime
          .startTurn(yield* turnInput(attempt))
          .pipe(Effect.forkScoped);
        yield* TestClock.adjust("0 millis");
        yield* Fiber.interrupt(queued);
      }
      yield* Fiber.interrupt(first);
      const retry = yield* harness.runtime
        .startTurn(yield* turnInput("retry"))
        .pipe(Effect.forkScoped);
      yield* TestClock.adjust("1 second");
      yield* Deferred.await(interrupted);
      assert.lengthOf(
        requests.filter((method) => method === "turn/start"),
        1,
      );
      assert.deepEqual([...registeredTurns], []);
      yield* TestClock.adjust("1 second");
      yield* Fiber.join(retry);
      yield* Deferred.await(retryRegistered);
      assert.lengthOf(
        requests.filter((method) => method === "turn/start"),
        2,
      );
      assert.deepEqual([...registeredTurns], [retriedTurnId]);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer,
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect("keeps a newer start from adopting an abandoned compact turn", () =>
    Effect.gen(function* () {
      const nativeThreadId = "abandoned-compact-thread";
      const compactTurnId = "abandoned-compact-turn";
      const retriedTurnId = "after-compact-retry-turn";
      const prompt = "Run a command.";
      const preamble = codexReplayPreamble({ nativeThreadId, nativeTurnId: retriedTurnId, prompt });
      const transcript = makeCodexReplayTranscript({
        scenario: "abandoned-compact-start-then-retry",
        entries: [
          ...preamble.slice(0, 5),
          {
            type: "expect_outbound",
            frame: { id: 3, method: "thread/compact/start", params: { threadId: nativeThreadId } },
          },
          {
            type: "emit_inbound",
            afterMs: 1000,
            frame: {
              method: "turn/started",
              params: {
                threadId: nativeThreadId,
                turn: makeCodexReplayTurn({ id: compactTurnId, status: "inProgress" }),
              },
            },
          },
          {
            type: "expect_outbound",
            frame: {
              id: 4,
              method: "turn/interrupt",
              params: { threadId: nativeThreadId, turnId: compactTurnId },
            },
          },
          { type: "emit_inbound", frame: { id: 4, result: {} } },
          {
            type: "emit_inbound",
            frame: {
              method: "turn/completed",
              params: {
                threadId: nativeThreadId,
                turn: makeCodexReplayTurn({ id: compactTurnId, status: "interrupted" }),
              },
            },
          },
          withReplayRequestId(preamble.at(-3)!, 5),
          withReplayRequestId(preamble.at(-2)!, 5),
          preamble.at(-1)!,
        ],
      });
      const registeredTurns = new Set<string>();
      const retryRegistered = yield* Deferred.make<void>();
      const interruptedTurns: Array<string> = [];
      const harness = yield* makeCodexReplayHarness(
        transcript,
        (event) => {
          if (event.type !== "provider_turn.updated") return Effect.void;
          const nativeId = event.providerTurn.nativeTurnRef?.nativeId;
          if (nativeId != null) registeredTurns.add(nativeId);
          return nativeId === retriedTurnId
            ? Deferred.succeed(retryRegistered, undefined)
            : Effect.void;
        },
        (method, params) =>
          Effect.sync(() => {
            if (method === "turn/interrupt") {
              interruptedTurns.push((params as { turnId: string }).turnId);
            }
          }),
      );
      const turnInput = (attempt: string) =>
        Effect.map(DateTime.now, (now) =>
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make(attempt),
            text: prompt,
          }),
        );
      const compacting = yield* harness.runtime.compactThread!(
        yield* turnInput("abandoned-compact-attempt"),
      ).pipe(Effect.forkScoped);
      yield* TestClock.adjust("0 millis");
      yield* Fiber.interrupt(compacting);
      const retry = yield* harness.runtime
        .startTurn(yield* turnInput("after-compact-retry-attempt"))
        .pipe(Effect.forkScoped);
      yield* TestClock.adjust("1 second");
      yield* Fiber.join(retry);
      yield* Deferred.await(retryRegistered);
      assert.deepEqual(interruptedTurns, [compactTurnId]);
      assert.deepEqual([...registeredTurns], [retriedTurnId]);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer,
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect("allows a healthy compact after an abandoned start is rejected late", () =>
    Effect.gen(function* () {
      const nativeThreadId = "late-rejected-start-thread";
      const nativeTurnId = "healthy-compact-turn";
      const prompt = "Run a command.";
      const preamble = codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt });
      const transcript = makeCodexReplayTranscript({
        scenario: "late-rejected-start-then-compact",
        entries: [
          ...preamble.slice(0, -2),
          {
            type: "emit_inbound",
            afterMs: 1000,
            frame: { id: 3, error: { code: -32603, message: "Start rejected." } },
          },
          {
            type: "expect_outbound",
            frame: {
              id: 4,
              method: "thread/compact/start",
              params: { threadId: nativeThreadId },
            },
          },
          { type: "emit_inbound", frame: { id: 4, result: {} } },
          preamble.at(-1)!,
          {
            type: "emit_inbound",
            frame: {
              method: "turn/completed",
              params: {
                threadId: nativeThreadId,
                turn: makeCodexReplayTurn({ id: nativeTurnId, status: "completed" }),
              },
            },
          },
        ],
      });
      const requests: Array<string> = [];
      const startRequested = yield* Deferred.make<void>();
      const harness = yield* makeCodexReplayHarness(
        transcript,
        () => Effect.void,
        (method) =>
          Effect.sync(() => requests.push(method)).pipe(
            Effect.andThen(
              method === "turn/start" ? Deferred.succeed(startRequested, undefined) : Effect.void,
            ),
          ),
      );
      const turnInput = (attempt: string) =>
        Effect.map(DateTime.now, (now) =>
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make(attempt),
            text: prompt,
          }),
        );
      const first = yield* harness.runtime
        .startTurn(yield* turnInput("rejected"))
        .pipe(Effect.forkScoped);
      yield* Deferred.await(startRequested);
      yield* TestClock.adjust("0 millis");
      yield* Fiber.interrupt(first);
      const compact = yield* harness.runtime.compactThread!(yield* turnInput("compact")).pipe(
        Effect.forkScoped,
      );
      yield* TestClock.adjust("1 second");
      yield* Fiber.join(compact);
      yield* harness.firstTerminal;
      assert.notInclude(requests, "turn/interrupt");
      assert.deepEqual(
        harness.terminalEvents().map((event) => event.status),
        ["completed"],
      );
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer,
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect("does not abandon an already completed turn when its start response is withheld", () =>
    Effect.gen(function* () {
      const nativeThreadId = "completed-before-start-response-thread";
      const completedTurnId = "already-completed-turn";
      const retriedTurnId = "after-completion-retry-turn";
      const prompt = "Run a command.";
      const preamble = codexReplayPreamble({
        nativeThreadId,
        nativeTurnId: completedTurnId,
        prompt,
      });
      const retryPreamble = codexReplayPreamble({
        nativeThreadId,
        nativeTurnId: retriedTurnId,
        prompt,
      });
      const transcript = makeCodexReplayTranscript({
        scenario: "completed-before-abandoned-start-response",
        entries: [
          ...preamble.slice(0, -2),
          preamble.at(-1)!,
          {
            type: "emit_inbound",
            frame: {
              method: "turn/completed",
              params: {
                threadId: nativeThreadId,
                turn: makeCodexReplayTurn({ id: completedTurnId, status: "completed" }),
              },
            },
          },
          preamble.at(-2)!,
          withReplayRequestId(retryPreamble.at(-3)!, 4),
          // Report the retry's native start before answering its request: any
          // phantom abandoned marker would interrupt this legitimate turn.
          retryPreamble.at(-1)!,
          withReplayRequestId(retryPreamble.at(-2)!, 4),
        ],
      });
      const registeredTurns = new Set<string>();
      const retryRegistered = yield* Deferred.make<void>();
      const requests: Array<string> = [];
      const harness = yield* makeCodexReplayHarness(
        transcript,
        (event) => {
          if (event.type !== "provider_turn.updated") return Effect.void;
          const nativeId = event.providerTurn.nativeTurnRef?.nativeId;
          if (nativeId != null) registeredTurns.add(nativeId);
          return nativeId === retriedTurnId
            ? Deferred.succeed(retryRegistered, undefined)
            : Effect.void;
        },
        (method) => Effect.sync(() => requests.push(method)),
      );
      const turnInput = (attempt: string) =>
        Effect.map(DateTime.now, (now) =>
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make(attempt),
            text: prompt,
          }),
        );
      const starting = yield* harness.runtime
        .startTurn(yield* turnInput("already-completed-attempt"))
        .pipe(Effect.forkScoped);
      yield* harness.firstTerminal;
      yield* Fiber.join(starting);
      yield* harness.runtime.startTurn(yield* turnInput("after-completion-retry-attempt"));
      yield* Deferred.await(retryRegistered);
      assert.notInclude(requests, "turn/interrupt");
      assert.deepEqual([...registeredTurns], [completedTurnId, retriedTurnId]);
      assert.deepEqual(
        harness.terminalEvents().map((event) => event.status),
        ["completed"],
      );
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer,
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect.each([
    ["records the model a CLI Proxy hub answers an aliased request with", false, "gpt-6.1-sol"],
    ["leaves the model unknown after a reroute", true, undefined],
  ] as const)("%s", ([, rerouted, expected]) =>
    Effect.gen(function* () {
      const nativeThreadId = "hub-alias-thread";
      const nativeTurnId = "hub-alias-turn";
      const prompt = "Say hi.";
      const reroute: ReplayEntry = {
        type: "emit_inbound",
        frame: {
          method: "model/rerouted",
          // An earlier turn's reroute leaves the thread's model unknown until new settings.
          params: {
            threadId: nativeThreadId,
            turnId: "earlier-turn",
            fromModel: "gpt-5.4",
            toModel: "gpt-5.2",
            reason: "highRiskCyberActivity",
          },
        },
      };
      const transcript = makeCodexReplayTranscript({
        scenario: "hub-aliased-model",
        entries: [
          ...codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt }),
          ...(rerouted ? [reroute] : []),
          {
            type: "emit_inbound",
            frame: {
              method: "turn/completed",
              params: {
                threadId: nativeThreadId,
                turn: makeCodexReplayTurn({ id: nativeTurnId, status: "completed" }),
              },
            },
          },
        ],
      });
      const harness = yield* makeCodexReplayHarness(transcript);
      yield* harness.runtime.startTurn(
        makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("hub-alias-attempt"),
          text: prompt,
        }),
      );
      yield* harness.firstTerminal;
      const completed = harness.events.findLast(
        (event) =>
          event.type === "provider_turn.updated" && event.providerTurn.status === "completed",
      );
      assert.equal(
        completed?.type === "provider_turn.updated" ? completed.providerTurn.model : null,
        expected,
      );
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer,
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
          // The test turn asks for gpt-5.4 on the default instance.
          Layer.succeed(HubModelAliases.HubModelAliases, {
            current: Effect.succeed(
              new Map([[CodexAdapterV2.CODEX_DEFAULT_INSTANCE_ID, { "gpt-5.4": "gpt-6.1-sol" }]]),
            ),
            changes: Stream.empty,
            set: () => Effect.void,
          }),
        ),
      ),
    ),
  );

  describe("overload retries", () => {
    // A zero draw gives each backoff step its full length, so delays are exact.
    const fullRetryDelays = Layer.succeed(Random.Random, {
      nextDoubleUnsafe: () => 0,
      nextIntUnsafe: () => 0,
    });
    const nativeThreadId = "overload-thread";
    const prompt = "Fix the build";
    interface RetryFixtureError {
      readonly message: string;
      readonly codexErrorInfo?: "serverOverloaded" | "rateLimitExceeded";
    }
    const capacityError: RetryFixtureError = {
      message: "Selected model is at capacity. Please try a different model.",
      codexErrorInfo: "serverOverloaded",
    };
    const throttlingError: RetryFixtureError = {
      message: "Too many requests.",
      codexErrorInfo: "rateLimitExceeded",
    };
    const turnCompleted = (id: string, status: "completed" | "failed", error = capacityError) =>
      ({
        type: "emit_inbound",
        label: `turn/completed ${id}`,
        frame: {
          method: "turn/completed",
          params: {
            threadId: nativeThreadId,
            turn: {
              ...makeCodexReplayTurn({ id, status }),
              ...(status === "failed" ? { error } : {}),
            },
          },
        },
      }) satisfies CodexReplay.CodexAppServerReplayEntry;
    const retryRows = (events: ReadonlyArray<ProviderAdapter.ProviderAdapterV2Event>) =>
      events.flatMap((event) =>
        event.type === "turn_item.updated" &&
        event.turnItem.type === "error" &&
        event.turnItem.retry !== undefined
          ? [
              [
                event.turnItem.status,
                event.turnItem.retry.attempt,
                event.turnItem.retry.retryDelayMs,
              ],
            ]
          : [],
      );
    const runInput = (harness: {
      readonly threadId: ThreadId;
      readonly providerThread: OrchestrationV2ProviderThread;
    }) =>
      DateTime.now.pipe(
        Effect.map((now) =>
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("overload-attempt"),
            text: prompt,
          }),
        ),
      );
    const providerTurnId = (nativeTurnId: string) =>
      IdAllocator.IdAllocatorV2.pipe(
        Effect.map((ids) =>
          ids.derive.providerTurn({ driver: CodexAdapterV2.CODEX_DRIVER_KIND, nativeTurnId }),
        ),
      );
    const retryTurn = (
      retry: number,
      outcome: "failed" | "progress" | "completed",
      error?: RetryFixtureError,
    ): Array<CodexReplay.CodexAppServerReplayEntry> => {
      const id = `turn-${retry + 1}`;
      return [
        {
          type: "expect_outbound",
          label: `retry ${retry} turn/start`,
          frame: {
            id: retry + 3,
            method: "turn/start",
            params: {
              threadId: nativeThreadId,
              input: [],
              cwd: "/workspace",
              model: "gpt-5.4",
              approvalPolicy: "never",
              approvalsReviewer: "user",
              sandboxPolicy: { type: "dangerFullAccess" },
              summary: "auto",
              collaborationMode: { mode: "default", settings: { model: "gpt-5.4" } },
            },
          },
        },
        {
          type: "emit_inbound",
          label: `retry ${retry} turn/start`,
          frame: {
            id: retry + 3,
            result: { turn: makeCodexReplayTurn({ id, status: "inProgress" }) },
          },
        },
        {
          type: "emit_inbound",
          label: `retry ${retry} turn/started`,
          frame: {
            method: "turn/started",
            params: {
              threadId: nativeThreadId,
              turn: makeCodexReplayTurn({ id, status: "inProgress" }),
            },
          },
        },
        ...(outcome === "progress"
          ? [
              {
                type: "emit_inbound" as const,
                label: `retry ${retry} agent message`,
                frame: {
                  method: "item/agentMessage/delta",
                  params: {
                    threadId: nativeThreadId,
                    turnId: id,
                    itemId: `message-${id}`,
                    delta: "Working",
                  },
                },
              },
            ]
          : []),
        turnCompleted(id, outcome === "completed" ? "completed" : "failed", error),
      ];
    };

    it.effect.each([
      { source: "completion", draw: 0, delayMs: 10_000 },
      { source: "notification", draw: 0, delayMs: 10_000 },
      // Threads failing together draw different waits from the upper half of the step.
      { source: "completion", draw: 0.5, delayMs: 7_500 },
    ] as const)(
      "continues an overloaded run reported by $source with an empty-input turn after a $delayMs ms backoff",
      ({ source, draw, delayMs }) =>
        Effect.gen(function* () {
          const transcript = makeCodexReplayTranscript({
            scenario: "overload-retry",
            entries: [
              ...codexReplayPreamble({ nativeThreadId, nativeTurnId: "turn-1", prompt }),
              ...(source === "notification"
                ? [
                    {
                      type: "emit_inbound" as const,
                      label: "overload error notification",
                      frame: {
                        method: "error",
                        params: {
                          threadId: nativeThreadId,
                          turnId: "turn-1",
                          willRetry: false,
                          error: {
                            message: "Selected model is at capacity. Please try a different model.",
                            codexErrorInfo: "serverOverloaded",
                          },
                        },
                      },
                    },
                  ]
                : []),
              turnCompleted(
                "turn-1",
                "failed",
                source === "completion" ? capacityError : { message: capacityError.message },
              ),
              {
                type: "expect_outbound",
                label: "retry turn/start",
                frame: {
                  id: 4,
                  method: "turn/start",
                  params: {
                    threadId: nativeThreadId,
                    input: [],
                    cwd: "/workspace",
                    model: "gpt-5.4",
                    approvalPolicy: "never",
                    approvalsReviewer: "user",
                    sandboxPolicy: { type: "dangerFullAccess" },
                    summary: "auto",
                    collaborationMode: { mode: "default", settings: { model: "gpt-5.4" } },
                  },
                },
              },
              {
                type: "emit_inbound",
                label: "retry turn/start",
                frame: {
                  id: 4,
                  result: { turn: makeCodexReplayTurn({ id: "turn-2", status: "inProgress" }) },
                },
              },
              {
                type: "emit_inbound",
                label: "retry turn/started",
                frame: {
                  method: "turn/started",
                  params: {
                    threadId: nativeThreadId,
                    turn: makeCodexReplayTurn({ id: "turn-2", status: "inProgress" }),
                  },
                },
              },
              ...(source === "notification"
                ? [
                    {
                      type: "emit_inbound" as const,
                      label: "native reconnect during the retry",
                      frame: {
                        method: "error",
                        params: {
                          threadId: nativeThreadId,
                          turnId: "turn-2",
                          willRetry: true,
                          error: { message: "Reconnecting... 1/5" },
                        },
                      },
                    },
                  ]
                : []),
              turnCompleted("turn-2", "completed"),
            ],
          });
          const harness = yield* makeCodexReplayHarness(transcript);
          yield* harness.runtime.startTurn(yield* runInput(harness));
          yield* harness.until(() => retryRows(harness.events).length > 0);
          // The run stays open through the backoff.
          assert.lengthOf(harness.terminalEvents(), 0);
          yield* TestClock.adjust(delayMs);
          yield* harness.firstTerminal;

          assert.deepEqual(
            harness.terminalEvents().map((event) => [event.providerTurnId, event.status]),
            [[yield* providerTurnId("turn-2"), "completed"]],
          );
          assert.deepEqual(retryRows(harness.events), [
            ["running", 1, delayMs],
            ["running", 1, null],
            ...(source === "notification" ? [["running", 1, null]] : []),
            ["completed", 1, null],
          ]);
          // A native reconnect inside the retry keeps T3's unbounded retry identity.
          assert.isTrue(
            harness.events.every(
              (event) =>
                event.type !== "turn_item.updated" ||
                event.turnItem.type !== "error" ||
                event.turnItem.retry?.maxAttempts == null,
            ),
          );
        }).pipe(
          Effect.scoped,
          Effect.provide(
            Layer.mergeAll(
              IdAllocator.layer,
              McpProviderSessions.layer,
              NodeServices.layer,
              NodeCrypto.layer,
              Layer.succeed(Random.Random, {
                nextDoubleUnsafe: () => draw,
                nextIntUnsafe: () => 0,
              }),
            ),
          ),
        ),
    );

    it.effect("stops an abandoned in-flight overload retry before submitting a newer turn", () =>
      Effect.gen(function* () {
        const retryId = "abandoned-capacity-retry";
        const nextId = "healthy-after-capacity-stop";
        const nextPrompt = "New user request";
        const preamble = codexReplayPreamble({ nativeThreadId, nativeTurnId: "turn-1", prompt });
        const nextPreamble = codexReplayPreamble({
          nativeThreadId,
          nativeTurnId: nextId,
          prompt: nextPrompt,
        });
        const startEntry = preamble.at(-3)!;
        if (startEntry.type !== "expect_outbound") return yield* Effect.die("expected turn/start");
        const transcript = makeCodexReplayTranscript({
          scenario: "stop-withheld-overload-retry",
          entries: [
            ...preamble,
            turnCompleted("turn-1", "failed"),
            {
              type: "expect_outbound",
              frame: {
                ...(startEntry.frame as { params: object }),
                id: 4,
                params: { ...(startEntry.frame as { params: object }).params, input: [] },
              },
            },
            {
              type: "emit_inbound",
              afterMs: 1000,
              frame: {
                method: "turn/started",
                params: {
                  threadId: nativeThreadId,
                  turn: makeCodexReplayTurn({ id: retryId, status: "inProgress" }),
                },
              },
            },
            {
              type: "expect_outbound",
              frame: {
                id: 5,
                method: "turn/interrupt",
                params: {
                  threadId: nativeThreadId,
                  turnId: retryId,
                },
              },
            },
            { type: "emit_inbound", frame: { id: 5, result: {} } },
            { ...turnCompleted(retryId, "completed"), afterMs: 1000 },
            {
              type: "emit_inbound",
              frame: {
                id: 4,
                result: { turn: makeCodexReplayTurn({ id: retryId, status: "inProgress" }) },
              },
            },
            withReplayRequestId(nextPreamble.at(-3)!, 6),
            withReplayRequestId(nextPreamble.at(-2)!, 6),
            nextPreamble.at(-1)!,
            turnCompleted(nextId, "completed"),
          ],
        });
        const scheduled = yield* Deferred.make<void>();
        const submitted = yield* Deferred.make<void>();
        const interrupted = yield* Deferred.make<void>();
        const nextCompleted = yield* Deferred.make<void>();
        const nextProviderTurnId = yield* providerTurnId(nextId);
        const registered = new Set<string>();
        let starts = 0;
        const harness = yield* makeCodexReplayHarness(
          transcript,
          (event) =>
            Effect.gen(function* () {
              if (event.type === "provider_turn.updated") {
                const id = event.providerTurn.nativeTurnRef?.nativeId;
                if (id != null) registered.add(id);
              }
              if (
                event.type === "turn_item.updated" &&
                event.turnItem.type === "error" &&
                event.turnItem.retry?.retryDelayMs === 10_000
              )
                yield* Deferred.succeed(scheduled, undefined);
              if (event.type === "turn.terminal" && event.providerTurnId === nextProviderTurnId)
                yield* Deferred.succeed(nextCompleted, undefined);
            }),
          (method) =>
            Effect.gen(function* () {
              if (method === "turn/start" && ++starts === 2)
                yield* Deferred.succeed(submitted, undefined);
              if (method === "turn/interrupt") yield* Deferred.succeed(interrupted, undefined);
            }),
        );
        yield* harness.runtime.startTurn(yield* runInput(harness));
        yield* Deferred.await(scheduled);
        yield* TestClock.adjust("10 seconds");
        yield* Deferred.await(submitted);
        assert.isTrue(yield* harness.hasPendingBackgroundWork);
        assert.isTrue(
          yield* harness.runtime.hasPendingBackgroundWorkForThread!(harness.providerThread),
        );
        yield* harness.runtime.interruptTurn({
          providerThread: harness.providerThread,
          providerTurnId: yield* providerTurnId("turn-1"),
          requestRuntimeRestart: true,
        });
        const nextInput = yield* runInput(harness);
        const next = yield* harness.runtime
          .startTurn({
            ...nextInput,
            attemptId: RunAttemptId.make("after-capacity-stop"),
            message: { ...nextInput.message, text: nextPrompt },
          })
          .pipe(Effect.forkScoped);
        yield* TestClock.adjust("1 second");
        yield* Deferred.await(interrupted);
        assert.equal(starts, 2, "interrupt acknowledgement must not release the retry's lane");
        assert.isTrue(yield* harness.hasPendingBackgroundWork);
        assert.isTrue(
          yield* harness.runtime.hasPendingBackgroundWorkForThread!(harness.providerThread),
        );
        yield* TestClock.adjust("1 second");
        yield* Fiber.join(next);
        yield* Deferred.await(nextCompleted);
        assert.deepEqual([...registered], ["turn-1", nextId]);
        assert.deepEqual(
          harness.terminalEvents().map((event) => event.status),
          ["interrupted", "completed"],
        );
        yield* TestClock.adjust("0 millis");
        assert.isFalse(yield* harness.hasPendingBackgroundWork);
        assert.isFalse(
          yield* harness.runtime.hasPendingBackgroundWorkForThread!(harness.providerThread),
        );
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer,
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
            fullRetryDelays,
          ),
        ),
      ),
    );

    it.effect.each(["late answer", "no answer"] as const)(
      "settles a timed-out overload retry with %s",
      (reply) =>
        Effect.gen(function* () {
          const lateId = "late-capacity-retry";
          const preamble = codexReplayPreamble({ nativeThreadId, nativeTurnId: "turn-1", prompt });
          const startEntry = preamble.at(-3)!;
          if (startEntry.type !== "expect_outbound")
            return yield* Effect.die("expected turn/start");
          const transcript = makeCodexReplayTranscript({
            scenario: "silent-overload-retry",
            entries: [
              ...preamble,
              turnCompleted("turn-1", "failed"),
              {
                type: "expect_outbound",
                frame: {
                  ...(startEntry.frame as { params: object }),
                  id: 4,
                  params: { ...(startEntry.frame as { params: object }).params, input: [] },
                },
              },
              ...(reply === "late answer"
                ? ([
                    {
                      type: "emit_inbound",
                      afterMs: 121_000,
                      frame: {
                        method: "turn/started",
                        params: {
                          threadId: nativeThreadId,
                          turn: makeCodexReplayTurn({ id: lateId, status: "inProgress" }),
                        },
                      },
                    },
                    {
                      type: "expect_outbound",
                      frame: {
                        id: 5,
                        method: "turn/interrupt",
                        params: { threadId: nativeThreadId, turnId: lateId },
                      },
                    },
                    { type: "emit_inbound", frame: { id: 5, result: {} } },
                  ] satisfies Array<ReplayEntry>)
                : []),
            ],
          });
          const scheduled = yield* Deferred.make<void>();
          const submitted = yield* Deferred.make<void>();
          const interrupted = yield* Deferred.make<void>();
          const registered = new Set<string>();
          let starts = 0;
          const harness = yield* makeCodexReplayHarness(
            transcript,
            (event) =>
              Effect.gen(function* () {
                if (event.type === "provider_turn.updated") {
                  const id = event.providerTurn.nativeTurnRef?.nativeId;
                  if (id != null) registered.add(id);
                }
                if (
                  event.type === "turn_item.updated" &&
                  event.turnItem.type === "error" &&
                  event.turnItem.retry?.retryDelayMs === 10_000
                )
                  yield* Deferred.succeed(scheduled, undefined);
              }),
            (method) =>
              Effect.gen(function* () {
                if (method === "turn/start" && ++starts === 2)
                  yield* Deferred.succeed(submitted, undefined);
                if (method === "turn/interrupt") yield* Deferred.succeed(interrupted, undefined);
              }),
          );
          yield* harness.runtime.startTurn(yield* runInput(harness));
          yield* Deferred.await(scheduled);
          yield* TestClock.adjust("10 seconds");
          yield* Deferred.await(submitted);
          yield* TestClock.adjust("119 seconds");
          assert.lengthOf(harness.terminalEvents(), 0);
          yield* TestClock.adjust("1 second");
          yield* harness.firstTerminal;
          const [terminal] = harness.terminalEvents();
          assert.equal(terminal?.providerTurnId, yield* providerTurnId("turn-1"));
          assert.equal(
            terminal?.status === "failed" ? terminal.failure.code : null,
            "serverOverloaded",
          );
          assert.deepEqual(retryRows(harness.events).at(-1)?.slice(0, 2), ["failed", 1]);

          const nextInput = yield* runInput(harness);
          const next = yield* harness.runtime
            .startTurn({ ...nextInput, attemptId: RunAttemptId.make("after-silent-retry") })
            .pipe(Effect.forkChild({ startImmediately: true }));
          yield* TestClock.adjust("1 second");
          if (reply === "late answer") yield* Deferred.await(interrupted);
          assert.isUndefined(next.pollUnsafe());
          assert.deepEqual([...registered], ["turn-1"]);
          assert.lengthOf(harness.terminalEvents(), 1);

          yield* TestClock.adjust("119 seconds");
          const result = next.pollUnsafe();
          assert.isTrue(result !== undefined && Exit.isFailure(result));
          assert.equal(starts, 2);
          assert.isFalse(
            yield* harness.runtime.hasPendingBackgroundWorkForThread!(harness.providerThread),
          );
        }).pipe(
          Effect.scoped,
          Effect.provide(
            Layer.mergeAll(
              IdAllocator.layer,
              McpProviderSessions.layer,
              NodeServices.layer,
              NodeCrypto.layer,
              fullRetryDelays,
            ),
          ),
        ),
    );

    it.effect("keeps retrying past an hour and restarts the backoff after progress", () =>
      Effect.gen(function* () {
        // The 60-second ceiling still outlasts an hour with 65 attempts. The
        // next retry makes progress before failing, so its wait starts over.
        const failedRetries = 65;
        const transcript = makeCodexReplayTranscript({
          scenario: "overload-retry-persistent",
          entries: [
            ...codexReplayPreamble({ nativeThreadId, nativeTurnId: "turn-1", prompt }),
            turnCompleted("turn-1", "failed"),
            ...Array.from({ length: failedRetries }, (_, index) =>
              retryTurn(index + 1, "failed"),
            ).flat(),
            ...retryTurn(failedRetries + 1, "progress"),
            ...retryTurn(failedRetries + 2, "completed"),
          ],
        });
        const harness = yield* makeCodexReplayHarness(transcript);
        yield* harness.runtime.startTurn(yield* runInput(harness));
        const scheduled = () =>
          harness.events.flatMap((event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.type === "error" &&
            event.turnItem.status === "running" &&
            event.turnItem.retry?.retryDelayMs != null
              ? [event.turnItem.retry]
              : [],
          );
        for (let count = 1; count <= failedRetries + 2; count++) {
          yield* harness.until(() => scheduled().length >= count);
          assert.lengthOf(harness.terminalEvents(), 0);
          yield* TestClock.adjust(scheduled()[count - 1]?.retryDelayMs ?? 0);
        }
        yield* harness.firstTerminal;

        const retries = scheduled();
        assert.deepEqual(
          retries.map((retry) => retry.attempt),
          [...Array.from({ length: failedRetries + 1 }, (_, index) => index + 1), 1],
        );
        assert.deepEqual(
          retries.slice(0, 7).map((retry) => retry.retryDelayMs),
          [10_000, 20_000, 40_000, 60_000, 60_000, 60_000, 60_000],
        );
        assert.equal(retries.at(-1)?.retryDelayMs, 10_000);
        assert.isTrue(retries.every((retry) => retry.maxAttempts === null));
        assert.deepEqual(
          harness.terminalEvents().map((event) => [event.providerTurnId, event.status]),
          [[yield* providerTurnId(`turn-${failedRetries + 3}`), "completed"]],
        );
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer,
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
            fullRetryDelays,
          ),
        ),
      ),
    );

    it.effect("fails the run once throttling retries pass a day without progress", () =>
      Effect.gen(function* () {
        // 10s, 20s, 40s, 80s and 160s, then 3-minute waits: the 484th retry
        // fails just past 24 hours, so no 485th is scheduled.
        const failedRetries = 484;
        const transcript = makeCodexReplayTranscript({
          scenario: "overload-retry-day-cap",
          entries: [
            ...codexReplayPreamble({ nativeThreadId, nativeTurnId: "turn-1", prompt }),
            turnCompleted("turn-1", "failed", throttlingError),
            ...Array.from({ length: failedRetries }, (_, index) =>
              retryTurn(index + 1, "failed", throttlingError),
            ).flat(),
          ],
        });
        const harness = yield* makeCodexReplayHarness(transcript);
        yield* harness.runtime.startTurn(yield* runInput(harness));
        const scheduled = () =>
          harness.events.flatMap((event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.type === "error" &&
            event.turnItem.status === "running" &&
            event.turnItem.retry?.retryDelayMs != null
              ? [event.turnItem.retry.retryDelayMs]
              : [],
          );
        for (let count = 1; count <= failedRetries; count++) {
          yield* harness.until(() => scheduled().length >= count);
          assert.lengthOf(harness.terminalEvents(), 0);
          yield* TestClock.adjust(scheduled()[count - 1] ?? 0);
        }
        yield* harness.firstTerminal;

        assert.lengthOf(scheduled(), failedRetries);
        // The last wait is clamped so no attempt starts after the 24-hour mark.
        assert.equal(scheduled().at(-1), 50_000);
        assert.deepEqual(retryRows(harness.events).at(-1)?.slice(0, 2), ["failed", failedRetries]);
        assert.deepEqual(
          harness.terminalEvents().map((event) => [event.providerTurnId, event.status]),
          [[yield* providerTurnId(`turn-${failedRetries + 1}`), "failed"]],
        );
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer,
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
            fullRetryDelays,
          ),
        ),
      ),
    );

    it.effect.each([
      { name: "rate limit", errorInfo: "rateLimitExceeded" },
      {
        name: "429 exhaustion",
        errorInfo: { responseTooManyFailedAttempts: { httpStatusCode: 429 } },
      },
      { name: "503 connection", errorInfo: { httpConnectionFailed: { httpStatusCode: 503 } } },
    ] as const)(
      "retries a $name failure without waiting for a usage reset until Stop",
      ({ name, errorInfo }) =>
        Effect.gen(function* () {
          const transcript = makeCodexReplayTranscript({
            scenario: `throttle-retry-${name}`,
            entries: [
              ...codexReplayPreamble({ nativeThreadId, nativeTurnId: "turn-1", prompt }),
              // A stale full-allowance snapshot must not turn throttling into a reset wait.
              {
                type: "emit_inbound",
                label: "account/rateLimits/updated",
                frame: {
                  method: "account/rateLimits/updated",
                  params: {
                    rateLimits: {
                      limitId: "codex",
                      primary: { usedPercent: 100, resetsAt: 2000100000, windowDurationMins: 300 },
                    },
                  },
                },
              },
              {
                type: "emit_inbound",
                label: "turn/completed turn-1",
                frame: {
                  method: "turn/completed",
                  params: {
                    threadId: nativeThreadId,
                    turn: {
                      ...makeCodexReplayTurn({ id: "turn-1", status: "failed" }),
                      error: { message: "Too many requests.", codexErrorInfo: errorInfo },
                    },
                  },
                },
              },
            ],
          });
          const harness = yield* makeCodexReplayHarness(transcript);
          yield* harness.runtime.startTurn(yield* runInput(harness));
          yield* harness.until(() => retryRows(harness.events).length > 0);
          const row = harness.events.find(
            (event) => event.type === "turn_item.updated" && event.turnItem.type === "error",
          );
          if (row?.type !== "turn_item.updated" || row.turnItem.type !== "error") {
            return assert.fail("Expected a retry row");
          }
          assert.equal(row.turnItem.failure.class, "provider_error");
          assert.equal(row.turnItem.failure.resetAt ?? null, null);
          assert.equal(row.turnItem.retry?.retryDelayMs, 10_000);

          yield* harness.runtime.interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: yield* providerTurnId("turn-1"),
          });
          yield* harness.firstTerminal;
          assert.deepEqual(
            harness.terminalEvents().map((event) => event.status),
            ["interrupted"],
          );
        }).pipe(
          Effect.scoped,
          Effect.provide(
            Layer.mergeAll(
              IdAllocator.layer,
              McpProviderSessions.layer,
              NodeServices.layer,
              NodeCrypto.layer,
              fullRetryDelays,
            ),
          ),
        ),
    );

    it.effect(
      "keeps the retry reset from the backend error when telemetry reports another reset",
      () =>
        Effect.gen(function* () {
          const usageLimited = (id: string) =>
            ({
              type: "emit_inbound",
              label: `turn/completed ${id}`,
              frame: {
                method: "turn/completed",
                params: {
                  threadId: nativeThreadId,
                  turn: {
                    ...makeCodexReplayTurn({ id, status: "failed" }),
                    error: {
                      message:
                        id === "turn-1"
                          ? "You've hit your usage limit."
                          : "You’ve hit your usage limit. Try again at May 19th, 2099 12:03 PM.",
                      codexErrorInfo: "usageLimitExceeded",
                    },
                  },
                },
              },
            }) satisfies CodexReplay.CodexAppServerReplayEntry;
          const preamble = codexReplayPreamble({ nativeThreadId, nativeTurnId: "turn-1", prompt });
          const startEntry = preamble.at(-3)!;
          if (startEntry.type !== "expect_outbound")
            return yield* Effect.die("expected turn/start");
          const transcript = makeCodexReplayTranscript({
            scenario: "usage-limit-recheck",
            entries: [
              ...preamble,
              usageLimited("turn-1"),
              {
                type: "emit_inbound",
                label: "account/rateLimits/updated",
                frame: {
                  method: "account/rateLimits/updated",
                  params: {
                    rateLimits: {
                      limitId: "codex",
                      primary: { usedPercent: 100, resetsAt: 2000100000, windowDurationMins: 300 },
                    },
                  },
                },
              },
              {
                type: "expect_outbound",
                frame: {
                  ...(startEntry.frame as { params: object }),
                  id: 4,
                  params: { ...(startEntry.frame as { params: object }).params, input: [] },
                },
              },
              {
                type: "emit_inbound",
                frame: {
                  id: 4,
                  result: { turn: makeCodexReplayTurn({ id: "turn-2", status: "inProgress" }) },
                },
              },
              {
                type: "emit_inbound",
                frame: {
                  method: "turn/started",
                  params: {
                    threadId: nativeThreadId,
                    turn: makeCodexReplayTurn({ id: "turn-2", status: "inProgress" }),
                  },
                },
              },
              usageLimited("turn-2"),
            ],
          });
          const harness = yield* makeCodexReplayHarness(transcript);
          yield* harness.runtime.startTurn(yield* runInput(harness));
          yield* harness.until(() => retryRows(harness.events).length > 0);
          assert.lengthOf(harness.terminalEvents(), 0);
          yield* TestClock.adjust("10 seconds");
          yield* harness.firstTerminal;

          const [terminal] = harness.terminalEvents();
          assert.equal(terminal?.providerTurnId, yield* providerTurnId("turn-2"));
          if (terminal?.status !== "failed") return assert.fail("Expected a usage-limit failure");
          assert.equal(terminal.failure.class, "usage_limit");
          assert.match(terminal.failure.resetAt ?? "", /^2099-05-19T/);
          assert.deepEqual(retryRows(harness.events).at(-1)?.slice(0, 2), ["failed", 1]);
        }).pipe(
          Effect.scoped,
          Effect.provide(
            Layer.mergeAll(
              IdAllocator.layer,
              McpProviderSessions.layer,
              NodeServices.layer,
              NodeCrypto.layer,
              fullRetryDelays,
            ),
          ),
        ),
    );

    it.effect.each([
      { name: "overloaded", code: -32001 },
      { name: "internal error", code: -32603 },
    ] as const)("handles a retry start Codex rejects as $name", ({ name, code }) =>
      Effect.gen(function* () {
        const preamble = codexReplayPreamble({ nativeThreadId, nativeTurnId: "turn-1", prompt });
        const startEntry = preamble.at(-3)!;
        if (startEntry.type !== "expect_outbound") return yield* Effect.die("expected turn/start");
        const retryStart = (id: number) =>
          ({
            type: "expect_outbound",
            frame: {
              ...(startEntry.frame as { params: object }),
              id,
              params: { ...(startEntry.frame as { params: object }).params, input: [] },
            },
          }) satisfies CodexReplay.CodexAppServerReplayEntry;
        const transcript = makeCodexReplayTranscript({
          scenario: `overload-retry-start-rejected-${name}`,
          entries: [
            ...preamble,
            turnCompleted("turn-1", "failed"),
            retryStart(4),
            { type: "emit_inbound", frame: { id: 4, error: { code, message: "Rejected." } } },
          ],
        });
        const harness = yield* makeCodexReplayHarness(transcript);
        yield* harness.runtime.startTurn(yield* runInput(harness));
        yield* harness.until(() => retryRows(harness.events).length > 0);
        yield* TestClock.adjust("10 seconds");
        if (code === -32603) {
          yield* harness.firstTerminal;
          const [terminal] = harness.terminalEvents();
          assert.equal(
            terminal?.status === "failed" ? terminal.failure.code : null,
            "serverOverloaded",
          );
          assert.deepEqual(retryRows(harness.events).at(-1)?.slice(0, 2), ["failed", 1]);
          return;
        }
        // Nothing started, so the run waits out the next backoff until Stop.
        yield* harness.until(() =>
          retryRows(harness.events).some((row) => row[0] === "running" && row[1] === 2),
        );
        assert.lengthOf(harness.terminalEvents(), 0);
        yield* harness.runtime.interruptTurn({
          providerThread: harness.providerThread,
          providerTurnId: yield* providerTurnId("turn-1"),
        });
        yield* harness.firstTerminal;
        assert.deepEqual(
          harness.terminalEvents().map((event) => event.status),
          ["interrupted"],
        );
        assert.deepEqual(retryRows(harness.events).slice(-2), [
          ["running", 2, 20_000],
          ["interrupted", 2, 20_000],
        ]);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer,
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
            fullRetryDelays,
          ),
        ),
      ),
    );

    it.effect("keeps a notified client-error status when the completion omits it", () =>
      Effect.gen(function* () {
        const message = "Request failed after retries.";
        const transcript = makeCodexReplayTranscript({
          scenario: "notified-client-error-status",
          entries: [
            ...codexReplayPreamble({ nativeThreadId, nativeTurnId: "turn-1", prompt }),
            {
              type: "emit_inbound",
              frame: {
                method: "error",
                params: {
                  threadId: nativeThreadId,
                  turnId: "turn-1",
                  willRetry: false,
                  error: {
                    message,
                    codexErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: 403 } },
                  },
                },
              },
            },
            {
              type: "emit_inbound",
              frame: {
                method: "turn/completed",
                params: {
                  threadId: nativeThreadId,
                  turn: {
                    ...makeCodexReplayTurn({ id: "turn-1", status: "failed" }),
                    error: {
                      message,
                      codexErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: null } },
                    },
                  },
                },
              },
            },
          ],
        });
        const harness = yield* makeCodexReplayHarness(transcript);
        yield* harness.runtime.startTurn(yield* runInput(harness));
        yield* harness.firstTerminal;
        assert.deepEqual(
          harness.terminalEvents().map((event) => event.status),
          ["failed"],
        );
        assert.lengthOf(retryRows(harness.events), 0);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer,
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
            fullRetryDelays,
          ),
        ),
      ),
    );

    it.effect("settles an overloaded run when Stop arrives during the backoff", () =>
      Effect.gen(function* () {
        const transcript = makeCodexReplayTranscript({
          scenario: "overload-retry-stop",
          entries: [
            ...codexReplayPreamble({ nativeThreadId, nativeTurnId: "turn-1", prompt }),
            turnCompleted("turn-1", "failed"),
          ],
        });
        const requests: Array<string> = [];
        const harness = yield* makeCodexReplayHarness(
          transcript,
          () => Effect.void,
          (method) =>
            Effect.sync(() => {
              requests.push(method);
            }),
        );
        yield* harness.runtime.startTurn(yield* runInput(harness));
        yield* harness.until(() => retryRows(harness.events).length > 0);
        yield* harness.runtime.interruptTurn({
          providerThread: harness.providerThread,
          providerTurnId: yield* providerTurnId("turn-1"),
        });
        yield* harness.firstTerminal;
        // The backoff ending starts nothing once Stop settled the run.
        yield* TestClock.adjust("10 seconds");

        assert.deepEqual(
          harness.terminalEvents().map((event) => event.status),
          ["interrupted"],
        );
        assert.deepEqual(retryRows(harness.events), [
          ["running", 1, 10_000],
          ["interrupted", 1, 10_000],
        ]);
        assert.deepEqual(
          requests.filter((method) => method === "turn/start" || method === "turn/interrupt"),
          ["turn/start"],
        );
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer,
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
            fullRetryDelays,
          ),
        ),
      ),
    );

    const childThreadId = "overload-child-thread";
    const childTurnId = "overload-child-turn";
    const runningSubagent = [
      {
        type: "emit_inbound",
        label: "subagent started",
        frame: {
          method: "item/completed",
          params: {
            item: {
              type: "subAgentActivity",
              id: "overload-subagent-call",
              kind: "started",
              agentThreadId: childThreadId,
              agentPath: "/root/review",
            },
            threadId: nativeThreadId,
            turnId: "turn-1",
            completedAtMs: 1782622441000,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "child turn/started",
        frame: {
          method: "turn/started",
          params: {
            threadId: childThreadId,
            turn: makeCodexReplayTurn({ id: childTurnId, status: "inProgress" }),
          },
        },
      },
    ] satisfies Array<CodexReplay.CodexAppServerReplayEntry>;
    const childTurnCompleted = (status: "completed" | "interrupted") =>
      ({
        type: "emit_inbound",
        label: `child turn/completed ${status}`,
        frame: {
          method: "turn/completed",
          params: {
            threadId: childThreadId,
            turn: makeCodexReplayTurn({ id: childTurnId, status }),
          },
        },
      }) satisfies CodexReplay.CodexAppServerReplayEntry;

    it.effect("retries an overloaded run once its running subagents finish", () =>
      Effect.gen(function* () {
        const transcript = makeCodexReplayTranscript({
          scenario: "overload-retry-after-subagent",
          entries: [
            ...codexReplayPreamble({ nativeThreadId, nativeTurnId: "turn-1", prompt }),
            ...runningSubagent,
            turnCompleted("turn-1", "failed"),
            childTurnCompleted("completed"),
            {
              type: "expect_outbound",
              label: "retry turn/start",
              frame: {
                id: 4,
                method: "turn/start",
                params: {
                  threadId: nativeThreadId,
                  input: [],
                  cwd: "/workspace",
                  model: "gpt-5.4",
                  approvalPolicy: "never",
                  approvalsReviewer: "user",
                  sandboxPolicy: { type: "dangerFullAccess" },
                  summary: "auto",
                  collaborationMode: { mode: "default", settings: { model: "gpt-5.4" } },
                },
              },
            },
            {
              type: "emit_inbound",
              label: "retry turn/start",
              frame: {
                id: 4,
                result: { turn: makeCodexReplayTurn({ id: "turn-2", status: "inProgress" }) },
              },
            },
            {
              type: "emit_inbound",
              label: "retry turn/started",
              frame: {
                method: "turn/started",
                params: {
                  threadId: nativeThreadId,
                  turn: makeCodexReplayTurn({ id: "turn-2", status: "inProgress" }),
                },
              },
            },
            turnCompleted("turn-2", "completed"),
          ],
        });
        const harness = yield* makeCodexReplayHarness(transcript);
        yield* harness.runtime.startTurn(yield* runInput(harness));
        yield* harness.until(() => retryRows(harness.events).length > 0);
        assert.lengthOf(harness.terminalEvents(), 0);
        yield* TestClock.adjust("10 seconds");
        yield* harness.firstTerminal;

        assert.isEmpty(harness.continuationRequests);
        assert.deepEqual(
          harness.terminalEvents().map((event) => [event.providerTurnId, event.status]),
          [[yield* providerTurnId("turn-2"), "completed"]],
        );
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer,
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
            fullRetryDelays,
          ),
        ),
      ),
    );

    it.effect("Stop while an overloaded run waits for subagents ends them without a retry", () =>
      Effect.gen(function* () {
        const transcript = makeCodexReplayTranscript({
          scenario: "overload-retry-subagent-stop",
          entries: [
            ...codexReplayPreamble({ nativeThreadId, nativeTurnId: "turn-1", prompt }),
            ...runningSubagent,
            turnCompleted("turn-1", "failed"),
            {
              type: "emit_inbound",
              label: "child message",
              frame: {
                method: "item/completed",
                params: {
                  threadId: childThreadId,
                  turnId: childTurnId,
                  item: { type: "agentMessage", id: "child-message", text: "Reviewing" },
                },
              },
            },
            {
              type: "expect_outbound",
              label: "child turn/interrupt",
              frame: {
                id: 4,
                method: "turn/interrupt",
                params: { threadId: childThreadId, turnId: childTurnId },
              },
            },
            { type: "emit_inbound", label: "child turn/interrupt", frame: { id: 4, result: {} } },
            childTurnCompleted("interrupted"),
          ],
        });
        const requests: Array<string> = [];
        const harness = yield* makeCodexReplayHarness(
          transcript,
          () => Effect.void,
          (method) =>
            Effect.sync(() => {
              requests.push(method);
            }),
        );
        yield* harness.runtime.startTurn(yield* runInput(harness));
        // The waiting run shows nothing new, so the child message that follows
        // the failure marks it as handled.
        yield* harness.until(() =>
          harness.events.some(
            (event) =>
              event.type === "turn_item.updated" && event.turnItem.type === "assistant_message",
          ),
        );
        yield* harness.runtime.interruptTurn({
          providerThread: harness.providerThread,
          providerTurnId: yield* providerTurnId("turn-1"),
        });
        yield* harness.firstTerminal;
        yield* TestClock.adjust("10 seconds");

        assert.deepEqual(
          harness.terminalEvents().map((event) => [event.providerTurnId, event.status]),
          [[yield* providerTurnId("turn-1"), "failed"]],
        );
        assert.lengthOf(retryRows(harness.events), 0);
        assert.deepEqual(
          requests.filter((method) => method === "turn/start" || method === "turn/interrupt"),
          ["turn/start", "turn/interrupt"],
        );
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer,
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
            fullRetryDelays,
          ),
        ),
      ),
    );
  });

  describe("free composer prediction", () => {
    const settings = { ...decodeCodexSettings({}), promptSuggestions: true };
    const sse = (text: string) =>
      `data: ${JSON.stringify({ type: "response.output_text.delta", delta: text })}\n\ndata: {"type":"response.completed"}\n\n`;
    const fetch: typeof globalThis.fetch = async (_url, init) =>
      init?.method === "GET"
        ? Response.json({ is_enabled: true, prompt: "Predict" })
        : new Response(sse('{"suggestion":"Add tests"}'));
    const predictionClient =
      (authRequests: Array<unknown>, completed: Deferred.Deferred<void>) =>
      (
        client: CodexClient.CodexAppServerClient["Service"],
      ): CodexClient.CodexAppServerClient["Service"] => ({
        ...client,
        request: ((method: string, params: unknown) => {
          if (method === "getAuthStatus") {
            authRequests.push(params);
            return Effect.succeed({ authMethod: "chatgpt", authToken: "token" });
          }
          // Session startup reads config from the replay; only the prediction's read is local.
          if (method === "config/read" && authRequests.length > 0)
            return Effect.succeed({ config: {} });
          if (method === "thread/turns/list") return Effect.succeed({ data: [] });
          return client.raw.request(method, params);
        }) as CodexClient.CodexAppServerClient["Service"]["request"],
        raw: {
          ...client.raw,
          request: (method: string, params: unknown) =>
            method === "account/read"
              ? Effect.succeed({
                  workspaceRouting: {
                    backendOrigin: "https://chatgpt.example",
                    chatgptAccountId: "account",
                  },
                })
              : client.raw.request(method, params),
        } as CodexClient.CodexAppServerClient["Service"]["raw"],
        handleServerNotification: (method, handler) =>
          client.handleServerNotification(method, (payload) =>
            handler(payload).pipe(
              Effect.tap(() =>
                method === "turn/completed" ? Deferred.succeed(completed, undefined) : Effect.void,
              ),
            ),
          ),
      });

    it.effect.each([
      { name: "direct web prompt", predict: true },
      { name: "agent message", predict: false },
      { name: "scheduled task", predict: false },
      { name: "delegated thread", predict: false },
    ] as const)("replaces Labs sampling and predicts only for a $name", ({ name, predict }) =>
      Effect.gen(function* () {
        const nativeThreadId = "free-prediction-thread";
        const nativeTurnId = "free-prediction-turn";
        const prompt = "Implement";
        const completed = yield* Deferred.make<void>();
        const authRequests: Array<unknown> = [];
        const requests: Array<string> = [];
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({
            scenario: `free-prediction-${name}`,
            entries: [
              ...codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt }),
              {
                type: "emit_inbound",
                frame: {
                  method: "turn/completed",
                  params: {
                    threadId: nativeThreadId,
                    turn: makeCodexReplayTurn({ id: nativeTurnId, status: "completed" }),
                  },
                },
              },
            ],
          }),
          undefined,
          (method) => Effect.sync(() => requests.push(method)),
          undefined,
          { settings },
          predictionClient(authRequests, completed),
          undefined,
          undefined,
          Effect.succeed(true),
        ).pipe(Effect.provideService(FetchHttpClient.Fetch, fetch));
        const turnInput = makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("free-prediction-attempt"),
          text: prompt,
        });
        const message =
          name === "agent message"
            ? { ...turnInput.message, createdBy: "agent" as const, creationSource: "mcp" as const }
            : name === "scheduled task"
              ? { ...turnInput.message, scheduledTaskId: ScheduledTaskId.make("free-task") }
              : {
                  ...turnInput.message,
                  createdBy: "user" as const,
                  creationSource: "web" as const,
                };
        const appThread =
          name === "delegated thread"
            ? {
                ...turnInput.appThread,
                delegatedFrom: {
                  environmentId: EnvironmentId.make("free-prediction-parent-env"),
                  threadId: ThreadId.make("free-prediction-parent"),
                  title: "Parent",
                },
              }
            : turnInput.appThread;
        yield* harness.runtime
          .startTurn({ ...turnInput, message, appThread })
          .pipe(Effect.provideService(FetchHttpClient.Fetch, fetch));
        yield* Deferred.await(completed);
        if (predict) {
          yield* harness.until(() =>
            harness.events.some((event) => event.type === "prompt_suggestion.updated"),
          );
          assert.deepEqual(
            harness.events.flatMap((event) =>
              event.type === "prompt_suggestion.updated" ? [[event.runId, event.text]] : [],
            ),
            [[turnInput.runId, "Add tests"]],
          );
        } else {
          yield* TestClock.adjust("0 millis");
          assert.isFalse(
            harness.events.some((event) => event.type === "prompt_suggestion.updated"),
          );
        }
        assert.lengthOf(authRequests, predict ? 1 : 0);
        assert.notInclude(requests, "thread/sample", "Labs sampling never runs alongside");
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer,
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
    );
  });

  // Account-choice headers ride along with every load but never unload a loaded thread: only a
  // funding or work-mark change does (a reload kills the thread's background terminals).
  it.effect("carries account headers on a hub thread without reloading it for a new choice", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const nativeThreadId = "warm-account-choice-thread";
        const runtimePolicy = {
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: "/workspace",
        } as const;
        const modelSelection = {
          instanceId: CodexAdapterV2.CODEX_DEFAULT_INSTANCE_ID,
          model: "gpt-5.4",
        };
        const result = {
          thread: {
            id: nativeThreadId,
            sessionId: nativeThreadId,
            forkedFromId: null,
            preview: "",
            ephemeral: false,
            modelProvider: "openai",
            createdAt: 1782622440,
            updatedAt: 1782622440,
            status: { type: "idle" },
            path: `/tmp/${nativeThreadId}.jsonl`,
            cwd: "/workspace",
            cliVersion: "0.144.0",
            source: "vscode",
            threadSource: null,
            agentNickname: null,
            agentRole: null,
            gitInfo: null,
            name: null,
            turns: [],
          },
          model: "gpt-5.4",
          modelProvider: "openai",
          serviceTier: null,
          cwd: "/workspace",
          instructionSources: [],
          approvalPolicy: "on-request",
          approvalsReviewer: "user",
          sandbox: { type: "workspaceWrite", writableRoots: [], networkAccess: false },
          reasoningEffort: "medium",
        };
        const entries = codexReplayPreamble({
          nativeThreadId,
          nativeTurnId: "unused-turn",
          prompt: "unused-prompt",
        }).slice(0, 5);
        let id = 3;
        const exchange = (method: string, params: unknown, answer: unknown) => {
          entries.push(
            { type: "expect_outbound", label: method, frame: { id, method, params } },
            { type: "emit_inbound", label: method, frame: { id, result: answer } },
          );
          id += 1;
        };
        const proxyConfig = {
          config: {
            model_provider: "fixture",
            model_providers: { fixture: { base_url: "http://127.0.0.1:8899/v1" } },
          },
          origins: {},
        };
        const header = (name: string) => `model_providers.fixture.http_headers.${name}`;
        const loads = [
          { account: "account-1111111111111111", version: 1, planUsageOnly: false },
          { account: "account-2222222222222222", version: 2, planUsageOnly: false },
          { account: "account-2222222222222222", version: 2, planUsageOnly: true },
        ];
        for (const [index, load] of loads.entries()) {
          exchange("config/read", { cwd: "/workspace", includeLayers: false }, proxyConfig);
          // Only the funding change unloads the thread first.
          if (index === 2) {
            exchange(
              "thread/unsubscribe",
              { threadId: nativeThreadId },
              { status: "unsubscribed" },
            );
            entries.push({
              type: "emit_inbound",
              label: "thread closed",
              frame: { method: "thread/closed", params: { threadId: nativeThreadId } },
            });
          }
          exchange(
            "thread/resume",
            {
              threadId: nativeThreadId,
              excludeTurns: true,
              cwd: "/workspace",
              model: "gpt-5.4",
              config: {
                ...CodexAdapterV2.CODEX_THREAD_CONFIG,
                ...(load.planUsageOnly ? { [header("X-T3-Plan-Only")]: "1" } : {}),
                [header("X-T3-Thread-Id")]: "thread-routed",
                [header("X-T3-Account-Version")]: String(load.version),
                [header("X-T3-Account")]: load.account,
                [header("X-T3-Account-Wait")]: "0",
              },
            },
            result,
          );
        }
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({ scenario: "warm-account-choice", entries }),
        );
        for (const load of loads) {
          const resumed = yield* harness.runtime.resumeThread({
            providerThread: harness.providerThread,
            modelSelection,
            runtimePolicy: {
              ...runtimePolicy,
              planUsageOnly: load.planUsageOnly,
              routerAccount: {
                threadId: "thread-routed",
                account: load.account,
                wait: false,
                version: load.version,
              },
            },
          });
          assert.equal(resumed.nativeThreadRef?.nativeId, nativeThreadId);
        }
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer,
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
    ),
  );
}
