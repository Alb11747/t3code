import * as ServerSettings from "../../serverSettings.ts";
import * as Queue from "effect/Queue";
import * as Predicate from "effect/Predicate";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { CodexSettings } from "@t3tools/contracts/settings";
import {
  EnvironmentId,
  RunAttemptId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ProviderThread,
  OrchestrationV2RuntimeRequest,
} from "@t3tools/contracts/orchestrationV2";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { refusedBeforePrompt, refusedUsageLimit } from "../ProviderPromptRefusal.fork.ts";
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
import * as FileSystem from "effect/FileSystem";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Layer from "effect/Layer";
import type * as Path from "effect/Path";
import * as Random from "effect/Random";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as TestClock from "effect/testing/TestClock";

import * as HubModelAliases from "../../provider/HubModelAliases.fork.ts";
import type { CodexAdapterTestLayer, OpenCodexHarness } from "./CodexAdapter.test.ts";
import * as CodexAdapterV2 from "./CodexAdapter.ts";
import * as CodexAdapterSupport from "./CodexAdapterSupport.ts";
import type { withCodexReplayChildMetadata } from "./CodexAdapter.testkit.ts";
import { codexRpcError } from "./CodexFakeClient.ts";

type ReplayEntry = CodexReplay.CodexAppServerReplayEntry;
const decodeCodexSettings = Schema.decodeSync(CodexSettings);

export interface CodexAdapterForkSuiteInput {
  readonly CODEX_TEST_RUNTIME_POLICY: ProviderAdapter.ProviderAdapterRuntimePolicy;
  readonly CODEX_TEST_MODEL_SELECTION: ProviderAdapter.ProviderAdapterTurnInput["modelSelection"];
  readonly CODEX_TEST_THREAD_TITLE: string;
  readonly codexReplayThreadResult: (input: {
    nativeThreadId: string;
    forkedFromId: string | null;
  }) => Record<string, unknown>;
  readonly makeCodexReplayHarness: (
    transcript: CodexReplay.CodexAppServerReplayTranscript & { readonly exactRequests?: true },
    onEvent?: (event: ProviderAdapter.ProviderAdapterEvent) => Effect.Effect<unknown>,
    onRequest?: (method: string, params: unknown) => Effect.Effect<void>,
    readChildMetadata?: Parameters<typeof withCodexReplayChildMetadata>[2],
    adapterOptions?: Partial<Pick<CodexAdapterV2.CodexAdapterOptions, "settings">>,
    decorateClient?: (
      client: CodexClient.CodexAppServerClient["Service"],
    ) => CodexClient.CodexAppServerClient["Service"],
    beforeEmitInbound?: CodexReplay.CodexAppServerReplayDriver["beforeEmitInbound"],
    onUsageLimits?: undefined,
    labsPromptSuggestions?: Effect.Effect<boolean>,
  ) => Effect.Effect<
    {
      readonly runtime: ProviderAdapter.ProviderAdapterSessionRuntime;
      readonly providerThread: OrchestrationV2ProviderThread;
      readonly threadId: ThreadId;
      readonly events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>;
      readonly continuationRequests: ReadonlyArray<unknown>;
      readonly terminalEvents: () => ReadonlyArray<
        Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }>
      >;
      readonly hasPendingBackgroundWork: Effect.Effect<boolean>;
      readonly awaitTerminal: (count: number) => Effect.Effect<void>;
      readonly firstTerminal: Effect.Effect<void>;
      readonly until: (predicate: () => boolean) => Effect.Effect<void>;
    },
    ProviderAdapter.ProviderAdapterError,
    | Digest.Digest
    | SecureRandom.SecureRandom
    | FileSystem.FileSystem
    | IdAllocator.IdAllocatorV2
    | McpProviderSessions.McpProviderSessions
    | Path.Path
    | Scope.Scope
    | ServerSettings.ServerSettingsService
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
    readonly joinedPrompts?: readonly string[];
    readonly inboxBeforePrompt?: boolean;
    readonly turnNotices?: string;
    readonly turnPolicy?: Pick<
      typeof CodexClient.V2TurnStartParams.Type,
      "approvalPolicy" | "sandboxPolicy" | "additionalContext"
    >;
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
  }) => ProviderAdapter.ProviderAdapterTurnInput;
  readonly withReplayRequestId: (entry: ReplayEntry, id: number) => ReplayEntry;
}

/**
 * Fork-only Codex adapter cases (abandoned turn starts, overload
 * retries), registered inside the upstream suite so they share its replay harness.
 */
export function runCodexAdapterForkSuite(input: CodexAdapterForkSuiteInput) {
  const {
    CODEX_TEST_RUNTIME_POLICY,
    CODEX_TEST_MODEL_SELECTION,
    CODEX_TEST_THREAD_TITLE,
    codexReplayThreadResult,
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
        assert.deepEqual(refusedUsageLimit(Cause.squash(exit.cause)), {
          resetAt,
          directLogin: false,
        });
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            ServerSettings.layerTest(),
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
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          ServerSettings.layerTest(),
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
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          ServerSettings.layerTest(),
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
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          ServerSettings.layerTest(),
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
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          ServerSettings.layerTest(),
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
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          ServerSettings.layerTest(),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
          // The test turn asks for gpt-5.4 on the default instance.
          Layer.succeed(HubModelAliases.HubModelAliases, {
            current: Effect.succeed(
              new Map([
                [CodexAdapterSupport.CODEX_DEFAULT_INSTANCE_ID, { "gpt-5.4": "gpt-6.1-sol" }],
              ]),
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
    const retryRows = (events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) =>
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
          ids.derive.providerTurn({ driver: CodexAdapterSupport.CODEX_DRIVER_KIND, nativeTurnId }),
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
              IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
              ServerSettings.layerTest(),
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
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            ServerSettings.layerTest(),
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
              IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
              ServerSettings.layerTest(),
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
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            ServerSettings.layerTest(),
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
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            ServerSettings.layerTest(),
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
              IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
              ServerSettings.layerTest(),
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
              IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
              ServerSettings.layerTest(),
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
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            ServerSettings.layerTest(),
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
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            ServerSettings.layerTest(),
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
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            ServerSettings.layerTest(),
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
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            ServerSettings.layerTest(),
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
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            ServerSettings.layerTest(),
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
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            ServerSettings.layerTest(),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
    );
  });

  // A thread moved from gpt-6-luna to another model keeps Codex's last settings update, and
  // Codex sends no new one when turn/start changes the model.
  it.effect("records the turn's requested model over an older settings update", () =>
    Effect.gen(function* () {
      const nativeThreadId = "model-switch-thread";
      const nativeTurnId = "model-switch-turn";
      const prompt = "Say hi.";
      const olderSettings: CodexReplay.CodexAppServerReplayEntry = {
        type: "emit_inbound",
        frame: {
          method: "thread/settings/updated",
          params: {
            threadId: nativeThreadId,
            threadSettings: {
              model: "gpt-6-luna",
              effort: "medium",
              serviceTier: null,
              modelProvider: "openai",
              cwd: "/workspace",
              approvalPolicy: "never",
              approvalsReviewer: "auto_review",
              collaborationMode: { mode: "default", settings: { model: "gpt-6-luna" } },
              sandboxPolicy: { type: "dangerFullAccess" },
            },
          },
        },
      };
      const preamble = codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt });
      const turnStart = preamble.findIndex(
        (entry) => entry.type === "expect_outbound" && entry.label === "turn/start",
      );
      const harness = yield* makeCodexReplayHarness(
        makeCodexReplayTranscript({
          scenario: "model-switch-label",
          entries: [
            ...preamble.slice(0, turnStart),
            olderSettings,
            ...preamble.slice(turnStart),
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
      );
      yield* harness.runtime.startTurn(
        makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("model-switch-attempt"),
          text: prompt,
        }),
      );
      yield* harness.firstTerminal;
      const completed = harness.events.findLast(
        (event) =>
          event.type === "provider_turn.updated" && event.providerTurn.status === "completed",
      );
      // The test turn asks for gpt-5.4.
      assert.equal(
        completed?.type === "provider_turn.updated" ? completed.providerTurn.model : null,
        "gpt-5.4",
      );
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          ServerSettings.layerTest(),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect("closes an approval when Codex withdraws only its callback", () =>
    Effect.gen(function* () {
      const nativeThreadId = "withdrawn-approval-thread";
      const nativeTurnId = "withdrawn-approval-turn";
      const pending = yield* Queue.unbounded<OrchestrationV2RuntimeRequest>();
      const ready = yield* Deferred.make<void>();
      const approval = (id: number) => ({
        type: "emit_inbound" as const,
        frame: {
          id,
          method: "item/commandExecution/requestApproval",
          params: {
            threadId: nativeThreadId,
            turnId: nativeTurnId,
            itemId: String(id),
            kind: "command",
            startedAtMs: 2,
          },
        },
      });
      const policy = { approvalPolicy: "on-request" } as const;
      const harness = yield* makeCodexReplayHarness(
        makeCodexReplayTranscript({
          scenario: "withdrawn-command-approval",
          entries: [
            ...codexReplayPreamble({
              nativeThreadId,
              nativeTurnId,
              prompt: "work",
              turnPolicy: policy,
            }),
            approval(1),
            {
              type: "emit_inbound",
              label: "withdraw",
              frame: {
                method: "serverRequest/resolved",
                params: { threadId: nativeThreadId, requestId: 1 },
              },
            },
            approval(2),
            { type: "expect_outbound", frame: { id: 2, result: { decision: "accept" } } },
          ],
        }),
        (event) =>
          event.type === "runtime_request.updated" && event.runtimeRequest.status === "pending"
            ? Queue.offer(pending, event.runtimeRequest).pipe(
                Effect.andThen(Deferred.succeed(ready, undefined)),
              )
            : Effect.void,
        undefined,
        undefined,
        undefined,
        undefined,
        (entry) => (entry.label === "withdraw" ? Deferred.await(ready) : Effect.void),
      );
      const input = makeCodexTestTurnInput({
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now: yield* DateTime.now,
        attemptId: RunAttemptId.make("withdrawn-approval-attempt"),
        text: "work",
      });
      yield* harness.runtime.startTurn({
        ...input,
        runtimePolicy: { ...input.runtimePolicy, ...policy },
      });
      const withdrawn = yield* Queue.take(pending);
      const live = yield* Queue.take(pending);
      assert.isTrue(
        harness.events.some(
          (event) =>
            event.type === "runtime_request.updated" &&
            event.runtimeRequest.id === withdrawn.id &&
            event.runtimeRequest.status === "cancelled",
        ),
      );
      yield* harness.runtime.respondToRuntimeRequest({ requestId: live.id, decision: "accept" });
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          ServerSettings.layerTest(),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect.each([false, true])(
    "accepts an early native turn/started (inbox before prompt: %s)",
    (before) =>
      Effect.gen(function* () {
        const nativeThreadId = "abandoned-registered-thread";
        const nativeTurnId = "abandoned-registered-turn";
        const prompt = "First report.";
        const joined = ["[T3 Code: the user sent this message.]\n\nSecond report."];
        const notices =
          "Last reported context: 35000 tokens used. Advisory compaction threshold: 120000 tokens. Idle before this message: 42 seconds.\nUsage: Codex (as of 2026-12-05T09:00Z) Pro 5h 31%";
        const preamble = codexReplayPreamble({
          nativeThreadId,
          nativeTurnId,
          prompt,
          joinedPrompts: joined,
          inboxBeforePrompt: before,
          turnNotices: notices,
        });
        const transcript = makeCodexReplayTranscript({
          scenario: "abandoned-registered-turn-start",
          entries: [
            // Codex reports the turn started but never answers turn/start.
            ...preamble.slice(0, -2),
            preamble.at(-1)!,
          ],
        });
        const interruptSent = yield* Deferred.make<void>();
        const turnRegistered = yield* Deferred.make<void>();
        let lastRequest: string | undefined;
        let noticesSubmitted = false;
        const harness = yield* makeCodexReplayHarness(
          transcript,
          (event) =>
            event.type === "provider_turn.updated" &&
            event.providerTurn.nativeTurnRef?.nativeId === nativeTurnId
              ? Deferred.succeed(turnRegistered, undefined)
              : Effect.void,
          (method) => {
            lastRequest = method;
            return method === "turn/interrupt"
              ? Deferred.succeed(interruptSent, undefined).pipe(Effect.asVoid)
              : Effect.void;
          },
        );
        const starting = yield* harness.runtime
          .startTurn({
            ...makeCodexTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make("abandoned-registered-attempt"),
              text: "First report.",
            }),
            threadIdleBeforeMessageMs: 42_000,
            prepareTurnNotices: () =>
              Effect.succeed({
                text: notices,
                markSubmitted: Effect.sync(() => {
                  noticesSubmitted = true;
                }),
              }),
            preparePrompt: () =>
              Effect.sync(() => {
                assert.equal(lastRequest, "config/read");
                return {
                  blocks: joined,
                  leadPrefix: "",
                  ...(before ? { blocksBeforeLead: 1 } : {}),
                };
              }),
          })
          .pipe(Effect.forkScoped);
        yield* Deferred.await(turnRegistered);
        assert.isFalse(yield* Deferred.isDone(interruptSent));
        yield* Fiber.join(starting);
        assert.isTrue(noticesSubmitted, "Codex’s notification acknowledged the prompt notice");
        assert.isFalse(yield* Deferred.isDone(interruptSent));
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            ServerSettings.layerTest(),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
  );

  it.effect("reloads a warm Codex thread when its plan-only header changes", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const nativeThreadId = "warm-plan-only-thread";
        const result = codexReplayThreadResult({ nativeThreadId, forkedFromId: null });
        const entries = codexReplayPreamble({
          nativeThreadId,
          nativeTurnId: "unused-turn",
          prompt: "unused-prompt",
        }).slice(0, 5);
        let id = 3;
        const exchange = (method: string, params: unknown, result: unknown) => {
          entries.push(
            { type: "expect_outbound", label: method, frame: { id, method, params } },
            { type: "emit_inbound", label: method, frame: { id, result } },
          );
          id += 1;
        };
        const configRead = { cwd: CODEX_TEST_RUNTIME_POLICY.cwd, includeLayers: false };
        const proxyConfig = {
          config: {
            model_provider: "fixture",
            model_providers: { fixture: { base_url: "http://127.0.0.1:8899/v1" } },
          },
          origins: {},
        };
        for (const [index, planUsageOnly] of [false, true, false].entries()) {
          exchange("config/read", configRead, proxyConfig);
          if (index > 0) {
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
              modelProvider: "fixture",
              cwd: CODEX_TEST_RUNTIME_POLICY.cwd,
              model: CODEX_TEST_MODEL_SELECTION.model,
              config: {
                ...CodexAdapterV2.CODEX_THREAD_CONFIG,
                ...(planUsageOnly
                  ? { "model_providers.fixture.http_headers.X-T3-Plan-Only": "1" }
                  : {}),
              },
            },
            result,
          );
        }
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({ scenario: "warm-plan-only", entries }),
        );
        for (const planUsageOnly of [false, true, false]) {
          const resumed = yield* harness.runtime.resumeThread({
            providerThread: harness.providerThread,
            modelSelection: CODEX_TEST_MODEL_SELECTION,
            runtimePolicy: { ...CODEX_TEST_RUNTIME_POLICY, planUsageOnly },
          });
          assert.equal(resumed.nativeThreadRef?.nativeId, nativeThreadId);
        }
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            ServerSettings.layerTest(),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
    ),
  );

  it.effect.each([true, false])(
    "marks agent-started Codex runs only for a configured hub (%s)",
    (configuredHub) =>
      Effect.scoped(
        Effect.gen(function* () {
          const nativeThreadId = "warm-router-marks-thread";
          const result = codexReplayThreadResult({ nativeThreadId, forkedFromId: null });
          const entries = codexReplayPreamble({
            nativeThreadId,
            nativeTurnId: "unused-turn",
            prompt: "unused-prompt",
          }).slice(0, 5);
          let id = 3;
          const exchange = (method: string, params: unknown, result: unknown) => {
            entries.push(
              { type: "expect_outbound", label: method, frame: { id, method, params } },
              { type: "emit_inbound", label: method, frame: { id, result } },
            );
            id += 1;
          };
          const configRead = { cwd: CODEX_TEST_RUNTIME_POLICY.cwd, includeLayers: false };
          const proxyConfig = {
            config: {
              model_provider: "fixture",
              model_providers: {
                fixture: {
                  base_url: configuredHub ? "http://127.0.0.1:8899/v1" : "http://127.0.0.1:8898/v1",
                },
              },
            },
            origins: {},
          };
          for (const [index, agentRun] of [false, true, false].entries()) {
            if (!configuredHub && agentRun) {
              entries.push(
                {
                  type: "expect_outbound",
                  label: "config/read",
                  frame: { id, method: "config/read", params: configRead },
                },
                {
                  type: "emit_inbound",
                  label: "rejected config read",
                  frame: { id, error: { code: -32603, message: "Config read unavailable" } },
                },
              );
              id += 1;
            } else {
              exchange("config/read", configRead, proxyConfig);
            }
            if (configuredHub && index > 0) {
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
                ...(!configuredHub && agentRun ? {} : { modelProvider: "fixture" }),
                cwd: CODEX_TEST_RUNTIME_POLICY.cwd,
                model: CODEX_TEST_MODEL_SELECTION.model,
                config: {
                  ...CodexAdapterV2.CODEX_THREAD_CONFIG,
                  ...(agentRun && configuredHub
                    ? {
                        "model_providers.fixture.http_headers.X-T3-Router-Worker": "1",
                        "model_providers.fixture.http_headers.X-T3-Router-Delegate": "1",
                      }
                    : {}),
                },
              },
              result,
            );
          }
          const harness = yield* makeCodexReplayHarness(
            makeCodexReplayTranscript({ scenario: "warm-router-marks", entries }),
          );
          // A delegated run is also background; the user's next run drops both marks.
          for (const agentRun of [false, true, false]) {
            const resumed = yield* harness.runtime.resumeThread({
              providerThread: harness.providerThread,
              modelSelection: CODEX_TEST_MODEL_SELECTION,
              runtimePolicy: {
                ...CODEX_TEST_RUNTIME_POLICY,
                ...(agentRun ? { routerDelegate: true, routerWorker: true } : {}),
              },
            });
            assert.equal(resumed.nativeThreadRef?.nativeId, nativeThreadId);
          }
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              ServerSettings.layerTest({
                usageLimitSources: {
                  [UsageLimitSourceId.make("fixture")]: {
                    kind: "cliproxy",
                    enabled: true,
                    url: "http://127.0.0.1:8899",
                    managementKey: "",
                  },
                },
              }),
              IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
              McpProviderSessions.layer,
              NodeServices.layer,
              NodeCrypto.layer,
            ),
          ),
        ),
      ),
  );

  it.effect.each(["turn/start", "thread/compact/start"] as const)(
    "drops a granted Codex credits header before an ungranted %s",
    (nextMethod) =>
      Effect.scoped(
        Effect.gen(function* () {
          const nativeThreadId = "warm-credit-grant";
          const preamble = (nativeTurnId: string, prompt: string) =>
            codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt });
          const initial = preamble("granted-turn", "Granted");
          const entries = initial.slice(0, 3);
          let id = 2;
          const exchange = (method: string, params: unknown, result: unknown) => {
            entries.push(
              { type: "expect_outbound", label: method, frame: { id, method, params } },
              { type: "emit_inbound", label: method, frame: { id, result } },
            );
            id += 1;
          };
          const notify = (method: string, params: unknown) =>
            entries.push({ type: "emit_inbound", label: method, frame: { method, params } });
          const turnNotification = (method: string, turnId: string, done: boolean) =>
            notify(method, {
              threadId: nativeThreadId,
              turn: makeCodexReplayTurn({ id: turnId, status: done ? "completed" : "inProgress" }),
            });
          const header = "model_providers.fixture.http_headers.X-T3-Allow-Credits";
          const reload = (grant: boolean) => {
            exchange(
              "config/read",
              { cwd: CODEX_TEST_RUNTIME_POLICY.cwd, includeLayers: false },
              {
                config: {
                  model_provider: "fixture",
                  model_providers: { fixture: { base_url: "http://127.0.0.1:8899/v1" } },
                },
                origins: {},
              },
            );
            exchange(
              "thread/unsubscribe",
              { threadId: nativeThreadId },
              { status: "unsubscribed" },
            );
            notify("thread/closed", { threadId: nativeThreadId });
            exchange(
              "thread/resume",
              {
                threadId: nativeThreadId,
                excludeTurns: true,
                modelProvider: "fixture",
                config: {
                  ...CodexAdapterV2.CODEX_THREAD_CONFIG,
                  ...(grant ? { [header]: "1" } : {}),
                },
              },
              codexReplayThreadResult({ nativeThreadId, forkedFromId: null }),
            );
          };
          const promptTurn = (turnId: string, prompt: string) => {
            const [request, response, started] = preamble(turnId, prompt).slice(5);
            entries.push(
              withReplayRequestId(request!, id),
              withReplayRequestId(response!, id),
              started!,
            );
            id += 1;
          };

          exchange(
            "config/read",
            { cwd: CODEX_TEST_RUNTIME_POLICY.cwd, includeLayers: false },
            {
              config: {},
              origins: {},
            },
          );
          entries.push(withReplayRequestId(initial[3]!, id), withReplayRequestId(initial[4]!, id));
          id += 1;
          exchange(
            "thread/name/set",
            { threadId: nativeThreadId, name: CODEX_TEST_THREAD_TITLE },
            {},
          );
          reload(true);
          promptTurn("granted-turn", "Granted");
          turnNotification("turn/completed", "granted-turn", true);
          reload(false);
          if (nextMethod === "turn/start") {
            promptTurn("plan-turn", "Ungranted");
          } else {
            exchange("thread/compact/start", { threadId: nativeThreadId }, {});
            turnNotification("turn/started", "plan-turn", false);
          }
          turnNotification("turn/completed", "plan-turn", true);

          const grantHeaders: unknown[] = [];
          const harness = yield* makeCodexReplayHarness(
            {
              ...makeCodexReplayTranscript({ scenario: "credit-grant-transition", entries }),
              exactRequests: true,
            },
            undefined,
            (method, params) =>
              Effect.sync(() => {
                if (method !== "thread/resume" || !Predicate.isObject(params)) return;
                const config = params.config;
                grantHeaders.push(
                  Predicate.isObject(config) ? Reflect.get(config, header) : undefined,
                );
              }),
          );
          const makeTurn = (attempt: string, text: string) =>
            makeCodexTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: DateTime.makeUnsafe("2026-12-02T12:00:00Z"),
              attemptId: RunAttemptId.make(attempt),
              text,
            });
          const granted = makeTurn("granted", "Granted");
          yield* harness.runtime.startTurn({
            ...granted,
            runtimePolicy: { ...granted.runtimePolicy, allowCodexCredits: true },
          });
          yield* harness.awaitTerminal(1);
          if (nextMethod === "turn/start") {
            yield* harness.runtime.startTurn(makeTurn("plan", "Ungranted"));
          } else {
            yield* harness.runtime.compactThread!(makeTurn("compact", "/compact"));
          }
          yield* harness.awaitTerminal(2);
          assert.deepEqual(grantHeaders, ["1", undefined]);
          assert.deepEqual(
            harness.terminalEvents().map((event) => event.status),
            ["completed", "completed"],
          );
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
              ServerSettings.layerTest(),
              McpProviderSessions.layer,
              NodeServices.layer,
              NodeCrypto.layer,
            ),
          ),
        ),
      ),
  );

  // The fork retries exhausted 429s; completion HTTP status still controls whether retrying can help.
  it.effect.each([
    {
      notificationStatus: 500,
      completionStatus: 429,
      willRetry: false,
      expectedClass: "provider_error",
      expectedRetry: true,
    },
    {
      notificationStatus: 429,
      completionStatus: 500,
      willRetry: true,
      expectedClass: "provider_error",
      expectedRetry: true,
    },
    {
      notificationStatus: 429,
      completionStatus: null,
      willRetry: false,
      expectedClass: "provider_error",
      expectedRetry: true,
    },
    {
      notificationStatus: 429,
      completionStatus: null,
      willRetry: true,
      expectedClass: "provider_error",
      expectedRetry: true,
    },
    {
      notificationStatus: 429,
      completionStatus: 400,
      willRetry: false,
      expectedClass: "provider_error",
      expectedRetry: false,
    },
    {
      notificationStatus: 400,
      completionStatus: 500,
      willRetry: false,
      expectedClass: "provider_error",
      expectedRetry: true,
    },
    {
      notificationStatus: 400,
      completionStatus: null,
      willRetry: false,
      expectedClass: "provider_error",
      expectedRetry: false,
    },
  ] as const)(
    "honors completion HTTP status from $notificationStatus to $completionStatus (retry: $willRetry)",
    ({ notificationStatus, completionStatus, expectedClass, expectedRetry, willRetry }) =>
      Effect.scoped(
        Effect.gen(function* () {
          const name = `${notificationStatus}-${completionStatus}-${willRetry}`;
          const nativeThreadId = `native-exhaustion-status-${name}`;
          const nativeTurnId = `turn-exhaustion-status-${name}`;
          const message = "Provider stopped this request.";
          const additionalDetails = "Detailed notification evidence.";
          const transcript = makeCodexReplayTranscript({
            scenario: `codex-exhaustion-status-${name}`,
            entries: [
              ...codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt: "Continue." }),
              {
                type: "emit_inbound",
                label: "error",
                frame: {
                  method: "error",
                  params: {
                    threadId: nativeThreadId,
                    turnId: nativeTurnId,
                    willRetry,
                    error: {
                      message,
                      codexErrorInfo: {
                        responseTooManyFailedAttempts: { httpStatusCode: notificationStatus },
                      },
                      additionalDetails,
                    },
                  },
                },
              },
              {
                type: "emit_inbound",
                label: "turn/completed",
                frame: {
                  method: "turn/completed",
                  params: {
                    threadId: nativeThreadId,
                    turn: {
                      ...makeCodexReplayTurn({ id: nativeTurnId, status: "failed" }),
                      error: {
                        message,
                        codexErrorInfo: {
                          responseTooManyFailedAttempts: { httpStatusCode: completionStatus },
                        },
                      },
                    },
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
              text: "Continue.",
              attemptId: RunAttemptId.make(`attempt-exhaustion-status-${name}`),
            }),
          );
          const retryItem = () =>
            harness.events.findLast(
              (event) =>
                event.type === "turn_item.updated" &&
                event.turnItem.type === "error" &&
                event.turnItem.retry?.retryDelayMs != null,
            );
          yield* harness.until(() =>
            expectedRetry ? retryItem() !== undefined : harness.terminalEvents().length > 0,
          );
          if (expectedRetry) {
            const row = retryItem();
            assert.isDefined(row);
            if (row?.type !== "turn_item.updated" || row.turnItem.type !== "error") return;
            assert.equal(row.turnItem.status, "running");
            assert.equal(row.turnItem.failure.class, expectedClass);
            assert.equal(row.turnItem.failure.code, "responseTooManyFailedAttempts");
            assert.equal(row.turnItem.failure.message, additionalDetails);
            assert.equal(row.turnItem.retry?.attempt, 1);
            assert.deepEqual(harness.terminalEvents(), []);
          } else {
            const terminal = harness.terminalEvents()[0];
            assert.equal(terminal?.status, "failed");
            if (terminal?.status !== "failed") return;
            assert.equal(terminal.failure.class, expectedClass);
            assert.equal(terminal.failure.code, "responseTooManyFailedAttempts");
            assert.equal(terminal.threadDisposition, "reusable");
            assert.equal(terminal.failure.message, additionalDetails);
          }
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
              ServerSettings.layerTest(),
              McpProviderSessions.layer,
              NodeServices.layer,
              NodeCrypto.layer,
            ),
          ),
        ),
      ),
  );
}

export function runCodexStartForkSuite<E>({
  makeCodexReplayTranscript,
  makeCodexTestTurnInput,
  openReplaySession,
  turnPreamble,
  requestWritten,
  awaitRequestWritten,
}: Pick<CodexAdapterForkSuiteInput, "makeCodexReplayTranscript" | "makeCodexTestTurnInput"> & {
  openReplaySession: (
    transcript: CodexReplay.CodexAppServerReplayTranscript,
    beforeEmitInbound: CodexReplay.CodexAppServerReplayDriver["beforeEmitInbound"],
    compatibility: undefined,
    preparedStartRetries: boolean,
  ) => Effect.Effect<
    {
      ensureThread: (
        id: string,
      ) => ReturnType<ProviderAdapter.ProviderAdapterSessionRuntime["ensureThread"]>;
      runtime: ProviderAdapter.ProviderAdapterSessionRuntime;
    },
    E,
    | Digest.Digest
    | FileSystem.FileSystem
    | IdAllocator.IdAllocatorV2
    | McpProviderSessions.McpProviderSessions
    | Path.Path
    | Scope.Scope
    | SecureRandom.SecureRandom
    | ServerSettings.ServerSettingsService
  >;
  turnPreamble: readonly ReplayEntry[];
  requestWritten: ReplayEntry;
  awaitRequestWritten: (
    written: Deferred.Deferred<void>,
  ) => CodexReplay.CodexAppServerReplayDriver["beforeEmitInbound"];
}) {
  it.effect("parks a turn Codex refused with a usage limit before accepting it", () =>
    Effect.gen(function* () {
      const session = yield* openReplaySession(
        makeCodexReplayTranscript({
          scenario: "turn-start-usage-limit",
          entries: [
            ...turnPreamble.slice(0, 6),
            requestWritten,
            {
              type: "emit_inbound",
              label: "usage limit",
              frame: {
                id: 3,
                error: {
                  code: -32000,
                  message: "You've hit your usage limit. Try again at May 19th, 2099 12:03 PM.",
                  data: { codexErrorInfo: "usageLimitExceeded" },
                },
              },
            },
          ],
        }),
        undefined,
        undefined,
        true,
      );
      const threadId = ThreadId.make("thread-turn-start-usage-limit");
      const providerThread = yield* session.ensureThread(threadId);
      const parked: Array<string | null> = [];
      const offeredBefore: Array<number> = [];
      const exit = yield* session.runtime
        .startTurn({
          ...makeCodexTestTurnInput({
            threadId,
            providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("turn-start-usage-limit-attempt"),
            text: "Hello",
          }),
          onPromptOffer: Effect.sync(() => void offeredBefore.push(parked.length)),
          parkCodexSubmission: ({ resetAt }) =>
            Effect.sync(() => void parked.push(resetAt)).pipe(
              Effect.andThen(
                Effect.fail(
                  new ProviderAdapter.ProviderAdapterProtocolError({
                    driver: CodexAdapterSupport.CODEX_DRIVER_KIND,
                    detail: "held",
                    reason: "codex_submission_held",
                  }),
                ),
              ),
            ),
        })
        .pipe(Effect.exit);
      assert.equal(parked.length, 1);
      assert.match(parked[0] ?? "", /^2099-05-19T/);
      assert.deepEqual(offeredBefore, [0]);
      // Only a refusal it can recognize lets the start service take back the offered history.
      assert.isTrue(Exit.isFailure(exit) && refusedBeforePrompt(Cause.squash(exit.cause)));
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          ServerSettings.layerTest(),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect("holds a busy turn start instead of retrying once Codex is paused", () =>
    Effect.gen(function* () {
      const settings = yield* ServerSettings.ServerSettingsService;
      const written = yield* Deferred.make<void>();
      let creditGates = 0;
      // The transcript ends at the busy refusal, so a resent turn/start has no reply.
      const session = yield* openReplaySession(
        makeCodexReplayTranscript({
          scenario: "turn-start-busy-paused",
          entries: [
            ...turnPreamble.slice(0, 6),
            requestWritten,
            {
              type: "emit_inbound",
              label: "busy",
              frame: { id: 3, error: { code: -32001, message: "Server busy" } },
            },
          ],
        }),
        awaitRequestWritten(written),
        undefined,
        true,
      );
      const threadId = ThreadId.make("thread-turn-start-busy-paused");
      const providerThread = yield* session.ensureThread(threadId);
      const outcome = yield* session.runtime
        .startTurn({
          ...makeCodexTestTurnInput({
            threadId,
            providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("turn-start-busy-paused-attempt"),
            text: "Hello",
          }),
          preparePrompt: () => Effect.succeed({ blocks: [], leadPrefix: "" }),
          beforeCodexSubmission: () =>
            Effect.gen(function* () {
              creditGates++;
              if ((yield* settings.getSettings.pipe(Effect.orDie)).codexPaused) {
                return yield* new ProviderAdapter.ProviderAdapterProtocolError({
                  driver: CodexAdapterSupport.CODEX_DRIVER_KIND,
                  detail: "Codex is paused.",
                });
              }
            }),
        })
        .pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(written);
      yield* session.runtime.events.pipe(
        Stream.filter(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.type === "system_notice" &&
            event.turnItem.title === "Waiting for Codex to confirm startup",
        ),
        Stream.runHead,
      );
      yield* settings.updateSettings({ codexPaused: true }).pipe(Effect.orDie);
      yield* TestClock.adjust("5 seconds");
      const exit = yield* Fiber.join(outcome);

      let error: unknown = Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined;
      while (Predicate.hasProperty(error, "cause") && !Predicate.hasProperty(error, "detail")) {
        error = error.cause;
      }
      assert.deepInclude(error, { detail: "Codex is paused." });
      // The first admission and the paused hold; no gate-free resend.
      assert.equal(creditGates, 2);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
          ServerSettings.layerTest(),
        ),
      ),
    ),
  );
}

export function runCodexBackgroundForkSuite({
  makeCodexReplayTranscript,
  makeCodexTestTurnInput,
  makeCodexReplayHarness,
  codexReplayPreamble,
  makeCodexReplayTurn,
  CODEX_TEST_RUNTIME_POLICY,
  withReplayRequestId,
  codexReplayThreadResult,
  CODEX_TEST_THREAD_TITLE,
  BG_NATIVE_THREAD,
  BG_NATIVE_TURN,
  BG_PROMPT,
  backgroundExecTranscript,
  backgroundTerminalLive,
}: Pick<
  CodexAdapterForkSuiteInput,
  | "makeCodexReplayTranscript"
  | "makeCodexTestTurnInput"
  | "makeCodexReplayHarness"
  | "codexReplayPreamble"
  | "makeCodexReplayTurn"
  | "CODEX_TEST_RUNTIME_POLICY"
  | "withReplayRequestId"
  | "codexReplayThreadResult"
  | "CODEX_TEST_THREAD_TITLE"
> & {
  BG_NATIVE_THREAD: string;
  BG_NATIVE_TURN: string;
  BG_PROMPT: string;
  backgroundExecTranscript: CodexReplay.CodexAppServerReplayTranscript;
  backgroundTerminalLive: (id: number) => ReplayEntry[];
}) {
  // Fork: unloading kills background terminals, so a router work-mark change waits for them.
  it.effect(
    "keeps a Codex thread with a running command loaded when only its work marks change",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const preamble = (nativeTurnId: string, prompt: string) =>
            codexReplayPreamble({ nativeThreadId: BG_NATIVE_THREAD, nativeTurnId, prompt });
          const initial = preamble(BG_NATIVE_TURN, BG_PROMPT);
          const entries = initial.slice(0, 3);
          let id = 2;
          const exchange = (method: string, params: unknown, result: unknown) => {
            entries.push(
              { type: "expect_outbound", label: method, frame: { id, method, params } },
              { type: "emit_inbound", label: method, frame: { id, result } },
            );
            id += 1;
          };
          const hubConfig = () =>
            exchange(
              "config/read",
              { cwd: CODEX_TEST_RUNTIME_POLICY.cwd, includeLayers: false },
              {
                config: {
                  model_provider: "fixture",
                  model_providers: { fixture: { base_url: "http://127.0.0.1:8899/v1" } },
                },
                origins: {},
              },
            );
          const promptTurn = (turnId: string, prompt: string) => {
            const [request, response, started] = preamble(turnId, prompt).slice(5);
            entries.push(
              withReplayRequestId(request!, id),
              withReplayRequestId(response!, id),
              started!,
            );
            id += 1;
          };
          const bgEntry = (label: string) => {
            const entry = backgroundExecTranscript.entries.find(
              (candidate) => "label" in candidate && candidate.label === label,
            );
            assert(entry?.type === "emit_inbound");
            return entry;
          };
          const marks = {
            "model_providers.fixture.http_headers.X-T3-Router-Delegate": "1",
            "model_providers.fixture.http_headers.X-T3-Router-Worker": "1",
          };
          const reload = (headers: Record<string, string>) => {
            exchange(
              "thread/unsubscribe",
              { threadId: BG_NATIVE_THREAD },
              { status: "unsubscribed" },
            );
            entries.push({
              type: "emit_inbound",
              label: "thread/closed",
              frame: { method: "thread/closed", params: { threadId: BG_NATIVE_THREAD } },
            });
            exchange(
              "thread/resume",
              {
                threadId: BG_NATIVE_THREAD,
                excludeTurns: true,
                modelProvider: "fixture",
                config: { ...CodexAdapterV2.CODEX_THREAD_CONFIG, ...headers },
              },
              codexReplayThreadResult({ nativeThreadId: BG_NATIVE_THREAD, forkedFromId: null }),
            );
          };
          const completeTurn = (turnId: string) =>
            entries.push({
              type: "emit_inbound",
              label: `${turnId} turn/completed`,
              frame: {
                method: "turn/completed",
                params: {
                  threadId: BG_NATIVE_THREAD,
                  turn: makeCodexReplayTurn({ id: turnId, status: "completed" }),
                },
              },
            });

          hubConfig();
          entries.push(withReplayRequestId(initial[3]!, id), withReplayRequestId(initial[4]!, id));
          id += 1;
          exchange(
            "thread/name/set",
            { threadId: BG_NATIVE_THREAD, name: CODEX_TEST_THREAD_TITLE },
            {},
          );
          // The delegated run loads the marks before any work runs.
          hubConfig();
          reload(marks);
          promptTurn(BG_NATIVE_TURN, BG_PROMPT);
          entries.push(
            bgEntry("item/started/command"),
            bgEntry("item/completed/root-answer"),
            bgEntry("turn/completed"),
            ...backgroundTerminalLive(id),
          );
          id += 1;
          // A coordinator's send drops Delegate, but the command still runs: no thread/unsubscribe.
          hubConfig();
          promptTurn("unmarked-turn", "Unmarked");
          completeTurn("unmarked-turn");
          entries.push({ ...bgEntry("item/completed/command-late"), afterMs: 0 });
          // Once the command ended, the next start applies the deferred key.
          hubConfig();
          reload({});
          promptTurn("reloaded-turn", "Reloaded");
          completeTurn("reloaded-turn");

          const requests: string[] = [];
          const harness = yield* makeCodexReplayHarness(
            {
              ...makeCodexReplayTranscript({ scenario: "codex-bg-mark-change", entries }),
              exactRequests: true,
            },
            undefined,
            (method) => Effect.sync(() => void requests.push(method)),
          );
          const makeTurn = (attempt: string, text: string) =>
            makeCodexTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: DateTime.makeUnsafe("2026-12-02T12:00:00Z"),
              attemptId: RunAttemptId.make(attempt),
              text,
            });
          const marked = makeTurn("marked", BG_PROMPT);
          yield* harness.runtime.startTurn({
            ...marked,
            runtimePolicy: { ...marked.runtimePolicy, routerDelegate: true, routerWorker: true },
          });
          yield* harness.awaitTerminal(1);
          yield* harness.runtime.startTurn(makeTurn("unmarked", "Unmarked"));
          yield* harness.awaitTerminal(2);
          const commandStatuses = () =>
            harness.events.flatMap((event) =>
              event.type === "turn_item.updated" && event.turnItem.type === "command_execution"
                ? [event.turnItem.status]
                : [],
            );
          yield* harness.until(() => commandStatuses().at(-1) === "completed");
          assert.deepEqual(
            requests.filter((method) => method === "thread/unsubscribe"),
            ["thread/unsubscribe"],
          );
          yield* harness.runtime.startTurn(makeTurn("reloaded", "Reloaded"));
          yield* harness.awaitTerminal(3);
          assert.deepEqual(
            requests.filter((method) => method === "thread/unsubscribe"),
            ["thread/unsubscribe", "thread/unsubscribe"],
          );
          assert.deepEqual(commandStatuses(), ["running", "completed"]);
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              ServerSettings.layerTest({
                usageLimitSources: {
                  [UsageLimitSourceId.make("fixture")]: {
                    kind: "cliproxy",
                    enabled: true,
                    url: "http://127.0.0.1:8899",
                    managementKey: "",
                  },
                },
              }),
              IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
              McpProviderSessions.layer,
              NodeServices.layer,
              NodeCrypto.layer,
            ),
          ),
        ),
      ),
  );

  // Fork: Codex reads model_auto_compact_token_limit only when it loads a thread (pinned 0.177.4
  // ignores it on a loaded thread's resume), so a change reloads the thread, but never while its
  // background command runs, because unloading kills it.
  it.effect("applies a native compact limit change by reloading only an idle Codex thread", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const preamble = (nativeTurnId: string, prompt: string) =>
          codexReplayPreamble({ nativeThreadId: BG_NATIVE_THREAD, nativeTurnId, prompt });
        const initial = preamble(BG_NATIVE_TURN, BG_PROMPT);
        const entries = initial.slice(0, 3);
        let id = 2;
        const exchange = (method: string, params: unknown, result: unknown) => {
          entries.push(
            { type: "expect_outbound", label: method, frame: { id, method, params } },
            { type: "emit_inbound", label: method, frame: { id, result } },
          );
          id += 1;
        };
        const workspaceConfig = () =>
          exchange(
            "config/read",
            { cwd: CODEX_TEST_RUNTIME_POLICY.cwd, includeLayers: false },
            { config: {}, origins: {} },
          );
        const promptTurn = (turnId: string, prompt: string) => {
          const [request, response, started] = preamble(turnId, prompt).slice(5);
          entries.push(
            withReplayRequestId(request!, id),
            withReplayRequestId(response!, id),
            started!,
          );
          id += 1;
        };
        const bgEntry = (label: string) => {
          const entry = backgroundExecTranscript.entries.find(
            (candidate) => "label" in candidate && candidate.label === label,
          );
          assert(entry?.type === "emit_inbound");
          return entry;
        };
        const reload = (config: Record<string, unknown>) => {
          exchange(
            "thread/unsubscribe",
            { threadId: BG_NATIVE_THREAD },
            { status: "unsubscribed" },
          );
          exchange(
            "thread/resume",
            {
              threadId: BG_NATIVE_THREAD,
              excludeTurns: true,
              config: { ...CodexAdapterV2.CODEX_THREAD_CONFIG, ...config },
            },
            codexReplayThreadResult({ nativeThreadId: BG_NATIVE_THREAD, forkedFromId: null }),
          );
        };
        const completeTurn = (turnId: string) =>
          entries.push({
            type: "emit_inbound",
            label: `${turnId} turn/completed`,
            frame: {
              method: "turn/completed",
              params: {
                threadId: BG_NATIVE_THREAD,
                turn: makeCodexReplayTurn({ id: turnId, status: "completed" }),
              },
            },
          });

        workspaceConfig();
        entries.push(withReplayRequestId(initial[3]!, id), withReplayRequestId(initial[4]!, id));
        id += 1;
        exchange(
          "thread/name/set",
          { threadId: BG_NATIVE_THREAD, name: CODEX_TEST_THREAD_TITLE },
          {},
        );
        // The thread loaded without a limit, so the first limited turn reloads it.
        workspaceConfig();
        reload({ model_auto_compact_token_limit: 300_000 });
        promptTurn(BG_NATIVE_TURN, BG_PROMPT);
        entries.push(
          bgEntry("item/started/command"),
          bgEntry("item/completed/root-answer"),
          bgEntry("turn/completed"),
          ...backgroundTerminalLive(id),
        );
        id += 1;
        // Clearing it while the command runs keeps the thread loaded.
        workspaceConfig();
        promptTurn("cleared-turn", "Cleared");
        completeTurn("cleared-turn");
        entries.push({ ...bgEntry("item/completed/command-late"), afterMs: 0 });
        // Once the command ended, the next start returns the thread to Codex's own limit.
        workspaceConfig();
        reload({});
        promptTurn("reloaded-turn", "Reloaded");
        completeTurn("reloaded-turn");

        const requests: string[] = [];
        const harness = yield* makeCodexReplayHarness(
          {
            ...makeCodexReplayTranscript({ scenario: "codex-native-compact-limit", entries }),
            exactRequests: true,
          },
          undefined,
          (method) => Effect.sync(() => void requests.push(method)),
        );
        const makeTurn = (attempt: string, text: string) =>
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: DateTime.makeUnsafe("2026-12-13T12:00:00Z"),
            attemptId: RunAttemptId.make(attempt),
            text,
          });
        const limited = makeTurn("limited", BG_PROMPT);
        yield* harness.runtime.startTurn({
          ...limited,
          runtimePolicy: { ...limited.runtimePolicy, compactionLimits: { provider: 300_000 } },
        });
        yield* harness.awaitTerminal(1);
        yield* harness.runtime.startTurn(makeTurn("cleared", "Cleared"));
        yield* harness.awaitTerminal(2);
        const commandStatuses = () =>
          harness.events.flatMap((event) =>
            event.type === "turn_item.updated" && event.turnItem.type === "command_execution"
              ? [event.turnItem.status]
              : [],
          );
        yield* harness.until(() => commandStatuses().at(-1) === "completed");
        assert.deepEqual(
          requests.filter((method) => method === "thread/unsubscribe"),
          ["thread/unsubscribe"],
        );
        yield* harness.runtime.startTurn(makeTurn("reloaded", "Reloaded"));
        yield* harness.awaitTerminal(3);
        assert.deepEqual(
          requests.filter((method) => method === "thread/unsubscribe"),
          ["thread/unsubscribe", "thread/unsubscribe"],
        );
        assert.deepEqual(commandStatuses(), ["running", "completed"]);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            ServerSettings.layerTest({}),
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
    ),
  );

  // Fork: without the config a reload cannot name the provider that carries the plan-only header.
  it.effect(
    "keeps the plan-only header when a compact limit changes while config is unreadable",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const preamble = (nativeTurnId: string, prompt: string) =>
            codexReplayPreamble({ nativeThreadId: BG_NATIVE_THREAD, nativeTurnId, prompt });
          const initial = preamble("first-turn", "First");
          const entries = initial.slice(0, 3);
          let id = 2;
          const exchange = (method: string, params: unknown, result: unknown) => {
            entries.push(
              { type: "expect_outbound", label: method, frame: { id, method, params } },
              { type: "emit_inbound", label: method, frame: { id, result } },
            );
            id += 1;
          };
          const readConfig = () =>
            exchange(
              "config/read",
              { cwd: CODEX_TEST_RUNTIME_POLICY.cwd, includeLayers: false },
              {
                config: {
                  model_provider: "fixture",
                  model_providers: { fixture: { base_url: "http://127.0.0.1:8899/v1" } },
                },
                origins: {},
              },
            );
          const reload = (limit: Record<string, unknown>, closes: boolean) => {
            exchange(
              "thread/unsubscribe",
              { threadId: BG_NATIVE_THREAD },
              { status: "unsubscribed" },
            );
            if (closes)
              entries.push({
                type: "emit_inbound",
                label: "thread/closed",
                frame: { method: "thread/closed", params: { threadId: BG_NATIVE_THREAD } },
              });
            exchange(
              "thread/resume",
              {
                threadId: BG_NATIVE_THREAD,
                excludeTurns: true,
                modelProvider: "fixture",
                config: {
                  ...CodexAdapterV2.CODEX_THREAD_CONFIG,
                  "model_providers.fixture.http_headers.X-T3-Plan-Only": "1",
                  ...limit,
                },
              },
              codexReplayThreadResult({ nativeThreadId: BG_NATIVE_THREAD, forkedFromId: null }),
            );
          };
          const runTurn = (turnId: string, prompt: string) => {
            const [request, response, started] = preamble(turnId, prompt).slice(5);
            entries.push(
              withReplayRequestId(request!, id),
              withReplayRequestId(response!, id),
              started!,
              {
                type: "emit_inbound",
                label: `${turnId} turn/completed`,
                frame: {
                  method: "turn/completed",
                  params: {
                    threadId: BG_NATIVE_THREAD,
                    turn: makeCodexReplayTurn({ id: turnId, status: "completed" }),
                  },
                },
              },
            );
            id += 1;
          };

          readConfig();
          entries.push(withReplayRequestId(initial[3]!, id), withReplayRequestId(initial[4]!, id));
          id += 1;
          exchange(
            "thread/name/set",
            { threadId: BG_NATIVE_THREAD, name: CODEX_TEST_THREAD_TITLE },
            {},
          );
          readConfig();
          reload({}, true);
          runTurn("first-turn", "First");
          // Admission could not read the config, so the new limit waits and the thread stays loaded.
          runTurn("unreadable-turn", "Unreadable");
          readConfig();
          reload({ model_auto_compact_token_limit: 300_000 }, false);
          runTurn("limited-turn", "Limited");

          const harness = yield* makeCodexReplayHarness({
            ...makeCodexReplayTranscript({ scenario: "codex-limit-unreadable-config", entries }),
            exactRequests: true,
          });
          const start = (
            text: string,
            policy: Partial<ProviderAdapter.ProviderAdapterRuntimePolicy>,
          ) => {
            const turn = makeCodexTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: DateTime.makeUnsafe("2026-12-24T12:00:00Z"),
              attemptId: RunAttemptId.make(text),
              text,
            });
            return harness.runtime.startTurn({
              ...turn,
              runtimePolicy: { ...turn.runtimePolicy, planUsageOnly: true, ...policy },
            });
          };
          const compactionLimits = { provider: 300_000 };
          yield* start("First", {});
          yield* harness.awaitTerminal(1);
          yield* start("Unreadable", { compactionLimits, codexAdmission: { nativeRoute: false } });
          yield* harness.awaitTerminal(2);
          yield* start("Limited", { compactionLimits });
          yield* harness.awaitTerminal(3);
          assert.deepEqual(
            harness.terminalEvents().map((event) => event.status),
            ["completed", "completed", "completed"],
          );
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              ServerSettings.layerTest(),
              IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
              McpProviderSessions.layer,
              NodeServices.layer,
              NodeCrypto.layer,
            ),
          ),
        ),
      ),
  );

  // Fork: pinned Codex 0.177.4 reports notLoaded within milliseconds of a limit reload's
  // thread/unsubscribe, the immediate resume succeeds, and no thread/closed follows (offline CLI
  // probe, Dec 13, 2026). A closing left pending by that reload made keepsLoadedHeaders treat the
  // loaded thread as unloading, so a later mark-only change unloaded it under a running command.
  it.effect("keeps a limit-reloaded Codex thread loaded for a later mark-only change", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const preamble = (nativeTurnId: string, prompt: string) =>
          codexReplayPreamble({ nativeThreadId: BG_NATIVE_THREAD, nativeTurnId, prompt });
        const initial = preamble(BG_NATIVE_TURN, BG_PROMPT);
        const entries = initial.slice(0, 3);
        let id = 2;
        const exchange = (method: string, params: unknown, result: unknown) => {
          entries.push(
            { type: "expect_outbound", label: method, frame: { id, method, params } },
            { type: "emit_inbound", label: method, frame: { id, result } },
          );
          id += 1;
        };
        const hubConfig = () =>
          exchange(
            "config/read",
            { cwd: CODEX_TEST_RUNTIME_POLICY.cwd, includeLayers: false },
            {
              config: {
                model_provider: "fixture",
                model_providers: { fixture: { base_url: "http://127.0.0.1:8899/v1" } },
              },
              origins: {},
            },
          );
        const promptTurn = (turnId: string, prompt: string) => {
          const [request, response, started] = preamble(turnId, prompt).slice(5);
          entries.push(
            withReplayRequestId(request!, id),
            withReplayRequestId(response!, id),
            started!,
          );
          id += 1;
        };
        const bgEntry = (label: string) => {
          const entry = backgroundExecTranscript.entries.find(
            (candidate) => "label" in candidate && candidate.label === label,
          );
          assert(entry?.type === "emit_inbound");
          return entry;
        };
        const completeTurn = (turnId: string) =>
          entries.push({
            type: "emit_inbound",
            label: `${turnId} turn/completed`,
            frame: {
              method: "turn/completed",
              params: {
                threadId: BG_NATIVE_THREAD,
                turn: makeCodexReplayTurn({ id: turnId, status: "completed" }),
              },
            },
          });

        hubConfig();
        entries.push(withReplayRequestId(initial[3]!, id), withReplayRequestId(initial[4]!, id));
        id += 1;
        exchange(
          "thread/name/set",
          { threadId: BG_NATIVE_THREAD, name: CODEX_TEST_THREAD_TITLE },
          {},
        );
        // The limit reload: unsubscribed, then resumed at once, with no thread/closed.
        hubConfig();
        exchange("thread/unsubscribe", { threadId: BG_NATIVE_THREAD }, { status: "unsubscribed" });
        exchange(
          "thread/resume",
          {
            threadId: BG_NATIVE_THREAD,
            excludeTurns: true,
            modelProvider: "fixture",
            config: {
              ...CodexAdapterV2.CODEX_THREAD_CONFIG,
              model_auto_compact_token_limit: 300_000,
            },
          },
          codexReplayThreadResult({ nativeThreadId: BG_NATIVE_THREAD, forkedFromId: null }),
        );
        promptTurn(BG_NATIVE_TURN, BG_PROMPT);
        entries.push(
          bgEntry("item/started/command"),
          bgEntry("item/completed/root-answer"),
          bgEntry("turn/completed"),
          ...backgroundTerminalLive(id),
        );
        id += 1;
        // Router marks change while the command runs: the thread stays loaded.
        hubConfig();
        promptTurn("marked-turn", "Marked");
        completeTurn("marked-turn");
        entries.push({ ...bgEntry("item/completed/command-late"), afterMs: 0 });

        const requests: string[] = [];
        const harness = yield* makeCodexReplayHarness(
          {
            ...makeCodexReplayTranscript({ scenario: "codex-limit-then-marks", entries }),
            exactRequests: true,
          },
          undefined,
          (method) => Effect.sync(() => void requests.push(method)),
        );
        const makeTurn = (attempt: string, text: string) =>
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: DateTime.makeUnsafe("2026-12-13T12:00:00Z"),
            attemptId: RunAttemptId.make(attempt),
            text,
          });
        const limited = makeTurn("limited", BG_PROMPT);
        yield* harness.runtime.startTurn({
          ...limited,
          runtimePolicy: { ...limited.runtimePolicy, compactionLimits: { provider: 300_000 } },
        });
        yield* harness.awaitTerminal(1);
        const marked = makeTurn("marked", "Marked");
        yield* harness.runtime.startTurn({
          ...marked,
          runtimePolicy: {
            ...marked.runtimePolicy,
            compactionLimits: { provider: 300_000 },
            routerDelegate: true,
            routerWorker: true,
          },
        });
        yield* harness.awaitTerminal(2);
        const commandStatuses = () =>
          harness.events.flatMap((event) =>
            event.type === "turn_item.updated" && event.turnItem.type === "command_execution"
              ? [event.turnItem.status]
              : [],
          );
        yield* harness.until(() => commandStatuses().at(-1) === "completed");
        assert.deepEqual(
          requests.filter((method) => method === "thread/unsubscribe"),
          ["thread/unsubscribe"],
        );
        assert.deepEqual(commandStatuses(), ["running", "completed"]);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            ServerSettings.layerTest({
              usageLimitSources: {
                [UsageLimitSourceId.make("fixture")]: {
                  kind: "cliproxy",
                  enabled: true,
                  url: "http://127.0.0.1:8899",
                  managementKey: "",
                },
              },
            }),
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
    ),
  );
}

export function runCodexGoalsForkSuite({
  makeCodexReplayTranscript,
  makeCodexTestTurnInput,
  makeCodexReplayHarness,
  codexReplayPreamble,
  makeCodexReplayTurn,
  CODEX_TEST_RUNTIME_POLICY,
  CODEX_TEST_MODEL_SELECTION,
  request,
  notification,
  codexGoal,
  nativeThreadId,
  sessionStart,
}: Pick<
  CodexAdapterForkSuiteInput,
  | "makeCodexReplayTranscript"
  | "makeCodexTestTurnInput"
  | "makeCodexReplayHarness"
  | "codexReplayPreamble"
  | "makeCodexReplayTurn"
  | "CODEX_TEST_RUNTIME_POLICY"
  | "CODEX_TEST_MODEL_SELECTION"
> & {
  request: (id: number, method: string, params: unknown, result: unknown) => ReplayEntry[];
  notification: (label: string, method: string, params: unknown) => ReplayEntry;
  codexGoal: (status: string, tokensUsed: number) => Record<string, unknown>;
  nativeThreadId: string;
  sessionStart: readonly ReplayEntry[];
}) {
  // A session restart stops without requestRuntimeRestart and still completes.
  it.effect.each([true, false])(
    "does not schedule a capacity retry while Stop resolves its target (runtime restart %s)",
    (requestRuntimeRestart) =>
      Effect.gen(function* () {
        const nativeTurnId = `capacity-completes-during-stop-${requestRuntimeRestart}`;
        const prompt = "Keep going";
        const outcome = yield* Deferred.make<string>();
        const starts: string[] = [];
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({
            scenario: nativeTurnId,
            entries: [
              ...codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt }),
              notification("goal active", "thread/goal/updated", {
                threadId: nativeThreadId,
                turnId: nativeTurnId,
                goal: codexGoal("active", 10),
              }),
              // Codex 0.171's native capacity notice on the first turn, before it gives up.
              notification("native capacity notice", "error", {
                threadId: nativeThreadId,
                turnId: nativeTurnId,
                willRetry: true,
                error: {
                  message: "Reconnecting... 1/5",
                  codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
                  additionalDetails: "Selected model is at capacity. Please try a different model.",
                },
              }),
              {
                type: "expect_outbound",
                frame: {
                  id: 4,
                  method: "thread/goal/set",
                  params: { threadId: nativeThreadId, status: "paused" },
                },
              },
              notification("capacity failure", "turn/completed", {
                threadId: nativeThreadId,
                turn: {
                  ...makeCodexReplayTurn({ id: nativeTurnId, status: "failed" }),
                  error: { message: "At capacity", codexErrorInfo: "serverOverloaded" },
                },
              }),
              {
                type: "emit_inbound",
                afterMs: 1_000,
                frame: { id: 4, result: { goal: codexGoal("paused", 10) } },
              },
            ],
          }),
          (event) => {
            if (event.type === "turn.terminal") {
              return Deferred.succeed(outcome, event.status);
            }
            return event.type === "turn_item.updated" &&
              event.turnItem.type === "error" &&
              event.turnItem.status === "running" &&
              event.turnItem.retry?.retryDelayMs != null
              ? Deferred.succeed(outcome, "retry")
              : Effect.void;
          },
          (method) =>
            Effect.sync(() => {
              if (method === "turn/start") starts.push(method);
            }),
        );
        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make(nativeTurnId),
            text: prompt,
          }),
        );
        yield* harness.until(() =>
          harness.events.some(
            (event) =>
              event.type === "provider_thread.updated" &&
              event.providerThread.goal?.status === "active",
          ),
        );
        const stopping = yield* harness.runtime
          .interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: (yield* IdAllocator.IdAllocatorV2).derive.providerTurn({
              driver: CodexAdapterSupport.CODEX_DRIVER_KIND,
              nativeTurnId,
            }),
            ...(requestRuntimeRestart ? { requestRuntimeRestart } : {}),
          })
          .pipe(Effect.forkScoped);
        assert.equal(yield* Deferred.await(outcome), "interrupted");
        yield* TestClock.adjust("1 second");
        yield* Fiber.join(stopping);
        yield* TestClock.adjust("1 minute");
        assert.lengthOf(starts, 1);
        const retryRows = harness.events.flatMap((event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.type === "error" &&
          event.turnItem.retry !== undefined
            ? [event.turnItem]
            : [],
        );
        assert.isNotEmpty(retryRows);
        // The first turn's "Retrying provider" row must not stay running after Stop.
        assert.notEqual(retryRows.at(-1)?.status, "running");
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            ServerSettings.layerTest(),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
  );

  it.effect("interrupts a paused goal follow-up before the pause is acknowledged", () =>
    Effect.gen(function* () {
      const settings = yield* ServerSettings.ServerSettingsService;
      const prompt = "Keep going";
      const [pause, pauseAck] = request(
        4,
        "thread/goal/set",
        { threadId: nativeThreadId, status: "paused" },
        { goal: codexGoal("paused", 10) },
      );
      const transcript = makeCodexReplayTranscript({
        scenario: "paused-held-goal",
        entries: [
          ...codexReplayPreamble({ nativeThreadId, nativeTurnId: "goal-turn-a", prompt }),
          notification("goal active", "thread/goal/updated", {
            threadId: nativeThreadId,
            turnId: "goal-turn-a",
            goal: codexGoal("active", 10),
          }),
          notification("first turn done", "turn/completed", {
            threadId: nativeThreadId,
            turn: makeCodexReplayTurn({ id: "goal-turn-a", status: "completed" }),
          }),
          notification("late follow-up", "turn/started", {
            threadId: nativeThreadId,
            turn: makeCodexReplayTurn({ id: "goal-turn-b", status: "inProgress" }),
          }),
          pause!,
          ...request(5, "turn/interrupt", { threadId: nativeThreadId, turnId: "goal-turn-b" }, {}),
          pauseAck!,
        ],
      });
      const harness = yield* makeCodexReplayHarness(
        transcript,
        undefined,
        undefined,
        undefined,
        undefined,
        undefined,
        (entry) =>
          entry.label === "late follow-up"
            ? settings.updateSettings({ codexPaused: true }).pipe(Effect.orDie, Effect.asVoid)
            : Effect.void,
      );
      yield* harness.runtime.startTurn(
        makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("paused-held-goal"),
          text: prompt,
        }),
      );
      yield* harness.firstTerminal;
      assert.deepEqual(
        harness.terminalEvents().map((event) => event.status),
        ["completed"],
      );
      assert.isFalse(
        harness.events.some(
          (event) =>
            event.type === "provider_turn.updated" &&
            event.providerTurn.nativeTurnRef?.nativeId === "goal-turn-b",
        ),
      );
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
          ServerSettings.layerTest(),
        ),
      ),
    ),
  );

  it.effect("pauses a goal before resume and interrupts late turns before the pause response", () =>
    Effect.gen(function* () {
      const [pauseRequest, pauseResponse] = request(
        7,
        "thread/goal/set",
        { threadId: nativeThreadId, status: "paused" },
        { goal: codexGoal("paused", 10) },
      );
      const lateTurn = "late-goal-turn";
      const transcript = makeCodexReplayTranscript({
        scenario: "globally-paused-goal-resume",
        entries: [
          ...sessionStart,
          ...request(
            3,
            "config/read",
            { cwd: "/workspace", includeLayers: false },
            { config: {}, origins: {} },
          ),
          ...request(
            4,
            "thread/goal/get",
            { threadId: nativeThreadId },
            { goal: codexGoal("active", 10) },
          ),
          ...request(
            5,
            "thread/goal/set",
            { threadId: nativeThreadId, status: "paused" },
            { goal: codexGoal("paused", 10) },
          ),
          ...request(
            6,
            "thread/resume",
            {
              threadId: nativeThreadId,
              excludeTurns: true,
              config: CodexAdapterV2.CODEX_THREAD_CONFIG,
            },
            { thread: { id: nativeThreadId, updatedAt: 1782622450 } },
          ),
          notification("late continuation", "turn/started", {
            threadId: nativeThreadId,
            turn: makeCodexReplayTurn({ id: lateTurn, status: "inProgress" }),
          }),
          pauseRequest!,
          ...request(8, "turn/interrupt", { threadId: nativeThreadId, turnId: lateTurn }, {}),
          pauseResponse!,
        ],
      });
      const interruptSent = yield* Deferred.make<void>();
      const harness = yield* makeCodexReplayHarness(transcript, undefined, (method) =>
        method === "turn/interrupt"
          ? Deferred.succeed(interruptSent, undefined).pipe(Effect.asVoid)
          : Effect.void,
      );
      yield* harness.runtime.resumeThread({
        providerThread: harness.providerThread,
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
      });
      yield* Deferred.await(interruptSent);
      assert.isFalse(harness.events.some((event) => event.type === "provider_turn.updated"));
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
          ServerSettings.layerTest({ codexPaused: true }),
        ),
      ),
    ),
  );
}

export function runCodexCancellationForkSuite(
  openCodexHarness: OpenCodexHarness,
  layerAdapterTest: CodexAdapterTestLayer,
) {
  describe("CodexAdapterV2 fork cancellation and retries", () => {
    it.effect("blocks only agent forks at the native boundary when low state is unavailable", () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const home = yield* fs.makeTempDirectoryScoped({ prefix: "codex-low-" });
        const { harness, thread, controller } = yield* openCodexHarness({}).pipe(
          Effect.provideService(HostProcess.HomeDirectory, home),
          Effect.provideService(HostProcess.Environment, { T3_PROVIDER_LOW_V2: "1" }),
        );
        const fork = (agentInitiated: boolean) =>
          harness.session.forkThread({
            sourceProviderThread: thread.currentProviderThread(),
            targetThreadId: ThreadId.make(agentInitiated ? "agent-fork" : "user-fork"),
            agentInitiated,
          });
        const requests = () => controller.requests().filter((r) => r.method === "thread/fork");
        const failure = yield* Effect.flip(fork(true));
        assert.equal(failure._tag, "ProviderAdapterForkThreadError");
        assert.lengthOf(requests(), 0);
        yield* fork(false);
        assert.lengthOf(requests(), 1);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
    );

    it.effect.each([
      { when: "before", status: "completed" },
      { when: "during", status: "completed" },
      { when: "during", status: "interrupted" },
      { when: "during", status: "failed" },
    ] as const)(
      "an awaited command finishing $when the final answer wakes only on success ($status)",
      ({ when, status }) =>
        Effect.gen(function* () {
          const started = yield* Deferred.make<{ threadId: string; turnId: string }>();
          const { thread, controller, harness, continuationRequests } = yield* openCodexHarness({
            client: {
              onTurnStart: ({ threadId, turnId }) =>
                Deferred.succeed(started, { threadId, turnId }).pipe(Effect.asVoid),
            },
          });
          const turn = yield* thread.startTurn("Wait for the check.");
          const ids = yield* Deferred.await(started);
          const command = { ...ids, id: "check", command: "check", processId: "4242" };
          yield* controller.emitCommand({ ...command, status: "inProgress" });
          yield* harness.awaitEventOf(
            "turn_item.updated",
            (e) => e.turnItem.type === "command_execution",
          );
          const marked = yield* harness.session.awaitBackgroundTasks!({
            providerThread: thread.currentProviderThread(),
            taskIds: ["4242"],
            awaited: true,
          });
          assert.deepEqual(marked.matched, ["4242"]);
          const item = { type: "agentMessage", id: "answer", phase: "final_answer", text: "" };
          const startAnswer = controller.emitItem({ ...ids, phase: "started", item });
          if (when === "during") yield* startAnswer;
          yield* controller.emitCommand({ ...command, status: "completed" });
          if (when === "before") yield* startAnswer;
          yield* controller.emitItem({
            ...ids,
            phase: "completed",
            item: { ...item, text: "Waiting for the check." },
          });
          assert.lengthOf(continuationRequests, 0);
          yield* controller.completeTurn({ ...ids, status });
          yield* turn.awaitTerminal();
          assert.lengthOf(continuationRequests, status === "completed" ? 1 : 0);
        }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
    );

    it.effect("clears just the acknowledged completion and wakes once per other command", () =>
      Effect.gen(function* () {
        const started = yield* Deferred.make<{ threadId: string; turnId: string }>();
        const { thread, controller, harness, continuationRequests } = yield* openCodexHarness({
          client: {
            onTurnStart: ({ threadId, turnId }) =>
              Deferred.succeed(started, { threadId, turnId }).pipe(Effect.asVoid),
          },
        });
        const turn = yield* thread.startTurn("Wait for the checks.");
        const ids = yield* Deferred.await(started);
        const commands = ["one", "two", "three"].map((id, index) => ({
          ...ids,
          id,
          command: id,
          processId: String(100 + index),
        }));
        for (const command of commands) {
          yield* controller.emitCommand({ ...command, status: "inProgress" });
        }
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) => e.turnItem.type === "command_execution" && e.turnItem.input === "three",
        );
        const providerThread = thread.currentProviderThread();
        const marked = yield* harness.session.awaitBackgroundTasks!({
          providerThread,
          taskIds: ["100", "101", "102"],
          awaited: true,
        });
        assert.lengthOf(marked.matched, 3);
        for (const command of commands) {
          yield* controller.emitCommand({ ...command, status: "completed" });
        }
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) =>
            e.turnItem.type === "command_execution" &&
            e.turnItem.input === "three" &&
            e.turnItem.status === "completed",
        );
        const cleared = yield* harness.session.awaitBackgroundTasks!({
          providerThread,
          taskIds: ["101"],
          awaited: false,
        });
        assert.deepEqual(cleared.matched, ["101"]);
        assert.isEmpty(continuationRequests);
        yield* controller.completeTurn({ ...ids, status: "completed" });
        yield* turn.awaitTerminal();
        assert.deepEqual(
          continuationRequests.map((request) => request.detail),
          [
            "Background command completed (exit 0): one",
            "Background command completed (exit 0): three",
          ],
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
    );

    it.effect("reloads MCP once for closed transports and ignores other tool errors", () =>
      Effect.gen(function* () {
        const started = yield* Deferred.make<{ threadId: string; turnId: string }>();
        let firstReload = true;
        const { thread, controller } = yield* openCodexHarness({
          scenario: "mcp-transport-closed",
          client: {
            onRequest: (method, _params, _controller, fallback) => {
              if (method !== "config/mcpServer/reload" || !firstReload) return fallback();
              firstReload = false;
              return Effect.sleep("31 seconds").pipe(Effect.as({}));
            },
            onTurnStart: ({ threadId, turnId }) =>
              Deferred.succeed(started, { threadId, turnId }).pipe(Effect.asVoid),
          },
        });
        const turn = yield* thread.startTurn("Probe the fixture.");
        const ids = yield* Deferred.await(started);
        const fail = (id: string, message = "Caused by:\n    Transport closed") =>
          controller.emitItem({
            phase: "completed",
            ...ids,
            item: {
              type: "mcpToolCall",
              id,
              server: "fixture",
              tool: "probe",
              arguments: {},
              status: "failed",
              error: { message },
            },
          });
        const reloads = () =>
          controller.requests().filter((r) => r.method === "config/mcpServer/reload");
        yield* fail("ordinary", "Invalid arguments");
        assert.lengthOf(reloads(), 0);
        yield* fail("closed");
        yield* TestClock.adjust("30 seconds");
        yield* fail("still-reloading");
        assert.lengthOf(reloads(), 1);
        yield* TestClock.adjust("1 second");
        yield* fail("closed-again");
        yield* fail("burst");
        assert.lengthOf(reloads(), 2);
        yield* controller.completeTurn({ ...ids, status: "completed" });
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
    );

    it.effect("interrupts the accepted native turn when Stop abandons its start", () =>
      Effect.gen(function* () {
        const accepted = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const interrupted = yield* Deferred.make<void>();
        const { thread, controller, nativeThreadId, hasPendingBackgroundWork } =
          yield* openCodexHarness({
            scenario: "cancelled-accepted-start",
            client: {
              onRequest: (method, _params, _ctrl, fallback) => {
                if (method === "turn/start") {
                  return Deferred.succeed(accepted, undefined).pipe(
                    Effect.andThen(Deferred.await(release)),
                    Effect.andThen(
                      Effect.succeed({
                        turn: {
                          id: "cancelled-start-turn",
                          items: [],
                          itemsView: "notLoaded",
                          status: "inProgress",
                          error: null,
                          startedAt: 1_782_622_440,
                          completedAt: null,
                          durationMs: null,
                        },
                      }),
                    ),
                  );
                }
                return fallback();
              },
              onTurnInterrupt: ({ threadId, turnId, controller }) =>
                controller
                  .completeTurn({ threadId, turnId, status: "interrupted" })
                  .pipe(Effect.andThen(Deferred.succeed(interrupted, undefined))),
            },
          });
        const starting = yield* thread.startTurn("Run a command.").pipe(Effect.forkScoped);
        yield* Deferred.await(accepted);
        yield* Fiber.interrupt(starting);
        yield* Deferred.succeed(release, undefined);
        yield* controller.emitTurnStarted({
          threadId: nativeThreadId(),
          turnId: "cancelled-start-turn",
        });
        // The abandoned caller never owns a public turn. The adapter stops it directly.
        yield* Deferred.await(interrupted);
        assert.deepEqual(
          controller
            .requests()
            .filter((r) => r.method === "turn/interrupt")
            .map((r) => r.params),
          [{ threadId: nativeThreadId(), turnId: "cancelled-start-turn" }],
        );
        assert.isFalse(yield* hasPendingBackgroundWork);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
    );

    it.effect("stops a stalled 429 and honors a confirmed quota reset on retry", () =>
      Effect.gen(function* () {
        const details = "You’ve hit your usage limit. Try again at Nov 11th, 2033 3:37 PM.";
        const nextNotice = yield* Deferred.make<void>();
        let attempts = 0;
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: "retry-stall-quota-message",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                if (++attempts > 1) {
                  yield* controller.completeTurn({
                    threadId,
                    turnId,
                    status: "failed",
                    error: { message: details, codexErrorInfo: "usageLimitExceeded" },
                  });
                  return;
                }
                const notice = (attempt: number) =>
                  controller.emitError({
                    threadId,
                    turnId,
                    willRetry: true,
                    message: `Reconnecting... ${attempt}/5`,
                    additionalDetails: details,
                    codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: 429 } },
                  });
                yield* notice(1);
                yield* Deferred.await(nextNotice);
                yield* notice(2);
              }),
            onTurnInterrupt: ({ threadId, turnId, controller }) =>
              controller.completeTurn({ threadId, turnId, status: "interrupted" }),
          },
        });
        const turn = yield* thread.startTurn("Continue.");
        yield* harness.awaitEventOf("turn_item.updated", (e) => e.turnItem.type === "error");
        yield* TestClock.adjust("5 minutes");
        yield* Deferred.succeed(nextNotice, undefined);
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) => e.turnItem.type === "error" && e.turnItem.retry?.attempt === 2,
        );
        const interrupts = () => controller.requests().filter((r) => r.method === "turn/interrupt");
        yield* TestClock.adjust("4 minutes");
        assert.isEmpty(interrupts());
        yield* TestClock.adjust("1 minute");
        assert.lengthOf(interrupts(), 1);
        assert.isEmpty(harness.terminals());
        // A transport 429 alone never starts a quota hold in the fork.
        const retry = harness.turnItems().findLast((item) => item.type === "error");
        assert.equal(retry?.failure.message, details);
        assert.equal(retry?.failure.class, "transport_error");
        yield* TestClock.adjust("10 seconds");
        assert.equal(attempts, 2);
        const terminal = yield* turn.awaitTerminal();
        assert.equal(terminal.status, "failed");
        if (terminal.status !== "failed") return;
        assert.equal(terminal.failure.class, "usage_limit");
        assert.equal(
          terminal.failure.resetAt,
          DateTime.formatIso(
            DateTime.makeZonedUnsafe(
              { year: 2033, month: 11, day: 11, hour: 15, minute: 38 },
              { timeZone: DateTime.zoneMakeLocal(), adjustForTimeZone: true },
            ),
          ),
        );
        assert.equal(terminal.threadDisposition, "reusable");
        assert.isFalse(controller.requests().some((r) => r.method === "account/rateLimits/read"));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
    );

    it.effect.each([
      { read: "fails", resetAt: null },
      { read: "answers", resetAt: "2033-05-19T07:20:00.000Z" },
    ] as const)(
      "parks a refused direct start without an already passed reset when the usage read $read",
      ({ read, resetAt }) =>
        Effect.gen(function* () {
          yield* TestClock.setTime(2_000_000_000_000);
          const limits = (resetsAt: number) => ({
            limitId: "codex",
            primary: { usedPercent: 100, resetsAt, windowDurationMins: 300 },
          });
          let starts = 0;
          const { harness, thread, controller } = yield* openCodexHarness({
            scenario: `refused-start-expired-window-${read}`,
            runtimePolicy: { codexAdmission: { nativeRoute: true, config: {} } },
            client: {
              onRequest: (method, _params, _ctrl, fallback) => {
                if (method === "turn/start" && ++starts > 1) {
                  return Effect.fail(
                    codexRpcError(method, -32000, "You've hit your usage limit.", {
                      codexErrorInfo: "usageLimitExceeded",
                    }),
                  );
                }
                if (method !== "account/rateLimits/read") return fallback();
                return read === "fails"
                  ? Effect.fail(codexRpcError(method, -32600, "Not signed in."))
                  : Effect.succeed({ rateLimits: limits(2_000_100_000) });
              },
            },
          });
          const { turn } = yield* thread.turn("Continue.");
          yield* controller.emitNotification("account/rateLimits/updated", {
            rateLimits: limits(1_999_999_000),
          });
          const parked: Array<string | null> = [];
          const exit = yield* Effect.exit(
            harness.session.startTurn({
              ...turn.input,
              providerThread: thread.currentProviderThread(),
              attemptId: RunAttemptId.make(`refused-start-${read}`),
              runOrdinal: 2,
              providerTurnOrdinal: 2,
              parkCodexSubmission: ({ resetAt }) =>
                Effect.sync(() => {
                  parked.push(resetAt);
                }),
            }),
          );
          assert.deepEqual(parked, [resetAt]);
          // The run service did not park it, so the failure itself carries the limit.
          if (!Exit.isFailure(exit)) return assert.fail("Expected the start to fail");
          const error = Cause.squash(exit.cause);
          assert.deepEqual(refusedUsageLimit(error), { resetAt, directLogin: true });
          assert.isTrue(refusedBeforePrompt(error));
        }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
    );

    it.effect.each([
      { route: "direct", loadedPlanOnly: false, action: "turn" },
      { route: "direct", loadedPlanOnly: true, action: "turn" },
      { route: "direct", loadedPlanOnly: true, action: "compact" },
      { route: "router", loadedPlanOnly: false, action: "turn" },
      { route: "router", loadedPlanOnly: true, action: "turn" },
    ] as const)(
      "never sends plan-only work it could not route: $route $action, loaded plan-only $loadedPlanOnly",
      ({ route, loadedPlanOnly, action }) =>
        Effect.gen(function* () {
          const { thread, controller } = yield* openCodexHarness({
            scenario: `unreadable-route-${route}-${loadedPlanOnly}-${action}`,
            runtimePolicy: { planUsageOnly: loadedPlanOnly },
            client: {
              onRequest: (method, _params, _ctrl, fallback) =>
                method === "config/read" && route === "router"
                  ? Effect.succeed({
                      config: {
                        model_provider: "hub",
                        model_providers: { hub: { base_url: "https://hub.test/v1" } },
                      },
                      origins: {},
                    })
                  : fallback(),
            },
          });
          // The config read before the start failed, so nothing says where the request goes.
          const runtimePolicy = { planUsageOnly: true, codexAdmission: { nativeRoute: false } };
          const outcome = yield* Effect.exit(
            action === "turn"
              ? thread.startTurn("Continue.", { runtimePolicy })
              : thread.compact(undefined, { runtimePolicy }),
          );
          const sent = controller
            .requests()
            .some((r) => r.method === "turn/start" || r.method === "thread/compact/start");
          // Only a thread already loaded with the router's plan-only header stays plan-only.
          if (route === "router" && loadedPlanOnly) {
            assert.isTrue(sent);
            return;
          }
          assert.isFalse(sent);
          if (!Exit.isFailure(outcome)) return assert.fail("Expected the start to fail");
          assert.include(Cause.pretty(outcome.cause), "Could not read the Codex workspace config.");
        }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
    );

    it.effect("retries a late interrupt after Codex recorded the prompt", () =>
      Effect.gen(function* () {
        const error = {
          message:
            '{"type":"error","status":400,"error":{"message":"no active upstream websocket for response.interrupt","type":"invalid_request_error"}}',
          codexErrorInfo: "other",
        };
        let attempts = 0;
        const { harness, thread } = yield* openCodexHarness({
          scenario: "capacity-late-interrupt",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                if (++attempts > 1) {
                  yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                  return;
                }
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    type: "userMessage",
                    id: turnId,
                    content: [{ type: "text", text: "Continue.", text_elements: [] }],
                  },
                });
                yield* controller.emitError({ threadId, turnId, willRetry: false, ...error });
                yield* controller.completeTurn({ threadId, turnId, status: "failed", error });
              }),
          },
        });
        const turn = yield* thread.startTurn("Continue.");
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) =>
            e.turnItem.type === "error" &&
            e.turnItem.status === "running" &&
            e.turnItem.retry?.attempt === 1,
        );
        assert.isEmpty(harness.terminals());
        yield* TestClock.adjust("5 seconds");
        assert.equal(attempts, 1);
        yield* TestClock.adjust("5 seconds");
        assert.equal(attempts, 2);
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        assert.lengthOf(
          new Set(
            harness
              .turnItems()
              .filter((i) => i.type === "error")
              .map((i) => i.id),
          ),
          1,
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
    );
  });
}
