import type { ResolvedMcpServer } from "@t3tools/contracts/agentTools";
import * as Redacted from "effect/Redacted";
import { agentTools } from "../../mcp/resolveAgentTools.ts";
import * as ClaudeSdk from "@anthropic-ai/claude-agent-sdk";
import type { SDKMessage, SDKResultMessage, SDKUserMessage } from "@anthropic-ai/claude-agent-sdk";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  ChatAttachmentId,
  ChatFileAttachment,
  ChatImageAttachment,
} from "@t3tools/contracts/chatAttachment";
import { ClaudeSettings } from "@t3tools/contracts/settings";
import {
  EnvironmentId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  type OrchestrationV2AppThread,
  OrchestrationV2ProviderThread,
} from "@t3tools/contracts/orchestrationV2";
import {
  ProviderInstanceId,
  type ResolvedProviderInstanceEnvironment,
} from "@t3tools/contracts/providerInstance";
import type { CompactionLimit } from "@t3tools/contracts/compactionLimits.fork";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as TestClock from "effect/testing/TestClock";

import { attachmentRelativePath } from "../../attachmentStore.ts";
import * as ServerConfig from "../../config.ts";
import { type ClaudeModelCatalog } from "../../provider/ClaudeModelCatalog.ts";
import { refusedBeforePrompt } from "../ProviderPromptRefusal.fork.ts";
import * as ClaudeAdapterV2 from "./ClaudeAdapter.ts";
import { formatCompactionReminder } from "./compactionReminder.fork.ts";
import * as Clock from "effect/Clock";
import { ServerSettingsService } from "../../serverSettings.ts";
import type { SDKRateLimitInfo } from "@anthropic-ai/claude-agent-sdk";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as Duration from "effect/Duration";
import type * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Option from "effect/Option";
import * as Random from "effect/Random";

import * as ClaudeKeepWarm from "../../provider/ClaudeKeepWarm.fork.ts";

type HarnessServices =
  | ChildProcessSpawner.ChildProcessSpawner
  | FileSystem.FileSystem
  | IdAllocator.IdAllocatorV2
  | McpProviderSessions.McpProviderSessions
  | Path.Path
  | Scope.Scope
  | SecureRandom.SecureRandom;
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
type Terminal = Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }>;

interface WakeHarness {
  readonly runtimeRequestReceipts: Queue.Queue<
    Extract<ProviderAdapter.ProviderAdapterEvent, { type: "runtime_request.updated" }>
  >;
  readonly adapter: Pick<ProviderAdapter.ProviderAdapter["Service"], "openSession">;
  readonly attachmentsDir: string;
  readonly runtime: ProviderAdapter.ProviderAdapterSessionRuntime;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly threadId: ThreadId;
  readonly sdkMessages: Queue.Queue<SDKMessage>;
  readonly processQueues: ReadonlyArray<Queue.Queue<SDKMessage>>;
  readonly offerAndWait: (message: SDKMessage) => Effect.Effect<void>;
  readonly offeredMessages: ReadonlyArray<SDKUserMessage>;
  readonly promptUuid: (index: number) => NonNullable<SDKUserMessage["uuid"]>;
  readonly continuationRequests: ReadonlyArray<ProviderContinuationRequests.ProviderContinuationRequest>;
  readonly events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>;
  readonly terminalReceipts: Queue.Queue<Terminal>;
  readonly systemNoticeReceipts: Queue.Queue<
    Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn_item.updated" }>
  >;
  readonly getOpenedOptions: () => ClaudeAdapterV2.ClaudeAgentSdkQueryOptions | undefined;
  readonly terminalEvents: () => ReadonlyArray<Terminal>;
  readonly hasPendingBackgroundWork: Effect.Effect<boolean>;
  readonly until: (predicate: () => boolean) => Effect.Effect<void>;
  readonly awaitTerminal: (count: number) => Effect.Effect<void>;
  readonly awaitContinuation: (count: number) => Effect.Effect<void>;
}

export interface ClaudeAdapterForkSuiteInput<HarnessError, CaptureError> {
  readonly usageStreamFrame: (event: unknown) => SDKMessage;
  readonly zeroUsage: {
    input_tokens: number;
    output_tokens: number;
    cache_creation_input_tokens: number;
    cache_read_input_tokens: number;
  };
  readonly deployQuestion: {
    questions: readonly {
      header: string;
      question: string;
      options: readonly { label: string; description: string }[];
      multiSelect: boolean;
    }[];
  };
  readonly CLAUDE_TEST_RUNTIME_POLICY: ProviderAdapter.ProviderAdapterRuntimePolicy;
  readonly offerApiRetry: (harness: WakeHarness, uuid: string) => Effect.Effect<void>;
  readonly makeSubagentNotificationFrame: (input: {
    taskId: string;
    toolUseId: string;
    summary: string;
    uuid: string;
  }) => SDKMessage;
  readonly makeWakeHarnessWithOptions: (options?: {
    readonly offer?: (
      message: SDKUserMessage,
    ) => Effect.Effect<void, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>;
    readonly forkSession?: ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerShape["forkSession"];
    readonly endFirstProcess?: Effect.Effect<void>;
    readonly close?: (sdkMessages: Queue.Queue<SDKMessage>) => Effect.Effect<void>;
    readonly interrupt?: Effect.Effect<void, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>;
    readonly environment?: NodeJS.ProcessEnv;
    readonly settings?: ClaudeSettings;
    readonly lostStdioRoute?: () => boolean;
    readonly freshQueueOnReopen?: boolean;
    readonly allocateSessionId?: Effect.Effect<string>;
    readonly claimAgentMessages?: ProviderContinuationRequests.ClaimAgentMessages;
    readonly queryFailure?: Effect.Effect<never, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>;
    readonly reopenFailure?: Effect.Effect<void, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>;
    readonly offerFailure?: Effect.Effect<void, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>;
    readonly withdrawAgentMessages?: ProviderContinuationRequests.AcknowledgeAgentMessages;
    readonly acknowledgeAgentMessages?: ProviderContinuationRequests.AcknowledgeAgentMessages;
    readonly onHandoff?: (
      handoff: NonNullable<Parameters<ClaudeAdapterV2.ClaudeAgentSdkQuerySession["offer"]>[2]>,
    ) => void;
    readonly backgroundTasks?: (
      toolUseId: string,
    ) => Effect.Effect<boolean, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>;
  }) => Effect.Effect<WakeHarness, HarnessError, HarnessServices>;
  readonly makeClaudeTestTurnInput: (input: {
    readonly threadId: ThreadId;
    readonly providerThread: OrchestrationV2ProviderThread;
    readonly now: DateTime.Utc;
    readonly attemptId: RunAttemptId;
    readonly text: string;
    readonly attachments: ProviderAdapter.ProviderAdapterTurnInput["message"]["attachments"];
    readonly providerTurnOrdinal?: number;
    readonly nativeThreadHasTurns?: boolean;
    readonly promptCacheExpiresAt?: DateTime.Utc;
    readonly messageCreatedBy?: ProviderAdapter.ProviderAdapterTurnInput["message"]["createdBy"];
    readonly messageCreationSource?: ProviderAdapter.ProviderAdapterTurnInput["message"]["creationSource"];
    readonly modelSelection?: ModelSelection;
    readonly runtimePolicy?: ProviderAdapter.ProviderAdapterRuntimePolicy;
  }) => ProviderAdapter.ProviderAdapterTurnInput;
  readonly captureSdkExecutablePaths: (
    binaryPath: string,
    environment?: ResolvedProviderInstanceEnvironment,
  ) => Effect.Effect<
    { readonly apiTimeoutEnvironment: ReadonlyArray<string | undefined> },
    CaptureError,
    HarnessServices
  >;
  readonly claudeSdkFrame: (frame: unknown) => SDKMessage;
  readonly makeAssistantTextFrame: (input: {
    readonly uuid: string;
    readonly text: string;
  }) => SDKMessage;
  readonly makeAssistantErrorFrame: (input: {
    readonly uuid: string;
    readonly error:
      | "authentication_failed"
      | "invalid_request"
      | "rate_limit"
      | "server_error"
      | undefined;
    readonly text?: string;
    readonly parentToolUseId?: string | null;
    readonly apiErrorParams?: unknown;
  }) => SDKMessage;
  readonly makeResultFrame: (input: {
    readonly uuid: string;
    readonly result: string;
    readonly numTurns?: number;
    readonly origin?: { readonly kind: "task-notification" };
    readonly subtype?: string;
    readonly isError?: boolean;
    readonly errors?: ReadonlyArray<string>;
    readonly apiErrorStatus?: number;
    readonly terminalReason?: SDKResultMessage["terminal_reason"] | null;
  }) => SDKMessage;
  readonly CLAUDE_TEST_MODEL_SELECTION: ModelSelection;
  readonly DEFAULT_CLAUDE_SETTINGS: ClaudeSettings;
  readonly WAKE_NATIVE_SESSION: string;
  readonly wakeTaskStarted: SDKMessage;
  readonly wakeNotification: SDKMessage;
  readonly wakeTurnInit: SDKMessage;
  readonly turnOneResult: SDKMessage;
}

/**
 * Fork-only Claude adapter cases, registered inside the upstream wake suite so
 * they share its harness and frames without adding lines to the upstream file.
 */
export function runClaudeAdapterForkSuite<HarnessError, CaptureError>(
  input: ClaudeAdapterForkSuiteInput<HarnessError, CaptureError>,
) {
  const {
    usageStreamFrame,
    zeroUsage,
    deployQuestion,
    CLAUDE_TEST_RUNTIME_POLICY,
    offerApiRetry,
    makeSubagentNotificationFrame,
    makeWakeHarnessWithOptions,
    makeClaudeTestTurnInput,
    captureSdkExecutablePaths,
    claudeSdkFrame,
    makeAssistantTextFrame,
    makeAssistantErrorFrame,
    makeResultFrame,
    CLAUDE_TEST_MODEL_SELECTION,
    DEFAULT_CLAUDE_SETTINGS,
    WAKE_NATIVE_SESSION,
    wakeTaskStarted,
    wakeNotification,
    wakeTurnInit,
    turnOneResult,
  } = input;
  it("applies thread overrides to both Claude compaction settings", () => {
    // A thread's window comes ahead of the instance's Auto-compact after.
    for (const [autoCompactLimit, expected] of [
      [undefined, "400000"],
      [250_000, "250000"],
    ] as const) {
      const options = ClaudeAdapterV2.makeClaudeQueryOptions({
        modelSelection: CLAUDE_TEST_MODEL_SELECTION,
        ...(autoCompactLimit === undefined ? {} : { autoCompactLimit }),
        nativeThreadId: "native-auto-compact",
        resume: false,
        cwd: "/workspace",
        settings: { ...DEFAULT_CLAUDE_SETTINGS, autoCompactWindow: "400000" },
      });
      const settings = options.settings as {
        env?: Record<string, string>;
        autoCompactWindow?: number;
      };
      assert.equal(settings.env?.CLAUDE_CODE_AUTO_COMPACT_WINDOW, expected);
      assert.equal(settings.autoCompactWindow, Number(expected));
    }
  });
  const layers = Layer.mergeAll(
    IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
    McpProviderSessions.layer,
    NodeServices.layer,
    NodeCrypto.layer,
  );
  const makeWakeHarness = makeWakeHarnessWithOptions();
  it.effect.each(["five_hour", "seven_day_opus"] as const)(
    "keeps a typed %s rejection on the submitted Claude turn",
    (rateLimitType) =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        const now = yield* DateTime.now;
        const resetsAt = Math.floor(DateTime.toEpochMillis(now) / 1000) + 7200;
        const resetAt = DateTime.formatIso(DateTime.makeUnsafe(resetsAt * 1000));
        const info = { status: "rejected", rateLimitType, resetsAt } as const;
        const turn = makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make("submitted-claude"),
          text: "Continue.",
          attachments: [],
        });
        yield* harness.runtime.startTurn(turn);
        assert.lengthOf(harness.offeredMessages, 1);
        yield* Queue.offerAll(harness.sdkMessages, [
          claudeSdkFrame({
            type: "rate_limit_event",
            rate_limit_info: info,
            session_id: WAKE_NATIVE_SESSION,
            uuid: "00000000-0000-4000-8000-000000000681",
          }),
          makeAssistantErrorFrame({
            uuid: "00000000-0000-4000-8000-000000000682",
            error: "rate_limit",
            apiErrorParams: { rate_limit_info: info },
          }),
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000683",
            result: "API Error",
            terminalReason: "api_error",
            isError: true,
            apiErrorStatus: 429,
          }),
        ]);
        const terminal = yield* Queue.take(harness.terminalReceipts);
        assert.equal(terminal.status, "failed");
        if (terminal.status !== "failed") return;
        assert.equal(terminal.failure.class, "usage_limit");
        assert.equal(terminal.failure.resetAt, resetAt);
        if (rateLimitType === "seven_day_opus")
          assert.deepInclude(terminal.modelCooldown ?? {}, { windowId: rateLimitType, resetAt });
        else assert.isUndefined(terminal.modelCooldown);
        assert.lengthOf(harness.offeredMessages, 1);
        assert.isEmpty(harness.continuationRequests);
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  const idleCompactionSkipError =
    "Error during compaction: API Error: 400 idle_compaction_skipped: Idle compaction skipped: the warm account cannot serve before cache expiry.";

  it.effect.each([
    "generic retry",
    "failed compaction",
    "skipped idle compaction",
    "idle compaction skipped after limit cleared",
    "idle compaction skipped with assistant reset",
    "router skip error on account-move compaction",
    "failed idle compaction",
    "router skip error on manual compaction",
    "successful compaction",
    "expired compaction",
    "partly expired compaction",
    "embedded completes retained reset",
    "embedded replaces retained reset",
    "current event wins over embedded reset",
    "sparse rejection",
    "unrelated allowed window",
    "allowed window",
    "overage",
    "incomplete windows",
    "expired reset",
    "successful recovery",
    "non-limit failure",
    "interrupted turn",
    "query exit",
    "different model",
    "model switch back",
    "different native thread",
  ] as const)("retains usage reset metadata correctly across %s", (scenario) =>
    Effect.gen(function* () {
      const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
      const harness = yield* makeWakeHarnessWithOptions({
        close: Queue.shutdown,
        freshQueueOnReopen: true,
        environment: { ANTHROPIC_BASE_URL: "https://gateway.example" },
      }).pipe(
        Effect.provideService(ClaudeKeepWarm.ClaudeKeepWarm, {
          ...keepWarm,
          idleCompactionSupport: () => Effect.succeed("deadline" as const),
        }),
      );
      const now = yield* DateTime.now;
      const resetsAt = Math.floor(DateTime.toEpochMillis(now) / 1000) + 7_200;
      const resetAt = DateTime.formatIso(DateTime.makeUnsafe(resetsAt * 1000));
      const laterResetAt = DateTime.formatIso(DateTime.makeUnsafe((resetsAt + 7200) * 1000));
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      let ordinal = 0;
      let frameOrdinal = 0;
      const uuid = () => `00000000-0000-4000-8000-${String(++frameOrdinal).padStart(12, "0")}`;
      const messages = () => harness.processQueues.at(-1)!;
      const start = (
        modelSelection = CLAUDE_TEST_MODEL_SELECTION,
        providerThread = harness.providerThread,
        compaction?: "idle" | "manual",
      ) => {
        const turn = makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread,
          now,
          attemptId: RunAttemptId.make(`attempt-reset-retention-${++ordinal}`),
          providerTurnOrdinal: ordinal,
          modelSelection,
          text: compaction ? "/compact" : "Continue.",
          attachments: [],
        });
        const message =
          scenario === "router skip error on account-move compaction" && compaction === "idle"
            ? {
                ...turn.message,
                messageId: MessageId.make(`account-move-compact:${turn.threadId}:1`),
              }
            : turn.message;
        return compaction === undefined
          ? harness.runtime.startTurn(turn)
          : harness.runtime.compactThread!({
              ...turn,
              message,
              ...(compaction === "idle"
                ? {
                    idleCompaction: true,
                    promptCacheExpiresAt: DateTime.addDuration(now, Duration.minutes(2)),
                  }
                : {}),
            });
      };
      const limit = (rate_limit_info: SDKRateLimitInfo) =>
        Queue.offer(
          messages(),
          claudeSdkFrame({
            type: "rate_limit_event",
            rate_limit_info,
            uuid: uuid(),
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
      const fail = Effect.fnUntraced(function* (
        expectedReset: string | null,
        assistantInfo?: SDKRateLimitInfo,
      ) {
        yield* Queue.offerAll(messages(), [
          makeAssistantErrorFrame({
            uuid: uuid(),
            error: "rate_limit",
            ...(assistantInfo === undefined
              ? {}
              : { apiErrorParams: { rate_limit_info: assistantInfo } }),
          }),
          makeResultFrame({
            uuid: uuid(),
            result: "API Error",
            terminalReason: "api_error",
            isError: true,
            apiErrorStatus: 429,
          }),
        ]);
        const terminal = yield* Queue.take(harness.terminalReceipts);
        assert.equal(terminal.status, "failed");
        if (terminal.status !== "failed") return;
        assert.equal(terminal.failure.class, "usage_limit");
        assert.equal(terminal.failure.resetAt, expectedReset);
      });
      yield* start();
      yield* limit({
        status: "rejected",
        rateLimitType: "five_hour",
        ...(scenario === "embedded completes retained reset" ? {} : { resetsAt }),
      });
      if (scenario === "incomplete windows") {
        yield* limit({ status: "rejected", rateLimitType: "seven_day" });
      }
      if (scenario === "partly expired compaction") {
        yield* limit({ status: "rejected", rateLimitType: "seven_day", resetsAt: resetsAt + 7200 });
      }
      yield* fail(
        scenario === "incomplete windows" || scenario === "embedded completes retained reset"
          ? null
          : scenario === "partly expired compaction"
            ? laterResetAt
            : resetAt,
      );

      if (scenario === "expired reset") yield* TestClock.adjust("3 hours");
      const limitCleared = scenario === "idle compaction skipped after limit cleared";
      const accountMove = scenario === "router skip error on account-move compaction";
      const assistantReset = scenario === "idle compaction skipped with assistant reset";
      const skipped =
        scenario === "skipped idle compaction" || limitCleared || accountMove || assistantReset;
      const failedIdleCompaction = scenario === "failed idle compaction";
      const manualSkipError = scenario === "router skip error on manual compaction";
      yield* start(
        scenario === "different model" || scenario === "model switch back"
          ? { ...CLAUDE_TEST_MODEL_SELECTION, model: "claude-opus-4-6" }
          : CLAUDE_TEST_MODEL_SELECTION,
        scenario === "different native thread"
          ? {
              ...harness.providerThread,
              nativeThreadRef: {
                driver: harness.providerThread.driver,
                nativeId: "other-session",
                strength: "strong",
              },
            }
          : harness.providerThread,
        skipped || failedIdleCompaction ? "idle" : manualSkipError ? "manual" : undefined,
      );
      if (
        scenario === "failed compaction" ||
        skipped ||
        failedIdleCompaction ||
        manualSkipError ||
        scenario === "successful compaction" ||
        scenario === "expired compaction" ||
        scenario === "partly expired compaction"
      ) {
        const blocked =
          scenario === "failed compaction" ||
          scenario === "partly expired compaction" ||
          failedIdleCompaction ||
          manualSkipError;
        const expectedReset =
          scenario === "partly expired compaction" || assistantReset ? laterResetAt : resetAt;
        if (assistantReset) {
          yield* Queue.offer(
            messages(),
            makeAssistantErrorFrame({
              uuid: uuid(),
              error: "rate_limit",
              apiErrorParams: {
                rate_limit_info: {
                  status: "rejected",
                  rateLimitType: "five_hour",
                  resetsAt: resetsAt + 7200,
                },
              },
            }),
          );
        }
        if (limitCleared) yield* limit({ status: "allowed", rateLimitType: "five_hour" });
        if (scenario === "expired compaction" || scenario === "partly expired compaction")
          yield* TestClock.adjust("3 hours");
        yield* Queue.offerAll(messages(), [
          claudeSdkFrame({
            type: "system",
            subtype: "status",
            status: "compacting",
            uuid: uuid(),
            session_id: WAKE_NATIVE_SESSION,
          }),
          claudeSdkFrame({
            type: "system",
            subtype: "status",
            status: null,
            compact_result: scenario === "successful compaction" ? "success" : "failed",
            ...(scenario !== "successful compaction"
              ? {
                  compact_error:
                    skipped || manualSkipError
                      ? idleCompactionSkipError
                      : "Compaction stopped by the provider.",
                }
              : {}),
            uuid: uuid(),
            session_id: WAKE_NATIVE_SESSION,
          }),
          // Claude Code 2.1.331 also repeats the router's skip as the result text.
          claudeSdkFrame({
            ...makeResultFrame({
              uuid: uuid(),
              result: skipped || manualSkipError ? idleCompactionSkipError : "",
              numTurns: 0,
              terminalReason: null,
            }),
            local_command: "compact",
          }),
        ]);
        const terminal = yield* Queue.take(harness.terminalReceipts);
        const lastCompaction = harness.events.findLast(
          (event) => event.type === "turn_item.updated" && event.turnItem.type === "compaction",
        );
        assert.equal(
          lastCompaction?.type === "turn_item.updated" ? lastCompaction.turnItem.status : undefined,
          skipped ? "cancelled" : scenario === "successful compaction" ? "completed" : "failed",
        );
        if (
          lastCompaction?.type === "turn_item.updated" &&
          lastCompaction.turnItem.type === "compaction"
        ) {
          assert.equal(lastCompaction.turnItem.skipped, skipped ? true : undefined);
          if (skipped) assert.equal(lastCompaction.turnItem.title, "Idle compaction skipped");
        }
        const automaticSkip = skipped && !accountMove;
        assert.equal(
          terminal.status,
          automaticSkip ? "cancelled" : blocked ? "failed" : "completed",
        );
        const warning = harness.events.findLast(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.type === "system_notice" &&
            event.turnItem.title === "Idle compaction skipped",
        );
        assert.equal(warning !== undefined, automaticSkip);
        if (warning?.type === "turn_item.updated") {
          assert.include(warning.turnItem, {
            level: "warning",
            message:
              "Automatic compaction was skipped. the warm account cannot serve before cache expiry.",
          });
        }
        if (terminal.status === "failed") {
          assert.equal(terminal.failure.class, "usage_limit");
          assert.equal(terminal.failure.resetAt, expectedReset);
        }
        yield* start();
        yield* fail(blocked || (skipped && !limitCleared) ? expectedReset : null);
        return;
      }
      if (scenario === "successful recovery" || scenario === "non-limit failure") {
        yield* Queue.offerAll(messages(), [
          makeAssistantErrorFrame({
            uuid: uuid(),
            error: scenario === "non-limit failure" ? "invalid_request" : undefined,
          }),
          makeResultFrame({
            uuid: uuid(),
            result: scenario === "successful recovery" ? "Done." : "API Error",
            terminalReason: scenario === "successful recovery" ? "completed" : "api_error",
            isError: scenario === "non-limit failure",
            ...(scenario === "non-limit failure" ? { apiErrorStatus: 400 } : {}),
          }),
        ]);
        const terminal = yield* Queue.take(harness.terminalReceipts);
        assert.equal(terminal.status, scenario === "successful recovery" ? "completed" : "failed");
        yield* start();
      } else if (scenario === "interrupted turn" || scenario === "query exit") {
        if (scenario === "interrupted turn") {
          yield* harness.runtime.interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: idAllocator.derive.providerTurn({
              driver: harness.providerThread.driver,
              nativeTurnId: `turn:attempt-reset-retention-${ordinal}`,
            }),
          });
        } else {
          yield* Queue.shutdown(messages());
        }
        const terminal = yield* Queue.take(harness.terminalReceipts);
        assert.equal(terminal.status, scenario === "interrupted turn" ? "interrupted" : "failed");
        yield* start();
      }
      if (scenario === "sparse rejection")
        yield* limit({ status: "rejected", rateLimitType: "five_hour" });
      if (scenario === "unrelated allowed window")
        yield* limit({ status: "allowed", rateLimitType: "seven_day" });
      if (scenario === "allowed window")
        yield* limit({ status: "allowed", rateLimitType: "five_hour" });
      if (scenario === "overage")
        yield* limit({ status: "rejected", rateLimitType: "five_hour", overageStatus: "allowed" });
      if (
        scenario === "embedded completes retained reset" ||
        scenario === "embedded replaces retained reset" ||
        scenario === "current event wins over embedded reset"
      ) {
        const embeddedReset = resetsAt + 3600;
        const eventReset = resetsAt + 1800;
        if (scenario === "current event wins over embedded reset") {
          yield* limit({ status: "rejected", rateLimitType: "five_hour", resetsAt: eventReset });
        }
        yield* fail(
          DateTime.formatIso(
            DateTime.makeUnsafe(
              (scenario === "current event wins over embedded reset" ? eventReset : embeddedReset) *
                1000,
            ),
          ),
          { status: "rejected", rateLimitType: "five_hour", resetsAt: embeddedReset },
        );
        return;
      }
      const retainsReset =
        scenario === "generic retry" ||
        scenario === "sparse rejection" ||
        scenario === "unrelated allowed window";
      yield* fail(retainsReset ? resetAt : null);
      if (scenario === "model switch back") {
        yield* start();
        yield* fail(null);
      }
      if (scenario === "incomplete windows") {
        yield* start();
        yield* limit({ status: "allowed", rateLimitType: "seven_day" });
        yield* fail(resetAt);
      }
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  describe("executable path", () => {
    it.effect("does not mutate the shared host environment when defaulting the API timeout", () => {
      const sharedEnvironment = { PATH: "/test/bin" };
      return Effect.scoped(
        Effect.gen(function* () {
          const { apiTimeoutEnvironment } = yield* captureSdkExecutablePaths("claude");
          assert.deepEqual(apiTimeoutEnvironment, ["3600000"]);
          assert.deepEqual(sharedEnvironment, { PATH: "/test/bin" });
        }),
      ).pipe(
        Effect.provideService(HostProcess.Environment, sharedEnvironment),
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      );
    });

    it.effect.each([
      { source: "the default", environment: [], hostEnvironment: {}, expected: "3600000" },
      {
        source: "an instance override",
        environment: [{ name: "API_TIMEOUT_MS", value: "1200000", sensitive: false }],
        hostEnvironment: { API_TIMEOUT_MS: "1800000" },
        expected: "1200000",
      },
      {
        source: "a host override",
        environment: [],
        hostEnvironment: { API_TIMEOUT_MS: "1800000" },
        expected: "1800000",
      },
    ])("allows proxy-held requests while respecting $source for the API timeout", (testCase) =>
      Effect.scoped(
        Effect.gen(function* () {
          const { apiTimeoutEnvironment } = yield* captureSdkExecutablePaths(
            "claude",
            testCase.environment,
          );
          assert.deepEqual(apiTimeoutEnvironment, [testCase.expected]);
        }),
      ).pipe(
        Effect.provideService(HostProcess.Environment, testCase.hostEnvironment),
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
    );
  });

  const sendNow = (
    harness: WakeHarness,
    input: ProviderAdapter.ProviderAdapterTurnInput,
    id: string,
    attachments: ProviderAdapter.ProviderAdapterTurnInput["message"]["attachments"] = [],
  ) =>
    IdAllocator.IdAllocatorV2.pipe(
      Effect.flatMap((idAllocator) =>
        harness.runtime.steerTurn({
          threadId: harness.threadId,
          runId: input.runId,
          providerThread: harness.providerThread,
          providerTurnId: idAllocator.derive.providerTurn({
            driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
            nativeTurnId: `turn:${input.attemptId}`,
          }),
          message: { ...input.message, messageId: MessageId.make(id), text: "Steer.", attachments },
        }),
      ),
    );
  const steerStatuses = (harness: WakeHarness) =>
    harness.events.flatMap((event) => (event.type === "steer.updated" ? [event.status] : []));
  const hasUnreadNotice = (harness: WakeHarness) =>
    harness.events.some(
      (event) =>
        event.type === "turn_item.updated" &&
        event.turnItem.type === "system_notice" &&
        event.turnItem.title === "Steer delivery not confirmed",
    );
  const apiError = (uuid: string, echo?: string) =>
    claudeSdkFrame({
      ...makeResultFrame({
        uuid,
        result: "API Error: 403 Your organization does not have access to this model.",
        isError: true,
        apiErrorStatus: 403,
        terminalReason: "api_error",
      }),
      ...(echo === undefined ? {} : { user_message_uuid: echo }),
    });
  const sixtyPagePdf = (harness: WakeHarness, name: string) =>
    Effect.gen(function* () {
      const document = ChatFileAttachment.make({
        type: "file",
        id: ChatAttachmentId.make(`thread-steer-pdf-${name}-1234-1234-123456789abc`),
        name: `${name}.pdf`,
        mimeType: "application/pdf",
        sizeBytes: 4,
      });
      const pages = Array.from(
        { length: 60 },
        (_, i) => `${i + 3} 0 obj << /Type /Page /Parent 2 0 R >> endobj`,
      ).join("\n");
      yield* (yield* FileSystem.FileSystem).writeFile(
        (yield* Path.Path).join(harness.attachmentsDir, attachmentRelativePath(document)!),
        new TextEncoder().encode(
          `%PDF-1.7\n1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n2 0 obj << /Type /Pages /Count 60 >> endobj\n${pages}\n%%EOF`,
        ),
      );
      return document;
    });
  const startTurn = (harness: WakeHarness, attempt: string) =>
    Effect.gen(function* () {
      const input = makeClaudeTestTurnInput({
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now: yield* DateTime.now,
        attemptId: RunAttemptId.make(attempt),
        text: "Run the build.",
        attachments: [],
      });
      yield* harness.runtime.startTurn(input);
      return input;
    });

  // T3 cannot tell whether Claude read it, so the person sees a notice and nothing resends it.
  it.effect.each(["with an echo", "without an echo", "while its offer fails"] as const)(
    "ends a steer with a notice when an API error ends its turn %s",
    (when) =>
      Effect.gen(function* () {
        let failOffer: Effect.Effect<void, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError> =
          Effect.void;
        const harness = yield* makeWakeHarnessWithOptions({
          offerFailure: Effect.suspend(() => failOffer),
        });
        const input = yield* startTurn(harness, `attempt-unread-error-${when}`);
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "status",
            status: null,
            user_message_uuid: harness.promptUuid(0),
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        if (when === "while its offer fails") {
          failOffer = harness
            .offerAndWait(apiError("00000000-0000-4000-8000-000000002540", harness.promptUuid(0)))
            .pipe(
              Effect.andThen(
                Effect.fail(
                  new ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError({
                    method: "offer",
                    cause: new Error("Claude input is closed."),
                  }),
                ),
              ),
            );
          assert.isTrue(
            Exit.isSuccess(yield* Effect.exit(sendNow(harness, input, "unread-error"))),
          );
          failOffer = Effect.void;
        } else {
          yield* sendNow(harness, input, "unread-error");
          // An echo with no queued native turn: Claude will not start the steer on its own.
          yield* harness.offerAndWait(
            when === "with an echo"
              ? claudeSdkFrame({
                  ...apiError("00000000-0000-4000-8000-000000002541", harness.promptUuid(0)),
                  queued_turn_count: 0,
                })
              : apiError("00000000-0000-4000-8000-000000002541"),
          );
        }
        yield* harness.awaitTerminal(1);
        const terminal = harness.terminalEvents()[0];
        assert.equal(terminal?.status === "failed" ? terminal.failure.code : null, "api_error_403");
        assert.deepEqual(steerStatuses(harness), ["pending", "cancelled"]);
        // The notice commits before the cancel, so a crash between them leaves the steer pending.
        const noticeAt = harness.events.findIndex(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.title === "Steer delivery not confirmed",
        );
        const cancelAt = harness.events.findIndex(
          (event) => event.type === "steer.updated" && event.status === "cancelled",
        );
        assert.isTrue(noticeAt >= 0 && noticeAt < cancelAt);
        assert.isTrue(Exit.isSuccess(yield* Effect.exit(startTurn(harness, `after-${when}`))));
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  // Send now cut the tools off; once Claude also discarded the steer, nothing else ends the turn.
  it.effect.each(["after", "before"] as const)(
    "settles a turn when Claude discards its aborting steer %s the abort result",
    (order) =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        const input = yield* startTurn(harness, `attempt-aborted-discarded-${order}`);
        yield* sendNow(harness, input, "aborting-steer");
        const discard = harness.offerAndWait(
          claudeSdkFrame({
            type: "command_lifecycle",
            command_uuid: harness.promptUuid(1),
            state: "discarded",
            uuid: "00000000-0000-4000-8000-000000002551",
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        if (order === "before") yield* discard;
        yield* harness.offerAndWait(
          claudeSdkFrame({
            ...makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000002550",
              result: "",
              subtype: "error_during_execution",
              isError: true,
              terminalReason: "aborted_tools",
            }),
            user_message_uuid: harness.promptUuid(0),
            queued_turn_count: 0,
          }),
        );
        if (order === "after") yield* discard;
        yield* harness.awaitTerminal(1);
        // Claude dropped it unread, so it stays pending for the requeue.
        assert.deepEqual(steerStatuses(harness), ["pending"]);
        assert.isTrue(Exit.isSuccess(yield* Effect.exit(startTurn(harness, `after-${order}`))));
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  // Stop's interrupt receipt is the only report when the process closes before the lifecycle frame.
  it.effect("returns the PDF pages of a Send now input Stop removed unread", () =>
    Effect.gen(function* () {
      const handoffs: Array<
        NonNullable<Parameters<ClaudeAdapterV2.ClaudeAgentSdkQuerySession["offer"]>[2]>
      > = [];
      const harness = yield* makeWakeHarnessWithOptions({
        onHandoff: (handoff) => {
          handoffs.push(handoff);
        },
      });
      const input = yield* startTurn(harness, "attempt-stopped-pdf-steer");
      const documents = () => {
        const content = harness.offeredMessages.at(-1)!.message.content;
        return typeof content === "string"
          ? 0
          : content.filter((block) => block.type === "document").length;
      };
      yield* sendNow(harness, input, "stopped-pdf", [
        yield* sixtyPagePdf(harness, "aaaaaaaa-1234"),
      ]);
      assert.equal(documents(), 1);
      const handoff = handoffs.at(-1);
      handoff?.onPulled();
      handoff?.onConsumed();
      handoff?.onDiscarded();
      yield* sendNow(harness, input, "next-pdf", [yield* sixtyPagePdf(harness, "bbbbbbbb-1234")]);
      assert.equal(documents(), 1);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("returns a dropped boundary input's PDF pages to the session budget", () =>
    Effect.gen(function* () {
      const document = ChatFileAttachment.make({
        type: "file",
        id: ChatAttachmentId.make("thread-boundary-pdf-abcdefab-1234-1234-1234-123456789abc"),
        name: "requirements.pdf",
        mimeType: "application/pdf",
        sizeBytes: 4,
      });
      const offers: ProviderContinuationRequests.AgentMessageOffer[] = [0, 1].map((index) => ({
        id: `00000000-0000-4000-8000-${String(index + 101).padStart(12, "0")}`,
        queuedRunId: RunId.make(`pdf-queued-${index}`),
        messageId: MessageId.make("pdf-message"),
        text: "Read the attached spec.",
        attachments: [document],
        createdBy: "user",
        creationSource: "web",
      }));
      let claims = 0;
      const handoffs: Array<
        NonNullable<Parameters<ClaudeAdapterV2.ClaudeAgentSdkQuerySession["offer"]>[2]>
      > = [];
      const withdrawals =
        yield* Queue.unbounded<
          Parameters<ProviderContinuationRequests.AcknowledgeAgentMessages>[0]
        >();
      const harness = yield* makeWakeHarnessWithOptions({
        claimAgentMessages: () => Effect.sync(() => [offers[claims++]!]),
        withdrawAgentMessages: (withdrawal) =>
          Queue.offer(withdrawals, withdrawal).pipe(Effect.asVoid),
        onHandoff: (handoff) => {
          handoffs.push(handoff);
        },
      });
      // 60 of the session's 100 PDF pages, so a second copy fits only if the first is refunded.
      const pages = Array.from(
        { length: 60 },
        (_, i) => `${i + 3} 0 obj << /Type /Page /Parent 2 0 R >> endobj`,
      ).join("\n");
      yield* (yield* FileSystem.FileSystem).writeFile(
        (yield* Path.Path).join(harness.attachmentsDir, attachmentRelativePath(document)!),
        new TextEncoder().encode(
          `%PDF-1.7\n1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n2 0 obj << /Type /Pages /Count 60 >> endobj\n${pages}\n%%EOF`,
        ),
      );
      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("pdf-boundary-attempt"),
          text: "Work.",
          attachments: [],
        }),
      );
      yield* harness.offerAndWait(
        claudeSdkFrame({
          type: "system",
          subtype: "init",
          capabilities: ["interrupt_cancel_queued_v1"],
          user_message_uuid: harness.promptUuid(0),
          session_id: WAKE_NATIVE_SESSION,
        }),
      );
      const hook = harness.getOpenedOptions()?.hooks?.PostToolBatch?.[0]?.hooks[0];
      assert.isDefined(hook);
      if (hook === undefined) return;
      const boundary = (index: number) =>
        Effect.gen(function* () {
          const pending = yield* Effect.promise((signal) =>
            hook(
              {
                hook_event_name: "PostToolBatch",
                session_id: WAKE_NATIVE_SESSION,
                transcript_path: "/repo/session.jsonl",
                cwd: "/repo",
                tool_calls: [],
              },
              undefined,
              { signal },
            ),
          ).pipe(Effect.forkChild);
          yield* harness.until(() => handoffs.length === index + 1);
          handoffs[index]!.onPulled();
          handoffs[index]!.onConsumed();
          yield* Fiber.join(pending);
          const content = harness.offeredMessages.at(-1)!.message.content;
          return typeof content === "string"
            ? 0
            : content.filter((block) => block.type === "document").length;
        });
      assert.equal(yield* boundary(0), 1);
      yield* harness.offerAndWait(
        claudeSdkFrame({
          type: "command_lifecycle",
          command_uuid: offers[0]!.id,
          state: "cancelled",
          session_id: WAKE_NATIVE_SESSION,
        }),
      );
      assert.deepEqual(
        (yield* Queue.take(withdrawals)).offers.map((offer) => offer.id),
        [offers[0]!.id],
      );
      assert.equal(yield* boundary(1), 1);
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  // A full compaction already removed a delivered message's pages; dropping it later must not
  // remove them again and lift the cap.
  it.effect("refunds a steer Claude drops after a compaction only once", () =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarness;
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const pages = Array.from(
        { length: 60 },
        (_, i) => `${i + 3} 0 obj << /Type /Page /Parent 2 0 R >> endobj`,
      ).join("\n");
      const pdf = (name: string) =>
        Effect.gen(function* () {
          const document = ChatFileAttachment.make({
            type: "file",
            id: ChatAttachmentId.make(`thread-compacted-pdf-${name}-1234-1234-123456789abc`),
            name: `${name}.pdf`,
            mimeType: "application/pdf",
            sizeBytes: 4,
          });
          yield* fileSystem.writeFile(
            path.join(harness.attachmentsDir, attachmentRelativePath(document)!),
            new TextEncoder().encode(
              `%PDF-1.7\n1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n2 0 obj << /Type /Pages /Count 60 >> endobj\n${pages}\n%%EOF`,
            ),
          );
          return document;
        });
      const attemptId = RunAttemptId.make("attempt-compacted-steer");
      const input = makeClaudeTestTurnInput({
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now: yield* DateTime.now,
        attemptId,
        text: "Run the build.",
        attachments: [],
      });
      yield* harness.runtime.startTurn(input);
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const steer = (id: string, attachments: ReadonlyArray<ChatFileAttachment>) =>
        harness.runtime.steerTurn({
          threadId: harness.threadId,
          runId: input.runId,
          providerThread: harness.providerThread,
          providerTurnId: idAllocator.derive.providerTurn({
            driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
            nativeTurnId: `turn:${attemptId}`,
          }),
          message: {
            createdBy: "user",
            creationSource: "web",
            messageId: MessageId.make(id),
            text: "Read the spec.",
            attachments,
          },
        });
      const documents = () => {
        const content = harness.offeredMessages.at(-1)!.message.content;
        return typeof content === "string"
          ? 0
          : content.filter((block) => block.type === "document").length;
      };
      yield* steer("message-compacted-steer", [yield* pdf("aaaaaaaa-1234")]);
      assert.equal(documents(), 1);
      yield* harness.offerAndWait(
        claudeSdkFrame({
          type: "system",
          subtype: "status",
          status: "compacting",
          uuid: "00000000-0000-4000-8000-000000002530",
          session_id: WAKE_NATIVE_SESSION,
        }),
      );
      yield* harness.offerAndWait(
        claudeSdkFrame({
          type: "system",
          subtype: "compact_boundary",
          compact_metadata: { trigger: "auto", pre_tokens: 1500, post_tokens: 400 },
          uuid: "00000000-0000-4000-8000-000000002531",
          session_id: WAKE_NATIVE_SESSION,
        }),
      );
      yield* harness.offerAndWait(
        claudeSdkFrame({
          type: "command_lifecycle",
          command_uuid: harness.promptUuid(1),
          state: "cancelled",
          uuid: "00000000-0000-4000-8000-000000002532",
          session_id: WAKE_NATIVE_SESSION,
        }),
      );
      // 120 pages exceed the session's 100, so only the first file goes natively.
      yield* steer("message-two-pdfs", [yield* pdf("bbbbbbbb-1234"), yield* pdf("cccccccc-1234")]);
      assert.equal(documents(), 1);
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect.each(["started", "cancelled"] as const)(
    "offers consecutive agent steers as one prompt and settles both when Claude reports %s",
    (state) =>
      Effect.gen(function* () {
        const offers = [0, 1].map((index) => ({
          id: `00000000-0000-4000-8000-${String(index + 201).padStart(12, "0")}` as const,
          queuedRunId: RunId.make(`batch-queued-${index}`),
          messageId: MessageId.make(`batch-message-${index}`),
          text: `[from: agent-${index}]\nResult ${index}`,
          attachments: [],
          createdBy: "agent" as const,
          creationSource: "mcp" as const,
          senderThreadId: ThreadId.make(`thread:sender-${index}`),
          batchable: true as const,
        }));
        const withdrawals =
          yield* Queue.unbounded<
            Parameters<ProviderContinuationRequests.AcknowledgeAgentMessages>[0]
          >();
        const harness = yield* makeWakeHarnessWithOptions({
          claimAgentMessages: () => Effect.succeed(offers),
          withdrawAgentMessages: (withdrawal) =>
            Queue.offer(withdrawals, withdrawal).pipe(Effect.asVoid),
          onHandoff: (handoff) => {
            handoff.onPulled();
            handoff.onConsumed();
          },
        });
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("batch-boundary-attempt"),
            text: "Work.",
            attachments: [],
          }),
        );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "init",
            capabilities: ["interrupt_cancel_queued_v1"],
            user_message_uuid: harness.promptUuid(0),
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        const hook = harness.getOpenedOptions()?.hooks?.PostToolBatch?.[0]?.hooks[0];
        assert.isDefined(hook);
        if (hook === undefined) return;
        yield* Effect.promise((signal) =>
          hook(
            {
              hook_event_name: "PostToolBatch",
              session_id: WAKE_NATIVE_SESSION,
              transcript_path: "/repo/session.jsonl",
              cwd: "/repo",
              tool_calls: [],
            },
            undefined,
            { signal },
          ),
        );
        const steers = harness.offeredMessages.slice(1);
        assert.lengthOf(steers, 1);
        const content = steers[0]!.message.content;
        if (typeof content === "string") {
          throw new Error("Expected separate text blocks for the two agent reports");
        }
        assert.lengthOf(content, 2);
        const blocks = content.flatMap((part) => (part.type === "text" ? [part.text] : []));
        assert.lengthOf(blocks, 2);
        assert.match(blocks[0]!, /thread:sender-0.*\n\n\[from: agent-0\]\nResult 0$/);
        assert.match(blocks[1]!, /thread:sender-1.*\n\n\[from: agent-1\]\nResult 1$/);
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "command_lifecycle",
            command_uuid: steers[0]!.uuid,
            state,
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        if (state === "started") {
          yield* harness.offerAndWait(makeResultFrame({ uuid: "batch-result", result: "Done." }));
          yield* Queue.take(harness.terminalReceipts);
        }
        const settled =
          state === "cancelled"
            ? (yield* Queue.take(withdrawals)).offers
            : harness.events.flatMap((event) =>
                event.type === "boundary_messages.updated" && event.step === "receipt"
                  ? event.offers
                  : [],
              );
        assert.deepEqual(
          settled.map((offer) => offer.id),
          offers.map((offer) => offer.id),
        );
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("withdraws a never-pulled input discarded after its hook aborts", () =>
    Effect.gen(function* () {
      const offers: ProviderContinuationRequests.AgentMessageOffer[] = [0, 1].map((index) => ({
        id: `00000000-0000-4000-8000-${String(index + 1).padStart(12, "0")}`,
        queuedRunId: RunId.make(`abort-queued-${index}`),
        messageId: MessageId.make(`abort-message-${index}`),
        text: `UPDATE_${index}`,
        attachments: [],
        createdBy: "user",
        creationSource: "web",
      }));
      const handoffs: Array<
        NonNullable<Parameters<ClaudeAdapterV2.ClaudeAgentSdkQuerySession["offer"]>[2]>
      > = [];
      const withdrawals =
        yield* Queue.unbounded<
          Parameters<ProviderContinuationRequests.AcknowledgeAgentMessages>[0]
        >();
      const harness = yield* makeWakeHarnessWithOptions({
        claimAgentMessages: () => Effect.succeed(offers),
        withdrawAgentMessages: (withdrawal) =>
          Queue.offer(withdrawals, withdrawal).pipe(Effect.asVoid),
        onHandoff: (handoff) => {
          handoffs.push(handoff);
        },
      });
      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("abort-boundary-attempt"),
          text: "Work.",
          attachments: [],
        }),
      );
      yield* harness.offerAndWait(
        claudeSdkFrame({
          type: "system",
          subtype: "init",
          capabilities: ["interrupt_cancel_queued_v1"],
          user_message_uuid: harness.promptUuid(0),
          session_id: WAKE_NATIVE_SESSION,
        }),
      );
      const hook = harness.getOpenedOptions()?.hooks?.PostToolBatch?.[0]?.hooks[0];
      assert.isDefined(hook);
      if (hook === undefined) return;
      const finished = Promise.withResolvers<void>();
      const pending = yield* Effect.promise((signal) =>
        hook(
          {
            hook_event_name: "PostToolBatch",
            session_id: WAKE_NATIVE_SESSION,
            transcript_path: "/repo/session.jsonl",
            cwd: "/repo",
            tool_calls: [],
          },
          undefined,
          { signal },
        ).finally(() => {
          finished.resolve();
        }),
      ).pipe(Effect.forkChild);
      yield* harness.until(() => handoffs.length === 2);
      handoffs[0]!.onPulled();
      handoffs[0]!.onConsumed();
      yield* Fiber.interrupt(pending);
      yield* Effect.promise(() => finished.promise);
      assert.isFalse(handoffs[1]!.isCurrent());
      handoffs[1]!.onDiscarded();
      const withdrawal = yield* Queue.take(withdrawals);
      assert.deepEqual(
        withdrawal.offers.map((offer) => offer.id),
        [offers[1]!.id],
      );
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  // Claude Code ends the session when a hook outlives its timeout, so a stalled boundary must give up first.
  it.effect.each(["claim", "consumption"] as const)(
    "returns from a tool-boundary hook whose %s stalls and delivers its input once later",
    (stall) =>
      Effect.gen(function* () {
        const offers: ProviderContinuationRequests.AgentMessageOffer[] = [0, 1].map((index) => ({
          id: `00000000-0000-4000-8000-${String(index + 1).padStart(12, "0")}`,
          queuedRunId: RunId.make(`stalled-queued-${index}`),
          messageId: MessageId.make(`stalled-message-${index}`),
          text: `UPDATE_${index}`,
          attachments: [],
          createdBy: "user",
          creationSource: "web",
        }));
        // The continuation service puts withdrawn offers back in the queue for the next claim.
        let pending = [...offers];
        let claims = 0;
        const claimStarted = Promise.withResolvers<void>();
        const claimInterrupted = Promise.withResolvers<void>();
        const withdrawal = Promise.withResolvers<ReadonlyArray<string>>();
        const handoffs: Array<
          NonNullable<Parameters<ClaudeAdapterV2.ClaudeAgentSdkQuerySession["offer"]>[2]>
        > = [];
        const harness = yield* makeWakeHarnessWithOptions({
          claimAgentMessages: () =>
            Effect.gen(function* () {
              claims += 1;
              if (claims === 1 && stall === "claim") {
                claimStarted.resolve();
                return yield* Effect.never.pipe(
                  Effect.onInterrupt(() => Effect.sync(() => claimInterrupted.resolve())),
                );
              }
              if (claims === 2 && stall === "consumption") {
                // The hook lock is free, so the abandoned boundary has stopped accepting; Claude's
                // next read of its input stream discards what that boundary left unread.
                assert.isFalse(handoffs[1]!.isCurrent());
                handoffs[1]!.onDiscarded();
                assert.deepEqual(yield* Effect.promise(() => withdrawal.promise), [offers[1]!.id]);
              }
              const claimed = pending;
              pending = [];
              return claimed;
            }),
          withdrawAgentMessages: (withdrawn) =>
            Effect.sync(() => {
              const ids = new Set(withdrawn.offers.map((offer) => offer.id));
              pending.push(...offers.filter((offer) => ids.has(offer.id)));
              withdrawal.resolve([...ids]);
            }),
          onHandoff: (handoff) => {
            handoffs.push(handoff);
          },
        });
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("stalled-boundary-attempt"),
            text: "Work.",
            attachments: [],
          }),
        );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "init",
            capabilities: ["interrupt_cancel_queued_v1"],
            user_message_uuid: harness.promptUuid(0),
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        const hook = harness.getOpenedOptions()?.hooks?.PostToolBatch?.[0];
        assert.equal(hook?.timeout, 120);
        const callback = hook?.hooks[0];
        assert.isDefined(callback);
        if (callback === undefined) return;
        const runHook = Effect.promise(() =>
          callback(
            {
              hook_event_name: "PostToolBatch",
              session_id: WAKE_NATIVE_SESSION,
              transcript_path: "/repo/session.jsonl",
              cwd: "/repo",
              tool_calls: [],
            },
            undefined,
            { signal: new AbortController().signal },
          ),
        ).pipe(Effect.forkChild);
        const delivered: string[] = [];
        const consume = (index: number) => {
          const handoff = handoffs[index]!;
          assert.isTrue(handoff.isCurrent());
          handoff.onPulled();
          handoff.onConsumed();
          delivered.push(String(harness.offeredMessages[index + 1]?.message.content));
        };

        const stalled = yield* runHook;
        if (stall === "claim") yield* Effect.promise(() => claimStarted.promise);
        else {
          yield* harness.until(() => handoffs.length === 2);
          consume(0);
        }
        yield* TestClock.adjust("89 seconds");
        assert.isUndefined(stalled.pollUnsafe());
        yield* TestClock.adjust("1 second");
        assert.deepEqual(yield* Fiber.join(stalled), {});

        const firstNew = handoffs.length;
        const next = yield* runHook;
        if (stall === "claim") yield* Effect.promise(() => claimInterrupted.promise);
        const expected = stall === "claim" ? 2 : 1;
        yield* harness.until(() => handoffs.length === firstNew + expected);
        for (let index = firstNew; index < handoffs.length; index += 1) consume(index);
        assert.deepEqual(yield* Fiber.join(next), {});
        assert.deepEqual([...delivered].sort(), ["UPDATE_0", "UPDATE_1"]);
        assert.isEmpty(pending);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
  );

  it.effect.each([
    {
      crash: "AbortError",
      expected:
        "Claude Code aborted the session (AbortError). This usually means a hook ran past Claude's timeout or the Claude process was stopped. The conversation is kept; the next message resumes it.",
    },
    {
      crash: "TypeError",
      expected:
        "Claude Code crashed (TypeError). The conversation is kept; the next message resumes it.",
    },
  ])("explains a session crash ($crash) reported with a blank first error", ({ crash, expected }) =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarness;
      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("session-crash-attempt"),
          text: "Work.",
          attachments: [],
        }),
      );
      yield* Queue.offer(
        harness.sdkMessages,
        makeResultFrame({
          uuid: "00000000-0000-4000-8000-000000000931",
          result: "",
          subtype: "error_during_execution",
          isError: true,
          errors: ["", `[session_crash] error_name=${crash} api_error_status=none cause_name=none`],
          terminalReason: null,
        }),
      );
      const terminal = yield* Queue.take(harness.terminalReceipts);
      assert.equal(terminal.status, "failed");
      if (terminal.status !== "failed") return;
      assert.equal(terminal.failure.message, expected);
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect.each(["interrupted turn", "query exit", "session close"] as const)(
    "settles unreported handed-off input on %s",
    (ending) =>
      Effect.gen(function* () {
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const offers: ProviderContinuationRequests.AgentMessageOffer[] = [0, 1].map((index) => ({
          id: `00000000-0000-4000-8000-${String(index + 1).padStart(12, "0")}`,
          queuedRunId: RunId.make(`ending-queued-${index}`),
          messageId: MessageId.make(`ending-message-${index}`),
          text: `UPDATE_${index}`,
          attachments: [],
          createdBy: "user",
          creationSource: "web",
        }));
        const handoffs: Array<
          NonNullable<Parameters<ClaudeAdapterV2.ClaudeAgentSdkQuerySession["offer"]>[2]>
        > = [];
        const withdrawals: Parameters<ProviderContinuationRequests.AcknowledgeAgentMessages>[0][] =
          [];
        const directReceipts: string[] = [];
        const sessionScope = yield* Scope.make();
        const harness = yield* makeWakeHarnessWithOptions({
          claimAgentMessages: () => Effect.succeed(offers),
          withdrawAgentMessages: (withdrawal) =>
            Effect.sync(() => {
              withdrawals.push(withdrawal);
            }),
          acknowledgeAgentMessages: (receipt) =>
            Effect.sync(() => {
              directReceipts.push(...receipt.offers.map((offer) => offer.id));
            }),
          onHandoff: (handoff) => {
            handoffs.push(handoff);
          },
          // The query runner turns the interrupt receipt's cancelled list into discards.
          interrupt: Effect.sync(() => handoffs[0]!.onDiscarded()),
          close: (messages) => Queue.shutdown(messages),
        }).pipe(Scope.provide(sessionScope));
        const attemptId = RunAttemptId.make("ending-boundary-attempt");
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId,
            text: "Work.",
            attachments: [],
          }),
        );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "init",
            capabilities: ["interrupt_cancel_queued_v1"],
            user_message_uuid: harness.promptUuid(0),
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        const hook = harness.getOpenedOptions()?.hooks?.PostToolBatch?.[0]?.hooks[0];
        assert.isDefined(hook);
        if (hook === undefined) return;
        const signal = yield* Effect.abortSignal;
        const pending = yield* Effect.promise(() =>
          hook(
            {
              hook_event_name: "PostToolBatch",
              session_id: WAKE_NATIVE_SESSION,
              transcript_path: "/repo/session.jsonl",
              cwd: "/repo",
              tool_calls: [],
            },
            undefined,
            { signal },
          ),
        ).pipe(Effect.forkChild);
        yield* harness.until(() => handoffs.length === 2);
        for (const handoff of handoffs) {
          handoff.onPulled();
          handoff.onConsumed();
        }
        yield* Fiber.join(pending);
        if (ending === "interrupted turn") {
          yield* harness.runtime.interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: idAllocator.derive.providerTurn({
              driver: harness.providerThread.driver,
              nativeTurnId: `turn:${attemptId}`,
            }),
          });
        } else if (ending === "query exit") {
          yield* Queue.shutdown(harness.processQueues.at(-1)!);
        } else {
          // Idle release: the turn ended with the input unreported, then the session closes.
          yield* harness.offerAndWait(makeResultFrame({ uuid: "idle-result", result: "Done." }));
        }
        yield* Queue.take(harness.terminalReceipts);
        if (ending === "session close") yield* Scope.close(sessionScope, Exit.void);
        const steps = harness.events.flatMap((event) =>
          event.type === "boundary_messages.updated" ? [event.step] : [],
        );
        const withdrawn = new Set(
          withdrawals.flatMap((withdrawal) => withdrawal.offers.map((offer) => offer.id)),
        );
        const received = harness.events.flatMap((event) =>
          event.type === "boundary_messages.updated" && event.step === "receipt"
            ? event.offers.map((offer) => offer.id)
            : [],
        );
        // Stop's receipt proves which input was removed unread. Input a lost process never
        // reported is unknowable and counts as delivered, so it is never sent twice.
        assert.deepEqual([...withdrawn], ending === "interrupted turn" ? [offers[0]!.id] : []);
        const delivered = (ending === "interrupted turn" ? offers.slice(1) : offers).map(
          (offer) => offer.id,
        );
        if (ending === "session close") {
          assert.deepEqual(steps, []);
          assert.deepEqual(directReceipts, delivered);
        } else {
          assert.deepEqual(steps, ["reserve", "receipt"]);
          assert.deepEqual(received, delivered);
        }
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
  );

  it.effect.each([
    { createdBy: "agent", text: "See the attached screenshot.", interrupt: false },
    { createdBy: "user", text: "See the attached screenshot.", interrupt: false },
    { createdBy: "user", text: "See the attached screenshot.", interrupt: true },
    { createdBy: "user", text: "/review the diff", interrupt: true },
    { createdBy: "user", text: "\n/review the diff", interrupt: true },
  ] as const)(
    "formats Claude's $createdBy steer (interrupt=$interrupt, text=$text)",
    ({ createdBy, text, interrupt }) =>
      Effect.scoped(
        Effect.gen(function* () {
          const harness = yield* makeWakeHarness;
          const idAllocator = yield* IdAllocator.IdAllocatorV2;
          const attemptId = RunAttemptId.make("attempt-agent-steer-note");
          const input = makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId,
            text: "Audit the settings pages.",
            attachments: [],
          });
          yield* harness.runtime.startTurn(input);
          yield* harness.runtime.steerTurn({
            threadId: harness.threadId,
            runId: input.runId,
            providerThread: harness.providerThread,
            providerTurnId: idAllocator.derive.providerTurn({
              driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
              nativeTurnId: `turn:${attemptId}`,
            }),
            ...(interrupt ? { interrupt: true } : {}),
            message: {
              createdBy,
              creationSource: createdBy === "agent" ? "mcp" : "web",
              messageId: MessageId.make("message-agent-steer-note"),
              text,
              attachments: [],
            },
          });
          assert.equal(harness.offeredMessages[1]?.priority, interrupt ? "now" : "next");
          const steer = encodeJson(harness.offeredMessages[1]?.message.content);
          assert.include(steer, text.trim());
          assert.equal(steer.includes("came from another agent"), createdBy === "agent");
          // Claude Code reports cancelled calls as the user refusing them; every steer
          // that can cause that says so, except a slash command the note would break.
          assert.equal(
            steer.includes(ClaudeAdapterV2.CLAUDE_STEER_CANCELLATION_NOTE),
            interrupt && !text.trim().startsWith("/"),
          );
          if (text.trim().startsWith("/")) {
            assert.equal(harness.offeredMessages[1]?.message.content, text.trim());
          }
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
              McpProviderSessions.layer,
              NodeServices.layer,
              NodeCrypto.layer,
            ),
          ),
        ),
      ),
  );

  it.effect("shows a keep-warm stall and pauses it as a usage limit with the hold's reset", () => {
    const sessions: Array<ClaudeKeepWarm.ClaudeKeepWarmSession> = [];
    return Effect.gen(function* () {
      const harness = yield* makeWakeHarnessWithOptions({ close: Queue.shutdown });
      const now = yield* DateTime.now;
      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make("attempt-claude-keep-warm"),
          providerTurnOrdinal: 1,
          text: "Continue.",
          attachments: [],
        }),
      );
      const session = sessions[0]!;
      const turn = (yield* session.turn)!;
      assert.equal(turn.session, WAKE_NATIVE_SESSION);
      const hold = {
        resetAt: DateTime.formatIso(DateTime.add(now, { hours: 2 })),
        releaseAt: DateTime.formatIso(DateTime.add(now, { minutes: 59 })),
      };
      yield* session.show(turn, hold);
      const running = (yield* Queue.take(harness.systemNoticeReceipts)).turnItem;
      assert.deepInclude(running, { status: "running", keepWarm: hold });

      // Releasing ends the notice with a mark that `restore` clears without moving its end.
      yield* session.show(turn, { ...hold, released: true });
      const released = (yield* Queue.take(harness.systemNoticeReceipts)).turnItem;
      assert.deepInclude(released, {
        id: running.id,
        status: "completed",
        keepWarm: { ...hold, released: true },
      });
      // A poll that still lists the released hold does not reopen it.
      yield* session.show(turn, hold);
      assert.deepEqual((yield* session.turn)?.hold, { ...hold, released: true });
      yield* session.show(turn, null);
      yield* TestClock.adjust("5 minutes");
      yield* session.restore(turn);
      const restored = (yield* Queue.take(harness.systemNoticeReceipts)).turnItem;
      const unmarked = { ...released, keepWarm: hold };
      assert.deepEqual({ ...restored, updatedAt: released.updatedAt }, unmarked);
      assert.isNull((yield* session.turn)?.hold);
      // A release that outlives its reset loses the mark on the next poll.
      yield* session.show(turn, hold);
      yield* Queue.take(harness.systemNoticeReceipts);
      yield* session.show(turn, { ...hold, released: true });
      yield* Queue.take(harness.systemNoticeReceipts);
      yield* TestClock.adjust("3 hours");
      yield* session.show(turn, null);
      assert.deepInclude((yield* Queue.take(harness.systemNoticeReceipts)).turnItem, {
        status: "completed",
        keepWarm: hold,
      });
      yield* session.show(turn, hold);
      const reopened = (yield* Queue.take(harness.systemNoticeReceipts)).turnItem;
      assert.notEqual(reopened.id, running.id);
      assert.deepInclude(reopened, {
        status: "running",
        keepWarm: hold,
      });

      const reserve = { ...hold, protectedReserve: true } as const;
      yield* session.show(turn, reserve);
      assert.deepInclude((yield* Queue.take(harness.systemNoticeReceipts)).turnItem, {
        id: reopened.id,
        status: "completed",
      });
      const reserveNotice = (yield* Queue.take(harness.systemNoticeReceipts)).turnItem;
      assert.notEqual(reserveNotice.id, reopened.id);
      yield* session.show(turn, { ...reserve, releaseAt: reserve.resetAt });
      assert.deepInclude((yield* Queue.take(harness.systemNoticeReceipts)).turnItem, {
        id: reserveNotice.id,
        status: "running",
      });
      const shortCap = { ...hold, reason: "short_cap" } as const;
      yield* session.show(turn, shortCap);
      assert.deepInclude((yield* Queue.take(harness.systemNoticeReceipts)).turnItem, {
        id: reserveNotice.id,
        status: "completed",
      });
      const shortCapNotice = (yield* Queue.take(harness.systemNoticeReceipts)).turnItem;
      assert.notEqual(shortCapNotice.id, reserveNotice.id);
      yield* session.show(turn, { ...shortCap, releaseAt: shortCap.resetAt });
      assert.deepInclude((yield* Queue.take(harness.systemNoticeReceipts)).turnItem, {
        id: shortCapNotice.id,
        status: "running",
      });

      // Another client can change the release a turn waits under.
      const until = { ...shortCap, releaseAt: shortCap.resetAt, activeRelease: true } as const;
      yield* session.show(turn, { ...until, permanent: true });
      yield* Queue.take(harness.systemNoticeReceipts);
      yield* session.show(turn, { ...until, overrideUntil: hold.resetAt });
      assert.deepInclude((yield* Queue.take(harness.systemNoticeReceipts)).turnItem, {
        id: shortCapNotice.id,
        keepWarm: { ...until, overrideUntil: hold.resetAt },
      });

      yield* session.pause({ ...turn, hold: shortCap }, shortCap);
      const terminal = yield* Queue.take(harness.terminalReceipts);
      assert.equal(terminal.status, "failed");
      assert.deepInclude(terminal.failure, { class: "usage_limit", resetAt: hold.resetAt });
      const completed = (yield* Queue.take(harness.systemNoticeReceipts)).turnItem;
      assert.deepInclude(completed, { id: shortCapNotice.id, status: "completed" });
      // A poll that read the hold before the turn ended cannot reopen its notice.
      yield* session.show(turn, hold);
      assert.isNull(yield* session.turn);
      assert.lengthOf(
        harness.events.filter(
          (event) => event.type === "turn_item.updated" && event.turnItem.type === "system_notice",
        ),
        16,
      );
    }).pipe(
      Effect.provideService(ClaudeKeepWarm.ClaudeKeepWarm, {
        register: (session) => Effect.sync(() => void sessions.push(session)),
        find: () => Effect.succeed(null),
        forget: Effect.void,
      }),
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    );
  });

  // The held-subagent guard's premise: a T3 steer into a parent blocked on a held foreground
  // subagent moves the subagent to the background before Claude can read the steer, so the
  // parent's wait ends without an interrupt, and the subagent's later result still wakes it.
  it.effect(
    "backgrounds a held foreground subagent before a T3 steer and wakes the parent with its result",
    () => {
      const sessions: Array<ClaudeKeepWarm.ClaudeKeepWarmSession> = [];
      const TOOL_USE_ID = "toolu-held-foreground";
      const TASK_ID = "task-held-foreground";
      return Effect.gen(function* () {
        const moves: Array<{ readonly toolUseId: string; readonly offeredBefore: number }> = [];
        let offeredSoFar = () => -1;
        const harness = yield* makeWakeHarnessWithOptions({
          close: Queue.shutdown,
          backgroundTasks: (toolUseId) =>
            Effect.sync(() => {
              moves.push({ toolUseId, offeredBefore: offeredSoFar() });
              return true;
            }),
        });
        offeredSoFar = () => harness.offeredMessages.length;
        const now = yield* DateTime.now;
        const attemptId = RunAttemptId.make("attempt-held-foreground-subagent");
        const input = makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId,
          providerTurnOrdinal: 1,
          text: "Audit the repo with a subagent.",
          attachments: [],
        });
        yield* harness.runtime.startTurn(input);
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "command_lifecycle",
            command_uuid: harness.promptUuid(0),
            state: "started",
            uuid: "00000000-0000-4000-8000-000000003a00",
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "task_started",
            task_id: TASK_ID,
            tool_use_id: TOOL_USE_ID,
            description: TASK_ID,
            subagent_type: "general-purpose",
            is_backgrounded: false,
            task_type: "local_agent",
            prompt: "Audit.",
            uuid: "00000000-0000-4000-8000-000000003a01",
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        // The router lists the subagent's held request under the parent's session.
        const session = sessions[0]!;
        const turn = (yield* session.turn)!;
        yield* session.show(turn, {
          resetAt: DateTime.formatIso(DateTime.add(now, { hours: 3 })),
          releaseAt: DateTime.formatIso(DateTime.add(now, { minutes: 59 })),
        });
        yield* Queue.take(harness.systemNoticeReceipts);

        const offered = harness.offeredMessages.length;
        const messageId = MessageId.make("message-held-subagent-steer");
        yield* harness.runtime.steerTurn({
          threadId: harness.threadId,
          runId: input.runId,
          providerThread: harness.providerThread,
          providerTurnId: (yield* IdAllocator.IdAllocatorV2).derive.providerTurn({
            driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
            nativeTurnId: `turn:${attemptId}`,
          }),
          message: {
            createdBy: "agent",
            creationSource: "server",
            messageId,
            text: "[T3: your subagent is held by the quota router; T3 moved it to the background.]",
            attachments: [],
          },
        });
        // The move was requested before the steer reached Claude's input queue.
        assert.deepEqual(moves, [{ toolUseId: TOOL_USE_ID, offeredBefore: offered }]);
        assert.equal(harness.offeredMessages.length, offered + 1);

        // Claude reads the steer once the Agent call returns "running in the background".
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "command_lifecycle",
            command_uuid: harness.promptUuid(offered),
            state: "started",
            uuid: "00000000-0000-4000-8000-000000003a02",
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        yield* harness.until(() =>
          harness.events.some(
            (event) =>
              event.type === "steer.updated" &&
              event.messageId === messageId &&
              event.status === "completed",
          ),
        );
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000003a03",
            result: "The audit reports later.",
          }),
        );
        yield* harness.awaitTerminal(1);
        assert.equal(harness.terminalEvents()[0]?.status, "completed");
        // The moved subagent still runs, so the idle parent keeps background work.
        assert.isTrue(yield* harness.hasPendingBackgroundWork);
        // Its wait now shows on its own row, since no turn runs that could show it.
        assert.isNull(yield* session.turn);
        const subagents = yield* session.subagents!;
        assert.equal(subagents?.session, WAKE_NATIVE_SESSION);
        assert.deepEqual(
          subagents?.requesters.map(({ agentId, running }) => [agentId, running]),
          [[TASK_ID, true]],
        );
        const subagentItems = () =>
          harness.events.flatMap((event) =>
            event.type === "turn_item.updated" && event.turnItem.type === "subagent"
              ? [event.turnItem]
              : [],
          );
        const shownBefore = subagentItems().length;
        const wait = {
          kind: "pin",
          resetAt: DateTime.formatIso(DateTime.add(now, { hours: 3 })),
          releaseAt: DateTime.formatIso(DateTime.add(now, { hours: 1 })),
        } as const;
        const named = { hold: wait, taskIds: [TASK_ID], named: true };
        yield* session.showSubagentHold!(named);
        yield* session.showSubagentHold!(named);
        yield* session.showSubagentHold!(null);
        yield* session.showSubagentHold!({ ...named, named: false });
        yield* session.showSubagentHold!(null);
        yield* harness.until(() => subagentItems().length >= shownBefore + 4);
        const [held, ended, unnamed, cleared] = subagentItems().slice(shownBefore);
        assert.deepInclude(held, {
          status: "running",
          routerHold: { ...wait, subagentThreadId: held!.childThreadId! },
        });
        assert.equal(ended?.status, "running");
        assert.isNull(ended?.routerHold);
        assert.deepEqual(unnamed?.routerHold, wait);
        assert.isNull(cleared?.routerHold);
        assert.lengthOf(subagentItems(), shownBefore + 4);

        // The router releases the subagent; its result wakes the idle parent.
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "task_notification",
            task_id: TASK_ID,
            tool_use_id: TOOL_USE_ID,
            status: "completed",
            output_file: `/tmp/${TASK_ID}.output`,
            summary: "AUDITED",
            uuid: "00000000-0000-4000-8000-000000003a04",
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        yield* harness.offerAndWait(wakeTurnInit);
        yield* harness.awaitContinuation(1);
        assert.equal(
          harness.continuationRequests[0]?.notification?.summary,
          `Subagent "${TASK_ID}" finished`,
        );
        assert.isFalse(yield* harness.hasPendingBackgroundWork);
      }).pipe(
        Effect.scoped,
        Effect.provideService(ClaudeKeepWarm.ClaudeKeepWarm, {
          register: (session) => Effect.sync(() => void sessions.push(session)),
          find: () => Effect.succeed(null),
          forget: Effect.void,
        }),
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      );
    },
  );

  // Router rule 1.7 (Dec 10, 2026 held-subagent design): a root blocked in a foreground Agent call
  // sends no request, so its prompt cache expired while a subagent ran or waited at the router.
  // T3 now moves the subagent to the background 5 min before a 1-hour cache expires (2 min for 5).
  describe("foreground subagent guard", () => {
    const TOOL_USE_ID = "toolu-guard-foreground";
    const rootCacheWrite = (uuid: string, ttl: "5m" | "1h") =>
      claudeSdkFrame({
        type: "stream_event",
        event: {
          type: "message_start",
          message: {
            id: `message-${uuid}`,
            usage: {
              input_tokens: 10,
              cache_creation_input_tokens: 1_000,
              cache_creation: {
                ephemeral_5m_input_tokens: ttl === "5m" ? 1_000 : 0,
                ephemeral_1h_input_tokens: ttl === "1h" ? 1_000 : 0,
              },
            },
          },
        },
        parent_tool_use_id: null,
        uuid,
        session_id: WAKE_NATIVE_SESSION,
      });

    it.effect.each([
      {
        name: "moves it 5 minutes before a 1-hour cache expires",
        ttl: "1h",
        moveAtMs: 55 * 60_000,
      },
      {
        name: "moves it 2 minutes before a 5-minute cache expires",
        ttl: "5m",
        moveAtMs: 3 * 60_000,
      },
      // A later root request refreshed the cache, so the move waits for the new expiry.
      {
        name: "waits for the expiry of a later root request",
        ttl: "1h",
        moveAtMs: 65 * 60_000,
        laterRequestAtMs: 10 * 60_000,
      },
      { name: "leaves it alone without a known cache expiry", ttl: undefined, moveAtMs: undefined },
      { name: "leaves a finished subagent alone", ttl: "1h", moveAtMs: undefined, finished: true },
      { name: "does nothing once the turn ended", ttl: "1h", moveAtMs: undefined, turnEnded: true },
      {
        name: "logs a refused move without retrying it",
        ttl: "1h",
        moveAtMs: 55 * 60_000,
        refuse: true,
      },
    ] as const)("$name", (row) =>
      Effect.gen(function* () {
        const calls: Array<string> = [];
        const harness = yield* makeWakeHarnessWithOptions({
          close: Queue.shutdown,
          backgroundTasks: (toolUseId) =>
            Effect.sync(() => calls.push(toolUseId)).pipe(Effect.as(!("refuse" in row))),
        });
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-foreground-subagent-guard"),
            providerTurnOrdinal: 1,
            text: "Audit the repo with a subagent.",
            attachments: [],
          }),
        );
        if (row.ttl !== undefined)
          yield* harness.offerAndWait(
            rootCacheWrite("00000000-0000-4000-8000-000000003c01", row.ttl),
          );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "task_started",
            task_id: "task-guard-foreground",
            tool_use_id: TOOL_USE_ID,
            description: "Audit",
            subagent_type: "general-purpose",
            is_backgrounded: false,
            task_type: "local_agent",
            prompt: "Audit.",
            uuid: "00000000-0000-4000-8000-000000003c02",
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        if ("finished" in row)
          yield* harness.offerAndWait(
            claudeSdkFrame({
              type: "system",
              subtype: "task_notification",
              task_id: "task-guard-foreground",
              tool_use_id: TOOL_USE_ID,
              status: "completed",
              output_file: "/tmp/task-guard-foreground.output",
              summary: "Done.",
              uuid: "00000000-0000-4000-8000-000000003c03",
              session_id: WAKE_NATIVE_SESSION,
            }),
          );
        if ("turnEnded" in row) {
          yield* harness.offerAndWait(
            makeResultFrame({ uuid: "00000000-0000-4000-8000-000000003c05", result: "Done." }),
          );
          yield* harness.awaitTerminal(1);
        }
        if ("laterRequestAtMs" in row) {
          yield* TestClock.adjust(row.laterRequestAtMs);
          yield* harness.offerAndWait(rootCacheWrite("00000000-0000-4000-8000-000000003c04", "1h"));
          yield* TestClock.adjust(55 * 60_000 - row.laterRequestAtMs);
          assert.deepEqual(calls, []);
          yield* TestClock.adjust((row.moveAtMs ?? 0) - 55 * 60_000 - 60_000);
        } else if (row.moveAtMs !== undefined) {
          yield* TestClock.adjust(row.moveAtMs - 60_000);
        }
        if (row.moveAtMs === undefined) {
          yield* TestClock.adjust("2 hours");
          assert.deepEqual(calls, []);
          return;
        }
        assert.deepEqual(calls, []);
        yield* TestClock.adjust(60_000);
        yield* harness.until(() => calls.length > 0);
        assert.deepEqual(calls, [TOOL_USE_ID]);
        // A moved subagent is not moved again.
        yield* TestClock.adjust("2 hours");
        assert.deepEqual(calls, [TOOL_USE_ID]);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
    );
  });

  it.effect("pauses a compaction held by the weekly reserve", () => {
    const sessions: Array<ClaudeKeepWarm.ClaudeKeepWarmSession> = [];
    return Effect.gen(function* () {
      const harness = yield* makeWakeHarnessWithOptions({ close: Queue.shutdown });
      const now = yield* DateTime.now;
      yield* harness.runtime.compactThread!(
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make("attempt-claude-reserve-compaction"),
          providerTurnOrdinal: 1,
          text: "/compact",
          attachments: [],
        }),
      );
      const session = sessions[0]!;
      const turn = (yield* session.turn)!;
      const hold = {
        kind: "pin",
        window: "7d",
        protectedReserve: true,
        resetAt: DateTime.formatIso(DateTime.add(now, { hours: 2 })),
        releaseAt: DateTime.formatIso(DateTime.add(now, { minutes: 5 })),
      } as const;
      yield* session.show(turn, hold);
      const notice = (yield* Queue.take(harness.systemNoticeReceipts)).turnItem;
      assert.deepInclude(notice, { status: "running", keepWarm: hold });

      yield* session.pause({ ...turn, hold }, hold);
      const terminal = yield* Queue.take(harness.terminalReceipts);
      assert.equal(terminal.status, "failed");
      assert.deepInclude(terminal.failure, { class: "usage_limit", resetAt: hold.resetAt });
      assert.deepInclude((yield* Queue.take(harness.systemNoticeReceipts)).turnItem, {
        id: notice.id,
        status: "completed",
      });
    }).pipe(
      Effect.provideService(ClaudeKeepWarm.ClaudeKeepWarm, {
        register: (session) => Effect.sync(() => void sessions.push(session)),
        find: () => Effect.succeed(null),
        forget: Effect.void,
      }),
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    );
  });

  it.effect("shows a timed usage override in later turns and reports its expiry", () => {
    const sessions: Array<ClaudeKeepWarm.ClaudeKeepWarmSession> = [];
    return Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const home = yield* fs.makeTempDirectoryScoped();
      let nativeSessions = 0;
      const harness = yield* makeWakeHarnessWithOptions({
        close: Queue.shutdown,
        freshQueueOnReopen: true,
        environment: { CLAUDE_CONFIG_DIR: home },
        allocateSessionId: Effect.sync(() => `native-keep-warm-carry-${++nativeSessions}`),
      });
      const now = yield* DateTime.now;
      const turnInput = (providerThread: OrchestrationV2ProviderThread, ordinal: number) =>
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread,
          now,
          attemptId: RunAttemptId.make(`attempt-claude-keep-warm-carry-${ordinal}`),
          providerTurnOrdinal: ordinal,
          text: "Continue.",
          attachments: [],
        });
      const runTurn = (
        runtime: ProviderAdapter.ProviderAdapterSessionRuntime,
        providerThread: OrchestrationV2ProviderThread,
        ordinal: number,
      ) =>
        Effect.gen(function* () {
          yield* runtime.startTurn(turnInput(providerThread, ordinal));
          yield* Queue.offer(
            harness.processQueues.at(-1)!,
            makeResultFrame({ uuid: `00000000-0000-4000-8000-00000000090${ordinal}`, result: "" }),
          );
          yield* Queue.take(harness.terminalReceipts);
        });
      yield* harness.runtime.startTurn(turnInput(harness.providerThread, 1));
      const session = sessions[0]!;
      const turn = (yield* session.turn)!;
      const hold = {
        resetAt: DateTime.formatIso(DateTime.add(now, { hours: 2 })),
        releaseAt: DateTime.formatIso(DateTime.add(now, { minutes: 59 })),
      };
      const overrideUntil = DateTime.formatIso(DateTime.add(now, { seconds: 1 }));
      const released = { ...hold, released: true, overrideUntil };
      yield* session.show(turn, {
        ...hold,
        releaseAt: DateTime.formatIso(DateTime.add(now, { minutes: 58 })),
      });
      const running = (yield* Queue.take(harness.systemNoticeReceipts)).turnItem;
      yield* session.show(turn, hold);
      yield* Queue.take(harness.systemNoticeReceipts);
      yield* session.show(turn, released);
      yield* Queue.take(harness.systemNoticeReceipts);
      yield* session.restore(turn, true);
      const restored = (yield* Queue.take(harness.systemNoticeReceipts)).turnItem;
      assert.notEqual(restored.id, running.id);
      assert.deepInclude(restored, {
        startedAt: running.startedAt,
        status: "running",
        keepWarm: hold,
      });
      assert.isTrue(Option.isNone(yield* Queue.poll(harness.systemNoticeReceipts)));

      yield* session.show(turn, released);
      yield* Queue.take(harness.systemNoticeReceipts);
      yield* session.restore(turn);
      assert.deepInclude((yield* Queue.take(harness.systemNoticeReceipts)).turnItem, {
        id: restored.id,
        message: `Run now was turned off at ${DateTime.formatIso(now)}.`,
      });
      yield* session.show(turn, hold);
      yield* Queue.take(harness.systemNoticeReceipts);
      yield* session.show(turn, released);
      assert.deepInclude((yield* Queue.take(harness.systemNoticeReceipts)).turnItem, {
        type: "system_notice",
        message: `Run now is on until ${overrideUntil}.`,
      });
      yield* Queue.offer(
        harness.sdkMessages,
        makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000901", result: "" }),
      );
      yield* Queue.take(harness.terminalReceipts);

      // An idle close ends the adapter session; the thread resumes its conversation in a new one.
      const project = path.join(home, "projects", "test");
      yield* fs.makeDirectory(project, { recursive: true });
      yield* fs.writeFileString(
        path.join(project, "native-keep-warm-carry-1.jsonl"),
        '{"type":"user"}\n',
      );
      const reopened = yield* harness.adapter.openSession({
        threadId: harness.threadId,
        providerSessionId: ProviderSessionId.make("provider-session-claude-keep-warm-carry-2"),
        modelSelection: CLAUDE_TEST_MODEL_SELECTION,
        runtimePolicy: turnInput(harness.providerThread, 1).runtimePolicy,
      });
      yield* reopened.events.pipe(
        Stream.runForEach((event) =>
          event.type === "turn.terminal"
            ? Queue.offer(harness.terminalReceipts, event)
            : event.type === "turn_item.updated" && event.turnItem.type === "system_notice"
              ? Queue.offer(harness.systemNoticeReceipts, event)
              : Effect.void,
        ),
        Effect.forkScoped,
      );
      const resumed = yield* reopened.resumeThread({ providerThread: harness.providerThread });

      // The next turn shows the release, so its banner still offers Stall again.
      yield* runTurn(reopened, resumed, 2);
      // Polled after the turn ended, so a missing notice fails instead of waiting.
      const shown = yield* Queue.poll(harness.systemNoticeReceipts);
      assert.isTrue(Option.isSome(shown));
      const carried = Option.getOrThrow(shown).turnItem;
      assert.notEqual(carried.id, running.id);
      assert.deepInclude(carried, {
        status: "completed",
        keepWarm: released,
      });

      // A fresh conversation in the thread never had the hold, so it offers no Stall again.
      const fresh = yield* reopened.ensureThread({
        threadId: harness.threadId,
        modelSelection: CLAUDE_TEST_MODEL_SELECTION,
        runtimePolicy: turnInput(harness.providerThread, 1).runtimePolicy,
      });
      yield* reopened.startTurn(turnInput(fresh, 3));
      assert.equal(Queue.sizeUnsafe(harness.systemNoticeReceipts), 0);
      // A hold of its own there leaves the first conversation's release alone.
      const freshSession = sessions.at(-1)!;
      yield* freshSession.show((yield* freshSession.turn)!, {
        ...hold,
        releaseAt: DateTime.formatIso(DateTime.add(now, { minutes: 30 })),
      });
      yield* Queue.offer(
        harness.processQueues.at(-1)!,
        makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000903", result: "" }),
      );
      yield* Queue.take(harness.terminalReceipts);
      while (Option.isSome(yield* Queue.poll(harness.systemNoticeReceipts))) {
        // Drop the fresh conversation's own notices.
      }
      yield* runTurn(reopened, resumed, 4);
      const again = yield* Queue.poll(harness.systemNoticeReceipts);
      assert.deepInclude(Option.getOrThrow(again).turnItem, {
        keepWarm: released,
      });

      yield* reopened.startTurn(turnInput(resumed, 5));
      yield* Queue.take(harness.systemNoticeReceipts);
      yield* TestClock.adjust("2 seconds");
      const resumedSession = sessions.at(-1)!;
      yield* resumedSession.show((yield* resumedSession.turn)!, null);
      assert.deepInclude((yield* Queue.take(harness.systemNoticeReceipts)).turnItem, {
        type: "system_notice",
        message: `Run now ended at ${overrideUntil}.`,
      });
      yield* Queue.offer(
        harness.processQueues.at(-1)!,
        makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000905", result: "" }),
      );
      yield* Queue.take(harness.terminalReceipts);
    }).pipe(
      Effect.provideService(ClaudeKeepWarm.ClaudeKeepWarm, {
        register: (session) => Effect.sync(() => void sessions.push(session)),
        find: () => Effect.succeed(null),
        forget: Effect.void,
      }),
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    );
  });

  it.effect.each([
    { known: true, marked: true },
    { known: true, marked: false },
    { known: false, marked: true },
  ])(
    "uses a gateway's assigned-account reset (known: $known, marked: $marked) instead of a retained account reset",
    ({ known, marked }) =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarnessWithOptions({
          environment: { ANTHROPIC_BASE_URL: "https://gateway.example/api" },
        });
        const now = yield* DateTime.now;
        const ownerReset = DateTime.formatIso(
          DateTime.makeUnsafe(DateTime.toEpochMillis(now) + 3_600_000),
        );
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-assigned-account-limit"),
            text: "Continue.",
            ...(marked
              ? {
                  runtimePolicy: {
                    cwd: "/workspace",
                    runtimeMode: "full-access" as const,
                    interactionMode: "default" as const,
                    routerDelegate: true,
                    routerWorker: true,
                  },
                }
              : {}),
            attachments: [],
          }),
        );
        const explanation = known
          ? `Usage limit reached (5h); resets at ${ownerReset}. Retry after this reset.`
          : "Usage limit reached; the pinned account reset is unavailable.";
        yield* Queue.offerAll(harness.sdkMessages, [
          claudeSdkFrame({
            type: "rate_limit_event",
            rate_limit_info: {
              status: "rejected",
              rateLimitType: "five_hour",
              resetsAt: DateTime.toEpochMillis(now) / 1_000 + 7_200,
            },
            uuid: "00000000-0000-4000-8000-000000000672",
            session_id: WAKE_NATIVE_SESSION,
          }),
          makeAssistantErrorFrame({
            uuid: "00000000-0000-4000-8000-000000000673",
            error: "server_error",
          }),
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000674",
            result: `API Error: 503 ${encodeJson({ error: { type: "server_error", message: `quota_admission_limited: ${explanation}` } })}`,
            terminalReason: "api_error",
            isError: true,
            apiErrorStatus: 503,
          }),
        ]);
        yield* harness.until(
          () =>
            harness.terminalEvents().length > 0 ||
            harness.events.some(
              (event) =>
                event.type === "turn_item.updated" &&
                event.turnItem.type === "error" &&
                event.turnItem.retry !== undefined,
            ),
        );
        assert.isAbove(harness.terminalEvents().length, 0);
        const terminal = yield* Queue.take(harness.terminalReceipts);
        assert.equal(terminal.status, "failed");
        if (terminal.status !== "failed") return;
        assert.equal(terminal.failure.class, "usage_limit");
        assert.equal(
          terminal.failure.code,
          known && marked ? "router_work_quota_pause" : "quota_admission_limited",
        );
        assert.equal(terminal.failure.resetAt, known ? ownerReset : null);
        assert.equal(terminal.failure.message, explanation);

        if (marked) return;

        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-compaction-after-gateway-limit"),
            providerTurnOrdinal: 2,
            text: "/compact",
            attachments: [],
          }),
        );
        yield* Queue.offerAll(harness.sdkMessages, [
          claudeSdkFrame({
            type: "system",
            subtype: "status",
            status: null,
            compact_result: "failed",
            compact_error: "Compaction stopped without quota metadata.",
            uuid: "00000000-0000-4000-8000-000000000675",
            session_id: WAKE_NATIVE_SESSION,
          }),
          claudeSdkFrame({
            ...makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000000676",
              result: "",
              numTurns: 0,
              terminalReason: null,
            }),
            local_command: "compact",
          }),
        ]);
        const compaction = yield* Queue.take(harness.terminalReceipts);
        assert.equal(compaction.status, "completed");
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            ServerSettingsService.layerTest({
              usageLimitSources: {
                [UsageLimitSourceId.make("gateway")]: {
                  kind: "cliproxy",
                  enabled: true,
                  url: "https://gateway.example/api",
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
  );

  // Incident: 2026-12-09 main coordinator settings update. An agent's t3_settings_update to the
  // Claude instance rebuilt it and interrupted every live Claude turn. Limits reach the running
  // adapter with each turn's policy instead of its built config.
  it.effect("takes a limit from the turn's policy without a rebuild", () =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarnessWithOptions({ settings: DEFAULT_CLAUDE_SETTINGS });
      const now = yield* DateTime.now;
      let threshold: CompactionLimit | undefined;
      yield* harness.runtime.startTurn({
        ...makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make("attempt-claude-live-auto-compact-limit"),
          text: "Work",
          attachments: [],
          providerTurnOrdinal: 1,
          modelSelection: { ...CLAUDE_TEST_MODEL_SELECTION, options: [] },
        }),
        runtimePolicy: { ...CLAUDE_TEST_RUNTIME_POLICY, compactionLimits: { reminder: 120_000 } },
        threadIdleBeforeMessageMs: null,
        prepareTurnNotices: (notice) =>
          Effect.sync(() => {
            threshold = notice.threshold;
            return undefined;
          }),
      });
      const hook = harness.getOpenedOptions()?.hooks?.UserPromptSubmit?.[0]?.hooks[0];
      assert.isDefined(hook);
      yield* Effect.promise(() =>
        hook!(
          {
            hook_event_name: "UserPromptSubmit",
            session_id: WAKE_NATIVE_SESSION,
            transcript_path: "",
            cwd: "",
            prompt: "Work",
            source: "sdk",
          },
          undefined,
          { signal: new AbortController().signal },
        ),
      );
      assert.equal(threshold, 120_000);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          ServerSettingsService.layerTest(),
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  const scheduledWakeupFrames = (scheduledFor: number) => [
    claudeSdkFrame({
      type: "assistant",
      message: {
        id: "msg-schedule-wakeup",
        model: "claude-sonnet-4-6",
        type: "message",
        role: "assistant",
        content: [
          {
            type: "tool_use",
            id: "toolu_schedule_wakeup",
            name: "ScheduleWakeup",
            input: { delaySeconds: 60, prompt: "Check the build.", reason: "wake" },
          },
        ],
      },
      parent_tool_use_id: null,
      uuid: "00000000-0000-4000-8000-000000000e01",
      session_id: WAKE_NATIVE_SESSION,
    }),
    claudeSdkFrame({
      type: "user",
      message: {
        role: "user",
        content: [
          { type: "tool_result", tool_use_id: "toolu_schedule_wakeup", content: "Scheduled." },
        ],
      },
      tool_use_result: { scheduledFor },
      parent_tool_use_id: null,
      uuid: "00000000-0000-4000-8000-000000000e02",
      session_id: WAKE_NATIVE_SESSION,
    }),
  ];

  it.effect("owes the agent a due wakeup's turn until that turn ends", () =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarnessWithOptions();
      const owesWake = harness.runtime.owesAnyBackgroundWake!;
      const now = yield* DateTime.now;
      const turn = {
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now,
        attachments: [],
      };
      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          ...turn,
          attemptId: RunAttemptId.make("attempt-claude-schedule-wakeup"),
          text: "Wake up in a minute.",
        }),
      );
      for (const frame of scheduledWakeupFrames(DateTime.toEpochMillis(now) + 60_000))
        yield* harness.offerAndWait(frame);
      yield* harness.offerAndWait(turnOneResult);
      yield* harness.awaitTerminal(1);
      assert.isTrue(yield* harness.hasPendingBackgroundWork);

      // Claude's turn has started, but its first message is still minutes away.
      yield* TestClock.adjust("60 seconds");
      yield* harness.offerAndWait(wakeTurnInit);
      yield* harness.awaitContinuation(1);
      assert.isFalse(yield* harness.hasPendingBackgroundWork);
      assert.isTrue(yield* owesWake);

      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          ...turn,
          attemptId: RunAttemptId.make("attempt-claude-schedule-wakeup-fired"),
          text: "Check the build.",
          providerTurnOrdinal: 2,
          messageCreatedBy: "agent",
          messageCreationSource: "provider",
        }),
      );
      yield* harness.offerAndWait(
        makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000d03", result: "It passed." }),
      );
      yield* harness.awaitTerminal(2);
      assert.isFalse(yield* owesWake);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect(
    "keeps a background command running when only the provider compaction limit changes",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarnessWithOptions({
          settings: DEFAULT_CLAUDE_SETTINGS,
          freshQueueOnReopen: true,
        });
        const now = yield* DateTime.now;
        const turn = (ordinal: number, provider: number) =>
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make(`attempt-claude-limit-change-${ordinal}`),
            text: "Continue",
            attachments: [],
            providerTurnOrdinal: ordinal,
            nativeThreadHasTurns: ordinal > 1,
            runtimePolicy: { ...CLAUDE_TEST_RUNTIME_POLICY, compactionLimits: { provider } },
          });
        const launchedWindow = () => {
          const settings = harness.getOpenedOptions()?.settings;
          return typeof settings === "object"
            ? settings.env?.CLAUDE_CODE_AUTO_COMPACT_WINDOW
            : undefined;
        };
        yield* harness.runtime.startTurn(turn(1, 100_000));
        const firstWindow = launchedWindow();
        yield* harness.offerAndWait(wakeTaskStarted);
        yield* harness.offerAndWait(turnOneResult);
        yield* Queue.take(harness.terminalReceipts);
        assert.isTrue(yield* harness.hasPendingBackgroundWork);

        yield* harness.runtime.startTurn(turn(2, 120_000));
        assert.lengthOf(harness.processQueues, 1);
        yield* harness.offerAndWait(
          makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000b02", result: "Done." }),
        );
        yield* Queue.take(harness.terminalReceipts);

        // Once the command ends, the next turn reopens Claude with the new limit.
        yield* harness.offerAndWait(wakeNotification);
        assert.isFalse(yield* harness.hasPendingBackgroundWork);
        yield* harness.runtime.startTurn(turn(3, 120_000));
        assert.lengthOf(harness.processQueues, 2);
        assert.notEqual(launchedWindow(), firstWindow);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
  );

  // Incident: 2026-12-09 main coordinator settings update. autoCompactWindow went into the launch
  // environment from the built config, so changing it had to rebuild the instance and end turns.
  it.effect("launches Claude with the saved auto-compact window without a rebuild", () =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarnessWithOptions({
        settings: { ...DEFAULT_CLAUDE_SETTINGS, autoCompactWindow: "150000" },
      });
      const now = yield* DateTime.now;
      yield* harness.runtime.startTurn({
        ...makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make("attempt-claude-live-auto-compact-window"),
          text: "Work",
          attachments: [],
          providerTurnOrdinal: 1,
          modelSelection: { ...CLAUDE_TEST_MODEL_SELECTION, options: [] },
        }),
        threadIdleBeforeMessageMs: null,
      });
      const settings = harness.getOpenedOptions()?.settings as
        | { readonly env?: Record<string, string>; readonly autoCompactWindow?: number }
        | undefined;
      assert.equal(settings?.env?.CLAUDE_CODE_AUTO_COMPACT_WINDOW, "300000");
      assert.equal(settings?.autoCompactWindow, 300_000);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          ServerSettingsService.layerTest({
            providerInstances: {
              [ClaudeAdapterV2.CLAUDE_DEFAULT_INSTANCE_ID]: {
                driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
                config: { autoCompactWindow: "300000" },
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
  );

  it.effect("times a question out by the saved question wait without a rebuild", () =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarness;
      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("attempt-claude-live-question-wait"),
          text: "Ask what to deploy.",
          attachments: [],
        }),
      );
      const question = {
        questions: [
          {
            header: "Target",
            question: "Where should this deploy?",
            options: [
              { label: "Production", description: "Deploy to production." },
              { label: "Staging", description: "Deploy to staging." },
            ],
            multiSelect: false,
          },
        ],
      };
      const decision = yield* Effect.promise(() =>
        harness.getOpenedOptions()!.canUseTool!("AskUserQuestion", question, {
          signal: new AbortController().signal,
          toolUseID: "tool-live-question-wait",
          requestId: "request-live-question-wait",
        }),
      ).pipe(Effect.forkScoped);
      yield* harness.until(() =>
        harness.events.some((event) => event.type === "runtime_request.updated"),
      );
      // The built config waits 59 minutes; the saved one allows 2.
      yield* TestClock.adjust(2 * 60_000 - 1_000);
      assert.isUndefined(decision.pollUnsafe());
      yield* TestClock.adjust("1 second");
      const result = yield* Fiber.join(decision);
      assert.equal(result?.behavior, "deny");
      if (result?.behavior !== "deny") return;
      assert.include(result.message, "No answer after 2m:");
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          ServerSettingsService.layerTest({
            providerInstances: {
              [ClaudeAdapterV2.CLAUDE_DEFAULT_INSTANCE_ID]: {
                driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
                config: { questionMinWaitMinutes: 1, questionMaxWaitMinutes: 2 },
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
  );

  it.effect(
    "strips the legacy wait header from the inherited environment and launch settings",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarnessWithOptions({
          settings: {
            ...DEFAULT_CLAUDE_SETTINGS,
            launchArgs: `--settings '{"env":{"ANTHROPIC_BASE_URL":"https://gateway.example/api","ANTHROPIC_CUSTOM_HEADERS":"X-Team: blue\\nX-T3-Wait-When-Out: 0"}}'`,
          },
          environment: { ANTHROPIC_CUSTOM_HEADERS: "X-Env: keep\nx-t3-wait-when-out: 1" },
        });
        const now = yield* DateTime.now;
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-no-wait-header"),
            text: "Continue",
            attachments: [],
            providerTurnOrdinal: 1,
          }),
        );
        const options = harness.getOpenedOptions();
        assert.equal(options?.env?.ANTHROPIC_CUSTOM_HEADERS, "X-Env: keep");
        const settings = options?.settings;
        assert.equal(
          typeof settings === "object" ? settings.env?.ANTHROPIC_CUSTOM_HEADERS : undefined,
          "X-Team: blue",
        );
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            NodeCrypto.layer,
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
          ),
        ),
      ),
  );

  it.effect.each([
    { baseUrl: "https://gateway.example/api", router: true },
    { baseUrl: "https://other.example/api", router: false },
    { baseUrl: "https://api.anthropic.com", router: false },
  ])("marks agent-started runs for a quota router only ($baseUrl)", ({ baseUrl, router }) =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarnessWithOptions({
        settings: {
          ...DEFAULT_CLAUDE_SETTINGS,
          launchArgs: `--settings '{"env":{"ANTHROPIC_BASE_URL":"${baseUrl}","ANTHROPIC_CUSTOM_HEADERS":"X-Team: blue\\nX-T3-Router-Delegate: 0\\nX-T3-Router-Worker: 0"}}'`,
        },
        freshQueueOnReopen: true,
      });
      const now = yield* DateTime.now;
      const turn = (ordinal: number, delegated: boolean) =>
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make(`attempt-router-delegate-${ordinal}`),
          text: "Continue",
          attachments: [],
          providerTurnOrdinal: ordinal,
          nativeThreadHasTurns: ordinal > 1,
          runtimePolicy: {
            runtimeMode: "full-access",
            interactionMode: "default",
            cwd: "/workspace",
            ...(delegated ? { routerDelegate: true, routerWorker: true } : {}),
          },
        });

      yield* harness.runtime.startTurn(turn(1, true));
      const delegatedHeaders = harness.getOpenedOptions()?.env?.ANTHROPIC_CUSTOM_HEADERS ?? "";
      if (router)
        assert.equal(
          delegatedHeaders,
          "X-Team: blue\nX-T3-Router-Delegate: 1\nX-T3-Router-Worker: 1",
        );
      else assert.notInclude(delegatedHeaders, ": 1");
      yield* Queue.offer(harness.sdkMessages, turnOneResult);
      yield* Queue.take(harness.terminalReceipts);

      // A user's turn reopens a marked query without either mark; marks no hub gets keep it live.
      yield* harness.runtime.startTurn(turn(2, false));
      assert.lengthOf(harness.processQueues, router ? 2 : 1);
      assert.notInclude(harness.getOpenedOptions()?.env?.ANTHROPIC_CUSTOM_HEADERS ?? "", ": 1");
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          ServerSettingsService.layerTest({
            usageLimitSources: {
              [UsageLimitSourceId.make("gateway")]: {
                kind: "cliproxy",
                enabled: true,
                url: "https://gateway.example/api",
                managementKey: "",
              },
            },
          }),
          NodeServices.layer,
          NodeCrypto.layer,
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
        ),
      ),
    ),
  );

  const routerHubLayer = Layer.mergeAll(
    ServerSettingsService.layerTest({
      usageLimitSources: {
        [UsageLimitSourceId.make("gateway")]: {
          kind: "cliproxy",
          enabled: true,
          url: "https://gateway.example/api",
          managementKey: "",
        },
      },
    }),
    NodeServices.layer,
    NodeCrypto.layer,
    IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
    McpProviderSessions.layer,
  );
  // A request that writes a 5-minute prompt cache, so the live process knows when it goes cold.
  const cacheWrite = (uuid: string) =>
    claudeSdkFrame({
      type: "stream_event",
      event: {
        type: "message_start",
        message: {
          id: `message-${uuid}`,
          usage: {
            input_tokens: 10,
            cache_creation_input_tokens: 1_000,
            cache_creation: { ephemeral_5m_input_tokens: 1_000, ephemeral_1h_input_tokens: 0 },
          },
        },
      },
      parent_tool_use_id: null,
      uuid,
      session_id: WAKE_NATIVE_SESSION,
    });
  const routerMarksHarness = (baseUrl: string, lostStdioRoute = () => false) =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarnessWithOptions({
        lostStdioRoute,
        settings: {
          ...DEFAULT_CLAUDE_SETTINGS,
          launchArgs: `--settings '{"env":{"ANTHROPIC_BASE_URL":"${baseUrl}","ANTHROPIC_CUSTOM_HEADERS":"X-Team: blue\\nX-T3-Router-Delegate: 0\\nX-T3-Router-Worker: 0\\nX-T3-Router-Coordinator: 0\\nX-T3-Router-Thread: thread:parent"}}'`,
        },
        freshQueueOnReopen: true,
      });
      const now = yield* DateTime.now;
      const turn = (
        ordinal: number,
        marks: Pick<
          ProviderAdapter.ProviderAdapterRuntimePolicy,
          "routerDelegate" | "routerWorker" | "routerCoordinator"
        >,
      ) =>
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make(`attempt-router-marks-${ordinal}`),
          text: "Continue",
          attachments: [],
          providerTurnOrdinal: ordinal,
          nativeThreadHasTurns: ordinal > 1,
          runtimePolicy: {
            runtimeMode: "full-access",
            interactionMode: "default",
            cwd: "/workspace",
            ...marks,
          },
        });
      const wake = (ordinal: number) => {
        const input = turn(ordinal, {});
        return {
          ...input,
          message: {
            ...input.message,
            createdBy: "agent" as const,
            creationSource: "provider" as const,
          },
        };
      };
      const finish = (uuid: string) =>
        Effect.gen(function* () {
          yield* Queue.offerAll(harness.processQueues.at(-1)!, [
            cacheWrite(`${uuid}-start`),
            makeResultFrame({ uuid, result: "Done." }),
          ]);
          yield* Queue.take(harness.terminalReceipts);
        });
      const pending = (coordinator: boolean) =>
        harness.runtime.routerCoordinatorPendingForThread!(harness.providerThread, coordinator);
      const headers = () => harness.getOpenedOptions()?.env?.ANTHROPIC_CUSTOM_HEADERS ?? "";
      // The router knows its main coordinator by T3 thread, in whatever Claude session it runs.
      const coordinatorHeaders = `X-Team: blue\nX-T3-Router-Coordinator: 1\nX-T3-Router-Thread: ${harness.threadId}`;
      return { harness, turn, wake, finish, pending, headers, coordinatorHeaders };
    });

  it.effect.each([
    { baseUrl: "https://gateway.example/api", router: true },
    { baseUrl: "https://other.example/api", router: false },
    { baseUrl: "https://api.anthropic.com", router: false },
  ])("marks coordinator threads for a quota router only ($baseUrl)", ({ baseUrl, router }) =>
    Effect.gen(function* () {
      const { harness, turn, finish, pending, headers, coordinatorHeaders } =
        yield* routerMarksHarness(baseUrl);

      yield* harness.runtime.startTurn(turn(1, { routerDelegate: true, routerWorker: true }));
      if (router)
        assert.equal(headers(), "X-Team: blue\nX-T3-Router-Delegate: 1\nX-T3-Router-Worker: 1");
      else {
        assert.notInclude(headers(), ": 1");
        assert.notInclude(headers(), "X-T3-Router-Thread");
      }
      yield* finish("00000000-0000-4000-8000-000000000a01");

      // Marked while its task is still open: Coordinator alone changes. With no background work
      // the warm process reopens at once; the resumed session reads the cache fully.
      yield* harness.runtime.startTurn(turn(2, { routerCoordinator: true }));
      assert.lengthOf(harness.processQueues, router ? 2 : 1);
      if (router) assert.equal(headers(), coordinatorHeaders);
      else {
        assert.notInclude(headers(), ": 1");
        assert.notInclude(headers(), "X-T3-Router-Thread");
      }
      assert.isFalse(yield* pending(true));
    }).pipe(Effect.scoped, Effect.provide(routerHubLayer)),
  );

  // regression: after an account move a finished task's wake opened a new process, which lost its
  // output, or failed while another task ran.
  it.effect("keeps background work and its wakes in their process after an account move", () =>
    Effect.gen(function* () {
      const { harness, turn } = yield* routerMarksHarness("https://gateway.example/api");
      const work = Effect.suspend(() =>
        harness.runtime.workHoldingAccountMove!(harness.providerThread),
      );
      const otherTask = {
        task_id: "other-task",
        tool_use_id: "toolu_other_task",
        description: "Audit",
        task_type: "local_agent",
      };
      const moved = (ordinal: number) => ({ ...turn(ordinal, {}), dropMismatchedThinking: true });
      yield* harness.runtime.startTurn(turn(1, {}));
      yield* harness.offerAndWait(wakeTaskStarted);
      yield* harness.offerAndWait(claudeSdkFrame({ ...wakeTaskStarted, ...otherTask }));
      yield* harness.offerAndWait(turnOneResult);
      yield* Queue.take(harness.terminalReceipts);
      assert.deepEqual(yield* work, [WAKE_TASK_DESCRIPTION, "Audit"]);

      // Claude reads the finished task's output only in its wake, so until then it still counts.
      yield* harness.offerAndWait(wakeNotification);
      assert.deepEqual(yield* work, [WAKE_TASK_DESCRIPTION, "Audit"]);
      yield* harness.offerAndWait(wakeTurnInit);
      const wake = (ordinal: number) =>
        Effect.gen(function* () {
          const input = moved(ordinal);
          yield* harness.runtime.startTurn({
            ...input,
            message: { ...input.message, createdBy: "agent", creationSource: "provider" },
          });
          yield* harness.offerAndWait(
            makeResultFrame({
              uuid: `00000000-0000-4000-8000-000000000b0${ordinal}`,
              result: WAKE_ASSISTANT_TEXT,
            }),
          );
          assert.equal((yield* Queue.take(harness.terminalReceipts)).status, "completed");
          assert.lengthOf(harness.processQueues, 1);
        });
      yield* wake(2);

      assert.deepEqual(yield* work, ["Audit"]);
      yield* harness.offerAndWait(claudeSdkFrame({ ...wakeNotification, ...otherTask }));
      assert.deepEqual(yield* work, ["Audit"]);
      yield* wake(3);

      // A scheduled job stays in the process for good, so it holds nothing.
      const stopHooks = harness.getOpenedOptions()?.hooks?.Stop ?? [];
      for (const hook of stopHooks.flatMap((matcher) => matcher.hooks))
        yield* Effect.promise((signal) =>
          hook(
            {
              hook_event_name: "Stop",
              session_id: "native",
              transcript_path: "/tmp/transcript.jsonl",
              cwd: "/tmp",
              stop_hook_active: false,
              session_crons: [
                { id: "nightly", schedule: "13 0 * * *", recurring: true, prompt: "Go." },
              ],
            },
            undefined,
            { signal },
          ),
        );
      assert.isTrue(yield* harness.hasPendingBackgroundWork);
      assert.isEmpty(yield* work);
      yield* harness.runtime.startTurn(moved(4));
      assert.lengthOf(harness.processQueues, 2);
      assert.isEmpty(yield* work);
    }).pipe(Effect.scoped, Effect.provide(routerHubLayer)),
  );

  // regression: on 2026-12-22 a delegate compacted itself while its watcher ran. The compaction asked
  // for no Delegate mark, so it was refused, and the parent was told that the task failed.
  it.effect("a compaction keeps the process and its marks while background work runs", () =>
    Effect.gen(function* () {
      const { harness, turn, wake, finish, headers } = yield* routerMarksHarness(
        "https://gateway.example/api",
      );
      const compaction = (ordinal: number) => {
        const input = turn(ordinal, { routerWorker: true });
        return { ...input, message: { ...input.message, text: "/compact" } };
      };
      const delegated = { routerDelegate: true, routerWorker: true };
      yield* harness.runtime.startTurn(turn(1, delegated));
      yield* harness.offerAndWait(wakeTaskStarted);
      yield* harness.offerAndWait(turnOneResult);
      yield* Queue.take(harness.terminalReceipts);

      yield* harness.runtime.startTurn(compaction(2));
      yield* finish("00000000-0000-4000-8000-000000000c01");
      yield* harness.runtime.startTurn(turn(3, delegated));
      yield* finish("00000000-0000-4000-8000-000000000c02");
      assert.lengthOf(harness.processQueues, 1);
      assert.isTrue(yield* harness.hasPendingBackgroundWork);

      // The command is over, but its result has not reached the agent yet.
      yield* harness.offerAndWait(wakeNotification);
      yield* harness.runtime.startTurn(compaction(4));
      yield* finish("00000000-0000-4000-8000-000000000c03");
      assert.lengthOf(harness.processQueues, 1);
      yield* harness.offerAndWait(wakeTurnInit);
      yield* harness.runtime.startTurn(wake(5));
      yield* finish("00000000-0000-4000-8000-000000000c04");
      assert.lengthOf(harness.processQueues, 1);

      // With no work to lose it sends its own marks. With no quota left, the router waits with a cold
      // Worker compaction but refuses a cold Delegate one.
      yield* harness.runtime.startTurn(compaction(6));
      assert.lengthOf(harness.processQueues, 2);
      assert.equal(headers(), "X-Team: blue\nX-T3-Router-Worker: 1");
    }).pipe(Effect.scoped, Effect.provide(routerHubLayer)),
  );

  it.effect.each([
    {
      message: "a scheduled prompt in a delegate whose task is done",
      started: { routerDelegate: true, routerWorker: true },
      next: { routerWorker: true },
    },
    {
      message: "a person's message after a scheduled run started the command",
      started: { routerWorker: true },
      next: {},
    },
    {
      message: "a scheduled prompt after a person's turn started the command",
      started: {},
      next: { routerWorker: true },
    },
  ])("$message keeps the process and its marks while background work runs", ({ started, next }) =>
    Effect.gen(function* () {
      const { harness, turn, wake, finish, headers } = yield* routerMarksHarness(
        "https://gateway.example/api",
      );
      yield* harness.runtime.startTurn(turn(1, started));
      yield* harness.offerAndWait(wakeTaskStarted);
      yield* harness.offerAndWait(turnOneResult);
      yield* Queue.take(harness.terminalReceipts);

      yield* harness.runtime.startTurn(turn(2, next));
      yield* finish("00000000-0000-4000-8000-000000000d01");
      assert.isTrue(yield* harness.hasPendingBackgroundWork);

      // The command is over, but its result has not reached the agent yet.
      yield* harness.offerAndWait(wakeNotification);
      yield* harness.runtime.startTurn(turn(3, next));
      yield* finish("00000000-0000-4000-8000-000000000d02");
      yield* harness.offerAndWait(wakeTurnInit);
      yield* harness.runtime.startTurn(wake(4));
      yield* finish("00000000-0000-4000-8000-000000000d03");
      assert.lengthOf(harness.processQueues, 1);

      yield* harness.runtime.startTurn(turn(5, next));
      assert.lengthOf(harness.processQueues, 2);
      assert.notInclude(headers(), "X-T3-Router-Delegate: 1");
      assert.equal(headers().includes("X-T3-Router-Worker: 1"), next.routerWorker === true);

      // A pending ScheduleWakeup lives only in the process, so other marks must not cancel it.
      const later = DateTime.toEpochMillis(yield* DateTime.now) + 60_000;
      for (const frame of scheduledWakeupFrames(later)) yield* harness.offerAndWait(frame);
      yield* finish("00000000-0000-4000-8000-000000000d04");
      yield* harness.runtime.startTurn(turn(6, started));
      assert.lengthOf(harness.processQueues, 2);
    }).pipe(Effect.scoped, Effect.provide(routerHubLayer)),
  );

  it.effect("defers only new MCP servers until the shell result has been read", () =>
    Effect.gen(function* () {
      let lost = false;
      const { harness, turn, wake, finish } = yield* routerMarksHarness(
        "https://gateway.example/api",
        () => lost,
      );
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      const http = (name: string, value = "one"): ResolvedMcpServer => ({
        name,
        transport: {
          type: "http",
          url: "https://example.invalid/mcp",
          headers: [{ name: "X-Test", value, sensitive: true }],
        },
      });
      const original = http("original");
      const extra = http("extra");
      const command: ResolvedMcpServer = {
        name: "command",
        transport: { type: "stdio", command: "files", args: [], env: [] },
      };
      const set = (
        servers: ResolvedMcpServer[],
        authorizationHeader = "test",
        skills: string[] = [],
        disabled: string[] = [],
      ) =>
        sessions.set({
          threadId: harness.threadId,
          environmentId: EnvironmentId.make("test"),
          providerSessionId: "synthetic",
          providerInstanceId: ClaudeAdapterV2.CLAUDE_DEFAULT_INSTANCE_ID,
          endpoint: "https://example.invalid/t3",
          authorizationHeader,
          browserToolsAvailable: true,
          tools: agentTools(servers, skills, disabled),
        });
      yield* set([original]);
      yield* harness.runtime.startTurn(turn(1, {}));
      yield* harness.offerAndWait(wakeTaskStarted);
      yield* harness.offerAndWait(turnOneResult);
      yield* Queue.take(harness.terminalReceipts);
      let ordinal = 1;
      const refuse = Effect.fnUntraced(function* (
        policy: Partial<ProviderAdapter.ProviderAdapterRuntimePolicy> = {},
      ) {
        const input = turn(++ordinal, {});
        const error = yield* harness.runtime
          .startTurn({ ...input, runtimePolicy: { ...input.runtimePolicy, ...policy } })
          .pipe(Effect.flip);
        assert.instanceOf(
          error.cause,
          ClaudeAdapterV2.ClaudeBackgroundWorkBlocksQueryReplacementError,
        );
        assert.isTrue(yield* harness.hasPendingBackgroundWork);
      });
      for (const servers of [
        [],
        [extra],
        [http("original", "two")],
        [http("original", "two"), extra],
      ]) {
        yield* set(servers);
        yield* refuse();
      }
      const both = [original, extra];
      yield* set(both, "changed");
      yield* refuse();
      yield* set(both, "test", ["review"]);
      yield* refuse();
      yield* set(both, "test", [], ["off"]);
      yield* refuse();
      yield* set(both);
      yield* refuse({ runtimeMode: "approval-required" });
      yield* refuse({ environment: { LOGIN: Redacted.make("different") } });
      lost = true;
      yield* refuse();
      lost = false;
      assert.lengthOf(harness.offeredMessages, 1);
      for (const servers of [
        both,
        both,
        [original, http("extra", "two")],
        [original],
        [original, command],
      ]) {
        yield* set(servers);
        yield* harness.runtime.startTurn(turn(++ordinal, {}));
        yield* finish("result-" + ordinal);
        assert.isTrue(yield* harness.hasPendingBackgroundWork);
        assert.lengthOf(harness.processQueues, 1);
      }
      yield* harness.offerAndWait(wakeNotification);
      yield* harness.offerAndWait(wakeTurnInit);
      yield* harness.runtime.startTurn(wake(++ordinal));
      yield* finish("wake-result");
      assert.lengthOf(harness.processQueues, 1);
      for (const uuid of ["reopened", "reused"]) {
        yield* harness.runtime.startTurn(turn(++ordinal, {}));
        assert.lengthOf(harness.processQueues, 2);
        assert.isDefined(harness.getOpenedOptions()?.mcpServers?.command);
        yield* finish(uuid);
      }
    }).pipe(Effect.scoped, Effect.provide(routerHubLayer)),
  );

  it.effect("keeps a Coordinator change pending only while background work runs", () =>
    Effect.gen(function* () {
      const { harness, turn, wake, finish, pending, headers, coordinatorHeaders } =
        yield* routerMarksHarness("https://gateway.example/api");
      yield* harness.runtime.startTurn(turn(1, { routerDelegate: true, routerWorker: true }));
      yield* harness.offerAndWait(wakeTaskStarted);
      yield* harness.offerAndWait(cacheWrite("00000000-0000-4000-8000-000000000a21"));
      yield* harness.offerAndWait(turnOneResult);
      yield* Queue.take(harness.terminalReceipts);
      assert.isTrue(yield* harness.hasPendingBackgroundWork);

      // A reopen would end the background command, so the process keeps its marks and the turn
      // is never refused for a marks-only change.
      yield* harness.runtime.startTurn(turn(2, { routerCoordinator: true }));
      assert.lengthOf(harness.processQueues, 1);
      assert.include(headers(), "X-T3-Router-Delegate: 1");
      assert.notInclude(headers(), "X-T3-Router-Thread");
      assert.isTrue(yield* pending(true));
      yield* finish("00000000-0000-4000-8000-000000000a22");

      // Once the agent has the result, the next turn reopens with the Coordinator mark alone.
      yield* harness.offerAndWait(wakeNotification);
      yield* harness.offerAndWait(wakeTurnInit);
      yield* harness.runtime.startTurn(wake(3));
      yield* finish("00000000-0000-4000-8000-000000000a23");
      assert.lengthOf(harness.processQueues, 1);
      yield* harness.runtime.startTurn(turn(4, { routerCoordinator: true }));
      assert.lengthOf(harness.processQueues, 2);
      assert.equal(headers(), coordinatorHeaders);
      assert.isFalse(yield* pending(true));
    }).pipe(Effect.scoped, Effect.provide(routerHubLayer)),
  );

  describe("compaction", () => {
    const compactInput = (
      harness: {
        readonly threadId: ThreadId;
        readonly providerThread: OrchestrationV2ProviderThread;
      },
      now: DateTime.Utc,
      promptCacheExpiresAt?: DateTime.Utc,
    ) =>
      makeClaudeTestTurnInput({
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now,
        attemptId: RunAttemptId.make("attempt-compact"),
        text: "/compact",
        attachments: [],
        providerTurnOrdinal: 2,
        nativeThreadHasTurns: true,
        ...(promptCacheExpiresAt === undefined ? {} : { promptCacheExpiresAt }),
      });

    it.effect("keeps a live process with background work during compaction", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarnessWithOptions();
        const now = yield* DateTime.now;
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-before-warm-compact"),
            text: "Audit in the background.",
            attachments: [],
          }),
        );
        const liveOptions = harness.getOpenedOptions();
        yield* harness.offerAndWait(wakeTaskStarted);
        yield* harness.offerAndWait(turnOneResult);
        yield* Queue.take(harness.terminalReceipts);
        assert.isTrue(yield* harness.hasPendingBackgroundWork);

        yield* harness.runtime.compactThread!(compactInput(harness, now));
        assert.strictEqual(harness.getOpenedOptions(), liveOptions);
        assert.deepEqual(harness.offeredMessages[1]?.message.content, "/compact");
        assert.isTrue(yield* harness.hasPendingBackgroundWork);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            NodeCrypto.layer,
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
          ),
        ),
      ),
    );

    // regression: on 2026-12-24 an idle compaction was refused twice while a command ran. The cache
    // expired, and the next turns wrote 394k and 428k tokens again.
    it.effect("runs an idle compaction beside background work in the same process", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarnessWithOptions({ environment: {} });
        const now = yield* DateTime.now;
        const turn = (attemptId: string, providerTurnOrdinal: number) =>
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make(attemptId),
            text: "Audit in the background.",
            attachments: [],
            providerTurnOrdinal,
          });
        yield* harness.runtime.startTurn(turn("attempt-before-idle-compact", 1));
        const liveOptions = harness.getOpenedOptions();
        yield* harness.offerAndWait(wakeTaskStarted);
        yield* harness.offerAndWait(turnOneResult);
        yield* Queue.take(harness.terminalReceipts);

        const idleInput = {
          ...compactInput(harness, now, DateTime.add(now, { minutes: 2 })),
          idleCompaction: true as const,
        };
        // An account move still needs its own process, and a changed policy still skips.
        const accountMove = yield* harness.runtime.compactThread!({
          ...idleInput,
          message: {
            ...idleInput.message,
            messageId: MessageId.make("account-move-compact:background-work:1"),
          },
        }).pipe(Effect.flip);
        const otherPolicy = { ...CLAUDE_TEST_RUNTIME_POLICY, planUsageOnly: true };
        const sent = yield* harness.runtime
          .startTurn({
            ...turn("attempt-replacing-process", 2),
            runtimePolicy: otherPolicy,
          })
          .pipe(Effect.flip);
        for (const refused of [accountMove, sent])
          assert.instanceOf(
            refused.cause,
            ClaudeAdapterV2.ClaudeBackgroundWorkBlocksQueryReplacementError,
          );
        const skipped = yield* harness.runtime.compactThread!({
          ...idleInput,
          runtimePolicy: otherPolicy,
        }).pipe(Effect.flip);
        assert.deepInclude(skipped.cause, {
          _tag: "ProviderAdapterProtocolError",
          reason: "idle_compaction_skipped",
          detail: "Claude still had background or scheduled work.",
        });
        assert.isTrue(refusedBeforePrompt(skipped));
        assert.lengthOf(harness.offeredMessages, 1);

        yield* harness.runtime.compactThread!(idleInput);
        assert.strictEqual(harness.getOpenedOptions(), liveOptions);
        assert.deepEqual(harness.offeredMessages[1]?.message.content, "/compact");
        assert.isTrue(yield* harness.hasPendingBackgroundWork);
        yield* harness.offerAndWait(
          makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000e04", result: "" }),
        );
        yield* harness.awaitTerminal(2);

        // The command is over and its wake comes next, so a compaction must not get ahead of it.
        yield* harness.offerAndWait(wakeNotification);
        const owed = yield* harness.runtime.compactThread!({
          ...idleInput,
          attemptId: RunAttemptId.make("attempt-compact-before-owed-wake"),
        }).pipe(Effect.flip);
        assert.deepInclude(owed.cause, { reason: "idle_compaction_skipped" });
        assert.lengthOf(harness.offeredMessages, 2);
        yield* harness.offerAndWait(wakeTurnInit);
        yield* harness.awaitContinuation(1);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            NodeCrypto.layer,
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
          ),
        ),
      ),
    );

    it.effect("a pending wakeup still fires after an idle compaction", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarnessWithOptions({ environment: {} });
        const now = yield* DateTime.now;
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-wakeup-before-idle-compact"),
            text: "Wake up in a minute.",
            attachments: [],
          }),
        );
        const liveOptions = harness.getOpenedOptions();
        for (const frame of scheduledWakeupFrames(DateTime.toEpochMillis(now) + 60_000))
          yield* harness.offerAndWait(frame);
        yield* harness.offerAndWait(turnOneResult);
        yield* harness.awaitTerminal(1);

        const idleInput = {
          ...compactInput(harness, now, DateTime.add(now, { minutes: 2 })),
          idleCompaction: true as const,
        };
        // Only a new process could run this one, and that would cancel the wakeup.
        const skipped = yield* harness.runtime.compactThread!({
          ...idleInput,
          runtimePolicy: { ...CLAUDE_TEST_RUNTIME_POLICY, planUsageOnly: true },
        }).pipe(Effect.flip);
        assert.deepInclude(skipped.cause, { reason: "idle_compaction_skipped" });

        yield* harness.runtime.compactThread!(idleInput);
        yield* harness.offerAndWait(
          makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000e03", result: "" }),
        );
        yield* harness.awaitTerminal(2);
        assert.strictEqual(harness.getOpenedOptions(), liveOptions);
        assert.isTrue(yield* harness.hasPendingBackgroundWork);

        yield* TestClock.adjust("60 seconds");
        yield* harness.offerAndWait(wakeTurnInit);
        yield* harness.awaitContinuation(1);
        // The wakeup has fired, but its run has not started: nothing may get ahead of it.
        const early = yield* harness.runtime.compactThread!(idleInput).pipe(Effect.flip);
        assert.deepInclude(early.cause, { reason: "idle_compaction_skipped" });
        assert.strictEqual(harness.getOpenedOptions(), liveOptions);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            NodeCrypto.layer,
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
          ),
        ),
      ),
    );

    it.effect("rechecks cache life just before offering a direct idle compaction", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarnessWithOptions({ environment: {} });
        const now = yield* DateTime.now;
        const result = yield* harness.runtime.compactThread!({
          ...compactInput(harness, now, DateTime.add(now, { seconds: 11 })),
          idleCompaction: true,
          preparePrompt: () => TestClock.adjust("2 seconds").pipe(Effect.as(undefined)),
        }).pipe(Effect.result);

        assert.equal(result._tag, "Failure");
        if (result._tag === "Failure") {
          assert.match(String(result.failure.cause), /too close to expiring/);
        }
        assert.lengthOf(harness.offeredMessages, 0);

        yield* harness.runtime.compactThread!(compactInput(harness, now));
        assert.lengthOf(harness.offeredMessages, 1);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            NodeCrypto.layer,
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
          ),
        ),
      ),
    );

    it.effect("scopes a router idle-compaction deadline to the compaction process", () =>
      Effect.gen(function* () {
        const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
        const observedEndpoints: string[] = [];
        let support: "deadline" | "marker" | null = null;
        const harness = yield* makeWakeHarnessWithOptions({
          settings: {
            ...DEFAULT_CLAUDE_SETTINGS,
            launchArgs: `--settings '{"env":{"ANTHROPIC_BASE_URL":"https://gateway.example/api","ANTHROPIC_CUSTOM_HEADERS":"X-Team: blue"}}'`,
          },
          environment: { ANTHROPIC_CUSTOM_HEADERS: "X-Team: blue" },
          freshQueueOnReopen: true,
        }).pipe(
          Effect.provideService(ClaudeKeepWarm.ClaudeKeepWarm, {
            ...keepWarm,
            idleCompactionSupport: (baseUrl) =>
              Effect.sync(() => {
                observedEndpoints.push(baseUrl);
                return support;
              }),
          }),
        );
        const now = yield* DateTime.now;
        const expiresAt = DateTime.add(now, { seconds: 10 });
        const input = compactInput(harness, now, expiresAt);
        const expired = yield* harness.runtime.compactThread!({
          ...input,
          promptCacheExpiresAt: DateTime.subtract(expiresAt, { milliseconds: 1 }),
          idleCompaction: true,
        }).pipe(Effect.result);
        assert.equal(expired._tag, "Failure");
        assert.lengthOf(harness.offeredMessages, 0);
        // Without a reported expiry there is no deadline to send, so it skips the same way.
        const { promptCacheExpiresAt: _expiry, ...withoutExpiry } = input;
        support = "deadline";
        const unknown = yield* harness.runtime.compactThread!({
          ...withoutExpiry,
          idleCompaction: true,
        }).pipe(Effect.result);
        assert.equal(unknown._tag, "Failure");
        assert.lengthOf(harness.offeredMessages, 0);

        support = null;
        const unverifiedGateway = yield* harness.runtime.compactThread!({
          ...input,
          idleCompaction: true,
        }).pipe(Effect.result);
        assert.deepEqual(observedEndpoints, [
          "https://gateway.example/api",
          "https://gateway.example/api",
        ]);
        assert.equal(unverifiedGateway._tag, "Failure");
        assert.lengthOf(harness.offeredMessages, 0);

        support = "deadline";
        yield* harness.runtime.compactThread!({
          ...input,
          idleCompaction: true,
        });
        const options = harness.getOpenedOptions();
        assert.equal(
          options?.env?.ANTHROPIC_CUSTOM_HEADERS,
          `X-Team: blue\nX-T3-Idle-Compaction: ${DateTime.formatIso(expiresAt)}`,
        );
        yield* Queue.offer(harness.sdkMessages, turnOneResult);
        yield* Queue.take(harness.terminalReceipts);

        support = "marker";
        yield* harness.runtime.compactThread!({ ...withoutExpiry, idleCompaction: true });
        assert.equal(
          harness.getOpenedOptions()?.env?.ANTHROPIC_CUSTOM_HEADERS,
          "X-Team: blue\nX-T3-Idle-Compaction: 1",
        );
        yield* Queue.offer(harness.processQueues.at(-1)!, turnOneResult);
        yield* Queue.take(harness.terminalReceipts);

        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-after-idle-compact"),
            text: "Continue",
            attachments: [],
            providerTurnOrdinal: 3,
            nativeThreadHasTurns: true,
          }),
        );
        assert.equal(harness.getOpenedOptions()?.env?.ANTHROPIC_CUSTOM_HEADERS, "X-Team: blue");
        assert.lengthOf(harness.processQueues, 3);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            NodeCrypto.layer,
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
          ),
        ),
      ),
    );
  });

  describe("exhausted API retries", () => {
    const retryItems = (events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) =>
      events.flatMap((event) =>
        event.type === "turn_item.updated" &&
        event.turnItem.type === "error" &&
        event.turnItem.retry !== undefined
          ? [event.turnItem]
          : [],
      );
    const recoveryLayers = Layer.mergeAll(
      IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
      McpProviderSessions.layer,
      NodeServices.layer,
      NodeCrypto.layer,
      Layer.succeed(Random.Random, { nextDoubleUnsafe: () => 0.5, nextIntUnsafe: () => 0 }),
    );
    const start = Effect.fnUntraced(function* (harness: Effect.Success<typeof makeWakeHarness>) {
      const turnInput = makeClaudeTestTurnInput({
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now: yield* DateTime.now,
        attemptId: RunAttemptId.make("attempt-claude-recovery"),
        text: "Finish the task.",
        attachments: [],
      });
      yield* harness.runtime.startTurn(turnInput);
      return turnInput;
    });

    const overload = (harness: Effect.Success<typeof makeWakeHarness>) =>
      harness.offerAndWait(
        makeResultFrame({
          uuid: "00000000-0000-4000-8000-000000000930",
          result: "API Error: Repeated 529 Overloaded errors",
          isError: true,
          apiErrorStatus: 529,
          terminalReason: "api_error",
        }),
      );

    // Claude never confirmed a steer held through the backoff, so it is not sent again.
    it.effect(
      "ends a steer sent during retry backoff with a notice when the retry cannot reopen",
      () =>
        Effect.gen(function* () {
          const harness = yield* makeWakeHarnessWithOptions({
            freshQueueOnReopen: true,
            reopenFailure: Effect.fail(
              new ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError({
                method: "query",
                cause: { errorClass: "configuration_error", startupFatal: true },
              }),
            ),
          });
          const input = yield* start(harness);
          yield* overload(harness);
          yield* Queue.shutdown(harness.sdkMessages);
          yield* TestClock.adjust(1_000);
          yield* harness.runtime.steerTurn({
            threadId: harness.threadId,
            runId: input.runId,
            providerThread: harness.providerThread,
            providerTurnId: (yield* IdAllocator.IdAllocatorV2).derive.providerTurn({
              driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
              nativeTurnId: `turn:${input.attemptId}`,
            }),
            message: { ...input.message, messageId: MessageId.make("backoff-steer") },
          });
          yield* TestClock.adjust(15_000);
          yield* harness.until(() => harness.terminalEvents().length > 0);
          assert.equal(harness.terminalEvents()[0]?.status, "failed");
          assert.deepEqual(
            harness.events.flatMap((event) =>
              event.type === "steer.updated" ? [event.status] : [],
            ),
            ["pending", "cancelled"],
          );
        }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect("ends a steer written with a failed retry but never read with a notice", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarnessWithOptions({ freshQueueOnReopen: true });
        const input = yield* start(harness);
        yield* overload(harness);
        yield* sendNow(harness, input, "review-retry-error");
        assert.lengthOf(harness.offeredMessages, 1);
        yield* TestClock.adjust(15_000);
        yield* harness.until(() => harness.offeredMessages.length === 2);
        assert.include(String(harness.offeredMessages[1]?.message.content), "Steer.");
        yield* harness.offerAndWait(apiError("00000000-0000-4000-8000-000000002563"));
        yield* harness.awaitTerminal(1);
        assert.equal(harness.terminalEvents()[0]?.status, "failed");
        assert.deepEqual(
          { statuses: steerStatuses(harness), notice: hasUnreadNotice(harness) },
          { statuses: ["pending", "cancelled"], notice: true },
        );
      }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    // The retry's replacement process never received the steer, so the turn cannot wait for it.
    it.effect("does not wait on a steer the retry's replaced process held", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarnessWithOptions({ freshQueueOnReopen: true });
        // A manual resume reopens the process for its retry instead of reusing it.
        const input = {
          ...makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-replaced-steer"),
            text: "Continue.",
            attachments: [],
            nativeThreadHasTurns: true,
          }),
          resume: true as const,
        };
        yield* harness.runtime.startTurn(input);
        yield* harness.runtime.steerTurn({
          threadId: harness.threadId,
          runId: input.runId,
          providerThread: harness.providerThread,
          providerTurnId: (yield* IdAllocator.IdAllocatorV2).derive.providerTurn({
            driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
            nativeTurnId: `turn:${input.attemptId}`,
          }),
          message: { ...input.message, messageId: MessageId.make("replaced-steer") },
        });
        const offeredBeforeRetry = harness.offeredMessages.length;
        yield* overload(harness);
        yield* TestClock.adjust(15_000);
        yield* harness.until(() => harness.offeredMessages.length > offeredBeforeRetry);
        assert.isAbove(harness.processQueues.length, 0);
        yield* harness.offerAndWait(
          claudeSdkFrame({
            ...makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000000945",
              result: "Continued.",
            }),
            user_message_uuid: harness.offeredMessages.at(-1)!.uuid,
          }),
        );
        yield* harness.awaitTerminal(1);
        assert.equal(harness.terminalEvents()[0]?.status, "completed");
        assert.deepEqual(
          harness.events.flatMap((event) => (event.type === "steer.updated" ? [event.status] : [])),
          ["pending", "cancelled"],
        );
        assert.isTrue(
          harness.events.some(
            (event) =>
              event.type === "turn_item.updated" &&
              event.turnItem.type === "system_notice" &&
              event.turnItem.title === "Steer delivery not confirmed",
          ),
        );
      }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect("a second steer preserves an earlier steer after its SDK offer fails", () =>
      Effect.gen(function* () {
        let fail = true;
        const harness = yield* makeWakeHarnessWithOptions({
          freshQueueOnReopen: true,
          offerFailure: Effect.suspend(() => {
            if (!fail) return Effect.void;
            fail = false;
            return Effect.fail(
              new ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError({
                method: "offer",
                cause: { code: "ECONNRESET" },
              }),
            );
          }),
        });
        const input = yield* start(harness);
        const steer = (text: string) =>
          harness.runtime.steerTurn({
            threadId: harness.threadId,
            runId: input.runId,
            providerThread: harness.providerThread,
            providerTurnId: IdAllocator.derive.providerTurn({
              driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
              nativeTurnId: `turn:${input.attemptId}`,
            }),
            message: { ...input.message, text },
          });
        yield* overload(harness);
        yield* Queue.shutdown(harness.sdkMessages);
        yield* TestClock.adjust(1_000);
        yield* steer("FIRST: do not deploy.");
        yield* TestClock.adjust(6_500);
        yield* harness.until(() => retryItems(harness.events).at(-1)?.retry?.attempt === 2);
        yield* steer("SECOND: also run the tests.");
        yield* TestClock.adjust(15_000);
        yield* harness.until(
          () => harness.offeredMessages.length === 2 || harness.terminalEvents().length > 0,
        );
        const delivered = encodeJson(harness.offeredMessages.slice(1));
        assert.include(delivered, "FIRST: do not deploy.");
        assert.include(delivered, "SECOND: also run the tests.");
        assert.isBelow(delivered.indexOf("FIRST:"), delivered.indexOf("SECOND:"));
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000951",
            result: "Followed both instructions.",
          }),
        );
        yield* harness.awaitTerminal(1);
        assert.equal(harness.terminalEvents()[0]?.status, "completed");
      }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect.each([
      { initialized: false, stderr: "SyntaxError", recovers: false, wrapped: false },
      { initialized: true, stderr: "SyntaxError", recovers: true, wrapped: false },
      // Network evidence keeps a pre-init crash transient, including after the startup wrapper.
      { initialized: false, stderr: "connect ECONNREFUSED", recovers: true, wrapped: false },
      { initialized: false, stderr: "connect ECONNREFUSED", recovers: true, wrapped: true },
    ])(
      "a nonzero process exit with $stderr retries when transient (received init: $initialized, wrapped: $wrapped)",
      ({ initialized, stderr, recovers, wrapped }) =>
        Effect.gen(function* () {
          const errors = yield* Queue.unbounded<ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>();
          const harness = yield* makeWakeHarnessWithOptions({
            freshQueueOnReopen: true,
            queryFailure: Queue.take(errors).pipe(Effect.flatMap(Effect.fail)),
          });
          yield* start(harness);
          yield* overload(harness);
          yield* Queue.shutdown(harness.sdkMessages);
          yield* TestClock.adjust(7_500);
          yield* harness.until(() => harness.offeredMessages.length === 2);
          if (initialized) yield* harness.offerAndWait(wakeTurnInit);
          const nativeExit = Object.assign(
            new Error(`Claude Code process exited with code 1. stderr: ${stderr}`),
            { errorClass: "process_exited_nonzero", exitCode: 1 },
          );
          yield* Queue.offer(
            errors,
            new ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError({
              method: "fromAsyncIterable",
              cause: wrapped
                ? new ClaudeAdapterV2.ClaudeCodeStartupExitError({
                    status: "Claude Code process exited with code 1",
                    guidance: "Check the server logs, then retry the turn.",
                    cause: nativeExit,
                  })
                : nativeExit,
            }),
          );
          yield* harness.until(
            () =>
              harness.terminalEvents().length > 0 ||
              retryItems(harness.events).at(-1)?.retry?.attempt === 2,
          );
          if (recovers) {
            assert.lengthOf(harness.terminalEvents(), 0);
            yield* TestClock.adjust(15_000);
            yield* harness.until(() => harness.offeredMessages.length === 3);
            yield* harness.offerAndWait(
              makeResultFrame({
                uuid: "00000000-0000-4000-8000-000000000952",
                result: "Recovered after the process exit.",
              }),
            );
          } else assert.equal(harness.terminalEvents()[0]?.status, "failed");
          yield* harness.awaitTerminal(1);
          assert.equal(harness.terminalEvents()[0]?.status, recovers ? "completed" : "failed");
        }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect.each(["EAGAIN", "ENOMEM"])(
      "a transient startup %s keeps retrying before init",
      (code) =>
        Effect.gen(function* () {
          const errors = yield* Queue.unbounded<ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>();
          const harness = yield* makeWakeHarnessWithOptions({
            freshQueueOnReopen: true,
            queryFailure: Queue.take(errors).pipe(Effect.flatMap(Effect.fail)),
          });
          yield* start(harness);
          yield* Queue.offer(
            errors,
            new ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError({
              method: "fromAsyncIterable",
              cause: { code, errorClass: "spawn_failed" },
            }),
          );
          yield* harness.until(
            () => retryItems(harness.events).length > 0 || harness.terminalEvents().length > 0,
          );
          assert.lengthOf(harness.terminalEvents(), 0);
          yield* TestClock.adjust(7_500);
          yield* harness.until(() => harness.offeredMessages.length === 2);
          yield* harness.offerAndWait(
            makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000000953",
              result: "Recovered after the spawn failure.",
            }),
          );
          yield* harness.awaitTerminal(1);
          assert.equal(harness.terminalEvents()[0]?.status, "completed");
        }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect("reopening an accepted turn resumes beyond its original rollback cutoff", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarnessWithOptions({ freshQueueOnReopen: true });
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: {
              ...harness.providerThread,
              nativeConversationHeadRef: {
                driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
                nativeId: "00000000-0000-4000-8000-000000000444",
                strength: "weak",
              },
            },
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-retry-rollback"),
            text: "New task after rollback.",
            attachments: [],
          }),
        );
        assert.equal(
          harness.getOpenedOptions()?.resumeSessionAt,
          "00000000-0000-4000-8000-000000000444",
        );
        yield* harness.offerAndWait(
          makeAssistantTextFrame({
            uuid: "00000000-0000-4000-8000-000000000931",
            text: "Made progress on the new task.",
          }),
        );
        yield* overload(harness);
        yield* Queue.shutdown(harness.sdkMessages);
        yield* TestClock.adjust(7_500);
        yield* harness.until(
          () => harness.offeredMessages.length === 2 || harness.terminalEvents().length > 0,
        );
        assert.lengthOf(harness.terminalEvents(), 0);
        assert.equal(harness.getOpenedOptions()?.resume, WAKE_NATIVE_SESSION);
        assert.isUndefined(harness.getOpenedOptions()?.resumeSessionAt);
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000935",
            result: "Finished the new task.",
          }),
        );
        yield* harness.awaitTerminal(1);
        assert.equal(harness.terminalEvents()[0]?.status, "completed");
      }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect(
      "delivers steering accepted during a closed-process backoff instead of a synthetic prompt",
      () =>
        Effect.gen(function* () {
          const harness = yield* makeWakeHarnessWithOptions({ freshQueueOnReopen: true });
          const input = yield* start(harness);
          yield* overload(harness);
          yield* Queue.shutdown(harness.sdkMessages);
          yield* TestClock.adjust(1_000);
          for (const [createdBy, text] of [
            ["agent", "Do this instead."],
            ["user", "Keep these additional requirements."],
          ] as const) {
            yield* harness.runtime.steerTurn({
              threadId: harness.threadId,
              runId: input.runId,
              providerThread: harness.providerThread,
              providerTurnId: (yield* IdAllocator.IdAllocatorV2).derive.providerTurn({
                driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
                nativeTurnId: `turn:${input.attemptId}`,
              }),
              message: { ...input.message, createdBy, text },
            });
          }
          assert.lengthOf(harness.offeredMessages, 1);
          yield* TestClock.adjust(6_500);
          yield* harness.until(
            () => harness.offeredMessages.length === 2 || harness.terminalEvents().length > 0,
          );
          assert.lengthOf(harness.terminalEvents(), 0);
          assert.isUndefined(harness.offeredMessages[1]?.isSynthetic);
          assert.include(String(harness.offeredMessages[1]?.message.content), "Do this instead.");
          assert.include(
            String(harness.offeredMessages[1]?.message.content),
            "\n\n[T3 Code: the user sent this message.]\n\nKeep these additional requirements.",
          );
          yield* harness.offerAndWait(
            makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000000936",
              result: "Followed the new instructions.",
            }),
          );
          yield* harness.awaitTerminal(1);
          assert.equal(harness.terminalEvents()[0]?.status, "completed");
        }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect.each(["stream", "reopen"] as const)(
      "fails permanent SDK startup errors during %s",
      (phase) =>
        Effect.gen(function* () {
          const errors = yield* Queue.unbounded<ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>();
          const error = new ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError({
            method: phase === "stream" ? "fromAsyncIterable" : "query",
            cause:
              phase === "stream"
                ? Object.assign(new Error("Failed to spawn Claude Code process"), {
                    code: "EACCES",
                    errorClass: "executable_launch_failed",
                  })
                : { errorClass: "configuration_error", startupFatal: true },
          });
          const harness = yield* makeWakeHarnessWithOptions({
            freshQueueOnReopen: true,
            queryFailure: Queue.take(errors).pipe(Effect.flatMap(Effect.fail)),
            ...(phase === "reopen" ? { reopenFailure: Effect.fail(error) } : {}),
          });
          yield* start(harness);
          if (phase === "stream") yield* Queue.offer(errors, error);
          else {
            yield* overload(harness);
            yield* Queue.shutdown(harness.sdkMessages);
            yield* TestClock.adjust(7_500);
          }
          yield* harness.until(
            () =>
              harness.terminalEvents().length > 0 ||
              (phase === "stream"
                ? retryItems(harness.events).length > 0
                : retryItems(harness.events).at(-1)?.retry?.attempt === 2),
          );
          assert.equal(harness.terminalEvents()[0]?.status, "failed");
          yield* TestClock.adjust("5 minutes");
          assert.lengthOf(harness.offeredMessages, 1);
        }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect.each(["authentication_failed", "invalid_request"] as const)(
      "does not inherit overload retryability after %s",
      (error) =>
        Effect.gen(function* () {
          const harness = yield* makeWakeHarness;
          yield* start(harness);
          yield* overload(harness);
          yield* TestClock.adjust(7_500);
          yield* harness.until(() => harness.offeredMessages.length === 2);
          yield* harness.offerAndWait(
            makeAssistantErrorFrame({
              uuid: "00000000-0000-4000-8000-000000000932",
              error,
              text: "This request cannot continue.",
            }),
          );
          yield* harness.offerAndWait(
            makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000000933",
              result: "This request cannot continue.",
              isError: true,
              terminalReason: "api_error",
            }),
          );
          yield* harness.until(
            () =>
              harness.terminalEvents().length > 0 ||
              retryItems(harness.events).at(-1)?.retry?.attempt === 2,
          );
          assert.equal(harness.terminalEvents()[0]?.status, "failed");
          yield* TestClock.adjust("5 minutes");
          assert.lengthOf(harness.offeredMessages, 2);
        }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect.each(["reopen", "offer"] as const)("recovers from a temporary %s failure", (phase) =>
      Effect.gen(function* () {
        let fail = true;
        const temporaryFailure = Effect.suspend(() => {
          if (!fail) return Effect.void;
          fail = false;
          return Effect.fail(
            new ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError({
              method: phase === "reopen" ? "setMcpServers" : "offer",
              cause:
                phase === "reopen"
                  ? "Claude Code did not answer the MCP server registration."
                  : { code: "ECONNRESET" },
            }),
          );
        });
        const harness = yield* makeWakeHarnessWithOptions({
          freshQueueOnReopen: true,
          ...(phase === "reopen"
            ? { reopenFailure: temporaryFailure }
            : { offerFailure: temporaryFailure }),
        });
        const input = yield* start(harness);
        yield* overload(harness);
        yield* Queue.shutdown(harness.sdkMessages);
        yield* TestClock.adjust(1_000);
        if (phase === "offer") {
          yield* harness.runtime.steerTurn({
            threadId: harness.threadId,
            runId: input.runId,
            providerThread: harness.providerThread,
            providerTurnId: (yield* IdAllocator.IdAllocatorV2).derive.providerTurn({
              driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
              nativeTurnId: `turn:${input.attemptId}`,
            }),
            message: { ...input.message, text: "Preserve this steering across the failed offer." },
          });
        }
        yield* TestClock.adjust(6_500);
        yield* harness.until(
          () =>
            harness.terminalEvents().length > 0 ||
            retryItems(harness.events).at(-1)?.retry?.attempt === 2,
        );
        assert.lengthOf(harness.terminalEvents(), 0);
        yield* TestClock.adjust(15_000);
        yield* harness.until(
          () => harness.offeredMessages.length === 2 || harness.terminalEvents().length > 0,
        );
        assert.lengthOf(harness.terminalEvents(), 0);
        if (phase === "offer") {
          assert.include(
            String(harness.offeredMessages[1]?.message.content),
            "Preserve this steering across the failed offer.",
          );
          assert.isUndefined(harness.offeredMessages[1]?.isSynthetic);
        }
        yield* harness.offerAndWait(
          makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000934", result: "Recovered." }),
        );
        yield* harness.awaitTerminal(1);
        assert.equal(harness.terminalEvents()[0]?.status, "completed");
      }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect.each([529, 500, 503, 408, undefined])(
      "continues the same run after an exhausted API failure (%s)",
      (status) =>
        Effect.gen(function* () {
          const harness = yield* makeWakeHarness;
          yield* start(harness);
          yield* harness.offerAndWait(
            makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000000901",
              result:
                status === undefined
                  ? "API Error: Connection error."
                  : "API Error: Repeated failures.",
              isError: status !== 529,
              terminalReason: status === 529 ? null : "api_error",
              ...(status === undefined ? {} : { apiErrorStatus: status }),
            }),
          );
          yield* harness.until(
            () => retryItems(harness.events).length > 0 || harness.terminalEvents().length > 0,
          );
          const running = retryItems(harness.events)[0];
          assert.equal(running?.status, "running");
          assert.deepEqual(running?.retry, { attempt: 1, maxAttempts: null, retryDelayMs: 7_500 });
          assert.lengthOf(harness.terminalEvents(), 0);
          yield* TestClock.adjust(7_499);
          assert.lengthOf(harness.offeredMessages, 1);
          yield* TestClock.adjust(1);
          yield* harness.until(() => harness.offeredMessages.length === 2);
          const continuation = harness.offeredMessages[1]!;
          assert.isTrue(continuation.isSynthetic);
          assert.notEqual(continuation.uuid, harness.promptUuid(0));
          assert.equal(continuation.session_id, WAKE_NATIVE_SESSION);
          yield* harness.offerAndWait(
            makeAssistantTextFrame({
              uuid: "00000000-0000-4000-8000-000000000902",
              text: "Resuming the task.",
            }),
          );
          yield* harness.offerAndWait(
            makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000000903",
              result: "Done.",
            }),
          );
          yield* harness.awaitTerminal(1);
          const recovered = retryItems(harness.events).at(-1);
          assert.equal(recovered?.id, running?.id);
          assert.equal(recovered?.status, "completed");
          assert.equal(recovered?.title, "Provider recovered");
          assert.deepEqual(
            harness.terminalEvents().map((event) => event.status),
            ["completed"],
          );
          assert.isFalse(
            harness.events.some(
              (event) => event.type === "message.updated" && event.message.role === "user",
            ),
          );
          assert.lengthOf(harness.continuationRequests, 0);
        }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect("resumes the same native session if the exhausted process closes", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarnessWithOptions({ freshQueueOnReopen: true });
        yield* start(harness);
        yield* harness.offerAndWait(wakeTurnInit);
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000911",
            result: "API Error: Repeated 529 Overloaded errors",
            isError: true,
            apiErrorStatus: 529,
            terminalReason: "api_error",
          }),
        );
        yield* Queue.shutdown(harness.sdkMessages);
        yield* TestClock.adjust(7_500);
        yield* harness.until(
          () => harness.offeredMessages.length === 2 || harness.terminalEvents().length > 0,
        );
        assert.lengthOf(harness.terminalEvents(), 0);
        assert.lengthOf(harness.processQueues, 2);
        assert.equal(harness.getOpenedOptions()?.resume, WAKE_NATIVE_SESSION);
        assert.lengthOf(harness.terminalEvents(), 0);
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000912",
            result: "Recovered.",
          }),
        );
        yield* harness.awaitTerminal(1);
        assert.equal(harness.terminalEvents()[0]?.status, "completed");
      }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect.each([undefined, 503, 400, 429])(
      "handles an SDK stream failure with HTTP status %s",
      (status) =>
        Effect.gen(function* () {
          const errors = yield* Queue.unbounded<ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>();
          const harness = yield* makeWakeHarnessWithOptions({
            freshQueueOnReopen: true,
            queryFailure: Queue.take(errors).pipe(Effect.flatMap(Effect.fail)),
          });
          yield* start(harness);
          yield* Queue.offer(
            errors,
            new ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError({
              method: "fromAsyncIterable",
              cause: { message: "Connection failed.", ...(status === undefined ? {} : { status }) },
            }),
          );
          const recoverable = status === undefined || status === 503;
          yield* harness.until(
            () => retryItems(harness.events).length > 0 || harness.terminalEvents().length > 0,
          );
          if (recoverable) {
            assert.lengthOf(harness.terminalEvents(), 0);
            yield* TestClock.adjust(7_500);
            yield* harness.until(() => harness.offeredMessages.length === 2);
            yield* harness.offerAndWait(
              makeResultFrame({
                uuid: "00000000-0000-4000-8000-000000000915",
                result: "Recovered.",
              }),
            );
          }
          yield* harness.awaitTerminal(1);
          assert.equal(harness.terminalEvents()[0]?.status, recoverable ? "completed" : "failed");
          yield* TestClock.adjust("5 minutes");
          assert.lengthOf(harness.offeredMessages, recoverable ? 2 : 1);
        }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect("steering replaces the pending internal continuation", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        const input = yield* start(harness);
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000913",
            result: "API Error: Repeated 529 Overloaded errors",
            isError: true,
            apiErrorStatus: 529,
            terminalReason: "api_error",
          }),
        );
        yield* harness.runtime.steerTurn({
          threadId: harness.threadId,
          runId: input.runId,
          providerThread: harness.providerThread,
          providerTurnId: (yield* IdAllocator.IdAllocatorV2).derive.providerTurn({
            driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
            nativeTurnId: `turn:${input.attemptId}`,
          }),
          message: { ...input.message, text: "Follow the updated instructions." },
        });
        yield* TestClock.adjust("5 minutes");
        yield* harness.until(
          () => harness.offeredMessages.length === 2 || harness.terminalEvents().length > 0,
        );
        assert.lengthOf(harness.offeredMessages, 2);
        assert.isUndefined(harness.offeredMessages[1]?.isSynthetic);
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000914",
            result: "Done.",
          }),
        );
        yield* harness.awaitTerminal(1);
        assert.equal(harness.terminalEvents()[0]?.status, "completed");
      }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect("backs off without an attempt cap and resets only after root progress", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        yield* start(harness);
        const failure = (includeStatus = true) =>
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000906",
            result: "API Error: Request failed.",
            ...(includeStatus ? { apiErrorStatus: 529 } : {}),
            terminalReason: "api_error",
            isError: true,
          });
        const delays = [7_500, 15_000, 30_000, 60_000, 120_000, 135_000, 135_000];
        for (const [index, delay] of delays.entries()) {
          yield* harness.offerAndWait(
            claudeSdkFrame({
              type: "system",
              subtype: "api_retry",
              attempt: 10,
              max_retries: 10,
              retry_delay_ms: 1_000,
              error_status: null,
              error: "connection_error",
              uuid: "00000000-0000-4000-8000-000000000916",
              session_id: WAKE_NATIVE_SESSION,
            }),
          );
          yield* harness.offerAndWait(
            makeAssistantErrorFrame({
              uuid: "00000000-0000-4000-8000-000000000907",
              error: "server_error",
              text: "API Error: Repeated 529 Overloaded errors",
            }),
          );
          yield* harness.offerAndWait(
            makeAssistantErrorFrame({
              uuid: "00000000-0000-4000-8000-000000000908",
              error: undefined,
              parentToolUseId: "nested-agent-tool",
            }),
          );
          yield* harness.offerAndWait(failure(index !== 0));
          yield* harness.until(() => {
            const retry = retryItems(harness.events).at(-1)?.retry;
            return retry?.attempt === index + 1 && retry.retryDelayMs === delay;
          });
          assert.deepEqual(retryItems(harness.events).at(-1)?.retry, {
            attempt: index + 1,
            maxAttempts: null,
            retryDelayMs: delay,
          });
          yield* TestClock.adjust(delay);
          yield* harness.until(() => harness.offeredMessages.length === index + 2);
        }
        assert.lengthOf(harness.terminalEvents(), 0);
        assert.isFalse(
          harness.events.some(
            (event) => event.type === "message.updated" && event.message.text.includes("API Error"),
          ),
        );
        yield* harness.offerAndWait(
          makeAssistantTextFrame({
            uuid: "00000000-0000-4000-8000-000000000909",
            text: "Made progress.",
          }),
        );
        yield* harness.offerAndWait(failure());
        yield* harness.until(
          () =>
            retryItems(harness.events).at(-1)?.status === "running" &&
            retryItems(harness.events).at(-1)?.retry?.attempt === 1,
        );
        assert.equal(retryItems(harness.events).at(-1)?.retry?.retryDelayMs, 7_500);
        yield* TestClock.adjust(7_500);
        yield* harness.until(() => harness.offeredMessages.length === 9);
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000910",
            result: "Done.",
          }),
        );
        yield* harness.awaitTerminal(1);
        assert.equal(retryItems(harness.events).at(-1)?.status, "completed");
      }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect("fails the run once retries pass a day without progress", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        yield* start(harness);
        const failure = makeResultFrame({
          uuid: "00000000-0000-4000-8000-000000000911",
          result: "API Error: Request failed.",
          apiErrorStatus: 529,
          terminalReason: "api_error",
          isError: true,
        });
        yield* harness.offerAndWait(failure);
        yield* harness.until(() => retryItems(harness.events).length > 0);
        yield* TestClock.adjust(7_500);
        yield* harness.until(() => harness.offeredMessages.length === 2);
        // The continuation stays silent for a day, then fails again.
        yield* TestClock.adjust("24 hours");
        yield* harness.offerAndWait(failure);
        yield* harness.awaitTerminal(1);
        const [terminal] = harness.terminalEvents();
        assert.equal(terminal?.status, "failed");
        assert.equal(terminal?.status === "failed" ? terminal.retry?.attempt : null, 1);
        assert.lengthOf(harness.offeredMessages, 2);
      }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect("recovers a background-task wake without opening another T3 run", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        const input = yield* start(harness);
        yield* harness.offerAndWait(wakeTaskStarted);
        yield* harness.offerAndWait(turnOneResult);
        yield* harness.awaitTerminal(1);
        yield* harness.offerAndWait(wakeNotification);
        yield* harness.offerAndWait(wakeTurnInit);
        yield* harness.awaitContinuation(1);
        yield* harness.runtime.startTurn({
          ...input,
          attemptId: RunAttemptId.make("attempt-claude-recovery-wake"),
          providerTurnOrdinal: 2,
          message: {
            ...input.message,
            createdBy: "agent",
            creationSource: "provider",
            text: "Background task completed.",
          },
        });
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000917",
            result: "API Error: Repeated 529 Overloaded errors",
            isError: true,
            apiErrorStatus: 529,
            terminalReason: "api_error",
            origin: { kind: "task-notification" },
          }),
        );
        yield* TestClock.adjust(7_500);
        yield* harness.until(() => harness.offeredMessages.length === 2);
        assert.lengthOf(harness.terminalEvents(), 1);
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000918",
            result: "Finished the background work.",
          }),
        );
        yield* harness.awaitTerminal(2);
        assert.deepEqual(
          harness.terminalEvents().map((event) => event.status),
          ["completed", "completed"],
        );
        assert.lengthOf(harness.continuationRequests, 1);
        assert.equal(retryItems(harness.events).at(-1)?.status, "completed");
      }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect.each(["backoff", "continuation", "closed process", "queued steering"] as const)(
      "Stop cancels an exhausted API retry during %s",
      (phase) =>
        Effect.gen(function* () {
          const harness = yield* makeWakeHarnessWithOptions({ close: Queue.shutdown });
          const input = yield* start(harness);
          yield* harness.offerAndWait(
            makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000000904",
              result: "API Error: Repeated 529 Overloaded errors",
              isError: true,
              apiErrorStatus: 529,
              terminalReason: "api_error",
            }),
          );
          yield* harness.until(
            () => retryItems(harness.events).length > 0 || harness.terminalEvents().length > 0,
          );
          assert.lengthOf(harness.terminalEvents(), 0);
          if (phase === "closed process" || phase === "queued steering") {
            yield* Queue.shutdown(harness.sdkMessages);
            yield* TestClock.adjust(7_499);
          }
          if (phase === "queued steering") {
            yield* harness.runtime.steerTurn({
              threadId: harness.threadId,
              runId: input.runId,
              providerThread: harness.providerThread,
              providerTurnId: (yield* IdAllocator.IdAllocatorV2).derive.providerTurn({
                driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
                nativeTurnId: `turn:${input.attemptId}`,
              }),
              message: { ...input.message, text: "This steering must be cancelled by Stop." },
            });
          }
          if (phase === "continuation") {
            yield* TestClock.adjust(7_500);
            yield* harness.until(() => harness.offeredMessages.length === 2);
          }
          yield* harness.runtime.interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: (yield* IdAllocator.IdAllocatorV2).derive.providerTurn({
              driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
              nativeTurnId: `turn:${input.attemptId}`,
            }),
          });
          yield* harness.awaitTerminal(1);
          yield* TestClock.adjust("5 minutes");
          assert.lengthOf(harness.offeredMessages, phase === "continuation" ? 2 : 1);
          assert.deepEqual(
            harness.terminalEvents().map((event) => event.status),
            ["interrupted"],
          );
          assert.equal(retryItems(harness.events).at(-1)?.status, "interrupted");
        }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );

    it.effect.each([400, 401, 403, 429])("still fails a nonrecoverable API status %s", (status) =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        yield* start(harness);
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000905",
            result: `API Error: ${status} rejected.`,
            isError: true,
            apiErrorStatus: status,
            terminalReason: "api_error",
          }),
        );
        const terminal = yield* Queue.take(harness.terminalReceipts);
        assert.equal(terminal.status, "failed");
        if (terminal.status !== "failed") return;
        assert.equal(terminal.failure.class, status === 429 ? "usage_limit" : "provider_error");
        yield* TestClock.adjust("5 minutes");
        assert.lengthOf(harness.offeredMessages, 1);
        assert.lengthOf(retryItems(harness.events), 0);
      }).pipe(Effect.scoped, Effect.provide(recoveryLayers)),
    );
  });

  it.effect.each([
    {
      name: "default",
      limits: undefined,
      nativeWindow: "",
      window: undefined,
      threshold: 200_000,
    },
    {
      name: "separate limits",
      limits: { reminder: 200_000, autoCompact: 300_000, provider: 400_000 },
      nativeWindow: "",
      window: "433000",
      threshold: 200_000,
    },
    {
      name: "a reminder alone",
      limits: { reminder: 150_000, provider: "off" },
      nativeWindow: "193000",
      window: "193000",
      threshold: 150_000,
    },
    {
      name: "no reminder and a limit past the model's window",
      limits: { reminder: "off", provider: 2_000_000 },
      nativeWindow: "",
      window: "1000000",
      threshold: "off",
    },
    {
      name: "explicit provider window",
      limits: undefined,
      nativeWindow: "193000",
      window: "193000",
      threshold: 200_000,
    },
  ] as const)("reports the Claude advisory threshold and SDK window for $name", (entry) =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarnessWithOptions({
        settings: { ...DEFAULT_CLAUDE_SETTINGS, autoCompactWindow: entry.nativeWindow },
      });
      const now = yield* DateTime.now;
      let threshold: CompactionLimit | undefined;
      yield* harness.runtime.startTurn({
        ...makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make("attempt-claude-advisory-threshold"),
          text: "Work",
          attachments: [],
          providerTurnOrdinal: 1,
          modelSelection: {
            ...CLAUDE_TEST_MODEL_SELECTION,
            options: [{ id: "contextWindow", value: "1m" }],
          },
        }),
        runtimePolicy: {
          ...CLAUDE_TEST_RUNTIME_POLICY,
          ...(entry.limits === undefined ? {} : { compactionLimits: entry.limits }),
        },
        threadIdleBeforeMessageMs: null,
        prepareTurnNotices: (input) =>
          Effect.sync(() => {
            threshold = input.threshold;
            return undefined;
          }),
      });
      const options = harness.getOpenedOptions()!;
      assert.equal(
        (typeof options.settings === "object"
          ? options.settings.env?.CLAUDE_CODE_AUTO_COMPACT_WINDOW
          : undefined) ?? options.env?.CLAUDE_CODE_AUTO_COMPACT_WINDOW,
        entry.window,
      );
      const hook = options.hooks?.UserPromptSubmit?.[0]?.hooks[0];
      assert.isDefined(hook);
      yield* Effect.promise(() =>
        hook!(
          {
            hook_event_name: "UserPromptSubmit",
            session_id: WAKE_NATIVE_SESSION,
            transcript_path: "",
            cwd: "",
            prompt: "Work",
            source: "sdk",
          },
          undefined,
          { signal: new AbortController().signal },
        ),
      );
      assert.equal(threshold, entry.threshold);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect("gives reused Claude queries only the current turn's reminder", () =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarnessWithOptions({ settings: DEFAULT_CLAUDE_SETTINGS });
      const now = yield* DateTime.now;
      const firstUsage = "Usage: Claude (as of 2026-12-05T09:00Z) Max 5h 31%";
      const secondUsage = "Usage: Claude (as of 2026-12-05T09:01Z) Max 5h 32%";
      const threshold = 150_000;
      const turn = (ordinal: number) => ({
        ...makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make(`attempt-claude-reminder:${ordinal}`),
          text: `Request ${ordinal}`,
          attachments: [],
          providerTurnOrdinal: ordinal,
          modelSelection: { ...CLAUDE_TEST_MODEL_SELECTION, options: [] },
        }),
        runtimePolicy: { ...CLAUDE_TEST_RUNTIME_POLICY, compactionLimits: { reminder: threshold } },
      });
      const submit = (
        hooks: NonNullable<ClaudeAdapterV2.ClaudeAgentSdkQueryOptions["hooks"]>,
        prompt: string,
        source: "sdk" | "system" = "sdk",
      ) =>
        Effect.promise(() => {
          const hook = hooks.UserPromptSubmit?.[0]?.hooks[0];
          assert.isDefined(hook, "Expected a Claude prompt-submit hook");
          return hook!(
            {
              hook_event_name: "UserPromptSubmit",
              session_id: WAKE_NATIVE_SESSION,
              transcript_path: "",
              cwd: "",
              prompt,
              source,
            },
            undefined,
            { signal: new AbortController().signal },
          );
        });
      yield* harness.runtime.startTurn({
        ...turn(1),
        threadIdleBeforeMessageMs: null,
        prepareTurnNotices: (context) =>
          Effect.succeed({
            text: `${formatCompactionReminder({ ...context, threshold })}\n${firstUsage}`,
            markSubmitted: Effect.void,
          }),
      });
      const options = harness.getOpenedOptions()!;
      const hooks = options.hooks!;
      assert.deepEqual(yield* submit(hooks, "Wake", "system"), {});
      assert.deepEqual(yield* submit(hooks, "Request 1"), {
        hookSpecificOutput: {
          hookEventName: "UserPromptSubmit",
          additionalContext: `Last reported context: unknown tokens used. Advisory compaction threshold: 150000 tokens. Idle before this message: no earlier turn recorded.\n${firstUsage}`,
        },
      });
      assert.deepEqual(yield* submit(hooks, "A steer"), {});
      yield* harness.offerAndWait(turnOneResult);
      yield* Queue.take(harness.terminalReceipts);

      yield* harness.runtime.startTurn({
        ...turn(2),
        providerThread: { ...harness.providerThread, contextUsage: { usedTokens: 155_123 } },
        threadIdleBeforeMessageMs: 42_999,
        prepareTurnNotices: (context) =>
          Effect.succeed({
            text: `${formatCompactionReminder({ ...context, threshold })}\n${secondUsage}`,
            markSubmitted: Effect.void,
          }),
      });
      assert.strictEqual(harness.getOpenedOptions(), options);
      for (const prefix of [options.systemPrompt, options.mcpServers]) {
        assert.notInclude(encodeJson(prefix ?? null), "Usage: Claude");
      }
      assert.deepEqual(yield* submit(hooks, "Request 2"), {
        hookSpecificOutput: {
          hookEventName: "UserPromptSubmit",
          additionalContext: `This thread's context is 155,123 tokens, past the ideal compaction threshold of 150,000 tokens. Consider compacting.\n${secondUsage}`,
        },
      });
      assert.deepEqual(
        harness.offeredMessages.map((message) => message.message.content),
        ["Request 1", "Request 2"],
      );
      yield* harness.offerAndWait(turnOneResult);
      yield* Queue.take(harness.terminalReceipts);

      yield* (yield* McpProviderSessions.McpProviderSessions).set({
        environmentId: EnvironmentId.make("environment-claude-reminder"),
        threadId: harness.threadId,
        providerSessionId: "mcp-session-claude-reminder",
        providerInstanceId: ClaudeAdapterV2.CLAUDE_DEFAULT_INSTANCE_ID,
        endpoint: "http://127.0.0.1:43123/mcp",
        authorizationHeader: "Bearer test",
        browserToolsAvailable: true,
      });
      yield* harness.runtime.startTurn({
        ...turn(3),
        runtimePolicy: { ...CLAUDE_TEST_RUNTIME_POLICY, compactionLimits: { reminder: 100_000 } },
        threadIdleBeforeMessageMs: 0,
      });
      assert.deepEqual(yield* submit(harness.getOpenedOptions()!.hooks!, "Request 3"), {
        hookSpecificOutput: {
          hookEventName: "UserPromptSubmit",
          additionalContext:
            "Last reported context: unknown tokens used. Advisory compaction threshold: 100000 tokens. Idle before this message: 0 seconds.",
        },
      });
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect.each([false, true])(
    "enqueues claimed Claude reports (inbox before prompt: %s)",
    (before) =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        const claimed = yield* Deferred.make<void>();
        const returnPrompt = yield* Deferred.make<void>();
        const batch = ["[T3 Code: the user sent this message.]\n\nSecond report."];
        const starting = yield* harness.runtime
          .startTurn({
            ...makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make("interrupt-report-claim"),
              text: "First report.",
              attachments: [],
            }),
            preparePrompt: () =>
              Deferred.succeed(claimed, undefined).pipe(
                Effect.andThen(Deferred.await(returnPrompt)),
                Effect.as({
                  blocks: batch,
                  leadPrefix: "",
                  ...(before ? { blocksBeforeLead: 1 } : {}),
                }),
              ),
          })
          .pipe(Effect.forkScoped);
        yield* Deferred.await(claimed);
        const interrupting = yield* Fiber.interrupt(starting).pipe(Effect.forkScoped);
        yield* TestClock.adjust("0 millis");
        yield* Deferred.succeed(returnPrompt, undefined);
        yield* Fiber.join(interrupting);
        assert.lengthOf(harness.offeredMessages, 1);
        const content = harness.offeredMessages[0]?.message.content;
        assert.isArray(content);
        const texts = (content as ReadonlyArray<{ type: string; text?: string }>).flatMap((block) =>
          block.type === "text" ? [block.text] : [],
        );
        assert.include(texts.at(before ? -1 : -2), "First report.");
        assert.strictEqual(texts.at(before ? -2 : -1), batch[0]);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
  );

  it.effect("labels a joined prompt without hiding its skill command", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const cwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-claude-joined-skill-" });
      const skill = path.join(cwd, ".claude", "skills", "deploy");
      yield* fs.makeDirectory(skill, { recursive: true });
      yield* fs.writeFileString(path.join(skill, "SKILL.md"), "---\nname: deploy\n---\nShip it.\n");
      const harness = yield* makeWakeHarness;
      yield* harness.runtime.startTurn({
        ...makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("joined-skill"),
          text: "Now $deploy to staging",
          attachments: [],
          runtimePolicy: { ...CLAUDE_TEST_RUNTIME_POLICY, cwd },
        }),
        preparePrompt: () =>
          Effect.succeed({ blocks: ["An FYI."], blocksBeforeLead: 1, leadPrefix: "[user]\n\n" }),
      });
      assert.deepEqual(
        harness.offeredMessages[0]?.message.content,
        ["An FYI.", "[user]\n\nUltrathink:\nNow /deploy to staging", "/deploy to staging"].map(
          (text) => ({ type: "text", text }),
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
        ),
      ),
    ),
  );

  it.effect("reuses a Claude query after an unread queued report claim fails", () =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarness;
      const now = yield* DateTime.now;
      const turnInput = (ordinal: number) =>
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make("failed-report-claim-" + ordinal),
          providerTurnOrdinal: ordinal,
          text: "Read the report.",
          attachments: [],
        });
      const failure = yield* harness.runtime
        .startTurn({
          ...turnInput(1),
          preparePrompt: () =>
            Effect.fail(
              new ProviderAdapter.ProviderAdapterProtocolError({
                driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
                detail: "Report claim failed.",
              }),
            ),
        })
        .pipe(Effect.flip);
      assert.equal(failure._tag, "ProviderAdapterTurnStartError");
      assert.lengthOf(harness.offeredMessages, 0);

      yield* harness.runtime.startTurn(turnInput(2));
      assert.lengthOf(harness.offeredMessages, 1);
      assert.lengthOf(harness.processQueues, 1);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect.each([
    "read with the retry",
    "dropped unread",
    "cancelled after it was written",
    "stopped before the retry",
  ] as const)("reports a direct steer held through an overload backoff (%s)", (outcome) =>
    Effect.gen(function* () {
      const handoffs: Array<
        NonNullable<Parameters<ClaudeAdapterV2.ClaudeAgentSdkQuerySession["offer"]>[2]>
      > = [];
      const harness = yield* makeWakeHarnessWithOptions({
        freshQueueOnReopen: true,
        close: Queue.shutdown,
        onHandoff: (handoff) => handoffs.push(handoff),
      });
      const attemptId = RunAttemptId.make("backoff-steer");
      const input = makeClaudeTestTurnInput({
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now: yield* DateTime.now,
        attemptId,
        text: "Start the build.",
        attachments: [],
      });
      const providerTurnId = (yield* IdAllocator.IdAllocatorV2).derive.providerTurn({
        driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
        nativeTurnId: `turn:${attemptId}`,
      });
      yield* harness.runtime.startTurn(input);
      const steerStatuses = () =>
        harness.events.flatMap((event) => (event.type === "steer.updated" ? [event.status] : []));
      yield* harness.offerAndWait(
        makeResultFrame({ uuid: "overloaded", result: "Overloaded.", apiErrorStatus: 529 }),
      );
      const retryDelay = () =>
        harness.events.flatMap((event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.type === "error" &&
          event.turnItem.status === "running" &&
          event.turnItem.retry?.retryDelayMs != null
            ? [event.turnItem.retry.retryDelayMs]
            : [],
        )[0];
      yield* harness.until(() => retryDelay() !== undefined);
      yield* harness.runtime.steerTurn({
        threadId: harness.threadId,
        runId: input.runId,
        providerThread: harness.providerThread,
        providerTurnId,
        message: {
          createdBy: "user",
          creationSource: "web",
          messageId: MessageId.make("message-backoff-steer"),
          text: "Keep the failed build log.",
          attachments: [],
        },
      });
      assert.lengthOf(harness.offeredMessages, 1);
      yield* harness.until(() => steerStatuses().length === 1);
      assert.deepEqual(steerStatuses(), ["pending"]);
      if (outcome === "stopped before the retry") {
        yield* harness.runtime.interruptTurn({
          providerThread: harness.providerThread,
          providerTurnId,
        });
        yield* Queue.take(harness.terminalReceipts);
        // Claude never confirmed it, so it ends with the notice rather than being sent again.
        assert.deepEqual(steerStatuses(), ["pending", "cancelled"]);
        return;
      }
      yield* TestClock.adjust(retryDelay()!);
      yield* harness.until(() => harness.offeredMessages.length === 2);
      assert.include(
        encodeJson(harness.offeredMessages[1]!.message.content),
        "Keep the failed build log.",
      );
      assert.lengthOf(handoffs, 1);
      if (outcome !== "dropped unread") {
        handoffs[0]!.onPulled();
        handoffs[0]!.onConsumed();
      }
      // Queued or written, it is unread until Claude reads the resumed prompt.
      assert.deepEqual(steerStatuses(), ["pending"]);
      if (outcome === "read with the retry") {
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "status",
            status: null,
            user_message_uuid: harness.offeredMessages[1]!.uuid,
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        yield* harness.until(() => steerStatuses().length === 2);
        assert.deepEqual(steerStatuses(), ["pending", "completed"]);
        return;
      }
      // Claude removed it unread, so it stays pending for the requeue or Stop's notice.
      handoffs[0]!.onDiscarded();
      assert.deepEqual(steerStatuses(), ["pending"]);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect(
    "hands off a boundary batch before returning and settles it from Claude's lifecycle reports",
    () =>
      Effect.gen(function* () {
        const image = ChatImageAttachment.make({
          type: "image",
          id: ChatAttachmentId.make("boundary-image"),
          name: "diagram.png",
          mimeType: "image/png",
          sizeBytes: 4,
        });
        const offers: ProviderContinuationRequests.AgentMessageOffer[] = Array.from(
          { length: 40 },
          (_, index) => ({
            id: `00000000-0000-4000-8000-${String(index + 1).padStart(12, "0")}`,
            queuedRunId: RunId.make(`queued-boundary-${index}`),
            messageId: MessageId.make(`boundary-message-${index}`),
            text: `UPDATE_${index}`,
            attachments: index === 2 ? [image] : [],
            createdBy: index % 2 === 0 ? "user" : "agent",
            creationSource: index % 2 === 0 ? "web" : "server",
          }),
        );
        const handoffs: Array<
          NonNullable<Parameters<ClaudeAdapterV2.ClaudeAgentSdkQuerySession["offer"]>[2]>
        > = [];
        const claims: Parameters<ProviderContinuationRequests.ClaimAgentMessages>[0][] = [];
        const withdrawals: Parameters<ProviderContinuationRequests.AcknowledgeAgentMessages>[0][] =
          [];
        const lateReceipts: Parameters<ProviderContinuationRequests.AcknowledgeAgentMessages>[0][] =
          [];
        const harness = yield* makeWakeHarnessWithOptions({
          claimAgentMessages: (claim) =>
            Effect.sync(() => {
              claims.push(claim);
              return offers;
            }),
          withdrawAgentMessages: (withdrawal) =>
            Effect.sync(() => {
              withdrawals.push(withdrawal);
            }),
          acknowledgeAgentMessages: (receipt) =>
            Effect.sync(() => {
              lateReceipts.push(receipt);
            }),
          onHandoff: (handoff) => {
            handoffs.push(handoff);
          },
        });
        yield* (yield* FileSystem.FileSystem).writeFile(
          (yield* Path.Path).join(harness.attachmentsDir, attachmentRelativePath(image)!),
          new Uint8Array([137, 80, 78, 71]),
        );
        const input = makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("mixed-boundary-attempt"),
          text: "Work with tools.",
          attachments: [],
        });
        yield* harness.runtime.startTurn(input);
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "init",
            capabilities: ["interrupt_cancel_queued_v1"],
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        const options = harness.getOpenedOptions();
        const hook = options?.hooks?.PostToolBatch?.[0]?.hooks[0];
        assert.isDefined(hook);
        if (hook === undefined) return;
        const signal = yield* Effect.abortSignal;
        const hookInput = {
          hook_event_name: "PostToolBatch" as const,
          session_id: WAKE_NATIVE_SESSION,
          transcript_path: "/repo/session.jsonl",
          cwd: "/repo",
          tool_calls: [],
        };
        yield* Effect.promise(() => hook(hookInput, undefined, { signal }));
        assert.lengthOf(claims, 0);
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "status",
            status: null,
            user_message_uuid: harness.promptUuid(0),
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        yield* Effect.promise(() =>
          hook({ ...hookInput, agent_id: "child" }, undefined, { signal }),
        );
        assert.lengthOf(claims, 0);
        let returned = false;
        const pendingHook = yield* Effect.promise(() =>
          hook(hookInput, undefined, { signal }).then((result) => {
            returned = true;
            return result;
          }),
        ).pipe(Effect.forkChild);
        yield* Effect.raceFirst(
          harness.until(() => handoffs.length === 40),
          Fiber.join(pendingHook).pipe(
            Effect.andThen(Effect.die("Hook returned before input handoff")),
          ),
        );
        assert.isFalse(returned);
        assert.deepEqual(
          harness.offeredMessages.slice(1).map((message) => message.uuid),
          offers.map((offer) => offer.id),
        );
        assert.isTrue(
          harness.offeredMessages.slice(1).every((message) => message.priority === "next"),
        );
        assert.deepEqual(
          harness.offeredMessages.slice(1, 3).map((message) => message.message.content),
          ["UPDATE_0", "From another agent:\nUPDATE_1"],
        );
        const imageContent = harness.offeredMessages[3]!.message.content;
        assert.isArray(imageContent);
        if (Array.isArray(imageContent)) assert.equal(imageContent[0]?.type, "image");
        for (const handoff of handoffs.slice(0, -1)) {
          handoff.onPulled();
          handoff.onConsumed();
        }
        assert.isFalse(returned);
        handoffs.at(-1)!.onPulled();
        handoffs.at(-1)!.onConsumed();
        assert.deepEqual(yield* Fiber.join(pendingHook), {});
        assert.lengthOf(claims, 1);
        assert.deepEqual(
          withdrawals.flatMap((withdrawal) => withdrawal.offers),
          [],
        );
        const deliveryEvents = () =>
          harness.events.flatMap((event) =>
            event.type === "boundary_messages.updated" ? [event] : [],
          );
        assert.lengthOf(deliveryEvents(), 0);
        const lifecycle = (id: string, state: string) =>
          harness.offerAndWait(
            claudeSdkFrame({
              type: "command_lifecycle",
              command_uuid: id,
              state,
              session_id: WAKE_NATIVE_SESSION,
            }),
          );
        yield* lifecycle(offers[0]!.id, "queued");
        assert.lengthOf(deliveryEvents(), 0);
        yield* lifecycle(offers[0]!.id, "started");
        // Removed unread: it goes back to the queue instead of being reported delivered.
        yield* lifecycle(offers[1]!.id, "cancelled");
        // A started input that a later abort cancels was still read.
        yield* lifecycle(offers[0]!.id, "cancelled");
        assert.deepEqual(
          withdrawals.flatMap((withdrawal) => withdrawal.offers.map((offer) => offer.id)),
          [offers[1]!.id],
        );
        // A result proves nothing about input Claude has not reported; it stays offered.
        yield* harness.offerAndWait(makeResultFrame({ uuid: "boundary-result", result: "Done." }));
        yield* Queue.take(harness.terminalReceipts);
        assert.deepEqual(
          deliveryEvents().map((event) => event.step),
          ["reserve", "receipt"],
        );
        assert.deepEqual(
          deliveryEvents()[0]!.offers.map((offer) => offer.messageId),
          offers.map((offer) => offer.messageId),
        );
        assert.deepEqual(
          deliveryEvents()[1]!.offers.map((offer) => offer.id),
          [offers[0]!.id],
        );
        assert.lengthOf(withdrawals, 1);
        // Later reports settle directly, since the ended turn no longer ingests events.
        yield* lifecycle(offers[2]!.id, "discarded");
        for (const offer of offers.slice(3, -2)) yield* lifecycle(offer.id, "started");
        assert.deepEqual(
          withdrawals.flatMap((withdrawal) => withdrawal.offers.map((offer) => offer.id)),
          [offers[1]!.id, offers[2]!.id],
        );
        assert.deepEqual(
          lateReceipts.flatMap((receipt) => receipt.offers.map((offer) => offer.id)),
          offers.slice(3, -2).map((offer) => offer.id),
        );
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("mixed-boundary-next-attempt"),
            providerTurnOrdinal: 2,
            text: "Next turn.",
            attachments: [],
          }),
        );
        // Claude can still drop earlier input after the next turn is sent; it returns to the queue.
        yield* lifecycle(offers[39]!.id, "discarded");
        assert.deepEqual(
          withdrawals.flatMap((withdrawal) => withdrawal.offers.map((offer) => offer.id)),
          [offers[1]!.id, offers[2]!.id, offers[39]!.id],
        );
        // Once the next prompt starts, input it never reported counts as delivered, never resent.
        yield* lifecycle(harness.promptUuid(41), "started");
        assert.deepEqual(
          lateReceipts.flatMap((receipt) => receipt.offers.map((offer) => offer.id)),
          offers.slice(3, -1).map((offer) => offer.id),
        );
        assert.lengthOf(deliveryEvents(), 2);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
  );

  // A steer Claude starts after holding the result answers in this turn, so dropping another
  // steer then must not end the turn under it.
  it.effect.each([1, 2] as const)(
    "keeps the turn open and does not record unread notes when Claude drops steer %s",
    (dropped) =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const attemptId = RunAttemptId.make("attempt-steer-dropped");
        const input = makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId,
          text: "Run the build.",
          attachments: [],
        });
        yield* harness.runtime.startTurn(input);
        const steers = ["message-steer-1", "message-steer-2"];
        const started = dropped === 1 ? 2 : 1;
        const notes = steers.map((key) => ({ key, text: `App note for ${key}` }));
        for (const [index, id] of steers.entries()) {
          yield* harness.runtime.steerTurn({
            threadId: harness.threadId,
            runId: input.runId,
            providerThread: harness.providerThread,
            providerTurnId: idAllocator.derive.providerTurn({
              driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
              nativeTurnId: `turn:${attemptId}`,
            }),
            message: {
              createdBy: "user",
              creationSource: "web",
              messageId: MessageId.make(id),
              text: `Steer ${id}`,
              attachments: [],
            },
            appContext: notes.slice(0, index + 1),
          });
        }
        const lifecycle = (index: number, state: string, uuid: string) =>
          harness.offerAndWait(
            claudeSdkFrame({
              type: "command_lifecycle",
              command_uuid: harness.promptUuid(index),
              state,
              uuid,
              session_id: WAKE_NATIVE_SESSION,
            }),
          );
        yield* harness.offerAndWait(
          makeAssistantTextFrame({
            uuid: "00000000-0000-4000-8000-000000002505",
            text: "Build answer.",
          }),
        );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            ...makeResultFrame({ uuid: "00000000-0000-4000-8000-000000002500", result: "Built." }),
            user_message_uuid: harness.promptUuid(0),
          }),
        );
        yield* lifecycle(started, "started", "00000000-0000-4000-8000-000000002501");
        yield* lifecycle(dropped, "cancelled", "00000000-0000-4000-8000-000000002502");
        yield* harness.offerAndWait(
          makeAssistantTextFrame({
            uuid: "00000000-0000-4000-8000-000000002503",
            text: "Steer reply.",
          }),
        );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            ...makeResultFrame({ uuid: "00000000-0000-4000-8000-000000002504", result: "Done." }),
            user_message_uuid: harness.promptUuid(started),
          }),
        );
        yield* harness.awaitTerminal(1);
        const reply = harness.events.find(
          (event) => event.type === "message.updated" && event.message.text === "Steer reply.",
        );
        assert.equal(reply?.type === "message.updated" ? reply.message.runId : null, input.runId);
        const persisted = harness.events
          .filter((event) => event.type === "provider_thread.updated")
          .at(-1)?.providerThread;
        assert.isDefined(persisted);
        assert.notProperty(
          persisted.nativeMetadata?.claudeDeliveredAppContext ?? {},
          steers[dropped - 1]!,
        );
        // Claude ended its native turn on this answer before it read the steer, so the timeline
        // must not fold it away as a progress note of the run's last reply.
        const answer = harness.events.findLast(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.type === "assistant_message" &&
            event.turnItem.text === "Build answer.",
        );
        assert.equal(
          answer?.type === "turn_item.updated" && answer.turnItem.type === "assistant_message"
            ? answer.turnItem.phase
            : null,
          "final_answer",
        );
        assert.deepEqual(
          harness.events.flatMap((event) =>
            event.type === "steer.updated"
              ? [[event.messageId, event.status, event.atPromptStart ?? false]]
              : [],
          ),
          [
            [steers[0], "pending", false],
            [steers[1], "pending", false],
            [steers[started - 1], "completed", true],
          ],
        );
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
  );

  // Claude can answer a steer while its offer is still being logged.
  it.effect("keeps both result-only replies of a steered turn", () =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarness;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const attemptId = RunAttemptId.make("attempt-steer-result-only");
      const input = makeClaudeTestTurnInput({
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now: yield* DateTime.now,
        attemptId,
        text: "Run the build.",
        attachments: [],
      });
      yield* harness.runtime.startTurn(input);
      yield* harness.runtime.steerTurn({
        threadId: harness.threadId,
        runId: input.runId,
        providerThread: harness.providerThread,
        providerTurnId: idAllocator.derive.providerTurn({
          driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
          nativeTurnId: `turn:${attemptId}`,
        }),
        message: {
          createdBy: "user",
          creationSource: "web",
          messageId: MessageId.make("message-steer-result-only"),
          text: "Steer",
          attachments: [],
        },
      });
      yield* harness.offerAndWait(
        claudeSdkFrame({
          ...makeResultFrame({ uuid: "00000000-0000-4000-8000-000000002510", result: "Built." }),
          user_message_uuid: harness.promptUuid(0),
        }),
      );
      yield* harness.offerAndWait(
        claudeSdkFrame({
          type: "command_lifecycle",
          command_uuid: harness.promptUuid(1),
          state: "started",
          uuid: "00000000-0000-4000-8000-000000002511",
          session_id: WAKE_NATIVE_SESSION,
        }),
      );
      yield* harness.offerAndWait(
        claudeSdkFrame({
          ...makeResultFrame({ uuid: "00000000-0000-4000-8000-000000002512", result: "Done." }),
          user_message_uuid: harness.promptUuid(1),
        }),
      );
      yield* harness.awaitTerminal(1);
      const replies = harness.events.flatMap((event) =>
        event.type === "message.updated" && event.message.role === "assistant"
          ? [event.message.text]
          : [],
      );
      assert.equal(replies.at(-1), "Built.\n\nDone.");
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  // Claude can answer a steer while its offer is still being logged.
  it.effect("settles a turn whose result echoes only a steer before the offer returns", () =>
    Effect.gen(function* () {
      let settleDuringOffer: (message: SDKUserMessage) => Effect.Effect<void> = () => Effect.void;
      const harness = yield* makeWakeHarnessWithOptions({
        offer: (message) =>
          message.priority === "next"
            ? Effect.suspend(() => settleDuringOffer(message))
            : Effect.void,
      });
      settleDuringOffer = (message) =>
        harness
          .offerAndWait(
            claudeSdkFrame({
              ...makeResultFrame({
                uuid: "00000000-0000-4000-8000-000000002396",
                result: "Built.",
              }),
              user_message_uuid: message.uuid,
            }),
          )
          .pipe(Effect.andThen(harness.awaitTerminal(1)));
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const attemptId = RunAttemptId.make("attempt-steer-result");
      const input = makeClaudeTestTurnInput({
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now: yield* DateTime.now,
        attemptId,
        text: "Run the slow build.",
        attachments: [],
      });
      yield* harness.runtime.startTurn(input);
      yield* harness.runtime.steerTurn({
        threadId: harness.threadId,
        runId: input.runId,
        providerThread: harness.providerThread,
        providerTurnId: idAllocator.derive.providerTurn({
          driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
          nativeTurnId: `turn:${attemptId}`,
        }),
        message: {
          createdBy: "user",
          creationSource: "web",
          messageId: MessageId.make("message-steer-result"),
          text: "Steer",
          attachments: [],
        },
      });
      assert.deepEqual(
        harness.events.flatMap((event) => (event.type === "steer.updated" ? [event.status] : [])),
        ["pending", "completed"],
      );
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  // A result can be held for a steer whose offer then fails; nothing else would end the turn.
  it.effect("settles a held result when the steer offer fails", () =>
    Effect.gen(function* () {
      let failOffer: (message: SDKUserMessage) => Effect.Effect<void> = () => Effect.void;
      const harness = yield* makeWakeHarnessWithOptions({
        offer: (message) =>
          message.priority === "next" ? Effect.suspend(() => failOffer(message)) : Effect.void,
      });
      failOffer = () =>
        harness
          .offerAndWait(
            claudeSdkFrame({
              ...makeResultFrame({
                uuid: "00000000-0000-4000-8000-000000002600",
                result: "Built.",
              }),
              user_message_uuid: harness.promptUuid(0),
            }),
          )
          .pipe(Effect.andThen(Effect.die("the steer offer was lost")));
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const attemptId = RunAttemptId.make("attempt-steer-offer-failed");
      const input = makeClaudeTestTurnInput({
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now: yield* DateTime.now,
        attemptId,
        text: "Run the slow build.",
        attachments: [],
      });
      yield* harness.runtime.startTurn(input);
      const steered = yield* Effect.exit(
        harness.runtime.steerTurn({
          threadId: harness.threadId,
          runId: input.runId,
          providerThread: harness.providerThread,
          providerTurnId: idAllocator.derive.providerTurn({
            driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
            nativeTurnId: `turn:${attemptId}`,
          }),
          message: {
            createdBy: "user",
            creationSource: "web",
            messageId: MessageId.make("message-steer-offer-failed"),
            text: "Steer",
            attachments: [],
          },
          appContext: [{ key: "unread-note", text: "The PR was updated." }],
        }),
      );
      // The failed offer ends with a notice, so nothing sends the steer again.
      assert.isTrue(Exit.isSuccess(steered));
      yield* harness.awaitTerminal(1);
      assert.equal(harness.terminalEvents()[0]?.status, "completed");
      const lastProviderThread = harness.events
        .filter((event) => event.type === "provider_thread.updated")
        .at(-1)?.providerThread;
      assert.isUndefined(lastProviderThread?.nativeMetadata?.claudeDeliveredAppContext);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  // Stop can land while a result waits for a steer; Claude dropping that steer must not complete it.
  it.effect("keeps a stopped turn interrupted when Claude drops the steer it held for", () =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarness;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const attemptId = RunAttemptId.make("attempt-steer-stopped");
      const providerTurnId = idAllocator.derive.providerTurn({
        driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
        nativeTurnId: `turn:${attemptId}`,
      });
      const input = makeClaudeTestTurnInput({
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now: yield* DateTime.now,
        attemptId,
        text: "Run the build.",
        attachments: [],
      });
      yield* harness.runtime.startTurn(input);
      yield* harness.runtime.steerTurn({
        threadId: harness.threadId,
        runId: input.runId,
        providerThread: harness.providerThread,
        providerTurnId,
        message: {
          createdBy: "user",
          creationSource: "web",
          messageId: MessageId.make("message-steer-stopped"),
          text: "Steer",
          attachments: [],
        },
      });
      yield* harness.offerAndWait(
        claudeSdkFrame({
          ...makeResultFrame({ uuid: "00000000-0000-4000-8000-000000002700", result: "Built." }),
          user_message_uuid: harness.promptUuid(0),
        }),
      );
      // Stop records the turn as interrupted before it waits for the process to close.
      yield* harness.runtime
        .interruptTurn({ providerThread: harness.providerThread, providerTurnId })
        .pipe(Effect.ignore, Effect.forkScoped({ startImmediately: true }));
      yield* harness.offerAndWait(
        claudeSdkFrame({
          type: "command_lifecycle",
          command_uuid: harness.promptUuid(1),
          state: "cancelled",
          uuid: "00000000-0000-4000-8000-000000002701",
          session_id: WAKE_NATIVE_SESSION,
        }),
      );
      yield* Queue.shutdown(harness.sdkMessages);
      yield* harness.awaitTerminal(1);
      assert.deepEqual(
        harness.terminalEvents().map((event) => event.status),
        ["interrupted"],
      );
      // Still unread: the orchestrator cancels it with the Stop notice when the run ends.
      assert.deepEqual(
        harness.events.flatMap((event) => (event.type === "steer.updated" ? [event.status] : [])),
        ["pending"],
      );
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect.each([
    {
      name: "fails a /compact the usage limit stopped",
      limited: true,
      compaction: "failed",
      compact: true,
      status: "failed",
    },
    {
      name: "completes an unlimited failed /compact",
      limited: false,
      compaction: "failed",
      compact: true,
      status: "completed",
    },
    {
      name: "completes a successful limited /compact",
      limited: true,
      compaction: "success",
      compact: true,
      status: "completed",
    },
    {
      name: "completes a failed automatic compaction",
      limited: true,
      compaction: "failed",
      compact: false,
      status: "completed",
    },
  ] as const)("$name", ({ name, limited, compaction, compact, status }) =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarness;
      const now = yield* DateTime.now;
      const resetsAt = 1791991200;
      const compactError =
        "Error during compaction: You've hit your session limit · resets 5:20pm (Europe/Berlin).";
      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make(`attempt-claude-compaction-${name}`),
          text: compact ? "/compact" : "Continue.",
          attachments: [],
        }),
      );
      // Failed /compact reports success without a terminal reason; status frames carry outcomes, including automatic compaction.
      const result = makeResultFrame({
        uuid: "00000000-0000-4000-8000-000000000613",
        result: compact ? "" : "Done.",
        numTurns: compact ? 0 : 1,
        terminalReason: null,
      });
      yield* Queue.offerAll(harness.sdkMessages, [
        ...(limited
          ? [
              claudeSdkFrame({
                type: "rate_limit_event",
                rate_limit_info: { status: "rejected", rateLimitType: "five_hour", resetsAt },
                uuid: "00000000-0000-4000-8000-000000000611",
                session_id: WAKE_NATIVE_SESSION,
              }),
            ]
          : []),
        claudeSdkFrame({
          type: "system",
          subtype: "status",
          status: "compacting",
          uuid: "00000000-0000-4000-8000-000000000610",
          session_id: WAKE_NATIVE_SESSION,
        }),
        claudeSdkFrame({
          type: "system",
          subtype: "status",
          status: null,
          compact_result: compaction,
          ...(compaction === "failed"
            ? { compact_error: limited ? compactError : "Not enough messages to compact." }
            : {}),
          uuid: "00000000-0000-4000-8000-000000000612",
          session_id: WAKE_NATIVE_SESSION,
        }),
        claudeSdkFrame({
          type: "system",
          subtype: "informational",
          content: "Compaction finished; turn continues.",
          level: "warning",
          uuid: "00000000-0000-4000-8000-000000000614",
          session_id: WAKE_NATIVE_SESSION,
        }),
      ]);
      yield* Queue.take(harness.systemNoticeReceipts);
      const updates = harness.events.flatMap((event) =>
        event.type === "turn_item.updated" && event.turnItem.type === "compaction"
          ? [event.turnItem]
          : [],
      );
      assert.lengthOf(updates, 2);
      const [running, settled] = updates;
      assert.equal(running?.status, "running");
      assert.equal(settled?.status, compaction === "success" ? "completed" : "failed");
      assert.equal(
        settled?.type === "compaction" ? settled.summary : undefined,
        compaction === "failed"
          ? limited
            ? compactError
            : "Not enough messages to compact."
          : undefined,
      );
      assert.equal(settled?.id, running?.id);
      assert.equal(settled?.ordinal, running?.ordinal);
      assert.deepEqual(settled?.startedAt, running?.startedAt);
      assert.isNotNull(settled?.completedAt);
      assert.isEmpty(harness.terminalEvents());

      yield* Queue.offerAll(
        harness.sdkMessages,
        compact
          ? [
              // Claude Code echoes the command's stdout as a synthetic assistant message.
              claudeSdkFrame({
                ...makeAssistantTextFrame({
                  uuid: "00000000-0000-4000-8000-000000000615",
                  text: "Compacted.",
                }),
                local_command_source: "<local-command-stdout>Compacted.</local-command-stdout>",
              }),
              claudeSdkFrame({ ...result, local_command: "compact" }),
            ]
          : [result],
      );
      const terminal = yield* Queue.take(harness.terminalReceipts);
      assert.deepEqual(
        harness.events.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "compaction"
            ? [event.turnItem]
            : [],
        ),
        updates,
      );
      assert.equal(terminal.status, status);
      assert.equal(
        harness.events.some(
          (event) =>
            event.type === "turn_item.updated" && event.turnItem.type === "assistant_message",
        ),
        !compact,
      );
      if (terminal.status !== "failed") return;
      assert.equal(terminal.failure.class, "usage_limit");
      assert.equal(terminal.failure.message, compactError);
      assert.equal(
        terminal.failure.resetAt,
        DateTime.formatIso(DateTime.makeUnsafe(resetsAt * 1000)),
      );
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  const compactBoundary = claudeSdkFrame({
    type: "system",
    subtype: "compact_boundary",
    compact_metadata: { trigger: "manual", pre_tokens: 1500, post_tokens: 400 },
    uuid: "compact-boundary",
    session_id: WAKE_NATIVE_SESSION,
  });
  const compactEcho = {
    type: "user",
    message: {
      role: "user",
      content: "<local-command-stdout>Context shortened</local-command-stdout>",
    },
    parent_tool_use_id: null,
    uuid: "compact-echo",
    session_id: WAKE_NATIVE_SESSION,
    isReplay: true,
  };
  it.effect.each([
    { name: "root echo after the boundary", frames: [compactBoundary, compactEcho], strong: true },
    { name: "boundary without an echo", frames: [compactBoundary], strong: false },
    { name: "earlier turn's echo", frames: [compactEcho], strong: false },
    { name: "echo before the boundary", frames: [compactEcho, compactBoundary], strong: false },
    {
      name: "subagent echo",
      frames: [compactBoundary, { ...compactEcho, parent_tool_use_id: "subagent-tool" }],
      strong: false,
    },
    {
      name: "unrelated replay after the boundary",
      frames: [compactBoundary, { ...compactEcho, message: { role: "user", content: "/compact" } }],
      strong: false,
    },
    {
      name: "root echo followed by a subagent reply",
      frames: [
        compactBoundary,
        compactEcho,
        {
          ...makeAssistantTextFrame({ uuid: "subagent-assistant", text: "Background." }),
          parent_tool_use_id: "subagent-tool",
        },
      ],
      strong: true,
    },
    {
      name: "assistant continuing after compaction",
      frames: [
        compactBoundary,
        compactEcho,
        makeAssistantTextFrame({ uuid: "continued-assistant", text: "Continuing." }),
      ],
      strong: false,
      nativeId: "continued-assistant",
    },
  ])("records an exact compaction fork point only for $name", ({ frames, strong, nativeId }) =>
    Effect.gen(function* () {
      const forkCalls: Array<ClaudeAdapterV2.ClaudeAgentSdkSessionForkInput> = [];
      const harness = yield* makeWakeHarnessWithOptions({
        close: Queue.shutdown,
        forkSession: (input) =>
          Effect.sync(() => {
            forkCalls.push(input);
            return { sessionId: "compacted-fork" };
          }),
      });
      const now = yield* DateTime.now;
      // A previous compaction must not qualify a replay on the next turn.
      for (const [index, turnFrames] of [[compactBoundary, compactEcho], frames].entries()) {
        yield* harness.runtime.compactThread!(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make(`compact-fork-${index}`),
            providerTurnOrdinal: index + 1,
            text: "/compact",
            attachments: [],
          }),
        );
        for (const frame of turnFrames) {
          yield* Queue.offer(harness.sdkMessages, claudeSdkFrame(frame));
        }
        yield* Queue.offer(
          harness.sdkMessages,
          makeResultFrame({ uuid: `result-${index}`, result: "" }),
        );
        yield* Queue.take(harness.terminalReceipts);
      }
      const completed = harness.events.findLast((event) => event.type === "provider_turn.updated");
      assert.equal(completed?.type, "provider_turn.updated");
      if (completed?.type !== "provider_turn.updated") return;
      const compactTurn = completed.providerTurn;
      assert.deepEqual(compactTurn.nativeTurnRef, {
        driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
        nativeId: nativeId ?? (strong ? "compact-echo" : "turn:compact-fork-1"),
        strength: strong ? "strong" : "weak",
      });
      if (strong) {
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("after-compact"),
            providerTurnOrdinal: 3,
            text: "Continue",
            attachments: [],
          }),
        );
        yield* Queue.offer(
          harness.sdkMessages,
          makeAssistantTextFrame({ uuid: "later-assistant", text: "Later." }),
        );
        yield* Queue.offer(
          harness.sdkMessages,
          makeResultFrame({ uuid: "later-result", result: "Later." }),
        );
        yield* Queue.take(harness.terminalReceipts);
        yield* harness.runtime.forkThread!({
          sourceProviderThread: harness.providerThread,
          sourceProviderTurns: harness.events.flatMap((event) =>
            event.type === "provider_turn.updated" && event.providerTurn.status === "completed"
              ? [event.providerTurn]
              : [],
          ),
          providerTurnId: compactTurn.id,
          targetThreadId: ThreadId.make("compact-fork-target"),
        });
        assert.equal(forkCalls[0]?.options.upToMessageId, "compact-echo");
      }
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          NodeServices.layer,
          NodeCrypto.layer,
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
        ),
      ),
    ),
  );

  it.effect.each([
    "native retry",
    // An SSE drop 33 minutes into a keep-warm hold re-armed the retry budget (2026-11-25).
    "keep-warm native retry",
    "exhausted SDK retries",
    "unanswered request",
    "closed SDK stream",
  ] as const)("keeps a verified quota stall active through the provider watchdog (%s)", (mode) =>
    Effect.gen(function* () {
      const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
      const sessions: ClaudeKeepWarm.ClaudeKeepWarmSession[] = [];
      const interrupted = yield* Deferred.make<void>();
      const endFirstProcess = yield* Deferred.make<void>();
      const harness = yield* makeWakeHarnessWithOptions({
        freshQueueOnReopen: true,
        endFirstProcess: Deferred.await(endFirstProcess),
        interrupt: Deferred.succeed(interrupted, undefined).pipe(Effect.asVoid),
      }).pipe(
        Effect.provideService(ClaudeKeepWarm.ClaudeKeepWarm, {
          ...keepWarm,
          register: (session) => Effect.sync(() => void sessions.push(session)),
        }),
      );
      const now = yield* DateTime.now;
      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make("attempt-claude-quota-wait"),
          text: "Continue.",
          attachments: [],
        }),
      );
      const releaseAt = DateTime.formatIso(DateTime.add(now, { minutes: 22 }));
      const quotaHold =
        mode === "keep-warm native retry"
          ? {
              quotaWaitSince: DateTime.formatIso(yield* DateTime.now),
              releaseAt,
              resetAt: DateTime.formatIso(DateTime.add(now, { hours: 2 })),
            }
          : {
              kind: "pin" as const,
              quotaWaitSince: DateTime.formatIso(yield* DateTime.now),
              releaseAt,
              resetAt: releaseAt,
            };
      const session = sessions[0]!;
      const turn = yield* session.turn;
      assert.isNotNull(turn);
      yield* session.show(turn!, quotaHold);
      if (mode === "unanswered request" || mode === "closed SDK stream") {
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "status",
            status: "requesting",
            session_id: WAKE_NATIVE_SESSION,
            uuid: "00000000-0000-4000-8000-000000000219",
          }),
        );
      } else {
        yield* offerApiRetry(harness, "00000000-0000-4000-8000-000000000217");
      }
      yield* TestClock.adjust("20 minutes");
      assert.isFalse(yield* Deferred.isDone(interrupted));
      assert.lengthOf(harness.terminalEvents(), 0);

      if (mode === "exhausted SDK retries") {
        yield* Queue.offer(
          harness.sdkMessages,
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000218",
            result: "API Error: 503",
            terminalReason: "api_error",
            apiErrorStatus: 503,
          }),
        );
      } else if (mode === "closed SDK stream") {
        yield* Deferred.succeed(endFirstProcess, undefined);
      }
      if (mode === "exhausted SDK retries" || mode === "closed SDK stream") {
        yield* harness.until(() =>
          harness.events.some(
            (event) =>
              event.type === "turn_item.updated" &&
              event.turnItem.type === "error" &&
              event.turnItem.retry?.maxAttempts === null,
          ),
        );
        if (mode === "exhausted SDK retries") {
          yield* harness.offerAndWait(
            claudeSdkFrame({
              type: "stream_event",
              event: { type: "message_start", message: { id: "background-reply" } },
              parent_tool_use_id: "background-child",
              session_id: WAKE_NATIVE_SESSION,
              uuid: "00000000-0000-4000-8000-000000000220",
            }),
          );
        }
        yield* TestClock.adjust("1 minute");
        yield* harness.until(() => harness.offeredMessages.length === 2);
        assert.lengthOf(harness.terminalEvents(), 0);
      }
      yield* TestClock.adjust("2 minutes");
      yield* session.show(turn!, null);
      yield* Queue.offer(harness.processQueues.at(-1)!, turnOneResult);
      const terminal = yield* Queue.take(harness.terminalReceipts);
      assert.equal(terminal.status, "completed");
      assert.lengthOf(harness.terminalEvents(), 1);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  // At its hold limit the router returns a 503 that Claude retries; T3 called it a server error
  // between the hold notices (2026-11-30).
  it.effect("opens a new notice when the router holds a retried request again", () =>
    Effect.gen(function* () {
      const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
      const sessions: ClaudeKeepWarm.ClaudeKeepWarmSession[] = [];
      const harness = yield* makeWakeHarnessWithOptions({}).pipe(
        Effect.provideService(ClaudeKeepWarm.ClaudeKeepWarm, {
          ...keepWarm,
          register: (session) => Effect.sync(() => void sessions.push(session)),
        }),
      );
      const now = yield* DateTime.now;
      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make("attempt-claude-held-retry"),
          text: "Continue.",
          attachments: [],
        }),
      );
      const session = sessions[0]!;
      const turn = yield* session.turn;
      assert.isNotNull(turn);
      const releaseAt = DateTime.formatIso(DateTime.add(now, { minutes: 5 }));
      const hold = {
        kind: "pin" as const,
        quotaWaitSince: DateTime.formatIso(now),
        releaseAt,
        resetAt: DateTime.formatIso(DateTime.add(now, { hours: 14 })),
      };
      const notices = () =>
        harness.events.flatMap((event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.type === "system_notice" &&
          event.turnItem.keepWarm !== undefined
            ? [event.turnItem]
            : [],
        );
      yield* session.show(turn!, hold);
      const updated = { ...hold, account: "other-account" };
      yield* session.show(turn!, updated);
      yield* session.show(turn!, null);
      yield* session.show(turn!, updated);
      yield* harness.until(() => notices().length === 4);
      const [initial, refresh, cleared, reopened] = notices();
      assert.equal(refresh?.id, initial?.id);
      assert.equal(cleared?.id, initial?.id);
      assert.equal(cleared?.status, "completed");
      assert.equal(reopened?.status, "running");
      assert.notEqual(reopened?.id, initial?.id);
      yield* offerApiRetry(harness, "00000000-0000-4000-8000-000000000231");
      const retry = harness.events.flatMap((event) =>
        event.type === "turn_item.updated" &&
        event.turnItem.type === "error" &&
        event.turnItem.retry !== undefined
          ? [event.turnItem]
          : [],
      )[0];
      assert.include(retry?.failure.message, "quota router returned a request it held");
      assert.equal(retry?.failure.code, "api_error_503");
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect.each([
    { backgrounding: "succeeds" },
    { backgrounding: "fails" },
    { backgrounding: "never answers" },
    { backgrounding: "answers after the steer went out" },
    { backgrounding: "answers after the turn ended" },
    { backgrounding: "answers after the subagent ran again" },
  ] as const)(
    "moves the root's foreground subagents to the background before a steer ($backgrounding)",
    ({ backgrounding }) =>
      Effect.scoped(
        Effect.gen(function* () {
          const FOREGROUND_TOOL_USE_ID = "toolu-steer-foreground";
          const NESTED_TOOL_USE_ID = "toolu-steer-nested";
          const FINISHED_TOOL_USE_ID = "toolu-steer-finished";
          const calls: Array<string> = [];
          const backgroundRequested = yield* Deferred.make<void>();
          // The adapter's wait for backgrounding before it steers anyway.
          const steerTimeout = Duration.seconds(5);
          const steerTimeouts = yield* Queue.unbounded<void>();
          const clock = yield* Clock.Clock;
          let beforeAnswer: Effect.Effect<void> = Effect.void;
          const harness = yield* makeWakeHarnessWithOptions({
            backgroundTasks: (toolUseId) =>
              Effect.sync(() => calls.push(toolUseId)).pipe(
                Effect.andThen(Deferred.succeed(backgroundRequested, undefined)),
                Effect.andThen(
                  backgrounding === "answers after the turn ended" ||
                    backgrounding === "answers after the subagent ran again"
                    ? Effect.suspend(() => beforeAnswer).pipe(Effect.as(true))
                    : backgrounding === "fails"
                      ? Effect.fail(
                          new ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError({
                            method: "backgroundTasks",
                            cause: new Error("Background tasks are disabled in this session."),
                          }),
                        )
                      : backgrounding === "never answers"
                        ? Effect.never
                        : backgrounding === "answers after the steer went out"
                          ? Effect.sleep("6 seconds").pipe(Effect.as(true))
                          : Effect.succeed(true),
                ),
              ),
          });
          const idAllocator = yield* IdAllocator.IdAllocatorV2;
          const attemptId = RunAttemptId.make("attempt-steer-foreground-subagent");
          const input = makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId,
            text: "Audit the repo with a subagent.",
            attachments: [],
          });
          yield* harness.runtime.startTurn(input);
          if (backgrounding === "answers after the turn ended") {
            beforeAnswer = Queue.offer(
              harness.sdkMessages,
              makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000a10", result: "Done." }),
            ).pipe(Effect.andThen(harness.until(() => harness.terminalEvents().length === 1)));
          }
          const foregroundTaskStarted = (task: {
            readonly spawnDepth?: number;
            readonly taskId: string;
            readonly toolUseId: string;
            readonly uuid: string;
          }) =>
            claudeSdkFrame({
              type: "system",
              subtype: "task_started",
              task_id: task.taskId,
              tool_use_id: task.toolUseId,
              description: task.taskId,
              subagent_type: "general-purpose",
              is_backgrounded: false,
              task_type: "local_agent",
              prompt: "Audit.",
              ...(task.spawnDepth === undefined ? {} : { spawn_depth: task.spawnDepth }),
              uuid: task.uuid,
              session_id: WAKE_NATIVE_SESSION,
            });
          for (const frame of [
            foregroundTaskStarted({
              taskId: "task-steer-finished",
              toolUseId: FINISHED_TOOL_USE_ID,
              uuid: "00000000-0000-4000-8000-000000000a01",
            }),
            makeSubagentNotificationFrame({
              taskId: "task-steer-finished",
              toolUseId: FINISHED_TOOL_USE_ID,
              summary: "Finished before the steer.",
              uuid: "00000000-0000-4000-8000-000000000a02",
            }),
            foregroundTaskStarted({
              taskId: "task-steer-foreground",
              toolUseId: FOREGROUND_TOOL_USE_ID,
              uuid: "00000000-0000-4000-8000-000000000a03",
            }),
            claudeSdkFrame({
              type: "assistant",
              message: {
                model: "claude-sonnet-4-6",
                id: "msg_steer_nested_launch",
                type: "message",
                role: "assistant",
                content: [
                  {
                    type: "tool_use",
                    id: NESTED_TOOL_USE_ID,
                    name: "Agent",
                    input: { description: "Nested check", prompt: "Check." },
                  },
                ],
              },
              parent_tool_use_id: FOREGROUND_TOOL_USE_ID,
              uuid: "00000000-0000-4000-8000-000000000a04",
              session_id: WAKE_NATIVE_SESSION,
            }),
            foregroundTaskStarted({
              taskId: "task-steer-nested",
              toolUseId: NESTED_TOOL_USE_ID,
              uuid: "00000000-0000-4000-8000-000000000a05",
            }),
            foregroundTaskStarted({
              taskId: "task-steer-deep",
              toolUseId: "toolu-steer-deep",
              spawnDepth: 2,
              uuid: "00000000-0000-4000-8000-000000000a11",
            }),
          ]) {
            yield* Queue.offer(harness.sdkMessages, frame);
          }
          const latestSubagent = (taskId: string) =>
            harness.events
              .flatMap((event) =>
                event.type === "subagent.updated" &&
                event.subagent.nativeTaskRef?.nativeId === taskId
                  ? [event.subagent]
                  : [],
              )
              .at(-1);
          yield* harness.until(
            () =>
              latestSubagent("task-steer-nested")?.status === "running" &&
              latestSubagent("task-steer-deep")?.status === "running" &&
              latestSubagent("task-steer-foreground")?.status === "running" &&
              latestSubagent("task-steer-finished")?.status === "completed",
          );

          const offered = harness.offeredMessages.length;
          const steer = harness.runtime
            .steerTurn({
              threadId: harness.threadId,
              runId: input.runId,
              providerThread: harness.providerThread,
              providerTurnId: idAllocator.derive.providerTurn({
                driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
                nativeTurnId: `turn:${attemptId}`,
              }),
              message: {
                createdBy: "user",
                creationSource: "web",
                messageId: MessageId.make("message-steer-foreground-subagent"),
                text: "Also check the docs.",
                attachments: [],
              },
            })
            .pipe(
              Effect.provideService(Clock.Clock, {
                ...clock,
                sleep: (duration) =>
                  !Duration.equals(duration, steerTimeout)
                    ? clock.sleep(duration)
                    : Effect.gen(function* () {
                        // Register the timeout before advancing time, including after async skill reads.
                        const sleeper = yield* Effect.forkChild(clock.sleep(duration), {
                          startImmediately: true,
                        });
                        yield* Queue.offer(steerTimeouts, undefined);
                        yield* Fiber.join(sleeper);
                      }),
              }),
            );
          const RERUN_TOOL_USE_ID = "toolu-steer-rerun";
          if (backgrounding === "answers after the subagent ran again") {
            beforeAnswer = harness
              .offerAndWait(
                makeSubagentNotificationFrame({
                  taskId: "task-steer-foreground",
                  toolUseId: FOREGROUND_TOOL_USE_ID,
                  summary: "First run done.",
                  uuid: "00000000-0000-4000-8000-000000000a12",
                }),
              )
              .pipe(
                Effect.andThen(
                  harness.offerAndWait(
                    foregroundTaskStarted({
                      taskId: "task-steer-foreground",
                      toolUseId: RERUN_TOOL_USE_ID,
                      uuid: "00000000-0000-4000-8000-000000000a13",
                    }),
                  ),
                ),
              );
          }
          const steering = yield* Effect.forkScoped(steer);
          if (
            backgrounding === "never answers" ||
            backgrounding === "answers after the steer went out"
          ) {
            yield* Deferred.await(backgroundRequested);
            yield* Queue.take(steerTimeouts);
            assert.equal(harness.offeredMessages.length, offered);
            yield* TestClock.adjust(steerTimeout);
          }
          const steered = yield* Fiber.await(steering);

          assert.deepEqual(calls, [FOREGROUND_TOOL_USE_ID]);
          if (backgrounding === "answers after the turn ended") {
            assert.isTrue(Exit.isFailure(steered));
            assert.equal(harness.offeredMessages.length, offered);
            return;
          }
          assert.isTrue(Exit.isSuccess(steered));
          assert.equal(harness.offeredMessages.length, offered + 1);
          assert.equal(harness.offeredMessages.at(-1)?.priority, "next");
          if (backgrounding === "never answers") {
            for (let repeat = 1; repeat <= 2; repeat++) {
              const again = yield* Effect.forkScoped(steer);
              yield* Queue.take(steerTimeouts);
              yield* TestClock.adjust(steerTimeout);
              assert.isTrue(Exit.isSuccess(yield* Fiber.await(again)));
              assert.equal(harness.offeredMessages.length, offered + 1 + repeat);
            }
            assert.deepEqual(calls, [FOREGROUND_TOOL_USE_ID]);
          }
          if (backgrounding === "answers after the steer went out") {
            yield* TestClock.adjust("1 second");
          } else if (
            backgrounding !== "succeeds" &&
            backgrounding !== "answers after the subagent ran again"
          ) {
            return;
          }
          const reran = backgrounding === "answers after the subagent ran again";

          for (const frame of [
            makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000000a06",
              result: "",
              terminalReason: "aborted_tools",
            }),
            makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000a07", result: "Docs too." }),
          ]) {
            yield* Queue.offer(harness.sdkMessages, frame);
          }
          yield* harness.until(() => harness.terminalEvents().length === 1);
          yield* harness.runtime.startTurn(
            makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make("attempt-steer-next-turn"),
              text: "Anything else?",
              attachments: [],
              providerTurnOrdinal: 2,
            }),
          );
          for (const frame of [
            makeSubagentNotificationFrame({
              taskId: "task-steer-foreground",
              toolUseId: reran ? RERUN_TOOL_USE_ID : FOREGROUND_TOOL_USE_ID,
              summary: "AUDITED",
              uuid: "00000000-0000-4000-8000-000000000a08",
            }),
            makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000a09", result: "No." }),
          ]) {
            yield* Queue.offer(harness.sdkMessages, frame);
          }
          yield* harness.until(() => harness.terminalEvents().length === 2);
          yield* Queue.offer(harness.sdkMessages, wakeTurnInit);
          yield* harness.until(() => harness.continuationRequests.length === 1);
          assert.equal(
            harness.continuationRequests[0]?.notification?.summary,
            reran ? undefined : 'Subagent "task-steer-foreground" finished',
          );
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
              McpProviderSessions.layer,
              NodeServices.layer,
              NodeCrypto.layer,
            ),
          ),
        ),
      ),
  );

  it.effect(
    "backgrounds the root's foreground subagents for waiting input without writing it",
    () =>
      Effect.gen(function* () {
        const TOOL_USE_ID = "toolu-boundary-foreground";
        const calls: Array<string> = [];
        const harness = yield* makeWakeHarnessWithOptions({
          backgroundTasks: (toolUseId) =>
            Effect.sync(() => calls.push(toolUseId)).pipe(Effect.as(true)),
        });
        const attemptId = RunAttemptId.make("attempt-boundary-foreground");
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId,
            text: "Audit the repo with a subagent.",
            attachments: [],
          }),
        );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "task_started",
            task_id: "task-boundary-foreground",
            tool_use_id: TOOL_USE_ID,
            description: "task-boundary-foreground",
            subagent_type: "general-purpose",
            is_backgrounded: false,
            task_type: "local_agent",
            prompt: "Audit.",
            uuid: "00000000-0000-4000-8000-000000000b01",
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        const offered = harness.offeredMessages.length;
        const providerTurnId = (yield* IdAllocator.IdAllocatorV2).derive.providerTurn({
          driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
          nativeTurnId: `turn:${attemptId}`,
        });
        // A stale turn's request moves nothing.
        yield* harness.runtime.backgroundSubagents!({
          providerTurnId: ProviderTurnId.make("provider-turn:stale"),
        });
        assert.deepEqual(calls, []);
        // A message queued for after the turn only ends question waits; its promotion still moves.
        const queuedMessage = {
          messageId: MessageId.make("message-queued-report"),
          createdBy: "agent",
        } as const;
        yield* harness.runtime.backgroundSubagents!({
          providerTurnId,
          message: queuedMessage,
          questionsOnly: true,
        });
        assert.deepEqual(calls, []);
        yield* harness.runtime.backgroundSubagents!({ providerTurnId, message: queuedMessage });
        assert.deepEqual(calls, [TOOL_USE_ID]);
        assert.equal(harness.offeredMessages.length, offered);

        // As after Send now: a moved subagent that finishes after the turn wakes the thread.
        yield* harness.offerAndWait(
          makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000b02", result: "Moved on." }),
        );
        yield* harness.until(() => harness.terminalEvents().length === 1);
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-boundary-foreground-next"),
            text: "Anything else?",
            attachments: [],
            providerTurnOrdinal: 2,
          }),
        );
        for (const frame of [
          makeSubagentNotificationFrame({
            taskId: "task-boundary-foreground",
            toolUseId: TOOL_USE_ID,
            summary: "AUDITED",
            uuid: "00000000-0000-4000-8000-000000000b03",
          }),
          makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000b04", result: "No." }),
        ]) {
          yield* Queue.offer(harness.sdkMessages, frame);
        }
        yield* harness.until(() => harness.terminalEvents().length === 2);
        yield* Queue.offer(harness.sdkMessages, wakeTurnInit);
        yield* harness.until(() => harness.continuationRequests.length === 1);
        assert.equal(
          harness.continuationRequests[0]?.notification?.summary,
          'Subagent "task-boundary-foreground" finished',
        );
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
            NodeServices.layer,
            NodeCrypto.layer,
          ),
        ),
      ),
  );

  it.effect.each([true, false])("uses exact router cache-hit proof when available (%s)", (proved) =>
    Effect.gen(function* () {
      const service = yield* ClaudeKeepWarm.ClaudeKeepWarm;
      const baseUrl = "https://hub.example.test";
      const messageId = "msg_cache_hit";
      const lookups: string[][] = [];
      const expiry = {
        promptCacheTtlMs: 300_000,
        promptCacheExpiresAt: DateTime.formatIso(DateTime.add(yield* DateTime.now, { minutes: 5 })),
      };
      const harness = yield* makeWakeHarnessWithOptions({
        settings: {
          ...DEFAULT_CLAUDE_SETTINGS,
          launchArgs: `--settings '${encodeJson({ env: { ANTHROPIC_BASE_URL: baseUrl } })}'`,
        },
      }).pipe(
        Effect.provideService(ClaudeKeepWarm.ClaudeKeepWarm, {
          ...service,
          readCacheExpiry: (url, session, response) =>
            Effect.sync(() => {
              lookups.push([url, session, response]);
              return proved ? expiry : null;
            }),
        }),
      );
      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("attempt-cache-hit"),
          text: "Continue.",
          attachments: [],
        }),
      );
      yield* Queue.offer(
        harness.sdkMessages,
        usageStreamFrame({
          type: "message_start",
          message: {
            id: messageId,
            usage: { ...zeroUsage, input_tokens: 10, cache_read_input_tokens: 100 },
          },
        }),
      );
      yield* Queue.offer(
        harness.sdkMessages,
        makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000681", result: "OK" }),
      );
      const terminal = yield* Queue.take(harness.terminalReceipts);
      assert.equal(terminal.status, "completed");
      assert.equal(lookups.length, 1);
      assert.isTrue(lookups[0]?.[0] === baseUrl);
      assert.deepEqual(lookups[0]?.slice(1), [WAKE_NATIVE_SESSION, messageId]);
      const cacheExpiries = harness.events.flatMap((event) =>
        event.type === "provider_turn.updated" &&
        event.providerTurn.tokenUsage?.promptCacheExpiresAt
          ? [event.providerTurn.tokenUsage.promptCacheExpiresAt]
          : [],
      );
      assert.deepEqual(cacheExpiries, proved ? [expiry.promptCacheExpiresAt] : []);
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );

  it.effect.each([
    { scenario: "no activity", sentAt: null, createdBy: null, waitsFor: 59 },
    { scenario: "an early agent message", sentAt: 2, createdBy: "agent", waitsFor: 5 },
    { scenario: "a late agent message", sentAt: 7, createdBy: "agent", waitsFor: 7 },
    {
      scenario: "a late agent message queued after the turn",
      sentAt: 7,
      createdBy: "agent",
      waitsFor: 7,
      via: "queued",
    },
    {
      scenario: "an early agent steer in Claude's queue",
      sentAt: 2,
      createdBy: "agent",
      waitsFor: 5,
      via: "steer",
    },
    {
      scenario: "no activity on an agent-run thread",
      sentAt: null,
      createdBy: null,
      waitsFor: 10,
      agentRun: true,
    },
    { scenario: "a user message", sentAt: 2, createdBy: "user", waitsFor: 2 },
    {
      scenario: "an agent message before the question",
      sentAt: 0,
      createdBy: "agent",
      waitsFor: 5,
    },
    { scenario: "a user message before the question", sentAt: 0, createdBy: "user", waitsFor: 0 },
    {
      scenario: "a root tool boundary taking a prior message",
      sentAt: 0,
      createdBy: "user",
      waitsFor: 59,
      rootBoundary: "after signal",
    },
    {
      scenario: "a delayed signal for a message taken at the root tool boundary",
      sentAt: 0,
      createdBy: "user",
      waitsFor: 59,
      rootBoundary: "before signal",
    },
    {
      scenario: "an empty root tool boundary after a cancelled message was signaled",
      sentAt: 0,
      createdBy: "user",
      waitsFor: 59,
      rootBoundary: "empty",
    },
    {
      scenario: "a tool boundary after an agent message queued for after the turn",
      sentAt: 0,
      createdBy: "agent",
      waitsFor: 5,
      rootBoundary: "empty",
      via: "queued",
    },
    {
      scenario: "an aborted root tool boundary with a pending user message",
      sentAt: 0,
      createdBy: "user",
      waitsFor: 0,
      rootBoundary: "aborted",
    },
  ] as const)("keeps a question answerable after $scenario", (row) =>
    Effect.gen(function* () {
      const { sentAt, createdBy, waitsFor } = row;
      const rootBoundary = "rootBoundary" in row ? row.rootBoundary : undefined;
      const agentRun = "agentRun" in row && row.agentRun;
      const via = "via" in row ? row.via : "boundary";
      // A queued message still waits for the turn, so a tool boundary does not expire its signal.
      const messageCanInterrupt =
        rootBoundary === undefined || rootBoundary === "aborted" || via === "queued";
      const messageId = MessageId.make("message-before-question");
      const boundaryOffers = [
        {
          id: "00000000-0000-4000-8000-000000000791",
          queuedRunId: RunId.make("queued-before-question"),
          messageId,
          text: "A user update.",
          attachments: [],
          createdBy: "user",
          creationSource: "web",
        },
      ] as const;
      const harness = yield* makeWakeHarnessWithOptions(
        rootBoundary
          ? {
              claimAgentMessages: () =>
                Effect.succeed(rootBoundary === "empty" ? [] : boundaryOffers),
            }
          : undefined,
      );
      const attemptId = RunAttemptId.make("attempt-claude-question-wait");
      const turnInput = makeClaudeTestTurnInput({
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now: yield* DateTime.now,
        attemptId,
        text: "Ask what to deploy.",
        attachments: [],
      });
      yield* harness.runtime.startTurn(
        agentRun
          ? { ...turnInput, appThread: { ...turnInput.appThread, createdBy: "agent" } }
          : turnInput,
      );
      const providerTurnId = (yield* IdAllocator.IdAllocatorV2).derive.providerTurn({
        driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
        nativeTurnId: `turn:${attemptId}`,
      });
      const senderThreadId = ThreadId.make("thread-sending-update");
      const signalMessage = (actor: "agent" | "user") =>
        via === "steer"
          ? harness.runtime.steerTurn({
              threadId: harness.threadId,
              runId: turnInput.runId,
              providerThread: harness.providerThread,
              providerTurnId,
              message: {
                messageId,
                createdBy: actor,
                creationSource: "mcp",
                text: "A delegate's report.",
                attachments: [],
                ...(actor === "agent" ? { senderThreadId } : {}),
              },
            })
          : harness.runtime.backgroundSubagents!({
              providerTurnId,
              message: {
                messageId,
                createdBy: actor,
                ...(actor === "agent" ? { senderThreadId } : {}),
              },
              ...(via === "queued" ? { questionsOnly: true as const } : {}),
            });
      if (rootBoundary) {
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "init",
            capabilities: ["interrupt_cancel_queued_v1"],
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "status",
            status: null,
            user_message_uuid: harness.promptUuid(0),
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
      }
      if (sentAt === 0 && createdBy !== null && rootBoundary !== "before signal") {
        yield* signalMessage(createdBy);
      }
      if (rootBoundary) {
        const hook = harness.getOpenedOptions()!.hooks!.PostToolBatch![0]!.hooks[0]!;
        const signal = rootBoundary === "aborted" ? AbortSignal.abort() : yield* Effect.abortSignal;
        yield* Effect.promise(() =>
          hook(
            {
              hook_event_name: "PostToolBatch",
              session_id: WAKE_NATIVE_SESSION,
              transcript_path: "/repo/session.jsonl",
              cwd: "/repo",
              tool_calls: [],
            },
            undefined,
            { signal },
          ),
        );
        assert.equal(
          harness.offeredMessages[1]?.message.content,
          rootBoundary === "before signal" || rootBoundary === "after signal"
            ? "A user update."
            : undefined,
        );
      }
      if (rootBoundary === "before signal") yield* signalMessage("user");
      const toolUseID = "tool-deploy-question";
      const decision = yield* Effect.promise(() =>
        harness.getOpenedOptions()!.canUseTool!("AskUserQuestion", deployQuestion, {
          signal: new AbortController().signal,
          toolUseID,
          requestId: "request-deploy",
        }),
      ).pipe(Effect.forkScoped);
      const { runtimeRequest: opened } = yield* Queue.take(harness.runtimeRequestReceipts);
      assert.equal(opened.status, "pending");
      assert.equal(opened.responseCapability.type, "live");

      if (sentAt !== null && sentAt > 0 && createdBy !== null) {
        yield* TestClock.adjust(`${sentAt} minutes`);
        yield* signalMessage(createdBy);
      }
      const remaining = waitsFor - (sentAt ?? 0);
      if (remaining > 0) {
        yield* TestClock.adjust(remaining * 60_000 - 1_000);
        assert.isUndefined(decision.pollUnsafe());
        yield* TestClock.adjust("1 second");
      }

      // Let the original maximum elapse too, so a missed signal fails on the reported wait.
      if (sentAt === 0 && messageCanInterrupt) {
        yield* TestClock.adjust(`${59 - waitsFor} minutes`);
      }

      const result = yield* Fiber.join(decision);
      assert.equal(result?.behavior, "deny");
      if (result?.behavior !== "deny") return;
      assert.equal(result.toolUseID, toolUseID);
      assert.include(result.message, `No answer after ${waitsFor === 0 ? "0s" : `${waitsFor}m`}:`);
      assert.include(
        result.message,
        !messageCanInterrupt || createdBy === null
          ? "no reply arrived within the wait limit"
          : createdBy === "agent"
            ? senderThreadId
            : "the user sent a message",
      );
      assert.notInclude(result.message, "That message is delivered next");
      assert.equal(
        result.message.includes("Continue with your recommended default and ask again"),
        agentRun,
      );
      const { runtimeRequest: converted } = yield* Queue.take(harness.runtimeRequestReceipts);
      assert.deepEqual(converted, { ...opened, responseCapability: { type: "message" } });
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          NodeServices.layer,
          NodeCrypto.layer,
        ),
      ),
    ),
  );
}

// Moved from ClaudeAdapterV2.test.ts: the SDK-mock harness upstream retired, plus copies
// of the upstream fixtures it uses.
export const DEFAULT_CLAUDE_SETTINGS = Schema.decodeSync(ClaudeSettings)({});

export const CLAUDE_TEST_RUNTIME_POLICY = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
  runtimeMode: "full-access",
  interactionMode: "default",
  cwd: "/workspace",
});

export const NOOP_RESOLVE_SETTINGS: typeof ClaudeSdk.resolveSettings = async () => ({
  effective: {},
  provenance: {},
  sources: [],
});

export const CLAUDE_TEST_MODEL_SELECTION = {
  instanceId: ProviderInstanceId.make(ClaudeAdapterV2.CLAUDE_PROVIDER),
  model: "claude-sonnet-4-6",
  options: [{ id: "effort", value: "ultrathink" }],
} satisfies ModelSelection;

function makeClaudeTestAppThread(input: {
  readonly threadId: ThreadId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly now: DateTime.Utc;
  readonly title?: string;
}): OrchestrationV2AppThread {
  return {
    createdBy: "user",
    creationSource: "web",
    id: input.threadId,
    projectId: ProjectId.make(`project-${input.threadId}`),
    title: input.title ?? "Claude attachment test",
    providerInstanceId: ProviderInstanceId.make(ClaudeAdapterV2.CLAUDE_PROVIDER),
    modelSelection: CLAUDE_TEST_MODEL_SELECTION,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: input.providerThread.id,
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: input.threadId,
    },
    forkedFrom: null,
    createdAt: input.now,
    updatedAt: input.now,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  };
}

export function makeClaudeTestTurnInput(input: {
  readonly threadId: ThreadId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly now: DateTime.Utc;
  readonly attemptId: RunAttemptId;
  readonly text: string;
  readonly attachments: ProviderAdapter.ProviderAdapterTurnInput["message"]["attachments"];
  readonly providerTurnOrdinal?: number;
  readonly nativeThreadHasTurns?: boolean;
  readonly promptCacheExpiresAt?: DateTime.Utc;
  readonly title?: string;
  readonly messageCreatedBy?: ProviderAdapter.ProviderAdapterTurnInput["message"]["createdBy"];
  readonly messageCreationSource?: ProviderAdapter.ProviderAdapterTurnInput["message"]["creationSource"];
  readonly modelSelection?: ModelSelection;
  readonly runtimePolicy?: ProviderAdapter.ProviderAdapterRuntimePolicy;
}): ProviderAdapter.ProviderAdapterTurnInput {
  return {
    appThread: makeClaudeTestAppThread(input),
    threadId: input.threadId,
    runId: RunId.make(`run-${input.attemptId}`),
    runOrdinal: 1,
    providerTurnOrdinal: input.providerTurnOrdinal ?? 1,
    ...(input.nativeThreadHasTurns === undefined
      ? {}
      : { nativeThreadHasTurns: input.nativeThreadHasTurns }),
    ...(input.promptCacheExpiresAt === undefined
      ? {}
      : { promptCacheExpiresAt: input.promptCacheExpiresAt }),
    attemptId: input.attemptId,
    rootNodeId: NodeId.make(`node-${input.attemptId}`),
    providerThread: input.providerThread,
    message: {
      createdBy: input.messageCreatedBy ?? "user",
      creationSource: input.messageCreationSource ?? "web",
      messageId: MessageId.make(`message-${input.attemptId}`),
      text: input.text,
      attachments: input.attachments,
    },
    modelSelection: input.modelSelection ?? CLAUDE_TEST_MODEL_SELECTION,
    runtimePolicy: input.runtimePolicy ?? CLAUDE_TEST_RUNTIME_POLICY,
  };
}

export const captureSdkExecutablePaths = Effect.fn("captureSdkExecutablePaths")(function* (
  binaryPath: string,
  environment: ResolvedProviderInstanceEnvironment = [],
) {
  const executablePaths: Array<string | undefined> = [];
  const taskToolEnvironment: Array<string | undefined> = [];
  const apiTimeoutEnvironment: Array<string | undefined> = [];
  const adapter = yield* ClaudeAdapterV2.createClaudeAdapter(
    {
      instanceId: ClaudeAdapterV2.CLAUDE_DEFAULT_INSTANCE_ID,
      displayName: undefined,
      environment,
      enabled: true,
      config: { ...DEFAULT_CLAUDE_SETTINGS, binaryPath },
    },
    {},
  ).pipe(
    Effect.provide(
      ServerConfig.layerTest(process.cwd(), {
        prefix: "t3-claude-binary-path-",
      }),
    ),
    Effect.provideService(ClaudeAdapterV2.ClaudeAgentSdkQueryRunner, {
      allocateSessionId: Effect.succeed("native-thread-claude-binary-path"),
      open: (input) =>
        Effect.sync(() => {
          executablePaths.push(input.options.pathToClaudeCodeExecutable);
          taskToolEnvironment.push(input.options.env?.CLAUDE_CODE_ENABLE_TODO_TOOLS);
          apiTimeoutEnvironment.push(input.options.env?.API_TIMEOUT_MS);
          return {
            messages: Stream.never,
            offer: () => Effect.void,
            setModel: () => Effect.void,
            applyFlagSettings: () => Effect.void,
            setPermissionMode: () => Effect.void,
            renameSession: () => Effect.void,
            backgroundTasks: () => Effect.succeed(false),
            mcpServerStatus: Effect.succeed([]),
            hasListeningServer: Effect.succeed(false),
            readMcpResource: () => Effect.die("unexpected MCP resource read"),
            callMcpTool: () => Effect.die("unexpected MCP tool call"),
            mcpAuthenticate: () => Effect.die("unexpected MCP sign-in"),
            mcpSubmitOAuthCallbackUrl: () => Effect.die("unexpected MCP sign-in"),
            reconnectMcpServer: () => Effect.die("unexpected MCP reconnect"),
            listPermissionRules: Effect.die("unexpected permission rules read"),
            stopTask: () => Effect.void,
            interrupt: Effect.void,
            close: Effect.void,
          };
        }),
      forkSession: () => Effect.die("unused"),
      subagentLaunchToolUseId: () => Effect.succeed(null),
      subagentModel: () => Effect.succeed(null),
      assertComplete: Effect.void,
    }),
  );
  const threadId = ThreadId.make("thread-claude-binary-path");
  const runtime = yield* adapter.openSession({
    threadId,
    providerSessionId: ProviderSessionId.make("provider-session-claude-binary-path"),
    modelSelection: CLAUDE_TEST_MODEL_SELECTION,
    runtimePolicy: CLAUDE_TEST_RUNTIME_POLICY,
  });
  const providerThread = yield* runtime.ensureThread({
    threadId,
    modelSelection: CLAUDE_TEST_MODEL_SELECTION,
    runtimePolicy: CLAUDE_TEST_RUNTIME_POLICY,
  });
  yield* runtime.startTurn(
    makeClaudeTestTurnInput({
      threadId,
      providerThread,
      now: yield* DateTime.now,
      attemptId: RunAttemptId.make("attempt-claude-binary-path"),
      text: "hello",
      attachments: [],
    }),
  );
  return { executablePaths, taskToolEnvironment, apiTimeoutEnvironment };
});

export const WAKE_NATIVE_SESSION = "native-thread-claude-wake";

export const WAKE_TASK_ID = "bdqirlcyw";

export const WAKE_TOOL_USE_ID = "toolu_01Rs6JNNf5SqHRxpq5DeJHrW";

const WAKE_TASK_DESCRIPTION = "Background sleep test";

const WAKE_SUMMARY = 'Background command "Background sleep test" completed (exit code 0)';

const WAKE_ASSISTANT_TEXT = "WAKE_DONE";

const WAKE_RESULT_TEXT = "WAKE_DONE";

export function claudeSdkFrame(frame: unknown): SDKMessage {
  if (
    typeof frame !== "object" ||
    frame === null ||
    typeof Reflect.get(frame, "type") !== "string"
  ) {
    throw new Error("Frame is not a Claude Agent SDK message.");
  }
  return frame as SDKMessage;
}

export const wakeTaskStarted = claudeSdkFrame({
  type: "system",
  subtype: "task_started",
  task_id: WAKE_TASK_ID,
  tool_use_id: WAKE_TOOL_USE_ID,
  description: WAKE_TASK_DESCRIPTION,
  is_backgrounded: true,
  task_type: "local_bash",
  uuid: "00000000-0000-4000-8000-000000000101",
  session_id: WAKE_NATIVE_SESSION,
});

export const makeAssistantTextFrame = (input: {
  readonly uuid: string;
  readonly text: string;
  readonly model?: string;
}) =>
  claudeSdkFrame({
    type: "assistant",
    message: {
      model: input.model ?? "claude-sonnet-4-6",
      id: `msg_${input.uuid}`,
      type: "message",
      role: "assistant",
      content: [{ type: "text", text: input.text }],
      stop_reason: null,
      stop_sequence: null,
      usage: {
        input_tokens: 1,
        output_tokens: 1,
        cache_creation_input_tokens: 0,
        cache_read_input_tokens: 0,
      },
    },
    parent_tool_use_id: null,
    uuid: input.uuid,
    session_id: WAKE_NATIVE_SESSION,
  });

export const makeAssistantErrorFrame = (input: {
  readonly uuid: string;
  readonly error:
    | "authentication_failed"
    | "invalid_request"
    | "rate_limit"
    | "server_error"
    | undefined;
  readonly text?: string;
  readonly parentToolUseId?: string | null;
  readonly apiErrorParams?: unknown;
}) =>
  claudeSdkFrame({
    type: "assistant",
    message: {
      model: "claude-sonnet-4-6",
      id: `msg_${input.uuid}`,
      type: "message",
      role: "assistant",
      content: [{ type: "text", text: input.text ?? "Claude could not complete this request." }],
      stop_reason: null,
      stop_sequence: null,
      usage: {
        input_tokens: 1,
        output_tokens: 1,
        cache_creation_input_tokens: 0,
        cache_read_input_tokens: 0,
      },
    },
    parent_tool_use_id: input.parentToolUseId ?? null,
    ...(input.error === undefined ? {} : { error: input.error }),
    ...(input.apiErrorParams === undefined ? {} : { api_error_params: input.apiErrorParams }),
    uuid: input.uuid,
    session_id: WAKE_NATIVE_SESSION,
  });

export const makeResultFrame = (input: {
  readonly uuid: string;
  readonly result: string;
  readonly numTurns?: number;
  readonly origin?: { readonly kind: "task-notification" };
  readonly subtype?: string;
  readonly isError?: boolean;
  readonly errors?: ReadonlyArray<string>;
  readonly apiErrorStatus?: number;
  // null omits the field, as the CLI does on a zero-turn result.
  readonly terminalReason?: SDKResultMessage["terminal_reason"] | null;
  readonly usage?: {
    readonly input_tokens: number;
    readonly output_tokens: number;
    readonly cache_creation_input_tokens: number;
    readonly cache_read_input_tokens: number;
  };
  readonly modelUsage?: SDKResultMessage["modelUsage"];
}) =>
  claudeSdkFrame({
    type: "result",
    subtype: input.subtype ?? "success",
    duration_ms: 10,
    duration_api_ms: 10,
    is_error: input.isError ?? false,
    num_turns: input.numTurns ?? 1,
    result: input.result,
    stop_reason: "end_turn",
    total_cost_usd: 0,
    usage: input.usage ?? {
      input_tokens: 1,
      output_tokens: 1,
      cache_creation_input_tokens: 0,
      cache_read_input_tokens: 0,
    },
    modelUsage: input.modelUsage ?? {},
    permission_denials: [],
    uuid: input.uuid,
    session_id: WAKE_NATIVE_SESSION,
    ...(input.origin === undefined ? {} : { origin: input.origin }),
    ...(input.errors === undefined ? {} : { errors: input.errors }),
    ...(input.apiErrorStatus === undefined ? {} : { api_error_status: input.apiErrorStatus }),
    ...(input.terminalReason === null
      ? {}
      : { terminal_reason: input.terminalReason ?? "completed" }),
  });

export const turnOneResult = makeResultFrame({
  uuid: "00000000-0000-4000-8000-000000000102",
  result: "Kicked off the build in the background.",
});

export const wakeNotification = claudeSdkFrame({
  type: "system",
  subtype: "task_notification",
  task_id: WAKE_TASK_ID,
  tool_use_id: WAKE_TOOL_USE_ID,
  status: "completed",
  output_file: `/tmp/claude-replay/tasks/${WAKE_TASK_ID}.output`,
  summary: WAKE_SUMMARY,
  uuid: "00000000-0000-4000-8000-000000000103",
  session_id: WAKE_NATIVE_SESSION,
});

export const wakeAssistant = makeAssistantTextFrame({
  uuid: "00000000-0000-4000-8000-000000000107",
  text: WAKE_ASSISTANT_TEXT,
});

export const wakeTurnInit = claudeSdkFrame({
  type: "system",
  subtype: "init",
  uuid: "00000000-0000-4000-8000-000000000110",
  session_id: WAKE_NATIVE_SESSION,
});

export const wakeResult = makeResultFrame({
  uuid: "00000000-0000-4000-8000-000000000104",
  result: WAKE_RESULT_TEXT,
  origin: { kind: "task-notification" },
});

// Harnesses notify after every recorded event, continuation, or prompt, so a
// wait re-checks exactly when the state it reads changes. Subscribing before
// the first check means a change that lands in between is not lost.
const makeChangeSignal = Effect.gen(function* () {
  const changes = yield* PubSub.unbounded<void>();
  const until = (predicate: () => boolean): Effect.Effect<void> =>
    Effect.scoped(
      Effect.gen(function* () {
        const subscription = yield* PubSub.subscribe(changes);
        while (!predicate()) yield* PubSub.take(subscription);
      }),
    );
  return { notify: PubSub.publish(changes, undefined), until };
});

// Fixed quiet windows for asserting that nothing happens after input the
// harness cannot observe being handled (a shut-down query, a replaced process).

export const makeWakeHarnessWithOptions = (options?: {
  readonly threadId?: ThreadId;
  readonly forkSession?: ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerShape["forkSession"];
  readonly close?: (sdkMessages: Queue.Queue<SDKMessage>) => Effect.Effect<void>;
  readonly interrupt?: Effect.Effect<void, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>;
  readonly setPermissionMode?: ClaudeAdapterV2.ClaudeAgentSdkQuerySession["setPermissionMode"];
  readonly setModel?: (
    model: string,
    offerAndWait: (message: SDKMessage) => Effect.Effect<void>,
  ) => Effect.Effect<void>;
  readonly renameSession?: ClaudeAdapterV2.ClaudeAgentSdkQuerySession["renameSession"];
  readonly applyFlagSettings?: ClaudeAdapterV2.ClaudeAgentSdkQuerySession["applyFlagSettings"];
  readonly stopTask?: (
    taskId: string,
  ) => Effect.Effect<void, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>;
  readonly backgroundTasks?: (
    toolUseId: string,
  ) => Effect.Effect<boolean, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>;
  readonly mcp?: Pick<
    ClaudeAdapterV2.ClaudeAgentSdkQuerySession,
    "mcpServerStatus" | "readMcpResource" | "callMcpTool"
  > &
    Partial<Pick<ClaudeAdapterV2.ClaudeAgentSdkQuerySession, "listPermissionRules">>;
  readonly environment?: NodeJS.ProcessEnv;
  readonly onSessionInit?: (cwd: string) => Effect.Effect<void>;
  readonly subagentLaunchToolUseId?: string;
  readonly subagentModel?: string;
  readonly nativeSessionId?: string;
  readonly settings?: ClaudeSettings;
  readonly modelCatalog?: Effect.Effect<ClaudeModelCatalog>;
  readonly lostStdioRoute?: () => boolean;
  readonly freshQueueOnReopen?: boolean;
  readonly endFirstProcess?: Effect.Effect<void>;
  readonly claimAgentMessages?: ProviderContinuationRequests.ClaimAgentMessages;
  readonly allocateSessionId?: Effect.Effect<string>;
  readonly queryFailure?: Effect.Effect<never, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>;
  readonly reopenFailure?: Effect.Effect<void, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>;
  readonly offerFailure?: Effect.Effect<void, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>;
  readonly withdrawAgentMessages?: ProviderContinuationRequests.AcknowledgeAgentMessages;
  readonly acknowledgeAgentMessages?: ProviderContinuationRequests.AcknowledgeAgentMessages;
  readonly onHandoff?: (
    handoff: NonNullable<Parameters<ClaudeAdapterV2.ClaudeAgentSdkQuerySession["offer"]>[2]>,
  ) => void;
  readonly offer?: (
    message: SDKUserMessage,
  ) => Effect.Effect<void, ClaudeAdapterV2.ClaudeAgentSdkQueryRunnerError>;
  readonly promptSuggestions?: boolean;
  readonly routeModelCatalog?: ClaudeAdapterV2.ClaudeAdapterOptions["routeModelCatalog"];
}) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const idAllocator = yield* IdAllocator.IdAllocatorV2;
    const attachmentsDir = yield* fileSystem.makeTempDirectoryScoped({
      prefix: "t3-claude-v2-wake-",
    });
    const sdkMessages = yield* Queue.unbounded<SDKMessage>();
    const processQueues: Array<Queue.Queue<SDKMessage>> = [];
    const processedMessages = new WeakMap<SDKMessage, Deferred.Deferred<void>>();
    const offerAndWait = Effect.fnUntraced(function* (
      message: SDKMessage,
      offered?: Deferred.Deferred<void>,
    ) {
      const processed = yield* Deferred.make<void>();
      processedMessages.set(message, processed);
      yield* Queue.offer(processQueues.at(-1) ?? sdkMessages, message);
      if (offered !== undefined) yield* Deferred.succeed(offered, undefined);
      yield* Deferred.await(processed);
    });
    const changes = yield* makeChangeSignal;
    const offeredMessages: Array<SDKUserMessage> = [];
    const offerPrompt: ClaudeAdapterV2.ClaudeAgentSdkQuerySession["offer"] = (
      message,
      onQueued,
      handoff,
    ) =>
      Effect.gen(function* () {
        if (offeredMessages.length > 0 && options?.offerFailure !== undefined) {
          yield* options.offerFailure;
        }
        yield* Effect.sync(() => {
          offeredMessages.push(message);
          onQueued?.();
          if (handoff !== undefined) {
            if (options?.onHandoff !== undefined) options.onHandoff(handoff);
            else if (handoff.isCurrent()) {
              handoff.onPulled();
              handoff.onConsumed();
            } else handoff.onDiscarded();
          }
        });
        yield* changes.notify;
        yield* options?.offer?.(message) ?? Effect.void;
      });
    const permissionModeChanges: Array<string> = [];
    const renameCalls: Array<string> = [];
    const liveSelectionChanges: Array<unknown> = [];
    const continuationRequests: Array<ProviderContinuationRequests.ProviderContinuationRequest> =
      [];
    const continuationReceipts =
      yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
    const terminalReceipts =
      yield* Queue.unbounded<
        Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }>
      >();
    const subagentReceipts =
      yield* Queue.unbounded<
        Extract<ProviderAdapter.ProviderAdapterEvent, { type: "subagent.updated" }>
      >();
    const systemNoticeReceipts =
      yield* Queue.unbounded<
        Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn_item.updated" }>
      >();
    const runtimeRequestReceipts =
      yield* Queue.unbounded<
        Extract<ProviderAdapter.ProviderAdapterEvent, { type: "runtime_request.updated" }>
      >();
    const planReceipts =
      yield* Queue.unbounded<
        Extract<ProviderAdapter.ProviderAdapterEvent, { type: "plan.updated" }>
      >();
    const providerThreadReceipts =
      yield* Queue.unbounded<
        Extract<ProviderAdapter.ProviderAdapterEvent, { type: "provider_thread.updated" }>
      >();
    let openedOptions: ClaudeAdapterV2.ClaudeAgentSdkQueryOptions | undefined;
    const adapter = yield* ClaudeAdapterV2.makeClaudeAdapter({
      resolveSettings: NOOP_RESOLVE_SETTINGS,
      instanceId: ClaudeAdapterV2.CLAUDE_DEFAULT_INSTANCE_ID,
      settings: options?.settings ?? DEFAULT_CLAUDE_SETTINGS,
      ...(options?.modelCatalog === undefined ? {} : { modelCatalog: options.modelCatalog }),
      environment: options?.environment ?? {},
      attachmentsDir,
      fileSystem,
      path: yield* Path.Path,
      random: yield* SecureRandom.SecureRandom,
      idAllocator,
      ...(options?.onSessionInit ? { onSessionInit: options.onSessionInit } : {}),
      ...(options?.routeModelCatalog ? { routeModelCatalog: options.routeModelCatalog } : {}),
      continuationRequests: {
        ...(options?.claimAgentMessages === undefined
          ? {}
          : { claimAgentMessages: options.claimAgentMessages }),
        ...(options?.withdrawAgentMessages === undefined
          ? {}
          : { withdrawAgentMessages: options.withdrawAgentMessages }),
        ...(options?.acknowledgeAgentMessages === undefined
          ? {}
          : { acknowledgeAgentMessages: options.acknowledgeAgentMessages }),
        offer: (request) =>
          Effect.sync(() => {
            continuationRequests.push(request);
          }).pipe(
            Effect.andThen(Queue.offer(continuationReceipts, request)),
            Effect.andThen(changes.notify),
          ),
      },
      queryRunner: {
        allocateSessionId:
          options?.allocateSessionId ??
          Effect.succeed(options?.nativeSessionId ?? WAKE_NATIVE_SESSION),
        open: (input) =>
          Effect.gen(function* () {
            openedOptions = input.options;
            if (processQueues.length > 0 && options?.reopenFailure !== undefined) {
              yield* options.reopenFailure;
            }
            const processMessages =
              options?.freshQueueOnReopen === true && processQueues.length > 0
                ? yield* Queue.unbounded<SDKMessage>()
                : sdkMessages;
            const messages = Stream.fromQueue(processMessages).pipe(
              Stream.flatMap((message) =>
                Stream.make(message).pipe(
                  Stream.concat(
                    Stream.fromEffect(
                      Effect.suspend(() => {
                        const processed = processedMessages.get(message);
                        return processed === undefined
                          ? Effect.void
                          : Deferred.succeed(processed, undefined);
                      }),
                    ).pipe(Stream.drain),
                  ),
                ),
              ),
              (stream) =>
                options?.endFirstProcess === undefined || processQueues.length > 0
                  ? stream
                  : Stream.interruptWhen(stream, options.endFirstProcess),
              (stream) =>
                options?.queryFailure === undefined
                  ? stream
                  : Stream.merge(stream, Stream.fromEffect(options.queryFailure)),
            );
            if (options?.freshQueueOnReopen === true && processQueues.length > 0) {
              processQueues.push(processMessages);
              return {
                messages,
                offer: offerPrompt,
                setModel: () => Effect.void,
                applyFlagSettings: () => Effect.void,
                setPermissionMode: (mode) =>
                  Effect.sync(() => {
                    permissionModeChanges.push(mode);
                  }).pipe(Effect.andThen(() => options?.setPermissionMode?.(mode) ?? Effect.void)),
                renameSession: (title) =>
                  Effect.sync(() => {
                    renameCalls.push(title);
                  }).pipe(Effect.andThen(() => options?.renameSession?.(title) ?? Effect.void)),
                backgroundTasks: options?.backgroundTasks ?? (() => Effect.succeed(false)),
                mcpServerStatus: options?.mcp?.mcpServerStatus ?? Effect.succeed([]),
                hasListeningServer: Effect.succeed(false),
                readMcpResource: () => Effect.die("unexpected MCP resource read"),
                callMcpTool: () => Effect.die("unexpected MCP tool call"),
                mcpAuthenticate: () => Effect.die("unexpected MCP sign-in"),
                mcpSubmitOAuthCallbackUrl: () => Effect.die("unexpected MCP sign-in"),
                reconnectMcpServer: () => Effect.die("unexpected MCP reconnect"),
                listPermissionRules: Effect.die("unexpected permission rules read"),
                stopTask: options?.stopTask ?? (() => Effect.void),
                interrupt: options?.interrupt ?? Effect.void,
                close: Queue.shutdown(processMessages),
              };
            }
            processQueues.push(sdkMessages);
            return {
              messages,
              offer: offerPrompt,
              setModel: (model) =>
                Effect.sync(() => {
                  liveSelectionChanges.push({ model });
                }).pipe(
                  Effect.andThen(() => options?.setModel?.(model, offerAndWait) ?? Effect.void),
                ),
              applyFlagSettings: (settings) =>
                Effect.sync(() => {
                  liveSelectionChanges.push(settings);
                }).pipe(
                  Effect.andThen(() => options?.applyFlagSettings?.(settings) ?? Effect.void),
                ),
              setPermissionMode: (mode) =>
                Effect.sync(() => {
                  permissionModeChanges.push(mode);
                }).pipe(Effect.andThen(() => options?.setPermissionMode?.(mode) ?? Effect.void)),
              renameSession: (title) =>
                Effect.sync(() => {
                  renameCalls.push(title);
                }).pipe(Effect.andThen(() => options?.renameSession?.(title) ?? Effect.void)),
              backgroundTasks: options?.backgroundTasks ?? (() => Effect.succeed(false)),
              mcpServerStatus: options?.mcp?.mcpServerStatus ?? Effect.succeed([]),
              lostStdioRoute: options?.lostStdioRoute ?? (() => false),
              hasListeningServer: Effect.succeed(false),
              readMcpResource:
                options?.mcp?.readMcpResource ?? (() => Effect.die("unexpected MCP resource read")),
              callMcpTool:
                options?.mcp?.callMcpTool ?? (() => Effect.die("unexpected MCP tool call")),
              mcpAuthenticate: () => Effect.die("unexpected MCP sign-in"),
              mcpSubmitOAuthCallbackUrl: () => Effect.die("unexpected MCP sign-in"),
              reconnectMcpServer: () => Effect.die("unexpected MCP reconnect"),
              listPermissionRules: options?.mcp?.listPermissionRules ?? Effect.succeed([]),
              stopTask: options?.stopTask ?? (() => Effect.void),
              interrupt: options?.interrupt ?? Effect.void,
              close: options?.close?.(sdkMessages) ?? Effect.void,
            };
          }),
        forkSession: options?.forkSession ?? (() => Effect.die("unused forkSession")),
        subagentLaunchToolUseId: () => Effect.succeed(options?.subagentLaunchToolUseId ?? null),
        subagentModel: () => Effect.succeed(options?.subagentModel ?? null),
        assertComplete: Effect.void,
      },
    });
    const threadId = options?.threadId ?? ThreadId.make("thread-claude-wake");
    const runtime = yield* adapter.openSession({
      threadId,
      providerSessionId: ProviderSessionId.make("provider-session-claude-wake"),
      modelSelection: CLAUDE_TEST_MODEL_SELECTION,
      runtimePolicy: CLAUDE_TEST_RUNTIME_POLICY,
      promptSuggestions: Effect.succeed(options?.promptSuggestions === true),
    });
    const providerThread = yield* runtime.ensureThread({
      threadId,
      modelSelection: CLAUDE_TEST_MODEL_SELECTION,
      runtimePolicy: CLAUDE_TEST_RUNTIME_POLICY,
    });
    const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
    yield* runtime.events.pipe(
      Stream.runForEach((event) =>
        Effect.gen(function* () {
          events.push(event);
          if (event.type === "subagent.updated") {
            yield* Queue.offer(subagentReceipts, event);
          }
          if (event.type === "turn.terminal") {
            yield* Queue.offer(terminalReceipts, event);
          }
          if (event.type === "runtime_request.updated") {
            yield* Queue.offer(runtimeRequestReceipts, event);
          }
          if (event.type === "plan.updated") {
            yield* Queue.offer(planReceipts, event);
          }
          if (event.type === "provider_thread.updated") {
            yield* Queue.offer(providerThreadReceipts, event);
          }
          if (event.type === "turn_item.updated" && event.turnItem.type === "system_notice") {
            yield* Queue.offer(systemNoticeReceipts, event);
          }
          yield* changes.notify;
        }),
      ),
      Effect.forkScoped,
    );
    if (runtime.hasPendingBackgroundWork === undefined) {
      throw new Error("Claude adapter runtime must expose hasPendingBackgroundWork.");
    }
    const hasPendingBackgroundWork = runtime.hasPendingBackgroundWork;
    const terminalEvents = () =>
      events.filter(
        (
          event,
        ): event is Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }> =>
          event.type === "turn.terminal",
      );
    return {
      adapter,
      attachmentsDir,
      runtime,
      providerThread,
      threadId,
      sdkMessages,
      processQueues,
      offerAndWait,
      offeredMessages,
      offerPrompt,
      promptUuid: (index: number) => {
        const uuid = offeredMessages[index]?.uuid;
        if (uuid === undefined) throw new Error(`No prompt offered at index ${index}.`);
        return uuid;
      },
      permissionModeChanges,
      renameCalls,
      liveSelectionChanges,
      continuationRequests,
      continuationReceipts,
      events,
      terminalReceipts,
      subagentReceipts,
      systemNoticeReceipts,
      runtimeRequestReceipts,
      planReceipts,
      providerThreadReceipts,
      getOpenedOptions: () => openedOptions,
      terminalEvents,
      hasPendingBackgroundWork,
      until: changes.until,
      awaitTerminal: (count: number) => changes.until(() => terminalEvents().length >= count),
      awaitContinuation: (count: number) =>
        changes.until(() => continuationRequests.length >= count),
    };
  });

export const makeWakeHarness = makeWakeHarnessWithOptions();

export const usageStreamFrame = (
  event: unknown,
  parentToolUseId: string | null = null,
  apiMessageId?: string,
) =>
  claudeSdkFrame({
    type: "stream_event",
    event,
    parent_tool_use_id: parentToolUseId,
    session_id: WAKE_NATIVE_SESSION,
    uuid: "usage-stream-frame",
    ...(apiMessageId === undefined ? {} : { api_message_id: apiMessageId }),
  });

export const usageSnapshotFrame = (
  id: string,
  uuid: string,
  usage: unknown,
  stopReason: "end_turn" | "tool_use" | "max_tokens" | "stop_sequence" | null = null,
) =>
  claudeSdkFrame({
    type: "assistant",
    message: {
      model: "claude-sonnet-4-6",
      id,
      type: "message",
      role: "assistant",
      content: [{ type: "text", text: "Working." }],
      stop_reason: stopReason,
      stop_sequence: null,
      usage,
    },
    parent_tool_use_id: null,
    uuid,
    session_id: WAKE_NATIVE_SESSION,
  });

export const zeroUsage = {
  input_tokens: 0,
  output_tokens: 0,
  cache_creation_input_tokens: 0,
  cache_read_input_tokens: 0,
};

export const offerApiRetry = (
  harness: Pick<Effect.Success<typeof makeWakeHarness>, "sdkMessages" | "until"> & {
    readonly events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>;
  },
  uuid: string,
) =>
  Effect.gen(function* () {
    yield* Queue.offer(
      harness.sdkMessages,
      claudeSdkFrame({
        type: "system",
        subtype: "api_retry",
        attempt: 1,
        max_retries: 10,
        retry_delay_ms: 600,
        error_status: 503,
        error: "server_error",
        uuid,
        session_id: WAKE_NATIVE_SESSION,
      }),
    );
    yield* harness.until(() =>
      harness.events.some(
        (event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.type === "error" &&
          event.turnItem.status === "running",
      ),
    );
  });

export const providerThreadRosterEvents = (
  events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
) =>
  events.filter(
    (
      event,
    ): event is Extract<
      ProviderAdapter.ProviderAdapterEvent,
      { type: "provider_thread.updated" }
    > => event.type === "provider_thread.updated",
  );

export const deployQuestion = {
  questions: [
    {
      header: "Target",
      question: "Where should this deploy?",
      options: [
        { label: "Production", description: "Deploy to production." },
        { label: "Staging", description: "Deploy to staging." },
      ],
      multiSelect: false,
    },
  ],
};

export const makeSubagentNotificationFrame = (input: {
  readonly taskId: string;
  readonly toolUseId: string;
  readonly summary: string;
  readonly uuid: string;
}) =>
  claudeSdkFrame({
    type: "system",
    subtype: "task_notification",
    task_id: input.taskId,
    tool_use_id: input.toolUseId,
    status: "completed",
    output_file: `/tmp/${input.taskId}.output`,
    summary: input.summary,
    uuid: input.uuid,
    session_id: WAKE_NATIVE_SESSION,
  });
