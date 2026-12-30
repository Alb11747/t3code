import * as Path from "effect/Path";
import * as CodexSampleUsage from "../../usage/CodexSampleUsage.ts";
import { ServerConfig } from "../../config.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { historyResponseItems } from "@t3tools/provider-core/server/handoffBudget";
import { recordCodexSteers } from "./CodexSteerReceipts.ts";
import {
  makeProviderTextDeltaCoalescer,
  type ProviderTextDeltaUpdate,
} from "./ProviderTextDeltaCoalescer.ts";
import {
  CheckpointId,
  EnvironmentId,
  MessageId,
  NodeId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
  CommandId,
  ProjectId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2AppThread,
  OrchestrationV2ProviderSession,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ProviderApprovalDecision } from "@t3tools/contracts/providerPolicy";
import { ProviderSetupError } from "@t3tools/contracts/providerSetup";
import type { ServerProviderModel } from "@t3tools/contracts/server";
import { CodexSettings, ServerSettingsError } from "@t3tools/contracts/settings";
import { assert, describe, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as CodexError from "effect-codex-app-server/errors";
import * as CodexSchema from "effect-codex-app-server/schema";
import * as CodexClient from "effect-codex-app-server/client";
import * as CodexReplay from "effect-codex-app-server/replay";
import * as Cause from "effect/Cause";
import * as Digest from "effect/crypto/Digest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import { PROMPT_SUGGESTION_INSTRUCTION } from "@t3tools/provider-core/server/promptSuggestion";
import {
  expandAssistantCitationsForProvider,
  serializeAssistantCitation,
} from "@t3tools/shared/assistantCitations";
import { MCP_APP_OUTPUT_KEY, readMcpAppReference } from "@t3tools/shared/mcpApp";

import { resolveAttachmentPath, resolveAttachmentPathById } from "../../attachmentStore.ts";
import * as PortScanner from "../../preview/PortScanner.ts";
import { isCodexAudio } from "../../provider/CodexAudio.ts";
import soundWire from "../../provider/testFixtures/codexSoundWire.json" with { type: "json" };
import * as ModelManifest from "../../provider/ModelManifest.ts";
import { resolveProviderCompatibility } from "../../provider/providerCompatibility.ts";
import * as ProviderReplayHarness from "../../../testkit/ProviderReplayHarness.ts";
import packageJson from "../../../package.json" with { type: "json" };
import * as EffectWorker from "../EffectWorker.ts";
import * as Orchestrator from "../Orchestrator.ts";
import {
  CODEX_DEFAULT_INSTANCE_ID,
  CODEX_DRIVER_KIND,
  type CodexAppServerClientFactoryShape,
} from "./CodexAdapterSupport.ts";
import * as CodexAdapter from "./CodexAdapter.ts";
import * as CodexAdapterV2Testkit from "./CodexAdapter.testkit.ts";
import { withCodexReplayChildMetadata } from "./CodexAdapter.testkit.ts";
import {
  runCodexAdapterForkSuite,
  runCodexCancellationForkSuite,
  runCodexStartForkSuite,
  runCodexGoalsForkSuite,
  runCodexBackgroundForkSuite,
} from "./CodexAdapterV2.fork.testkit.ts";
import {
  codexRpcError,
  codexTransportError,
  makeFakeCodexClient,
  type FakeCodexClientOptions,
} from "./CodexFakeClient.ts";
import { runCodexCompactionLoopForkSuite } from "./CodexCompactionLoop.fork.testkit.ts";

const layerAdapterTest = Layer.merge(AdapterHarness.testLayer(), ServerSettings.layerTest());
export type CodexAdapterTestLayer = typeof layerAdapterTest;
const isProviderAdapterEventStreamError = Schema.is(
  ProviderAdapter.ProviderAdapterEventStreamError,
);
const encodeUnknownJson = Schema.encodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
const decodeTurnCompletedNotification = Schema.decodeEffect(
  CodexSchema.V2TurnCompletedNotification,
);

describe("CodexAdapter context usage", () => {
  it("uses the current context rather than cumulative processed tokens", () => {
    const usage = CodexAdapter.codexProviderTurnTokenUsage(
      {
        total: {
          totalTokens: 180_000,
          inputTokens: 160_000,
          cachedInputTokens: 20_000,
          outputTokens: 20_000,
          reasoningOutputTokens: 5_000,
        },
        last: {
          totalTokens: 50_000,
          inputTokens: 45_000,
          cachedInputTokens: 10_000,
          outputTokens: 5_000,
          reasoningOutputTokens: 1_000,
        },
        modelContextWindow: 200_000,
      },
      "2026-08-29T00:00:00.000Z",
    );

    assert.deepEqual(usage, {
      usedTokens: 50_000,
      maxTokens: 200_000,
      inputTokens: 45_000,
      cachedInputTokens: 10_000,
      outputTokens: 5_000,
      reasoningOutputTokens: 1_000,
      updatedAt: "2026-08-29T00:00:00.000Z",
    });
  });
});

describe("CodexAdapter steer receipts", () => {
  it("acknowledges a delegated completion without replacing the last prompt for Tab", () => {
    const threadId = ThreadId.make("parent");
    const runId = RunId.make("run");
    const messageId = MessageId.make("completion");
    const followUp = AdapterHarness.turnMessage("Use the smaller change.", {
      messageId: MessageId.make("follow-up"),
    });
    const turn: Parameters<typeof recordCodexSteers>[0] = {
      subagent: null,
      input: { threadId, runId, message: AdapterHarness.turnMessage("Work.") },
      lastRecordedSteer: followUp,
      pendingSteers: new Map([
        [
          messageId,
          {
            update: {
              type: "steer.updated",
              driver: CODEX_DRIVER_KIND,
              threadId,
              runId,
              messageId,
              status: "pending",
            },
            message: {
              ...AdapterHarness.turnMessage("Task finished.", {
                messageId,
                createdBy: "agent",
                creationSource: "server",
              }),
              delegatedCompletion: {
                parentRunId: runId,
                generation: 1,
                taskIds: [NodeId.make("task")],
              },
            },
          },
        ],
      ]),
    };
    assert.equal(recordCodexSteers(turn, messageId)[0]?.status, "completed");
    assert.equal(turn.lastRecordedSteer, followUp);
    assert.deepEqual(recordCodexSteers(turn, messageId), []);
  });

  it("only the replacement prompt's own receipt consumes its pending steers, once", () => {
    const messageId = MessageId.make("replacement");
    const carriedSteerMessageIds = [MessageId.make("one"), MessageId.make("two")];
    const turn = {
      subagent: null,
      input: {
        threadId: ThreadId.make("thread"),
        runId: RunId.make("run"),
        message: {
          messageId,
          carriedSteerMessageIds,
          text: "one\n\ntwo\n\nreplace",
          attachments: [],
          createdBy: "user",
          creationSource: "web",
        },
      },
    } as const;
    assert.deepEqual(recordCodexSteers({ ...turn, subagent: {} }, messageId), []);
    assert.deepEqual(recordCodexSteers(turn, "another-message"), []);
    assert.deepEqual(recordCodexSteers(turn, null), []);
    assert.deepEqual(
      recordCodexSteers(turn, messageId).map((event) => [event.messageId, event.status]),
      [
        ["one", "completed"],
        ["two", "completed"],
      ],
    );
    assert.deepEqual(recordCodexSteers(turn, messageId), []);
  });
});

describe("CodexAdapter assistant message streaming", () => {
  it.effect("flushes buffered text synchronously before item and turn completion", () =>
    Effect.gen(function* () {
      const updates = yield* Ref.make<ReadonlyArray<ProviderTextDeltaUpdate>>([]);
      const coalescer = yield* makeProviderTextDeltaCoalescer({
        flushIntervalMs: 50,
        emit: (update) => Ref.update(updates, (current) => [...current, update]),
      });

      yield* coalescer.append({ turnId: "turn-1", itemId: "message-1", delta: "item final" });
      const completedText = yield* coalescer.complete({
        turnId: "turn-1",
        itemId: "message-1",
      });
      yield* coalescer.append({ turnId: "turn-1", itemId: "message-2", delta: "turn final" });
      yield* coalescer.flushTurn("turn-1");

      assert.equal(completedText, "item final");
      assert.deepEqual(yield* Ref.get(updates), [
        { turnId: "turn-1", itemId: "message-1", text: "item final", completed: true },
        { turnId: "turn-1", itemId: "message-2", text: "turn final", completed: true },
      ]);
      yield* Effect.yieldNow;
      yield* TestClock.adjust("50 millis");
      yield* Effect.yieldNow;
      assert.equal((yield* Ref.get(updates)).length, 2);
    }),
  );
});

describe("CodexAdapter runtime policy", () => {
  it.effect.each([false, true])(
    "selects native collaboration modes without prompt overrides with hasT3Mcp=%s",
    (hasT3Mcp) =>
      Effect.gen(function* () {
        for (const interactionMode of ["plan", "default"] as const) {
          for (const reasoningEffort of [undefined, "high"] as const) {
            const params = yield* CodexAdapter.buildCodexTurnStartParams({
              nativeThreadId: "native-mode-switch",
              codexInput: [{ type: "text", text: "test" }],
              runtimePolicy: { runtimeMode: "full-access", interactionMode, cwd: null },
              modelSelection: {
                instanceId: ProviderInstanceId.make("codex"),
                model: "gpt-5.4",
                ...(reasoningEffort === undefined
                  ? {}
                  : { options: [{ id: "reasoningEffort", value: reasoningEffort }] }),
              },
              ...(hasT3Mcp === undefined ? {} : { hasT3Mcp }),
            });

            assert.deepEqual(params.collaborationMode, {
              mode: interactionMode,
              settings: {
                model: "gpt-5.4",
                ...(reasoningEffort === undefined ? {} : { reasoning_effort: reasoningEffort }),
              },
            });
            assert.equal(params.effort, reasoningEffort);
            // Some Responses providers reject `detailed`; `auto` is the most detailed a model supports.
            assert.equal(params.summary, "auto");
            assert.equal(params.additionalContext !== undefined, hasT3Mcp === true);
          }
        }
      }),
  );

  it.effect("derives concrete Codex turn policies from every T3 runtime mode", () =>
    Effect.gen(function* () {
      const build = (
        runtimeMode: "approval-required" | "auto-accept-edits" | "auto" | "full-access",
      ) =>
        CodexAdapter.buildCodexTurnStartParams({
          nativeThreadId: `native-${runtimeMode}`,
          codexInput: [{ type: "text", text: "test" }],
          runtimePolicy: {
            runtimeMode,
            interactionMode: "default",
            cwd: null,
          },
          modelSelection: {
            instanceId: ProviderInstanceId.make("codex"),
            model: "gpt-5.4",
          },
        });

      const approvalRequired = yield* build("approval-required");
      const autoAcceptEdits = yield* build("auto-accept-edits");
      const auto = yield* build("auto");
      const fullAccess = yield* build("full-access");

      assert.equal(approvalRequired.approvalPolicy, "untrusted");
      assert.equal(approvalRequired.approvalsReviewer, "user");
      assert.equal(approvalRequired.sandboxPolicy?.type, "readOnly");
      assert.equal(autoAcceptEdits.approvalPolicy, "on-request");
      assert.equal(autoAcceptEdits.approvalsReviewer, "user");
      assert.equal(autoAcceptEdits.sandboxPolicy?.type, "workspaceWrite");
      assert.equal(auto.approvalPolicy, "on-request");
      assert.equal(auto.approvalsReviewer, "auto_review");
      assert.equal(auto.sandboxPolicy?.type, "workspaceWrite");
      assert.deepEqual(fullAccess.approvalPolicy, {
        granular: {
          mcp_elicitations: true,
          request_permissions: false,
          rules: false,
          sandbox_approval: false,
          skill_approval: false,
        },
      });
      assert.equal(fullAccess.approvalsReviewer, "user");
      assert.equal(fullAccess.sandboxPolicy?.type, "dangerFullAccess");
    }),
  );

  it.effect("grants a multi-folder thread's other folders only to a writable sandbox", () =>
    Effect.gen(function* () {
      const workspace = {
        folders: [{ name: "api", path: "/work/api", isGitRepository: true }],
        extraRoots: ["/work/api"],
      };
      const build = (runtimeMode: "approval-required" | "auto-accept-edits" | "full-access") =>
        CodexAdapter.buildCodexTurnStartParams({
          nativeThreadId: `native-workspace-${runtimeMode}`,
          codexInput: [{ type: "text", text: "test" }],
          runtimePolicy: { runtimeMode, interactionMode: "default", cwd: "/work/app", workspace },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          hasT3Mcp: false,
        });

      const autoAcceptEdits = yield* build("auto-accept-edits");
      assert.deepEqual(autoAcceptEdits.sandboxPolicy, {
        type: "workspaceWrite",
        writableRoots: ["/work/api"],
      });
      assert.deepEqual((yield* build("approval-required")).sandboxPolicy, { type: "readOnly" });
      assert.deepEqual((yield* build("full-access")).sandboxPolicy, { type: "dangerFullAccess" });
      // The folder list reaches the model without T3 Code's MCP tools.
      assert.deepEqual(Object.keys(autoAcceptEdits.additionalContext ?? {}), ["t3_code_workspace"]);
      assert.include(
        autoAcceptEdits.additionalContext?.["t3_code_workspace"]?.value,
        "- api (Git repository): /work/api",
      );
    }),
  );

  it.effect("sends MCP app model context as untrusted Codex context", () =>
    Effect.gen(function* () {
      const policy = { runtimeMode: "full-access", interactionMode: "default", cwd: null } as const;
      const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
      const appContext = [{ key: "mcp_app_todos_list_todos_item-1", text: "Filtered to overdue" }];
      const alone = yield* CodexAdapter.buildCodexTurnStartParams({
        nativeThreadId: "native-app-context",
        codexInput: [{ type: "text", text: "what's on my list?" }],
        runtimePolicy: policy,
        modelSelection,
        appContext,
      });
      assert.deepEqual(alone.additionalContext, {
        "mcp_app_todos_list_todos_item-1": { kind: "untrusted", value: "Filtered to overdue" },
      });
      const withT3 = yield* CodexAdapter.buildCodexTurnStartParams({
        nativeThreadId: "native-app-context",
        codexInput: [{ type: "text", text: "what's on my list?" }],
        runtimePolicy: policy,
        modelSelection,
        hasT3Mcp: true,
        appContext,
      });
      assert.deepEqual(withT3.additionalContext?.["mcp_app_todos_list_todos_item-1"], {
        kind: "untrusted",
        value: "Filtered to overdue",
      });
      assert.isDefined(withT3.additionalContext?.["t3_code_runtime"]);
    }),
  );
});

describe("CodexAdapter native protocol logging", () => {
  it.effect("logs decoded app-server frames once with credentials redacted", () =>
    Effect.gen(function* () {
      const writes: Array<{
        readonly event: unknown;
        readonly threadId: ThreadId | null;
      }> = [];
      const logger: ProviderEventLoggers.EventNdjsonLogger = {
        filePath: "/tmp/events.log",
        write: (event, threadId) =>
          Effect.sync(() => {
            writes.push({ event, threadId });
          }),
        close: () => Effect.void,
      };
      const threadId = ThreadId.make("thread-1");
      const providerSessionId = ProviderSessionId.make("provider-session-1");
      const protocolLogger = CodexAdapter.makeCodexAppServerProtocolLogger({
        nativeEventLogger: logger,
        providerSessionId,
      });

      assert.notEqual(protocolLogger, undefined);
      if (protocolLogger === undefined) {
        return;
      }

      const startThread = (requestId: number, appThreadId: string, nativeThreadId: string) =>
        Effect.gen(function* () {
          yield* protocolLogger({
            direction: "outgoing",
            stage: "decoded",
            payload: {
              id: requestId,
              method: "thread/start",
              params: { config: { "shell_environment_policy.set.T3CODE_THREAD_ID": appThreadId } },
            },
          });
          yield* protocolLogger({
            direction: "incoming",
            stage: "decoded",
            payload: { id: requestId, result: { thread: { id: nativeThreadId } } },
          });
        });
      yield* startThread(1, "thread-1", "native-1");
      yield* startThread(2, "thread-2", "native-2");
      yield* protocolLogger({
        direction: "outgoing",
        stage: "decoded",
        payload: { id: 3, method: "turn/start", params: { threadId: "native-2" } },
      });
      yield* protocolLogger({
        direction: "incoming",
        stage: "decoded",
        payload: { id: 3, result: { turn: { id: "turn-2" } } },
      });
      yield* protocolLogger({
        direction: "incoming",
        stage: "decoded",
        payload: { id: 4, result: { userAgent: "codex/1.0.0" } },
      });
      assert.deepEqual(
        writes.splice(0).map((write) => write.threadId),
        ["thread-1", "thread-1", "thread-2", "thread-2", "thread-2", "thread-2", null],
      );

      yield* protocolLogger({
        direction: "incoming",
        stage: "decoded",
        payload: {
          method: "thread/event",
          params: {
            threadId: "native-1",
            id: "evt-1",
            http_headers: {
              Authorization: "Bearer secret-codex-token",
              "X-Access-Key": "secret-access-key",
            },
            env: { AWS_ACCESS_KEY_ID: "secret-aws-key" },
            _meta: { "openai/downloadUrl": "signed-link" },
            usage: { inputTokens: 12, outputTokens: 8, totalTokens: 20 },
          },
        },
      });
      yield* protocolLogger({
        direction: "incoming",
        stage: "raw",
        payload:
          '{"method":"thread/event","params":{"http_headers":{"Authorization":"Bearer secret-codex-token"}}}\n',
      });

      assert.equal(writes.length, 1);
      assert.equal(writes[0]?.threadId, threadId);
      assert.deepEqual(writes[0]?.event, {
        provider: "codex",
        protocol: "codex.app-server",
        kind: "protocol",
        providerSessionId,
        event: {
          direction: "incoming",
          stage: "decoded",
          payload: {
            method: "thread/event",
            params: {
              threadId: "native-1",
              id: "evt-1",
              // A user MCP server's variables are hidden whatever they're called.
              http_headers: { Authorization: "[REDACTED]", "X-Access-Key": "[REDACTED]" },
              env: { AWS_ACCESS_KEY_ID: "[REDACTED]" },
              _meta: { "openai/downloadUrl": "[REDACTED]" },
              usage: { inputTokens: 12, outputTokens: 8, totalTokens: 20 },
            },
          },
        },
      });
    }),
  );
});

describe("CodexAdapter rollback mapping", () => {
  it.effect("derives native rollback count from durable provider turns", () =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const providerThreadId = ProviderThreadId.make("provider-thread-codex-rollback");
      const providerThread: OrchestrationV2ProviderThread = {
        id: providerThreadId,
        driver: CODEX_DRIVER_KIND,
        providerInstanceId: ProviderInstanceId.make("codex"),
        providerSessionId: ProviderSessionId.make("provider-session-codex-rollback"),
        appThreadId: ThreadId.make("thread-codex-rollback"),
        ownerNodeId: null,
        nativeThreadRef: {
          driver: CODEX_DRIVER_KIND,
          nativeId: "native-thread-codex-rollback",
          strength: "strong",
        },
        nativeConversationHeadRef: null,
        status: "idle",
        firstRunOrdinal: 1,
        lastRunOrdinal: 3,
        handoffIds: [],
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
      };
      const providerTurn = (
        id: string,
        ordinal: number,
        status: OrchestrationV2ProviderTurn["status"],
      ): OrchestrationV2ProviderTurn => ({
        id: ProviderTurnId.make(id),
        providerThreadId,
        nodeId: NodeId.make(`node-${id}`),
        runAttemptId: RunAttemptId.make(`run-attempt-${id}`),
        nativeTurnRef: {
          driver: CODEX_DRIVER_KIND,
          nativeId: `native-${id}`,
          strength: "strong",
        },
        ordinal,
        status,
        startedAt: now,
        completedAt: status === "running" || status === "pending" ? null : now,
      });
      const firstTurn = providerTurn("provider-turn-first", 1, "completed");
      const secondTurn = providerTurn("provider-turn-second", 2, "completed");
      const runningTurn = providerTurn("provider-turn-running", 3, "running");
      const interruptedTurn = providerTurn("provider-turn-interrupted", 4, "interrupted");
      const goalCommandTurn = {
        ...providerTurn("provider-turn-goal-command", 5, "completed"),
        nativeTurnRef: null,
      };

      const numTurns = yield* CodexAdapter.resolveCodexRollbackTurnCount({
        providerThread,
        target: {
          type: "provider_turn",
          checkpointId: CheckpointId.make("checkpoint-first"),
          appRunOrdinal: 1,
          providerTurn: firstTurn,
        },
        providerThreadTurns: [goalCommandTurn, interruptedTurn, runningTurn, secondTurn, firstTurn],
      });

      assert.equal(numTurns, 2);
    }),
  );
});

describe("CodexAdapter fork boundary", () => {
  const providerThreadId = ProviderThreadId.make("provider-thread-codex-fork-boundary");
  const makeProviderThread = (now: DateTime.Utc): OrchestrationV2ProviderThread => ({
    id: providerThreadId,
    driver: CODEX_DRIVER_KIND,
    providerInstanceId: ProviderInstanceId.make("codex"),
    providerSessionId: ProviderSessionId.make("provider-session-codex-fork-boundary"),
    appThreadId: ThreadId.make("thread-codex-fork-boundary"),
    ownerNodeId: null,
    nativeThreadRef: {
      driver: CODEX_DRIVER_KIND,
      nativeId: "native-thread-codex-fork-boundary",
      strength: "strong",
    },
    nativeConversationHeadRef: null,
    status: "idle",
    firstRunOrdinal: 1,
    lastRunOrdinal: 2,
    handoffIds: [],
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
  });
  const makeProviderTurn = (
    id: string,
    ordinal: number,
    nativeId: string | null,
    now: DateTime.Utc,
  ): OrchestrationV2ProviderTurn => ({
    id: ProviderTurnId.make(id),
    providerThreadId,
    nodeId: NodeId.make(`node-${id}`),
    runAttemptId: RunAttemptId.make(`run-attempt-${id}`),
    nativeTurnRef:
      nativeId === null
        ? { driver: CODEX_DRIVER_KIND, nativeId: null, strength: "none" }
        : { driver: CODEX_DRIVER_KIND, nativeId, strength: "strong" },
    ordinal,
    status: "completed",
    startedAt: now,
    completedAt: now,
  });

  it.effect("resolves the selected provider turn to an inclusive native fork boundary", () =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const firstTurn = makeProviderTurn("provider-turn-first", 1, "native-turn-first", now);
      const secondTurn = makeProviderTurn("provider-turn-second", 2, "native-turn-second", now);

      const boundary = yield* CodexAdapter.resolveCodexForkBoundary({
        sourceProviderThread: makeProviderThread(now),
        sourceProviderTurns: [firstTurn, secondTurn],
        providerTurnId: firstTurn.id,
        targetThreadId: ThreadId.make("thread-codex-fork-target"),
      });

      assert.deepEqual(boundary, {
        lastTurnId: "native-turn-first",
        rollbackTurnCount: 0,
      });
    }),
  );

  it.effect("keeps the rollback-count fallback when the boundary turn lacks a native id", () =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const firstTurn = makeProviderTurn("provider-turn-first", 1, null, now);
      const secondTurn = makeProviderTurn("provider-turn-second", 2, "native-turn-second", now);

      const boundary = yield* CodexAdapter.resolveCodexForkBoundary({
        sourceProviderThread: makeProviderThread(now),
        sourceProviderTurns: [firstTurn, secondTurn],
        providerTurnId: firstTurn.id,
        targetThreadId: ThreadId.make("thread-codex-fork-target"),
      });

      assert.deepEqual(boundary, { lastTurnId: undefined, rollbackTurnCount: 1 });
    }),
  );
});

const DEFAULT_CODEX_SETTINGS = Schema.decodeSync(CodexSettings)({});
const CHATGPT_SHARING_LIMIT_MESSAGE =
  "stream disconnected before completion: The ChatGPT user has reached their Subscription Sharing usage limit. Ask the user to try again after their usage limit resets or use an API key instead.";
const CODEX_TEST_MODEL_SELECTION = {
  instanceId: CODEX_DEFAULT_INSTANCE_ID,
  model: "gpt-5.4",
} satisfies ModelSelection;
const CODEX_TEST_RUNTIME_POLICY = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
  runtimeMode: "full-access",
  interactionMode: "default",
  cwd: "/workspace",
});
const T3_THREAD_ENV_KEY = "shell_environment_policy.set.T3CODE_THREAD_ID";
const threadEnvOf = (params: unknown) =>
  Predicate.hasProperty(params, "config") && Predicate.hasProperty(params.config, T3_THREAD_ENV_KEY)
    ? params.config[T3_THREAD_ENV_KEY]
    : undefined;

const makeSourceTurn = (input: {
  readonly id: string;
  readonly ordinal: number;
  readonly nativeId: string | null;
  readonly providerThreadId: ProviderThreadId;
  readonly now: DateTime.Utc;
}): OrchestrationV2ProviderTurn => ({
  id: ProviderTurnId.make(input.id),
  providerThreadId: input.providerThreadId,
  nodeId: NodeId.make(`node-${input.id}`),
  runAttemptId: RunAttemptId.make(`run-attempt-${input.id}`),
  nativeTurnRef:
    input.nativeId === null
      ? { driver: CODEX_DRIVER_KIND, nativeId: null, strength: "none" }
      : { driver: CODEX_DRIVER_KIND, nativeId: input.nativeId, strength: "strong" },
  ordinal: input.ordinal,
  status: "completed",
  startedAt: input.now,
  completedAt: input.now,
});

const assistantMessages = (harness: AdapterHarness.AdapterHarness) =>
  harness.eventsOf("message.updated").filter((event) => event.message.role === "assistant");

// Fork: Codex publishes an approval's turn item with its runtime_request.updated event rather
// than as a separate turn_item.updated, which is all the shared harness's turnItems() reads.
const approvalTurnItems = (harness: AdapterHarness.AdapterHarness) => {
  const latest = new Map<string, OrchestrationV2TurnItem>();
  for (const event of harness.events()) {
    const item =
      event.type === "turn_item.updated"
        ? event.turnItem
        : event.type === "runtime_request.updated"
          ? event.artifacts?.turnItem
          : undefined;
    if (item?.type === "approval_request") latest.set(item.id, item);
  }
  return [...latest.values()].flatMap((item) => (item.type === "approval_request" ? [item] : []));
};

const deriveCodexTurnId = (nativeTurnId: string) =>
  Effect.map(IdAllocator.IdAllocatorV2, (allocator) =>
    allocator.derive.providerTurn({
      driver: CODEX_DRIVER_KIND,
      nativeTurnId,
    }),
  );

export type OpenCodexHarness = typeof openCodexHarness;
const openCodexHarness = Effect.fn("CodexAdapter.test.openCodexHarness")(function* (
  options: {
    readonly scenario?: string;
    readonly client?: FakeCodexClientOptions;
    readonly windowsShellThreads?: Effect.Effect<ReadonlyArray<string>>;
    readonly compatibility?: CodexAdapter.CodexAdapterOptions["compatibility"];
    readonly onUsageLimits?: CodexAdapter.CodexAdapterOptions["onUsageLimits"];
    readonly models?: CodexAdapter.CodexAdapterOptions["models"];
    readonly sampleUsage?: CodexAdapter.CodexAdapterOptions["sampleUsage"];
    readonly promptSuggestions?: Effect.Effect<boolean>;
    readonly backgroundCompaction?: Effect.Effect<boolean>;
    readonly attachmentsDir?: string;
    readonly runtimePolicy?: Partial<ProviderAdapter.ProviderAdapterRuntimePolicy>;
    readonly ensureThread?: boolean;
  } = {},
) {
  const scenario = options.scenario ?? "codex-test";
  const fake = yield* makeFakeCodexClient(options.client);
  const continuationRequests: Array<ProviderContinuationRequests.ProviderContinuationRequest> = [];
  const commandStopWatchers: Array<PortScanner.AgentCommandStopWatcher> = [];
  const continuationSignal =
    yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
  const baseServerConfig = yield* ProviderReplayHarness.makeReplayServerConfig(scenario).pipe(
    Effect.orDie,
  );
  const serverConfig = options.attachmentsDir
    ? { ...baseServerConfig, attachmentsDir: options.attachmentsDir }
    : baseServerConfig;
  const adapter = yield* CodexAdapter.makeCodexAdapter({
    instanceId: CODEX_DEFAULT_INSTANCE_ID,
    settings: DEFAULT_CODEX_SETTINGS,
    environment: {},
    clientFactory: {
      open: () =>
        Effect.succeed(
          options.windowsShellThreads === undefined
            ? fake.client
            : { ...fake.client, windowsShellThreads: options.windowsShellThreads },
        ),
    },
    ...(options.compatibility === undefined ? {} : { compatibility: options.compatibility }),
    ...(options.onUsageLimits === undefined ? {} : { onUsageLimits: options.onUsageLimits }),
    ...(options.models === undefined ? {} : { models: options.models }),
    digest: yield* Digest.Digest,
    fileSystem: yield* FileSystem.FileSystem,
    idAllocator: yield* IdAllocator.IdAllocatorV2,
    serverConfig,
    sampleUsage:
      options.sampleUsage ??
      (yield* CodexSampleUsage.CodexSampleUsage.pipe(
        Effect.provide(CodexSampleUsage.layer),
        Effect.provideService(ServerConfig, serverConfig),
      )),
    continuationRequests: {
      offer: (request) =>
        Effect.sync(() => {
          continuationRequests.push(request);
        }).pipe(Effect.andThen(Queue.offer(continuationSignal, request)), Effect.asVoid),
    },
    watchCommandStops: (watcher) =>
      Effect.sync(() => {
        commandStopWatchers.push(watcher);
      }),
  });
  const harness = yield* AdapterHarness.open(adapter, {
    threadId: ThreadId.make(`thread-${scenario}`),
    providerSessionId: ProviderSessionId.make(`provider-session-${scenario}`),
    modelSelection: CODEX_TEST_MODEL_SELECTION,
    runtimePolicy: { ...CODEX_TEST_RUNTIME_POLICY, ...options.runtimePolicy },
    promptSuggestions: options.promptSuggestions ?? Effect.succeed(false),
    backgroundCompaction: options.backgroundCompaction ?? Effect.succeed(false),
  });
  const thread =
    options.ensureThread === false
      ? undefined
      : yield* harness.ensureThread({
          threadId: harness.defaultThreadId,
          modelSelection: CODEX_TEST_MODEL_SELECTION,
          runtimePolicy: { ...CODEX_TEST_RUNTIME_POLICY, ...options.runtimePolicy },
        });
  const hasPendingBackgroundWork =
    harness.session.hasPendingBackgroundWork ?? Effect.succeed(false);
  return {
    adapter,
    harness,
    thread: thread!,
    controller: fake.controller,
    serverConfig,
    continuationRequests,
    continuationSignal,
    commandStopWatchers,
    hasPendingBackgroundWork,
    nativeThreadId: () =>
      thread?.currentProviderThread().nativeThreadRef?.nativeId ?? "fake-codex-thread-1",
  };
});

describe("CodexAdapter session lifecycle & initialize", () => {
  it.effect("keeps the shared Windows job alive only while a thread's shell worker remains", () =>
    Effect.gen(function* () {
      const workers = yield* Ref.make<ReadonlyArray<string>>([]);
      const { thread, nativeThreadId, hasPendingBackgroundWork } = yield* openCodexHarness({
        windowsShellThreads: Ref.get(workers),
      });
      yield* thread.turn("start a worker");
      yield* Ref.set(workers, ["another-runtime"]);
      assert.isFalse(yield* hasPendingBackgroundWork);
      yield* Ref.set(workers, [nativeThreadId()]);
      assert.isTrue(yield* hasPendingBackgroundWork);
      yield* Ref.set(workers, []);
      assert.isFalse(yield* hasPendingBackgroundWork);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("retires the shared session when the idle app-server process exits", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "idle-process-exit",
      });
      const { terminal } = yield* thread.turn("work");
      assert.equal(terminal.status, "completed");

      yield* controller.crash(
        new CodexError.CodexAppServerProcessExitedError({ code: 17, pid: 52 }),
      );
      const streamExit = yield* harness.awaitStreamExit();
      assert.isTrue(
        Exit.isFailure(streamExit) &&
          isProviderAdapterEventStreamError(Cause.squash(streamExit.cause)),
        "the session manager must receive process death so it can retire the shared process",
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("sends one initialize, before a session opens, for every thread on it", () =>
    Effect.gen(function* () {
      const { harness, controller } = yield* openCodexHarness({
        scenario: "concurrent-initialize",
        ensureThread: false,
      });
      // The first prompt after a restart asks this before its thread loads.
      assert.isTrue(harness.session.canAttachMessageText?.("An agent message."));
      for (const mention of ["$code-review", "$plugin:review"])
        assert.isFalse(
          harness.session.canAttachMessageText?.("Review this branch. ".repeat(20) + mention),
        );

      const first = yield* harness
        .ensureThread({ threadId: ThreadId.make("thread-concurrent-1") })
        .pipe(Effect.forkChild({ startImmediately: true }));
      const second = yield* harness
        .ensureThread({ threadId: ThreadId.make("thread-concurrent-2") })
        .pipe(Effect.forkChild({ startImmediately: true }));

      const threads = [yield* Fiber.join(first), yield* Fiber.join(second)];
      assert.lengthOf(
        controller.requests().filter((request) => request.method === "initialize"),
        1,
      );
      assert.sameMembers(
        threads.map((item) => item.currentProviderThread().nativeThreadRef?.nativeId),
        ["fake-codex-thread-1", "fake-codex-thread-2"],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("refuses to open a session on a Codex version marked broken", () =>
    Effect.gen(function* () {
      const failure = yield* openCodexHarness({
        scenario: "broken-version",
        ensureThread: false,
        client: {
          userAgent: "T3 Code/0.144.3 (Mac OS 15.5.0; x86_64) unknown (T3 Code; 0.1.5)",
        },
        compatibility: (version) =>
          Effect.succeed(
            resolveProviderCompatibility(
              ModelManifest.BUNDLED_MODEL_MANIFEST.compatibility,
              CODEX_DRIVER_KIND,
              version,
            ),
          ),
      }).pipe(Effect.flip);

      assert.instanceOf(failure, ProviderAdapter.ProviderAdapterOpenSessionError);
      assert.instanceOf(failure.cause, ProviderSetupError);
      assert.equal(
        failure.cause.message,
        "Codex 0.144.3 does not work with this T3 Code release. Update Codex to >=0.159.0, then retry.",
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  const failedOnDeadline = (exit: Exit.Exit<unknown, unknown>): boolean => {
    if (!Exit.isFailure(exit)) return false;
    let error: unknown = Cause.squash(exit.cause);
    while (Predicate.hasProperty(error, "cause")) {
      if (Predicate.isTagged(error, "CodexAppServerUnresponsiveError")) return true;
      error = error.cause;
    }
    return Predicate.isTagged(error, "CodexAppServerUnresponsiveError");
  };

  // regression: #24300 a wedged shared app-server left thread/start pending and stayed ready
  it.effect("fails and retires a shared app-server that never answers thread/start", () =>
    Effect.gen(function* () {
      const sent = yield* Deferred.make<void>();
      const { harness } = yield* openCodexHarness({
        scenario: "thread-start-unanswered",
        ensureThread: false,
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/start"
              ? Deferred.succeed(sent, undefined).pipe(Effect.andThen(Effect.never))
              : fallback(),
        },
      });
      const ensured = yield* harness
        .ensureThread({ threadId: ThreadId.make("thread-unanswered") })
        .pipe(
          Effect.exit,
          Effect.timeoutOption("5 minutes"),
          Effect.forkChild({ startImmediately: true }),
        );
      yield* Deferred.await(sent);
      yield* TestClock.adjust("5 minutes");

      const settled = yield* Fiber.join(ensured);
      assert.isTrue(Option.isSome(settled) && failedOnDeadline(settled.value));
      const retired = yield* harness.awaitStreamExit();
      assert.isTrue(Exit.isFailure(retired));
      const refused = yield* Effect.exit(
        harness.ensureThread({ threadId: ThreadId.make("thread-after-retire") }),
      );
      const refusal = Exit.isFailure(refused) ? Cause.squash(refused.cause) : undefined;
      assert.isTrue(
        Predicate.hasProperty(refusal, "cause") &&
          Predicate.isTagged(refusal.cause, "CodexAppServerRetiredError"),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #24300 a stopped shared app-server left a loaded thread's next turn pending forever
  it.effect.each(["config/read", "turn/start"] as const)(
    "fails a turn whose %s the shared app-server never answers",
    (hungMethod) =>
      Effect.gen(function* () {
        const sent = yield* Deferred.make<void>();
        let configReadCount = 0;
        const { thread } = yield* openCodexHarness({
          scenario: `turn-start-unanswered-${hungMethod}`,
          client: {
            onRequest: (method, _params, _ctrl, fallback) => {
              if (method === "config/read") {
                configReadCount += 1;
                if (hungMethod === "config/read" && configReadCount >= 2) {
                  return Deferred.succeed(sent, undefined).pipe(Effect.andThen(Effect.never));
                }
              }
              if (method === "turn/start" && hungMethod === "turn/start") {
                return Deferred.succeed(sent, undefined).pipe(Effect.andThen(Effect.never));
              }
              return fallback();
            },
          },
        });
        // Fork: Codex gets three checks over six minutes to confirm a turn start.
        const budget = hungMethod === "turn/start" ? "7 minutes" : "5 minutes";
        const outcome = yield* thread
          .startTurn("Hello")
          .pipe(
            Effect.exit,
            Effect.timeoutOption(budget),
            Effect.forkChild({ startImmediately: true }),
          );
        yield* Deferred.await(sent);
        yield* TestClock.adjust(budget);
        const settled = yield* Fiber.join(outcome);
        assert.isTrue(Option.isSome(settled) && failedOnDeadline(settled.value));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter model, approvals, MCP & steering", () => {
  // regression: #53556 a resume that moves a thread to another model sends no thread/settings/updated
  it.effect("records the model Codex resumed the thread on over an older settings update", () =>
    Effect.gen(function* () {
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "model-switch-label",
      });
      yield* controller.emitNotification("thread/settings/updated", {
        threadId: nativeThreadId(),
        threadSettings: {
          model: "gpt-6-luna",
          effort: "medium",
          serviceTier: null,
          modelProvider: "openai",
          cwd: "/workspace",
          approvalPolicy: "never",
          approvalsReviewer: "user",
          collaborationMode: { mode: "default", settings: { model: "gpt-6-luna" } },
          sandboxPolicy: { type: "dangerFullAccess" },
        },
      });
      yield* thread.resume({ modelSelection: CODEX_TEST_MODEL_SELECTION });
      yield* thread.turn("Say hi.");
      const completed = harness
        .providerTurns()
        .findLast((providerTurn) => providerTurn.status === "completed");
      assert.equal(completed?.model, CODEX_TEST_MODEL_SELECTION.model);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    {
      serverName: "t3-code",
      asked: true,
      runtimeMode: "auto-accept-edits" as const,
      decision: "accept" as const,
      expectedOwn: true,
    },
    {
      serverName: "t3-code",
      asked: true,
      runtimeMode: "full-access" as const,
      decision: "decline" as const,
      expectedOwn: true,
    },
    {
      serverName: "deploys",
      asked: true,
      runtimeMode: "auto-accept-edits" as const,
      decision: "accept" as const,
      expectedOwn: false,
    },
    {
      serverName: "t3-code",
      asked: false,
      runtimeMode: "auto-accept-edits" as const,
      decision: "accept" as const,
      expectedOwn: false,
    },
  ])(
    "shows approval from $serverName (asked=$asked, mode=$runtimeMode) as T3 Code's own: $expectedOwn",
    ({ serverName, asked, runtimeMode, decision, expectedOwn }) =>
      Effect.gen(function* () {
        const message = "Push tools and run this repository's hook file .husky/pre-push?";
        const pushHooks = { branch: "tools", files: [".husky/pre-push"], commands: [] };
        let response: unknown;
        const scenario = `own-approval-${serverName}-${asked}-${runtimeMode}`;
        // Fork: approvals are scoped to the thread's MCP session, so the thread needs one.
        const providerSessionId = `mcp-session-${scenario}`;
        yield* (yield* McpProviderSessions.McpProviderSessions).set({
          environmentId: EnvironmentId.make("env-codex-approval"),
          threadId: ThreadId.make(`thread-${scenario}`),
          providerInstanceId: CODEX_DEFAULT_INSTANCE_ID,
          providerSessionId,
          endpoint: "http://127.0.0.1:43123/mcp",
          authorizationHeader: "Bearer approval-fixture",
          browserToolsAvailable: false,
        });
        const { harness, thread } = yield* openCodexHarness({
          scenario,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                response = yield* controller.sendServerRequest("mcpServer/elicitation/request", {
                  threadId,
                  turnId,
                  serverName,
                  mode: "form",
                  message,
                  requestedSchema: { type: "object", properties: {} },
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const sessions = yield* McpProviderSessions.McpProviderSessions;
        const ownAsked = asked
          ? yield* sessions.recordApprovalRequest(harness.defaultThreadId, {
              message,
              pushHooks,
              providerSessionId,
            })
          : undefined;
        // Another call's request answered while this one waits leaves this one T3 Code's own.
        const unrelated = yield* sessions.recordApprovalRequest(harness.defaultThreadId, {
          message: "Push docs and run this repository's hook file .husky/pre-push?",
          providerSessionId,
        });
        yield* sessions.forgetApprovalRequest(
          harness.defaultThreadId,
          unrelated,
          providerSessionId,
        );

        const turn = yield* thread.startTurn("Open a pull request.", {
          runtimePolicy: { runtimeMode },
        });
        const request = yield* turn.awaitRequest();
        const item = approvalTurnItems(harness).at(-1);
        assert.deepInclude(item, { prompt: message });
        if (expectedOwn) {
          assert.deepInclude(item, { pushHooks });
          assert.notProperty(item, "appName");
        } else {
          assert.deepInclude(item, { appName: serverName });
          assert.notProperty(item, "pushHooks");
        }
        if (ownAsked !== undefined) {
          assert.notProperty(
            yield* sessions.findApprovalRequest(
              harness.defaultThreadId,
              message,
              providerSessionId,
            ),
            "approved",
          );
        }
        yield* turn.respond({ requestId: request.id, decision });
        yield* turn.awaitTerminal();
        assert.deepEqual(
          response,
          decision === "accept" ? { action: "accept", content: {} } : { action: "decline" },
        );
        if (ownAsked !== undefined) {
          const kept = yield* sessions.takeApprovalRequest(
            harness.defaultThreadId,
            ownAsked,
            providerSessionId,
          );
          if (expectedOwn) assert.deepInclude(kept, { approved: decision === "accept" });
          else assert.notProperty(kept, "approved");
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { serverName: "t3-code-direct", offersAlways: false },
    { serverName: "deploys", offersAlways: true },
  ])(
    "offers Always allow for $serverName tool approvals: $offersAlways",
    ({ serverName, offersAlways }) =>
      Effect.gen(function* () {
        const { harness, thread } = yield* openCodexHarness({
          scenario: `mcp-persist-${serverName}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.sendServerRequest("mcpServer/elicitation/request", {
                  threadId,
                  turnId,
                  serverName,
                  mode: "form",
                  message: `Allow the ${serverName} MCP server to run tool "delegate_task"?`,
                  _meta: { persist: ["session", "always"] },
                  requestedSchema: { type: "object", properties: {} },
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const turn = yield* thread.startTurn("Delegate a task.", {
          runtimePolicy: { runtimeMode: "approval-required" },
        });
        const request = yield* turn.awaitRequest();
        const item = harness.turnItems().findLast((entry) => entry.type === "approval_request");
        const decisions =
          item?.type === "approval_request"
            ? (item.options ?? []).map((option) => option.decision)
            : [];
        assert.include(decisions, "acceptForSession");
        assert.equal(decisions.includes("acceptAlways"), offersAlways);
        yield* turn.respond({ requestId: request.id, decision: "cancel" });
        yield* turn.awaitTerminal();
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("remembers a built-in tool across Codex sessions and asks again after revocation", () =>
    Effect.gen(function* () {
      const serverSettings = yield* ServerSettings.ServerSettingsService;
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      const responses: unknown[] = [];
      let toolName = "delegate_task";
      const open = Effect.fnUntraced(function* (scenario: string) {
        yield* sessions.set({
          environmentId: EnvironmentId.make("test"),
          threadId: ThreadId.make(`thread-${scenario}`),
          providerSessionId: `provider-session-${scenario}`,
          providerInstanceId: CODEX_DEFAULT_INSTANCE_ID,
          endpoint: "http://127.0.0.1:43123/mcp",
          authorizationHeader: "Bearer test",
          browserToolsAvailable: true,
        });
        return yield* openCodexHarness({
          scenario,
          runtimePolicy: { runtimeMode: "approval-required" },
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                const response = yield* controller.sendServerRequest(
                  "mcpServer/elicitation/request",
                  {
                    threadId,
                    turnId,
                    serverName: "t3-code-direct",
                    mode: "form",
                    message: `Allow the t3-code-direct MCP server to run tool "${toolName}"?`,
                    _meta: {
                      codex_approval_kind: "mcp_tool_call",
                      tool_name: toolName,
                      persist: ["session", "always"],
                    },
                    requestedSchema: { type: "object", properties: {} },
                  },
                );
                responses.push(response);
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
      });

      const first = yield* open("mcp-approval-first");
      const original = yield* first.thread.startTurn("Delegate a task.");
      const request = yield* original.awaitRequest();
      const item = first.harness.turnItems().findLast((entry) => entry.type === "approval_request");
      assert.deepEqual(
        item?.options?.find((option) => option.decision === "acceptAlways"),
        {
          decision: "acceptAlways",
          label: "Always allow in this project",
          scope: "project",
        },
      );
      yield* original.respond({ requestId: request.id, decision: "acceptAlways" });
      yield* original.awaitTerminal();

      const saved = {
        projectId: first.thread.appThread.projectId,
        instanceId: CODEX_DEFAULT_INSTANCE_ID,
        server: "t3-code-direct",
        tool: "delegate_task",
      } as const;
      assert.deepEqual((yield* serverSettings.getSettings).codexMcpToolApprovals, [saved]);
      const second = yield* open("mcp-approval-second");
      yield* second.thread.turn("Delegate a task in a new thread.");
      assert.isEmpty(second.harness.requests());
      assert.deepEqual(responses, [
        { action: "accept", content: {} },
        { action: "accept", content: {} },
      ]);

      toolName = "t3_thread_wait";
      const otherTool = yield* second.thread.startTurn("Wait for a thread.");
      const waitRequest = yield* otherTool.awaitRequest();
      yield* otherTool.respond({ requestId: waitRequest.id, decision: "cancel" });
      yield* otherTool.awaitTerminal();

      yield* serverSettings.updateSettings({ revokeCodexMcpToolApprovals: [saved] });
      toolName = "delegate_task";
      const afterRevoke = yield* second.thread.startTurn("Delegate again.");
      const afterRevokeRequest = yield* afterRevoke.awaitRequest();
      yield* afterRevoke.respond({ requestId: afterRevokeRequest.id, decision: "accept" });
      yield* afterRevoke.awaitTerminal();
      assert.isEmpty((yield* serverSettings.getSettings).codexMcpToolApprovals);

      const readOnly = yield* open("mcp-approval-write-failure").pipe(
        Effect.provideService(ServerSettings.ServerSettingsService, {
          ...serverSettings,
          updateSettings: () =>
            Effect.fail(new ServerSettingsError({ operation: "write-file", settingsPath: "test" })),
        }),
      );
      const unsaved = yield* readOnly.thread.startTurn("Delegate with read-only settings.");
      const unsavedRequest = yield* unsaved.awaitRequest();
      yield* unsaved.respond({ requestId: unsavedRequest.id, decision: "acceptAlways" });
      yield* unsaved.awaitTerminal();
      assert.deepEqual(responses.at(-1), { action: "accept", content: {} });
      assert.isTrue(
        readOnly.harness
          .turnItems()
          .some(
            (entry) => entry.type === "system_notice" && entry.message.includes("delegate_task"),
          ),
      );
      assert.isEmpty((yield* serverSettings.getSettings).codexMcpToolApprovals);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { runtimeMode: "full-access" as const, turnIdKind: "present" as const },
    { runtimeMode: "auto-accept-edits" as const, turnIdKind: "null" as const },
  ])(
    "handles MCP access approvals in $runtimeMode with a $turnIdKind turn id",
    ({ runtimeMode, turnIdKind }) =>
      Effect.gen(function* () {
        let reply: unknown;
        const { harness, thread } = yield* openCodexHarness({
          scenario: `mcp-approval-${turnIdKind}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                reply = yield* controller.sendServerRequest("mcpServer/elicitation/request", {
                  threadId,
                  turnId: turnIdKind === "null" ? null : turnId,
                  serverName: "browser",
                  mode: "form",
                  message: "Allow ChatGPT to use Google Chrome?",
                  requestedSchema: {
                    type: "object",
                    properties: { approval: { type: "string", enum: ["once", "always"] } },
                    required: ["approval"],
                  },
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const turn = yield* thread.startTurn("Read the dashboard in Chrome.", {
          runtimePolicy: { runtimeMode },
        });
        if (runtimeMode === "full-access") {
          const terminal = yield* turn.awaitTerminal();
          assert.equal(terminal.status, "completed");
          assert.isEmpty(harness.requests());
          assert.deepEqual(reply, { action: "accept", content: { approval: "once" } });
          return;
        }
        const request = yield* turn.awaitRequest();
        assert.equal(request.kind, "mcp-elicitation");
        const approval = approvalTurnItems(harness).findLast(
          (item) => item.requestId === request.id,
        );
        assert.deepInclude(approval, {
          appName: "Google Chrome",
          prompt: "Allow ChatGPT to use Google Chrome?",
        });
        yield* turn.respond({ requestId: request.id, decision: "accept" });
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        assert.deepEqual(reply, { action: "accept", content: { approval: "once" } });
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { name: "dangerous command", networkApprovalContext: undefined, asks: false },
    {
      name: "managed-network command",
      networkApprovalContext: { host: "example.com", protocol: "https" },
      asks: true,
    },
  ] as const)("full access asks about a $name: $asks", ({ networkApprovalContext, asks }) =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: `full-access-command-${asks}`,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.sendServerRequest("item/commandExecution/requestApproval", {
                threadId,
                turnId,
                itemId: "exec-rm",
                command: "/bin/bash -lc 'rm -rf ./node_modules'",
                startedAtMs: 0,
                ...(networkApprovalContext === undefined ? {} : { networkApprovalContext }),
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      const turn = yield* thread.startTurn("Clean node_modules.", {
        runtimePolicy: { runtimeMode: "full-access" },
      });
      if (!asks) {
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        assert.isEmpty(harness.requests());
        return;
      }
      const request = yield* turn.awaitRequest();
      assert.equal(request.kind, "command");
      yield* turn.respond({ requestId: request.id, decision: "accept" });
      assert.equal((yield* turn.awaitTerminal()).status, "completed");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { name: "composer", options: { creationSource: "web" }, expected: "user" },
    {
      name: "a task created by the user",
      options: { scheduledTaskId: ScheduledTaskId.make("scheduled-test") },
      expected: "automation",
    },
    {
      name: "a task created through MCP",
      options: {
        createdBy: "agent",
        creationSource: "mcp",
        scheduledTaskId: ScheduledTaskId.make("scheduled-mcp-test"),
      },
      expected: "automation",
    },
    {
      name: "a message from an MCP tool",
      options: { createdBy: "agent", creationSource: "mcp" },
      expected: "agent",
    },
    {
      name: "a message from another thread",
      options: {
        createdBy: "agent",
        creationSource: "server",
        senderThreadId: ThreadId.make("sender"),
      },
      expected: "agent",
    },
    {
      name: "provider continuation",
      options: { createdBy: "agent", creationSource: "provider" },
      expected: undefined,
    },
  ] as const)("reports the Codex turn trigger for $name", ({ options, expected }) =>
    Effect.gen(function* () {
      const { thread, controller } = yield* openCodexHarness();
      const turn = yield* thread.startTurn("Hello", options);
      yield* turn.awaitTerminal();
      const start = controller.requests().find((request) => request.method === "turn/start");
      assert.isDefined(start);
      const params = start.params as { readonly turnTrigger?: string };
      if (expected === undefined) assert.notProperty(params, "turnTrigger");
      else assert.equal(params.turnTrigger, expected);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Pull request watch updates and delegated task results wake the parent this way.
  it.effect("marks a T3 notification wake as not typed by the user", () =>
    Effect.gen(function* () {
      const { thread, controller } = yield* openCodexHarness();
      const turn = yield* thread.startTurn("Update on pull request #1", {
        createdBy: "agent",
        creationSource: "server",
      });
      yield* turn.awaitTerminal();
      const start = controller.requests().find((request) => request.method === "turn/start");
      assert.isDefined(start);
      const params = start.params as { readonly turnTrigger?: string };
      assert.isString(params.turnTrigger);
      assert.notEqual(params.turnTrigger, "user");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("resumes Codex without a prompt for an existing conversation", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "manual-resume",
      });
      const now = yield* DateTime.now;
      const base = AdapterHarness.turnMessage("Hello");
      yield* harness.session.resumeTurn!({
        appThread: thread.appThread,
        threadId: thread.threadId,
        runId: RunId.make("run-manual-resume"),
        runOrdinal: 1,
        providerTurnOrdinal: 1,
        attemptId: RunAttemptId.make("attempt-manual-resume"),
        rootNodeId: NodeId.make("node-manual-resume"),
        providerThread: thread.currentProviderThread(),
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
        messageId: base.messageId,
        nativeThreadHasTurns: true,
      });
      yield* harness.awaitEventOf("turn.terminal");
      const startReq = controller.requests().find((request) => request.method === "turn/start");
      const params = startReq?.params as { readonly input: unknown };
      assert.deepEqual(params.input, []);
      assert.notProperty(params, "turnTrigger");
      assert.equal(harness.terminals()[0]?.status, "completed");
      void now;
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("sends the restart continuation prompt to Codex when no goal is active", () =>
    Effect.gen(function* () {
      const { thread, controller } = yield* openCodexHarness({
        scenario: "restart-continuation-without-goal",
      });
      const restartRunId = RunId.make("run-restart-continuation");
      yield* thread.resume({
        runtimePolicy: { runtimeMode: "approval-required" },
        restartContinuationRunId: restartRunId,
      });
      const prompt =
        "Continue where you left off. Your last turn was cut short, so a command or other action it started may have finished or may still be running.";
      yield* thread.turn(prompt, {
        runId: restartRunId,
        restartContinuationOfRunId: RunId.make("run-before-restart"),
      });
      const start = controller.requests().find((request) => request.method === "turn/start");
      assert.isDefined(start);
      const input = (
        start?.params as { readonly input?: ReadonlyArray<{ readonly text?: string }> }
      )?.input;
      assert.isTrue(input?.some((item) => item.text?.includes(prompt)) ?? false);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "a steer changing the service tier still steers when Codex rejects settings update",
    () =>
      Effect.gen(function* () {
        const release = yield* Deferred.make<void>();
        const { thread, controller } = yield* openCodexHarness({
          scenario: "steer-service-tier",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Deferred.await(release).pipe(
                Effect.andThen(controller.completeTurn({ threadId, turnId, status: "completed" })),
              ),
            onRequest: (method, params, _ctrl, fallback) => {
              if (method === "thread/settings/update") {
                return Effect.fail(codexRpcError(method, -32601, "Method not found"));
              }
              if (method === "turn/steer") {
                return Deferred.succeed(release, undefined).pipe(Effect.andThen(fallback()));
              }
              return fallback();
            },
          },
        });
        const turn = yield* thread.startTurn("Work.");
        yield* turn.awaitStarted();
        yield* turn.steer("Hurry up.", {
          modelSelection: {
            ...CODEX_TEST_MODEL_SELECTION,
            options: [{ id: "serviceTier", value: "fast" }],
          },
        });
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        assert.isTrue(controller.requests().some((request) => request.method === "turn/steer"));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { codex: "records it", recorded: true, rejected: false, end: "completed" as const },
    { codex: "drops it on Stop", recorded: false, rejected: false, end: "interrupted" as const },
    { codex: "rejects it", recorded: false, rejected: true, end: "completed" as const },
    // The orchestrator requeues this one, so it must see it as unread.
    {
      codex: "rejects a requeued notice",
      recorded: false,
      rejected: true,
      requeuedIfUnread: true,
      end: "completed" as const,
    },
  ])("a steer stays pending until Codex records it: Codex $codex", (scenario) =>
    Effect.gen(function* () {
      const steerMessageId = MessageId.make("message-steer-delivery");
      const release = yield* Deferred.make<void>();
      const { harness, thread } = yield* openCodexHarness({
        scenario: `steer-delivery-${scenario.end}-${scenario.recorded}`,
        promptSuggestions: Effect.succeed(true),
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Deferred.await(release).pipe(
              Effect.andThen(controller.completeTurn({ threadId, turnId, status: scenario.end })),
            ),
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "thread/sample") return Effect.succeed({ text: "Run tests" });
            if (method !== "turn/steer") return fallback();
            const { threadId, expectedTurnId } = params as {
              readonly threadId: string;
              readonly expectedTurnId: string;
            };
            const record = scenario.recorded
              ? Effect.gen(function* () {
                  const item = {
                    type: "userMessage",
                    id: "steer-delivery-item",
                    clientId: steerMessageId,
                    content: [{ type: "text", text: "Use the smaller change.", text_elements: [] }],
                  };
                  yield* ctrl.emitItem({
                    phase: "started",
                    threadId,
                    turnId: expectedTurnId,
                    item,
                  });
                  yield* ctrl.emitItem({
                    phase: "completed",
                    threadId,
                    turnId: expectedTurnId,
                    item,
                  });
                })
              : Effect.void;
            return record.pipe(
              Effect.andThen(Deferred.succeed(release, undefined)),
              Effect.andThen(
                scenario.rejected
                  ? Effect.fail(codexRpcError(method, -32600, "no active turn to steer"))
                  : fallback(),
              ),
            );
          },
        },
      });
      const turn = yield* thread.startTurn("Work.", { createdBy: "agent", creationSource: "mcp" });
      yield* turn.awaitStarted();
      const steered = yield* turn
        .steer("Use the smaller change.", {
          messageId: steerMessageId,
          ...("requeuedIfUnread" in scenario ? { requeuedIfUnread: true } : {}),
        })
        .pipe(Effect.exit);
      assert.equal(Exit.isFailure(steered), scenario.rejected);
      assert.equal((yield* turn.awaitTerminal()).status, scenario.end);
      // Fork: the turn can end before Codex's rejection settles the steer.
      const finalStatus = "requeuedIfUnread" in scenario ? "cancelled" : "completed";
      if (scenario.rejected || scenario.recorded) {
        yield* harness.awaitEventOf("steer.updated", (event) => event.status === finalStatus);
      }
      if (scenario.recorded) {
        const suggestion = yield* harness.awaitEventOf("prompt_suggestion.updated");
        assert.equal(suggestion.runId, turn.runId);
      }
      assert.deepEqual(
        harness.eventsOf("steer.updated").map((event) => ({
          messageId: event.messageId,
          status: event.status,
          runId: event.runId,
        })),
        [
          { messageId: steerMessageId, status: "pending", runId: turn.runId },
          ...(scenario.rejected || scenario.recorded
            ? [
                {
                  messageId: steerMessageId,
                  status: finalStatus,
                  runId: turn.runId,
                },
              ]
            : []),
        ],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("attaches agent text beside the turn's context on turn/start and turn/steer", () =>
    Effect.gen(function* () {
      const release = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "attached-agent-text",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Deferred.await(release).pipe(
              Effect.andThen(controller.completeTurn({ threadId, turnId, status: "completed" })),
            ),
        },
      });
      // A four-byte character straddles the 4,000-byte limit.
      const prefix = "a".repeat(3_999);
      const body = `${prefix}🌍`;
      const appContext = [{ key: "mcp_app_todos", text: "Filtered to overdue" }];
      const turn = yield* thread.startTurn("Attached.", {
        appContext,
        attachedTexts: [{ key: "t3_message_one", text: body }],
      });
      yield* turn.awaitStarted();
      for (const key of ["t3_message_two", "t3_message_three"]) {
        yield* turn.steer("Attached.", { appContext, attachedTexts: [{ key, text: body }] });
      }
      yield* turn.steer("From a person.", { appContext });
      yield* Deferred.succeed(release, undefined);
      yield* turn.awaitTerminal();

      const contexts = controller
        .requests()
        .filter(({ method }) => method === "turn/start" || method === "turn/steer")
        .map(({ params }) => (params as { additionalContext?: unknown }).additionalContext);
      const expected = (key: string) => ({
        mcp_app_todos: { kind: "untrusted", value: "Filtered to overdue" },
        [`t3_message_${key}_01`]: { kind: "untrusted", value: prefix },
        [`t3_message_${key}_02`]: { kind: "untrusted", value: "🌍" },
      });
      assert.deepEqual(contexts, [expected("one"), expected("two"), expected("three"), undefined]);
      assert.isTrue(harness.session.canAttachMessageText?.("a".repeat(40_000)));
      assert.isFalse(harness.session.canAttachMessageText?.(body.repeat(10)));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("a skill mentioned in a steer is not sent to Codex as plain text", () =>
    Effect.gen(function* () {
      const release = yield* Deferred.make<void>();
      const { adapter, thread, controller } = yield* openCodexHarness({
        scenario: "steer-skill-mention",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Deferred.await(release).pipe(
              Effect.andThen(controller.completeTurn({ threadId, turnId, status: "completed" })),
            ),
          onRequest: (method, params, _ctrl, fallback) =>
            method === "skills/list"
              ? Effect.succeed({
                  data: ((params as { readonly cwds?: ReadonlyArray<string> }).cwds ?? []).map(
                    (cwd) => ({
                      cwd,
                      errors: [],
                      skills: [
                        {
                          name: "zebra-probe",
                          description: "Prints the probe code.",
                          enabled: true,
                          path: `${cwd}/.agents/skills/zebra-probe/SKILL.md`,
                          scope: "repo",
                        },
                      ],
                    }),
                  ),
                })
              : fallback(),
        },
      });
      const turn = yield* thread.startTurn("Work.");
      yield* turn.awaitStarted();
      const steered = yield* turn.steer("then run $zebra-probe").pipe(Effect.result);
      const needsOwnTurn = (text: string) =>
        adapter.needsOwnTurn!({ text, providerThreadId: thread.currentProviderThread().id });
      assert.isTrue(yield* needsOwnTurn("then run $zebra-probe"));
      assert.isFalse(yield* needsOwnTurn("then check $HOME/cache"));
      yield* Deferred.succeed(release, undefined);
      yield* turn.awaitTerminal();

      // Either the skill is bound to the steer, or the steer is declined and runs as its own turn.
      const steers = controller.requests().filter((request) => request.method === "turn/steer");
      if (steered._tag === "Failure") {
        assert.equal(steered.failure._tag, "ProviderAdapterSteerDeclinedError");
        assert.lengthOf(steers, 0);
      } else {
        const params = steers[0]?.params as
          | { readonly input: ReadonlyArray<{ readonly type: string }> }
          | undefined;
        assert.isTrue(
          params?.input.some((item) => item.type === "skill"),
          "the steer carried the skill mention as plain text",
        );
      }
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("a skill named only in quoted assistant text does not stop a steer", () =>
    Effect.gen(function* () {
      const release = yield* Deferred.make<void>();
      const { adapter, thread, controller } = yield* openCodexHarness({
        scenario: "steer-cited-skill-mention",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Deferred.await(release).pipe(
              Effect.andThen(controller.completeTurn({ threadId, turnId, status: "completed" })),
            ),
          onRequest: (method, params, _ctrl, fallback) =>
            method === "skills/list"
              ? Effect.succeed({
                  data: ((params as { readonly cwds?: ReadonlyArray<string> }).cwds ?? []).map(
                    (cwd) => ({
                      cwd,
                      errors: [],
                      skills: [
                        {
                          name: "zebra-probe",
                          description: "Prints the probe code.",
                          enabled: true,
                          path: `${cwd}/.agents/skills/zebra-probe/SKILL.md`,
                          scope: "repo",
                        },
                      ],
                    }),
                  ),
                })
              : fallback(),
        },
      });
      const turn = yield* thread.startTurn("Work.");
      yield* turn.awaitStarted();
      // The provider receives a citation expanded, with the quote inside the message text.
      const cite = (comment: string) =>
        serializeAssistantCitation({
          version: 1,
          environmentId: EnvironmentId.make("environment-1"),
          threadId: ThreadId.make("thread-1"),
          messageId: MessageId.make("message-1"),
          text: "My attempt to invoke $zebra-probe was blocked.",
          start: 0,
          end: 46,
          prefix: "Use $zebra-probe now. ",
          suffix: " Then $zebra-probe again.",
          comment,
        });
      const quoted = expandAssistantCitationsForProvider(cite("Why was it blocked?"));
      const steered = yield* turn.steer(quoted).pipe(Effect.result);
      const commented = yield* turn
        .steer(expandAssistantCitationsForProvider(cite("$zebra-probe again")))
        .pipe(Effect.result);
      // Send now asks about the stored text, where the citation is still a link.
      const needsOwnTurn = (text: string) =>
        adapter.needsOwnTurn!({ text, providerThreadId: thread.currentProviderThread().id });
      assert.isFalse(yield* needsOwnTurn(cite("Why was it blocked?")));
      assert.isTrue(yield* needsOwnTurn(cite("$zebra-probe again")));
      yield* Deferred.succeed(release, undefined);
      yield* turn.awaitTerminal();

      assert.equal(steered._tag, "Success");
      assert.equal(
        commented._tag === "Failure" ? commented.failure._tag : commented._tag,
        "ProviderAdapterSteerDeclinedError",
      );
      assert.lengthOf(
        controller.requests().filter((request) => request.method === "turn/steer"),
        1,
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("stops a partial proposed plan when its turn is interrupted", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "partial-plan-interrupted",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitItem({
                phase: "started",
                threadId,
                turnId,
                item: { type: "plan", id: "probe-plan", text: "" },
              });
              yield* controller.emitNotification("item/plan/delta", {
                threadId,
                turnId,
                itemId: "probe-plan",
                delta: "Partial plan",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "interrupted" });
            }),
        },
      });
      const { terminal } = yield* thread.turn("Plan the change.", {
        runtimePolicy: { interactionMode: "plan" },
      });
      assert.equal(terminal.status, "interrupted");
      const lastItem = harness.turnItems().findLast((item) => item.type === "proposed_plan");
      const lastNode = harness
        .eventsOf("node.updated")
        .findLast((event) => event.node.kind === "plan")?.node;
      assert.deepInclude(lastItem, {
        markdown: "Partial plan",
        status: "interrupted",
        streaming: false,
      });
      assert.isNotNull(lastItem?.completedAt);
      assert.equal(lastNode?.status, "interrupted");
      assert.isNotNull(lastNode?.completedAt);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["before", "after"] as const)(
    "rejects a previous run's native turn when it completes %s the new start response",
    (completionOrder) =>
      Effect.gen(function* () {
        let startCount = 0;
        const { harness, thread } = yield* openCodexHarness({
          scenario: `reused-turn-${completionOrder}`,
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              if (method !== "turn/start") return fallback();
              startCount += 1;
              const threadId = (params as { readonly threadId: string }).threadId;
              if (startCount === 1) {
                return ctrl
                  .schedule(ctrl.emitTurnStarted({ threadId, turnId: "reused-turn" }))
                  .pipe(
                    Effect.as({
                      turn: {
                        id: "reused-turn",
                        items: [],
                        itemsView: "notLoaded",
                        status: "inProgress",
                        error: null,
                        startedAt: 1_782_622_440,
                        completedAt: null,
                        durationMs: null,
                      },
                    }),
                  );
              }
              if (startCount === 2) {
                const reply = {
                  turn: {
                    id: "reused-turn",
                    items: [],
                    itemsView: "notLoaded",
                    status: "inProgress",
                    error: null,
                    startedAt: 1_782_622_440,
                    completedAt: null,
                    durationMs: null,
                  },
                };
                return completionOrder === "before"
                  ? ctrl
                      .completeTurn({ threadId, turnId: "reused-turn", status: "completed" })
                      .pipe(Effect.as(reply))
                  : ctrl
                      .schedule(
                        ctrl.completeTurn({ threadId, turnId: "reused-turn", status: "completed" }),
                      )
                      .pipe(Effect.as(reply));
              }
              return fallback();
            },
          },
        });
        const first = yield* thread.startTurn("work");
        const replacement = yield* thread.startTurn("work").pipe(Effect.result);
        assert.equal(replacement._tag, "Failure");
        if (replacement._tag === "Failure") {
          assert.equal(replacement.failure._tag, "ProviderAdapterTurnStartError");
          assert.instanceOf(
            replacement.failure.cause,
            ProviderAdapter.ProviderAdapterProtocolError,
          );
        }
        yield* first.awaitTerminal();
        assert.deepEqual(
          harness.terminals().map((event) => event.runOrdinal),
          [1],
        );
        const { terminal } = yield* thread.turn("work");
        assert.equal(terminal.status, "completed");
        assert.deepEqual(
          harness.terminals().map((event) => [event.runOrdinal, event.status]),
          [
            [1, "completed"],
            [3, "completed"],
          ],
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["supported", "unsupported", "invalid"] as const)(
    "delivers native history with %s app-server protocol",
    (response) =>
      Effect.gen(function* () {
        const history: ProviderAdapter.ProviderAdapterHistoricalContext = {
          context: "Historical conversation",
          messages: (["user", "assistant"] as const).map((role) => ({
            role,
            text:
              role === "user"
                ? "Original request\n" + "界".repeat(300)
                : "Partial interrupted work",
            threadId: ThreadId.make("source"),
            runId: RunId.make("source-run"),
            itemId: TurnItemId.make(`source-${role}`),
            providerThreadId: null,
            kind: `${role}_message`,
            status: "interrupted",
          })),
        };
        const expectedItems = historyResponseItems(history.messages, history.context);
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `inject-${response}`,
          client: {
            onRequest: (method, params, _ctrl, fallback) => {
              if (method !== "thread/inject_items") return fallback();
              assert.deepEqual((params as { readonly items: unknown }).items, expectedItems);
              if (response === "supported") return Effect.succeed({});
              return Effect.fail(
                codexRpcError(
                  method,
                  response === "unsupported" ? -32601 : -32602,
                  "Injection rejected",
                ),
              );
            },
          },
        });
        const injection = yield* harness.session.injectHistory!({
          providerThread: thread.currentProviderThread(),
          ...history,
        }).pipe(Effect.result);
        if (response === "invalid") {
          assert.equal(injection._tag, "Failure");
          if (injection._tag === "Failure") {
            assert.equal(injection.failure._tag, "ProviderAdapterProtocolError");
            assert.propertyVal(injection.failure.cause, "code", -32602);
            assert.notProperty(injection.failure, "payload");
          }
          assert.isFalse(controller.requests().some((request) => request.method === "turn/start"));
          return;
        }
        assert.equal(injection._tag, "Success");
        if (injection._tag === "Success") assert.equal(injection.success, response === "supported");
        yield* thread.turn("Only the current request");
        const methods = controller.requests().map((request) => request.method);
        assert.isBelow(methods.indexOf("thread/inject_items"), methods.indexOf("turn/start"));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("adds session MCP servers, stdio thread ids, user MCP servers and skill switches", () =>
    Effect.gen(function* () {
      const scenario = "launch-mcp-servers";
      let relayed: ReadonlyArray<string> | undefined;
      yield* (yield* McpProviderSessions.McpProviderSessions).set({
        environmentId: EnvironmentId.make("environment-codex-mcp"),
        threadId: ThreadId.make(`thread-${scenario}`),
        providerSessionId: `provider-session-${scenario}`,
        providerInstanceId: ProviderInstanceId.make("codex"),
        endpoint: "http://127.0.0.1:43123/mcp",
        authorizationHeader: "Bearer secret-codex-token",
        browserToolsAvailable: true,
        relayCommands: (session) =>
          Effect.sync(() => {
            relayed ??= session.tools?.servers.flatMap(({ name, transport, eager }) =>
              transport.type === "stdio" && !eager ? [name] : [],
            );
            return session;
          }),
        tools: {
          servers: [
            {
              name: "shared",
              transport: {
                type: "stdio",
                command: "node",
                args: ["shared.js"],
                env: [
                  { name: "SOURCE", value: "pilot", sensitive: false },
                  { name: "T3CODE_THREAD_ID", value: "stale", sensitive: false },
                ],
              },
            },
            {
              name: "managed",
              transport: { type: "stdio", command: "node", args: [], env: [] },
            },
            {
              name: "devtools",
              transport: {
                type: "stdio",
                command: "C:\\Program Files\\nodejs\\npx.cmd",
                args: ["chrome-devtools-mcp@latest"],
                env: [],
              },
            },
            {
              name: "remote",
              transport: { type: "stdio", command: "node", args: [], env: [] },
            },
            {
              name: "switched",
              transport: { type: "http", url: "https://example.com/mcp", headers: [] },
            },
            {
              name: "linear",
              transport: {
                type: "http",
                url: "https://mcp.linear.app/mcp",
                headers: [{ name: "Authorization", value: "Bearer lin", sensitive: true }],
              },
            },
            {
              name: "gmail",
              transport: {
                type: "http",
                url: "https://gmailmcp.googleapis.com/mcp/v1",
                headers: [],
                oauth: {
                  clientId: "client-id",
                  clientSecret: { value: "client-secret", sensitive: true },
                },
              },
            },
          ],
          disabledSkills: ["grill-me"],
          disabledAgentMcpServers: ["absent", "dotted.name", "remote"],
          fingerprint: "a",
        },
      });
      const { controller, harness } = yield* openCodexHarness({
        scenario,
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "config/read"
              ? Effect.succeed({
                  config: {
                    mcp_servers: {
                      envprobe: { command: "python3", env: { FOO: "bar" } },
                      playwright: {
                        command: "npx",
                        args: ["-y", "@playwright/mcp@latest"],
                        startup_timeout_sec: 60,
                      },
                      gateway: {
                        command: "node",
                        args: ["./gateway.mjs", "--package", "@playwright/mcp@latest"],
                      },
                      wrapped: { command: "npx", args: ["-p", "@playwright/mcp", "gateway"] },
                      shared: { command: "node" },
                      switched: { command: "node" },
                      remote: { url: "https://example.com/mcp" },
                      "dotted.name": { command: "node" },
                    },
                  },
                  origins: {},
                })
              : fallback(),
        },
      });
      const startParams = controller.requests().find((request) => request.method === "thread/start")
        ?.params as { readonly config?: Record<string, unknown> };
      const config = startParams?.config ?? {};
      assert.equal(config[T3_THREAD_ENV_KEY], `thread-${scenario}`);
      // A gateway that only gets a browser server's package as an argument is another server.
      for (const name of ["envprobe", "gateway", "wrapped"])
        assert.equal(config[`mcp_servers.${name}.env.T3CODE_THREAD_ID`], `thread-${scenario}`);
      assert.equal(config["mcp_servers.envprobe.env.T3CODE_MCP_SERVER"], "1");
      // Codex finds a server's saved tools by its env, so a browser server's is the same in every
      // thread. The start limit is what differs, or Codex could share the browser.
      assert.notProperty(config, "mcp_servers.playwright.env.T3CODE_THREAD_ID");
      const playwrightLimit = Number(config["mcp_servers.playwright.startup_timeout_sec"]);
      assert.isTrue(playwrightLimit > 60 && playwrightLimit < 61);
      const devtools = config["mcp_servers.devtools"] as {
        readonly env: unknown;
        readonly startup_timeout_sec: number;
      };
      assert.deepEqual(devtools.env, { T3CODE_MCP_SERVER: "1" });
      assert.isTrue(devtools.startup_timeout_sec > 30 && devtools.startup_timeout_sec < 31);
      // Threads with the same limit could share a browser. A string hash gave these two the same.
      for (const id of [
        "b6b85e5f-d5c3-4f34-94c3-0d77bfc71c33",
        "9c72d4d3-9975-4615-bcaa-035b864fac69",
      ])
        yield* harness.ensureThread({ threadId: ThreadId.make(id) });
      const limits = controller
        .requests()
        .filter((request) => request.method === "thread/start")
        .map(({ params }) => {
          const { config } = params as { readonly config: Record<string, unknown> };
          return config["mcp_servers.playwright.startup_timeout_sec"];
        });
      assert.equal(new Set(limits).size, 3);
      assert.deepEqual(config["mcp_servers.shared"], {
        command: "node",
        args: ["shared.js"],
        env: { SOURCE: "pilot", T3CODE_THREAD_ID: `thread-${scenario}`, T3CODE_MCP_SERVER: "1" },
      });
      assert.deepEqual(config["mcp_servers.managed"], {
        command: "node",
        args: [],
        env: { T3CODE_THREAD_ID: `thread-${scenario}`, T3CODE_MCP_SERVER: "1" },
      });
      // Codex merges entries of one name and refuses a command with a URL, so its own one stays.
      assert.notProperty(config, "mcp_servers.switched");
      assert.notProperty(config, "mcp_servers.remote");
      // A command it already has under that name stays a command, not a relay address.
      assert.deepEqual(relayed, ["managed", "devtools"]);
      assert.equal(config["mcp_servers.remote.enabled"], false);
      assert.deepEqual(config["mcp_servers.linear"], {
        url: "https://mcp.linear.app/mcp",
        http_headers: { Authorization: "Bearer lin" },
      });
      assert.deepEqual(config["mcp_servers.gmail"], {
        url: "https://gmailmcp.googleapis.com/mcp/v1",
        http_headers: {},
        oauth: { client_id: "client-id", client_secret: "client-secret" },
      });
      assert.isUndefined(config.mcp_servers);
      assert.deepEqual(config.skills, { config: [{ name: "grill-me", enabled: false }] });
      assert.deepEqual(config["mcp_servers.t3-code"], {
        url: "http://127.0.0.1:43123/mcp",
        tool_timeout_sec: 3_900,
        http_headers: { Authorization: "Bearer secret-codex-token" },
        disabled_tools: ["t3_thread_wait", "delegate_task"],
      });
      assert.deepEqual(config["mcp_servers.t3-code-direct"], {
        url: "http://127.0.0.1:43123/mcp",
        tool_timeout_sec: 3_900,
        http_headers: {
          Authorization: "Bearer secret-codex-token",
          "t3-direct-tools": "1",
        },
        enabled_tools: ["t3_thread_wait", "delegate_task"],
        omit_tools_from: ["code_mode", "deferred"],
      });
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("asks Codex to refresh MCP tools when a server says its list changed", () =>
    Effect.gen(function* () {
      const { controller } = yield* openCodexHarness({ scenario: "mcp-tool-list-changed" });
      const startParams = controller.requests().find((request) => request.method === "thread/start")
        ?.params as { readonly config?: Record<string, unknown> };
      assert.equal(startParams?.config?.["features.mcp_tool_list_changed"], true);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("waits for native start before interrupting an acknowledged queued turn", () =>
    Effect.gen(function* () {
      let interruptSent = false;
      const { thread, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "early-stop-await-native-start",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "turn/start") {
              const threadId = (params as { readonly threadId: string }).threadId;
              return ctrl
                .schedule(
                  Effect.sleep("1 second").pipe(
                    Effect.andThen(ctrl.emitTurnStarted({ threadId, turnId: "early-stop-turn" })),
                  ),
                )
                .pipe(
                  Effect.as({
                    turn: {
                      id: "early-stop-turn",
                      items: [],
                      itemsView: "notLoaded",
                      status: "inProgress",
                      error: null,
                      startedAt: null,
                      completedAt: null,
                      durationMs: null,
                    },
                  }),
                );
            }
            if (method === "turn/interrupt") {
              interruptSent = true;
              const { threadId, turnId } = params as {
                readonly threadId: string;
                readonly turnId: string;
              };
              return ctrl
                .schedule(ctrl.completeTurn({ threadId, turnId, status: "interrupted" }))
                .pipe(Effect.as({}));
            }
            return fallback();
          },
        },
      });
      const turn = yield* thread.startTurn("Run a command.");
      const providerTurnId = yield* deriveCodexTurnId("early-stop-turn");
      const interrupt = yield* turn.interrupt({ providerTurnId }).pipe(Effect.forkScoped);
      yield* TestClock.adjust("500 millis");
      assert.isFalse(interruptSent, "Stop must not reach Codex before native turn/started");
      yield* TestClock.adjust("500 millis");
      yield* Fiber.join(interrupt);
      assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
      assert.isFalse(yield* hasPendingBackgroundWork);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("samples a next-prompt suggestion only when enabled for the turn", () =>
    Effect.gen(function* () {
      const enabled = yield* Ref.make(true);
      const { harness, thread, controller, serverConfig, nativeThreadId } = yield* openCodexHarness(
        {
          scenario: "prompt-suggestion",
          promptSuggestions: Ref.get(enabled),
          client: {
            onRequest: (method, params, _ctrl, fallback) =>
              method === "thread/sample"
                ? Effect.succeed({
                    sourceTurnId: (params as { readonly expectedTurnId: string }).expectedTurnId,
                    responseId: "resp-suggest",
                    text: "  add tests for subtract\n",
                    inputTokens: 11448,
                    cachedInputTokens: 11264,
                    outputTokens: 16,
                  })
                : fallback(),
          },
        },
      );
      yield* thread.turn("Review this change.", { createdBy: "agent", creationSource: "mcp" });
      const { turn: human } = yield* thread.turn("Add a subtract function.", {
        creationSource: "mobile",
      });
      const suggestion = yield* harness.awaitEventOf("prompt_suggestion.updated");
      assert.deepEqual(suggestion, {
        type: "prompt_suggestion.updated",
        driver: CODEX_DRIVER_KIND,
        threadId: thread.threadId,
        runId: human.runId,
        text: "add tests for subtract",
      });

      const fs = yield* FileSystem.FileSystem;
      const receipt = yield* fs.readFileString(
        `${CodexSampleUsage.instanceDirectory(yield* Path.Path, serverConfig.stateDir, CODEX_DEFAULT_INSTANCE_ID)}/${encodeURIComponent(nativeThreadId())}.jsonl`,
      );
      assert.include(receipt, '"response_id":"resp-suggest"');
      assert.include(receipt, '"cached_input_tokens":11264');
      assert.notInclude(receipt, "add tests for subtract");

      yield* thread.turn("Check CI.", { scheduledTaskId: ScheduledTaskId.make("check-ci") });
      yield* thread.turn("/compact");
      yield* Ref.set(enabled, false);
      yield* thread.turn("Continue the task.");
      const sampleRequests = controller
        .requests()
        .filter((request) => request.method === "thread/sample");
      assert.lengthOf(sampleRequests, 1);
      const sample = sampleRequests[0]?.params;
      assert.isObject(sample);
      assert.deepInclude(sample, {
        prompt: PROMPT_SUGGESTION_INSTRUCTION,
        turnTrigger: "automation",
      });
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps suggestions when recording usage fails", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "suggestion-usage-failure",
        promptSuggestions: Effect.succeed(true),
        sampleUsage: {
          record: () =>
            Effect.fail(
              new CodexSampleUsage.CodexSampleUsageWriteError({
                stage: "usage.append",
                cause: "disk unavailable",
              }),
            ),
        },
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/sample" ? Effect.succeed({ text: "Add tests" }) : fallback(),
        },
      });
      yield* thread.turn("Continue the task.");
      assert.equal((yield* harness.awaitEventOf("prompt_suggestion.updated")).text, "Add tests");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("records sample usage when the sample has no suggestion", () =>
    Effect.gen(function* () {
      const recorded = yield* Deferred.make<unknown>();
      const response = {
        text: null,
        responseId: "empty-sample",
        inputTokens: 100,
        cachedInputTokens: 80,
        outputTokens: 5,
      };
      const { thread } = yield* openCodexHarness({
        scenario: "empty-suggestion",
        promptSuggestions: Effect.succeed(true),
        sampleUsage: {
          record: (sample) => Deferred.succeed(recorded, sample.response).pipe(Effect.asVoid),
        },
        client: {
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/sample" ? Effect.succeed(response) : fallback(),
        },
      });
      yield* thread.turn("Continue the task.");
      assert.deepEqual(yield* Deferred.await(recorded), response);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "keeps an asynchronous Codex question actionable after completion and reports billed usage",
    () =>
      Effect.gen(function* () {
        const usage = {
          totalTokens: 15,
          inputTokens: 10,
          cachedInputTokens: 2,
          outputTokens: 5,
          reasoningOutputTokens: 1,
        };
        const { harness, thread } = yield* openCodexHarness({
          scenario: "async-question",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    type: "agentMessage",
                    id: "async-question-item",
                    text: "Which branch?",
                    delivery: "async",
                    questions: [{ title: "Which branch?", options: ["main", "dev"] }],
                  },
                });
                yield* controller.emitNotification("thread/tokenUsage/updated", {
                  threadId,
                  turnId,
                  tokenUsage: { total: usage, last: usage, modelContextWindow: 200_000 },
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const { turn } = yield* thread.turn("Continue while I decide.");
        const requests = harness.requests();
        assert.lengthOf(requests, 1);
        assert.equal(requests[0]?.status, "pending");
        assert.deepEqual(requests[0]?.responseCapability, { type: "message" });
        const questionItem = harness.turnItems().find((item) => item.type === "user_input_request");
        assert.equal(questionItem?.type, "user_input_request");
        if (questionItem?.type === "user_input_request") {
          assert.deepEqual(
            questionItem.questions[0]?.options.map((option) => option.label),
            ["main", "dev"],
          );
          assert.equal(questionItem.responseMode, "message");
        }
        const questionNode = harness
          .eventsOf("node.updated")
          .find((event) => event.node.id === requests[0]?.nodeId)?.node;
        assert.equal(questionNode?.countsForRun, false);
        const contextTurn = harness
          .eventsOf("provider_turn.updated")
          .find((event) => event.providerTurn.tokenUsage !== undefined)?.providerTurn;
        assert.equal(contextTurn?.runAttemptId, turn.attemptId);
        assert.equal(contextTurn?.tokenUsage?.usedTokens, 15);
        assert.equal(contextTurn?.tokenUsage?.maxTokens, 200_000);
        const completed = harness
          .eventsOf("provider_turn.updated")
          .find((event) => event.providerTurn.status === "completed")?.providerTurn;
        assert.deepEqual(completed?.turnTokenUsage, {
          usageStatus: "complete",
          usageScope: "main_agent",
          hasSubagents: false,
          inputTokens: 10,
          cachedInputTokens: 2,
          outputTokens: 5,
          reasoningTokens: 1,
        });
        assert.isEmpty(assistantMessages(harness));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("returns a Codex question's answer under its native question id", () =>
    Effect.gen(function* () {
      let answerPayload: unknown;
      const { harness, thread } = yield* openCodexHarness({
        scenario: "question-native-id",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              answerPayload = yield* controller.sendServerRequest("item/tool/requestUserInput", {
                threadId,
                turnId,
                itemId: "question-id-item",
                isBlocking: true,
                questions: [
                  {
                    id: " choice ",
                    header: "Choice",
                    question: "Which option?",
                    options: [{ label: "A", description: "Option A" }],
                  },
                ],
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      const turn = yield* thread.startTurn("Pick one.");
      const request = yield* turn.awaitRequest();
      const questionItem = harness.turnItems().find((item) => item.type === "user_input_request");
      assert.equal(questionItem?.type, "user_input_request");
      const publishedId =
        questionItem?.type === "user_input_request" ? questionItem.questions[0]!.id : "";
      yield* turn.respond({ requestId: request.id, answers: { [publishedId]: ["A"] } });
      yield* turn.awaitTerminal();
      assert.deepEqual(answerPayload, { answers: { " choice ": { answers: ["A"] } } });
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("signs a Codex MCP server in only while it isn't connected in the thread", () =>
    Effect.gen(function* () {
      let statusCalls = 0;
      const authorizationUrl =
        "https://linear.example/authorize?redirect_uri=http%3A%2F%2F127.0.0.1%3A50123%2Fcallback%2Fabc&state=s1";
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-mcp-sign-in",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "mcpServerStatus/list") {
              statusCalls += 1;
              return Effect.succeed({
                data: [
                  {
                    name: "linear",
                    runtimeStatus: statusCalls === 1 ? "connected" : "authenticationRequired",
                    authStatus: "oAuth",
                    tools: {},
                    resources: [],
                    resourceTemplates: [],
                  },
                ],
              });
            }
            if (method === "mcpServer/oauth/login") {
              const threadId = (params as { readonly threadId: string }).threadId;
              return ctrl
                .schedule(
                  ctrl.emitNotification("mcpServer/oauthLogin/completed", {
                    name: "linear",
                    threadId,
                    success: true,
                  }),
                )
                .pipe(Effect.as({ authorizationUrl }));
            }
            return fallback();
          },
        },
      });
      const mcpSignIn = harness.session.mcpSignIn!;
      const input = { providerThread: thread.currentProviderThread(), server: "linear" };
      assert.deepEqual(yield* mcpSignIn.start(input), { authorizationUrl: null });
      assert.deepEqual(yield* mcpSignIn.start(input), { authorizationUrl });
      yield* mcpSignIn.complete({
        ...input,
        callbackUrl: "127.0.0.1:50123/callback/abc?code=c1&state=s1",
      });
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["before", "during"] as const)(
    "keeps MCP startup failures %s the turn out of chat and routes sign-in to the session",
    (timing) =>
      Effect.gen(function* () {
        const emitStartup = (
          ctrl: Parameters<NonNullable<FakeCodexClientOptions["onTurnStart"]>>[0]["controller"],
          threadId: string,
        ) =>
          Effect.gen(function* () {
            yield* ctrl.emitNotification("mcpServer/startupStatus/updated", {
              threadId,
              name: "example_mcp",
              status: "starting",
              error: null,
              failureReason: null,
            });
            yield* ctrl.emitNotification("mcpServer/startupStatus/updated", {
              threadId,
              name: "example_mcp",
              status: "failed",
              error: "MCP client for `example_mcp` failed to start",
              failureReason: null,
            });
            yield* ctrl.emitNotification("mcpServer/startupStatus/updated", {
              threadId,
              name: "login_mcp",
              status: "failed",
              error: "The login_mcp MCP server is not logged in. Run `codex mcp login login_mcp`.",
              failureReason: null,
            });
          });
        const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
          scenario: `mcp-startup-failed-${timing}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              (timing === "during" ? emitStartup(controller, threadId) : Effect.void).pipe(
                Effect.andThen(controller.completeTurn({ threadId, turnId, status: "completed" })),
              ),
          },
        });
        const sessions = yield* McpProviderSessions.McpProviderSessions;
        if (timing === "before") {
          yield* emitStartup(controller, nativeThreadId());
          yield* sessions.startupFailureChanges.pipe(
            Stream.filter((failures) => failures.length === 2),
            Stream.runHead,
          );
        }
        yield* thread.turn("use example_mcp");
        assert.isEmpty(harness.turnItems().filter((item) => item.type === "system_notice"));
        const failures = yield* sessions.startupFailures;
        assert.deepEqual(
          failures.map(({ name, signIn }) => [name, signIn]),
          [
            ["example_mcp", undefined],
            [
              "login_mcp",
              { threadId: thread.threadId, providerThreadId: thread.currentProviderThread().id },
            ],
          ],
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("stops asking for commands the user allowed for the session", () =>
    Effect.gen(function* () {
      const decisions: Array<[string, unknown]> = [];
      let turnIndex = 0;
      const patchReceived = yield* Deferred.make<void>();
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-session-approvals",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              const current = turnIndex++;
              const ask = (kind: "commandExecution" | "fileChange", itemId: string) =>
                controller
                  .sendServerRequest(`item/${kind}/requestApproval`, {
                    threadId,
                    turnId,
                    itemId,
                    startedAtMs: 1_782_622_441_000,
                    ...(kind === "commandExecution" ? { command: `cat ${itemId}` } : {}),
                  })
                  .pipe(Effect.tap((res) => Effect.sync(() => decisions.push([itemId, res]))));
              if (current === 0) {
                yield* ask("commandExecution", "first-command");
                // Leave first-patch pending across turn 0 completion into turn 1 (full-access).
                yield* controller.schedule(ask("fileChange", "first-patch"));
                yield* Deferred.await(patchReceived);
                yield* ask("commandExecution", "second-command");
              } else if (current === 2) {
                yield* ask("commandExecution", "third-command");
                yield* ask("fileChange", "second-patch");
              }
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      const seen = new Set<string>();
      const answerNext = (
        expectedCount: number,
        kind: "command" | "file-change",
        decision: ProviderApprovalDecision,
      ) =>
        Effect.gen(function* () {
          const request = yield* harness.awaitRequest(
            (candidate) =>
              candidate.status === "pending" && candidate.kind === kind && !seen.has(candidate.id),
          );
          seen.add(request.id);
          assert.equal(harness.requests().length, expectedCount);
          yield* harness.session.respondToRuntimeRequest({ requestId: request.id, decision });
        });

      const t1 = yield* thread.startTurn("Review round 1.", {
        runtimePolicy: { runtimeMode: "approval-required" },
      });
      yield* answerNext(1, "command", "acceptForSession");
      // second-command auto-approves for session; first-patch stays pending.
      yield* harness.awaitRequest((r) => r.kind === "file-change");
      yield* Deferred.succeed(patchReceived, undefined);
      yield* t1.awaitTerminal();

      const t2 = yield* thread.startTurn("Review round 2.", {
        runtimePolicy: { runtimeMode: "full-access" },
      });
      yield* answerNext(2, "file-change", "acceptForSession");
      yield* t2.awaitTerminal();

      // Leaving full-access back to approval-required resets session grants.
      const t3 = yield* thread.startTurn("Review round 3.", {
        runtimePolicy: { runtimeMode: "approval-required" },
      });
      yield* answerNext(3, "command", "accept");
      yield* answerNext(4, "file-change", "accept");
      yield* t3.awaitTerminal();

      assert.lengthOf(harness.requests(), 4);
      assert.deepInclude(decisions, ["second-command", { decision: "acceptForSession" }]);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter compaction, hooks, audio, effort & thread resume", () => {
  it.effect.each([
    { userAgent: "T3 Code/0.156.1", restores: true },
    { userAgent: "T3 Code/0.171.0", restores: false },
  ])(
    "handles T3 context restoration after compaction on $userAgent (restores=$restores)",
    ({ userAgent, restores }) =>
      Effect.gen(function* () {
        const wireOrder: Array<string> = [];
        const restoreRequested = yield* Deferred.make<void>();
        const modelSelection = {
          ...CODEX_TEST_MODEL_SELECTION,
          options: [{ id: "cyberAccessProgram", value: "standard" }],
        };
        const { thread, controller } = yield* openCodexHarness({
          scenario: `context-compaction-${restores}`,
          models: Effect.succeed<ReadonlyArray<ServerProviderModel>>([
            {
              slug: modelSelection.model,
              name: modelSelection.model,
              isCustom: false,
              capabilities: {
                optionDescriptors: [
                  {
                    id: "cyberAccessProgram",
                    label: "Cyber Access",
                    type: "select",
                    options: [
                      { id: "standard", label: "Standard" },
                      { id: "daybreakBlue", label: "Daybreak Blue", isDefault: true },
                    ],
                    currentValue: "daybreakBlue",
                  },
                ],
              },
            },
          ]),
          client: {
            userAgent,
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                wireOrder.push("item/completed");
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: { type: "contextCompaction", id: "compact-context" },
                });
                wireOrder.push("turn/completed");
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
            onRequest: (method, _params, _ctrl, fallback) => {
              if (method === "thread/inject_items") {
                wireOrder.push(method);
                return Deferred.succeed(restoreRequested, undefined).pipe(
                  Effect.andThen(Effect.succeed({})),
                );
              }
              return fallback();
            },
          },
        });
        yield* (yield* McpProviderSessions.McpProviderSessions).set({
          environmentId: EnvironmentId.make("test"),
          threadId: thread.threadId,
          providerSessionId: "context-session",
          providerInstanceId: ProviderInstanceId.make("codex"),
          endpoint: "http://127.0.0.1:43123/mcp",
          authorizationHeader: "Bearer test",
          browserToolsAvailable: true,
        });
        const { terminal } = yield* thread.turn("work", { modelSelection });
        assert.equal(terminal.status, "completed");
        if (restores) {
          yield* Deferred.await(restoreRequested);
          assert.deepEqual(wireOrder, ["item/completed", "turn/completed", "thread/inject_items"]);
        } else {
          assert.isFalse(
            controller.requests().some((request) => request.method === "thread/inject_items"),
          );
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("compacts Codex with the native RPC and completes the compaction turn", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "native-compaction",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            if (method !== "thread/compact/start") return fallback();
            const threadId = (params as { readonly threadId: string }).threadId;
            return ctrl
              .schedule(
                Effect.gen(function* () {
                  yield* ctrl.emitTurnStarted({ threadId, turnId: "compact-turn" });
                  const breakdown = (totalTokens: number, inputTokens = totalTokens) => ({
                    totalTokens,
                    inputTokens,
                    cachedInputTokens: 0,
                    outputTokens: 0,
                    reasoningOutputTokens: 0,
                  });
                  const reportUsage = (last: ReturnType<typeof breakdown>) =>
                    ctrl.emitNotification("thread/tokenUsage/updated", {
                      threadId,
                      turnId: "compact-turn",
                      tokenUsage: {
                        total: breakdown(2_000_000),
                        last,
                        modelContextWindow: 200_000,
                      },
                    });
                  yield* reportUsage(breakdown(175_000));
                  const item = { type: "contextCompaction", id: "compact-item" };
                  yield* ctrl.emitItem({
                    phase: "started",
                    threadId,
                    turnId: "compact-turn",
                    item,
                  });
                  yield* reportUsage(breakdown(19_000, 0));
                  yield* ctrl.emitItem({
                    phase: "completed",
                    threadId,
                    turnId: "compact-turn",
                    item,
                  });
                  yield* ctrl.completeTurn({
                    threadId,
                    turnId: "compact-turn",
                    status: "completed",
                  });
                }),
              )
              .pipe(Effect.as({}));
          },
        },
      });
      const turn = yield* thread.compact("/compact");
      assert.equal((yield* turn.awaitTerminal()).status, "completed");
      const items = harness
        .eventsOf("turn_item.updated")
        .flatMap((event) => (event.turnItem.type === "compaction" ? [event.turnItem] : []));
      assert.deepEqual(
        items.map((item) => item.status),
        ["running", "completed"],
      );
      assert.equal(items[1]?.beforeTokenCount, 175_000);
      assert.equal(items[1]?.afterTokenCount, 19_000);
      assert.equal(items[0]?.id, items[1]?.id);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { itemType: "contextCompaction" as const, outcome: "failed" as const },
    { itemType: "webSearch" as const, outcome: "completed" as const },
    { itemType: "webSearch" as const, outcome: "Stop" as const },
  ])(
    "settles unfinished $itemType on $outcome without changing completed items",
    ({ itemType, outcome }) =>
      Effect.gen(function* () {
        const error = {
          message: "Remote item stream disconnected",
          codexErrorInfo: "other",
          additionalDetails: null,
        };
        const { harness, thread } = yield* openCodexHarness({
          scenario: `unfinished-${itemType}-${outcome}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                const mk = (id: string) => ({
                  type: itemType,
                  id,
                  ...(itemType === "webSearch" ? { query: "T3 Code", action: null } : {}),
                });
                yield* controller.emitItem({
                  phase: "started",
                  threadId,
                  turnId,
                  atMs: 1_782_622_441_000,
                  item: mk("completed-item"),
                });
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  atMs: 1_782_622_442_000,
                  item: mk("completed-item"),
                });
                yield* controller.emitItem({
                  phase: "started",
                  threadId,
                  turnId,
                  atMs: 1_782_622_443_000,
                  item: mk("unfinished-item"),
                });
                if (outcome !== "Stop") {
                  yield* controller.completeTurn({
                    threadId,
                    turnId,
                    status: outcome,
                    error: outcome === "failed" ? error : null,
                  });
                }
              }),
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "turn/interrupt"
                ? Effect.fail(codexRpcError(method, -32_000, "Interrupt failed"))
                : fallback(),
          },
        });
        yield* TestClock.setTime(1_782_622_445_000);
        const turn = yield* thread.startTurn("Continue.");
        if (outcome === "Stop") {
          yield* harness.awaitEventOf(
            "turn_item.updated",
            (event) =>
              event.turnItem.nativeItemRef?.nativeId === "unfinished-item" &&
              event.turnItem.status === "running",
          );
          const stopExit = yield* turn.interrupt().pipe(Effect.exit);
          assert.equal(stopExit._tag, "Failure");
        }
        const terminal = yield* turn.awaitTerminal();
        const kind = itemType === "webSearch" ? "web_search" : "compaction";
        const items = harness
          .eventsOf("turn_item.updated")
          .flatMap((event) => (event.turnItem.type === kind ? [event.turnItem] : []));
        const completed = items.filter((item) => item.nativeItemRef?.nativeId === "completed-item");
        const unfinished = items.filter(
          (item) => item.nativeItemRef?.nativeId === "unfinished-item",
        );
        const expectedStatus =
          outcome === "completed" ? "cancelled" : outcome === "failed" ? "failed" : "interrupted";
        assert.deepEqual(
          unfinished.map((item) => item.status),
          ["running", expectedStatus],
        );
        assert.deepEqual(
          completed.map((item) => item.status),
          ["running", "completed"],
        );
        assert.equal(terminal.status, outcome === "Stop" ? "interrupted" : outcome);
        if (outcome === "failed" && terminal.status === "failed") {
          assert.equal(terminal.failure.message, error.message);
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { hook: "stopped" as const, status: "interrupted" as const, expected: true },
    { hook: "stopped" as const, status: "completed" as const, expected: true },
    { hook: "wrong-turn" as const, status: "interrupted" as const, expected: false },
    { hook: "stopped" as const, status: "failed" as const, expected: false },
  ])("correlates $hook hook output with a $status turn only", ({ hook, status, expected }) =>
    Effect.gen(function* () {
      const stopReason = "Save a current task checkpoint before compaction.";
      let firstTurnId = "";
      const { harness, thread } = yield* openCodexHarness({
        scenario: `hook-stop-${hook}-${status}`,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              const isFirst = firstTurnId.length === 0;
              if (isFirst) firstTurnId = turnId;
              yield* controller.emitNotification("hook/completed", {
                threadId,
                turnId: hook === "wrong-turn" ? "other-turn" : firstTurnId,
                run: {
                  id: "checkpoint-hook",
                  eventName: "preCompact",
                  source: "project",
                  sourcePath: "/workspace/.codex/hooks.json",
                  scope: "turn",
                  executionMode: "sync",
                  handlerType: "command",
                  displayOrder: 1,
                  startedAt: 1_782_622_440,
                  status: "stopped",
                  entries: [
                    { kind: "warning", text: "Unrelated hook diagnostic" },
                    { kind: "stop", text: stopReason },
                  ],
                },
              });
              yield* controller.completeTurn({
                threadId,
                turnId,
                status: isFirst ? status : "interrupted",
              });
            }),
        },
      });
      yield* thread.turn("work");
      yield* thread.turn("work");
      assert.deepEqual(
        harness.terminals().map((event) => ({
          status: event.status,
          reason: event.status === "failed" ? undefined : event.reason,
        })),
        [
          { status, reason: expected ? `preCompact hook (project): ${stopReason}` : undefined },
          { status: "interrupted", reason: undefined },
        ],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #51192 a UserPromptSubmit hook's systemMessage warning never reached the chat
  it.effect("shows a completed hook's warning as a system notice", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-hook-warning",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitNotification("hook/completed", {
                threadId,
                turnId,
                run: {
                  id: "user-prompt-submit:0:/workspace/.codex/hooks.json",
                  eventName: "userPromptSubmit",
                  handlerType: "command",
                  executionMode: "sync",
                  scope: "turn",
                  sourcePath: "/workspace/.codex/hooks.json",
                  source: "project",
                  displayOrder: 0,
                  status: "completed",
                  statusMessage: null,
                  startedAt: 1_782_622_440,
                  completedAt: 1_782_622_440,
                  durationMs: 16,
                  entries: [{ kind: "warning", text: "Test hook warning" }],
                },
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("work");
      const notices = harness
        .turnItems()
        .flatMap((item) =>
          item.type === "system_notice" ? [`${item.title}\n${item.message}`] : [],
        );
      assert.isTrue(notices.some((notice) => notice.includes("Test hook warning")));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #55308 a hook warning's terminal colour codes reached the work row label verbatim
  it.effect("strips terminal escapes from a completed hook's warning", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-hook-warning-ansi",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitNotification("hook/completed", {
                threadId,
                turnId,
                run: {
                  id: "stop:0:/home/me/.codex/hooks.json",
                  eventName: "stop",
                  handlerType: "command",
                  executionMode: "sync",
                  scope: "turn",
                  sourcePath: "/home/me/.codex/hooks.json",
                  source: "user",
                  displayOrder: 0,
                  status: "completed",
                  statusMessage: null,
                  startedAt: 1_782_622_440,
                  completedAt: 1_782_622_440,
                  durationMs: 16,
                  entries: [
                    {
                      kind: "warning",
                      text: "\u001b[1m\u001b[38;2;166;227;161m[catellect]\u001b[0m \u001b[1mmain*\u001b[0m +25 -1 ?3",
                    },
                  ],
                },
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("work");
      const messages = harness
        .turnItems()
        .flatMap((item) => (item.type === "system_notice" ? [item.message] : []));
      assert.include(messages, "[catellect] main* +25 -1 ?3");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  const audioBudget = 50 * 1024 * 1024;
  const mp3 = Buffer.alloc(417);
  mp3.writeUInt32BE(0xfffb9000);
  const webp = Buffer.from("RIFF\x26\0\0\0WEBP".padEnd(46, "\0"));
  const box = (type: string, data = "") =>
    "\0\0\0" + String.fromCharCode(8 + data.length) + type + data;
  const track = (type: string) => box("trak", box("mdia", box("hdlr", "\0".repeat(8) + type)));
  const m4a = (tracks: string) =>
    Buffer.from(box("ftyp", "isom\0\0\0\0") + box("mdat") + box("moov", tracks));

  it.effect.each([
    // The largest PCM16 WAV whose data URL fits Codex's 52,428,800 characters, and the next one.
    { name: "mislabeled.wav", bytes: webp, wavSize: 39_321_582, native: 1, noAudio: false },
    { name: "url-limit.wav", bytes: webp, wavSize: 39_321_584, native: 0, noAudio: false },
    { name: "over-budget.mp3", bytes: mp3, wavSize: audioBudget, native: 0, noAudio: false },
    { name: "music.MP3", bytes: mp3, wavSize: 46, native: 0, noAudio: true },
    {
      name: "video.m4a",
      bytes: m4a(track("soun") + track("vide")),
      wavSize: 46,
      native: 1,
      noAudio: false,
    },
    {
      name: "chapters.m4a",
      bytes: m4a(track("soun") + track("text")),
      wavSize: 46,
      native: 2,
      noAudio: false,
    },
  ])(
    "sends $native native audio items for a WAV and $name",
    ({ name, bytes, wavSize, native, noAudio }) =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const attachmentsDir = yield* fs.makeTempDirectoryScoped();
        const wav = {
          type: "file",
          id: "voice",
          name: "note.WAV",
          mimeType: "application/octet-stream",
          sizeBytes: wavSize,
        } as const;
        const file = { ...wav, id: "other", name, sizeBytes: bytes.length };
        const wavPath = resolveAttachmentPath({ attachmentsDir, attachment: wav })!;
        const otherPath = resolveAttachmentPath({ attachmentsDir, attachment: file })!;
        // 24 kHz PCM16 decodes to its size on disk, so only the file size limits apply.
        const header = Buffer.from(
          "524946460000000057415645666d74201000000001000100c05d000080bb0000020010006461746100000000",
          "hex",
        );
        header.writeUInt32LE(wavSize - 8, 4);
        header.writeUInt32LE(wavSize - 44, 40);
        yield* fs.writeFile(wavPath, header);
        yield* fs.truncate(wavPath, wavSize);
        yield* fs.writeFile(otherPath, bytes);
        const { thread, controller } = yield* openCodexHarness({
          scenario: `codex-wav-${name}`,
          attachmentsDir,
          models: Effect.succeed([
            {
              slug: CODEX_TEST_MODEL_SELECTION.model,
              name: "Test model",
              isCustom: false,
              capabilities: null,
              supportsAudioInput: noAudio ? undefined : true,
            },
          ]),
        });
        yield* thread.turn("", { attachments: [wav, file] });
        const turnStart = controller.requests().find((request) => request.method === "turn/start")
          ?.params as {
          readonly input?: ReadonlyArray<{ readonly type?: string; readonly path?: string }>;
        };
        const audioItems = (turnStart?.input ?? []).filter((item) => item.type === "localAudio");
        assert.deepEqual(
          audioItems.map((item) => item.path),
          [wavPath, otherPath].slice(0, native),
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("checks 64-bit ISO box sizes in M4A audio files", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const dir = yield* fs.makeTempDirectoryScoped();
      const box64 = (type: string, data: string | Buffer = "", largeSize?: bigint) => {
        const payload = Buffer.isBuffer(data) ? data : Buffer.from(data, "latin1");
        const header = Buffer.alloc(16);
        header.writeUInt32BE(1, 0);
        header.write(type, 4, 4, "latin1");
        header.writeBigUInt64BE(largeSize ?? BigInt(16 + payload.length), 8);
        return Buffer.concat([header, payload]);
      };
      const check = (bytes: Buffer) =>
        fs.writeFile(`${dir}/sample.m4a`, bytes).pipe(
          Effect.andThen(fs.open(`${dir}/sample.m4a`)),
          Effect.flatMap((file) => isCodexAudio(file, ".m4a", bytes.length)),
          Effect.scoped,
        );
      const ftyp = Buffer.from(box("ftyp", "isom\0\0\0\0"), "latin1");
      const audioMoov = Buffer.from(box("moov", track("soun")), "latin1");
      const videoMoov = Buffer.from(box("moov", track("soun") + track("vide")), "latin1");
      const hdlr64 = box64("hdlr", "\0".repeat(8) + "soun");
      const moov64 = box64("moov", box64("trak", box64("mdia", hdlr64)));
      assert.isTrue(yield* check(Buffer.concat([ftyp, box64("mdat", "abc"), audioMoov])));
      assert.isTrue(yield* check(Buffer.concat([ftyp, box64("mdat"), moov64])));
      assert.isFalse(yield* check(Buffer.concat([ftyp, box64("mdat", "abc"), videoMoov])));
      assert.isFalse(
        yield* check(Buffer.concat([ftyp, box64("mdat", "", 0x100000010n), audioMoov])),
      );
      assert.isFalse(yield* check(Buffer.concat([ftyp, box64("mdat").subarray(0, 12)])));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("accepts a trailing size-0 moov box in M4A audio files", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const dir = yield* fs.makeTempDirectoryScoped();
      // ISO BMFF size 0: the box runs to the end of the file.
      const box0 = (type: string, data = "") => "\0\0\0\0" + type + data;
      const check = (data: string) =>
        fs.writeFile(`${dir}/sample.m4a`, Buffer.from(data, "latin1")).pipe(
          Effect.andThen(fs.open(`${dir}/sample.m4a`)),
          Effect.flatMap((file) => isCodexAudio(file, ".m4a", data.length)),
          Effect.scoped,
        );
      const head = box("ftyp", "isom\0\0\0\0") + box("mdat", "abc");
      assert.isTrue(yield* check(head + box0("moov", track("soun"))));
      assert.isFalse(yield* check(head + box0("moov", track("soun") + track("vide"))));
      assert.isFalse(yield* check(head + box0("moov", box0("trak", track("soun")))));
      assert.isFalse(
        yield* check(
          box("ftyp", "isom\0\0\0\0") + box0("mdat", "abc") + box("moov", track("soun")),
        ),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #60027 five 16 kHz recordings fit in 50 MiB on disk but not Codex's decoded budget
  it.effect.each(["wav", "mp3"])("skips over-budget native audio (%s)", (format) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const attachmentsDir = yield* fs.makeTempDirectoryScoped();
      const dataBytes = 288 * 16_000 * 2;
      // 12,000 silent MPEG-1 Layer III frames at 48 kHz, 128 kbps, 1,152 samples each.
      const frame = Buffer.alloc(384);
      frame.writeUInt32BE(0xfffb94c0);
      const mp3 = Buffer.alloc(12_000 * frame.length, frame);
      const clips = Array.from({ length: 5 }, (_, index) => ({
        type: "file" as const,
        id: `voice-${index}`,
        name: `voice-${index}.${format}`,
        mimeType: format === "wav" ? "audio/wav" : "audio/mpeg",
        sizeBytes: format === "wav" ? dataBytes + 44 : mp3.length,
      }));
      const header = Buffer.from(
        "524946460000000057415645666d74201000000001000100803e0000007d0000020010006461746100000000",
        "hex",
      );
      header.writeUInt32LE(dataBytes + 36, 4);
      header.writeUInt32LE(dataBytes, 40);
      for (const clip of clips) {
        const path = resolveAttachmentPath({ attachmentsDir, attachment: clip })!;
        if (format === "mp3") {
          yield* fs.writeFile(path, mp3);
        } else {
          yield* fs.writeFile(path, header);
          yield* fs.truncate(path, dataBytes + 44);
        }
      }
      const { thread, controller } = yield* openCodexHarness({
        scenario: `codex-${format}-decoded-budget`,
        attachmentsDir,
        models: Effect.succeed([
          {
            slug: CODEX_TEST_MODEL_SELECTION.model,
            name: "Test model",
            isCustom: false,
            capabilities: null,
            supportsAudioInput: true,
          },
        ]),
      });
      yield* thread.turn("", { attachments: clips });
      const turnStart = controller.requests().find((request) => request.method === "turn/start")
        ?.params as { readonly input?: ReadonlyArray<{ readonly type?: string }> };
      assert.deepEqual(
        (turnStart?.input ?? []).filter((item) => item.type === "localAudio"),
        [],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #61812 Codex limits each audio data URL to 50 MiB of base64, not of file bytes
  it.effect("keeps a WAV whose base64 data URL exceeds 50 MiB out of native audio", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const attachmentsDir = yield* fs.makeTempDirectoryScoped();
      // 20:29 of 16 kHz mono PCM16: 39,328,342 bytes, a 52,437,814-character data URL.
      const dataBytes = 19_664_149 * 2;
      const clip = {
        type: "file" as const,
        id: "voice-long",
        name: "voice-long.wav",
        mimeType: "audio/wav",
        sizeBytes: dataBytes + 44,
      };
      const header = Buffer.from(
        "524946460000000057415645666d74201000000001000100803e0000007d0000020010006461746100000000",
        "hex",
      );
      header.writeUInt32LE(dataBytes + 36, 4);
      header.writeUInt32LE(dataBytes, 40);
      const path = resolveAttachmentPath({ attachmentsDir, attachment: clip })!;
      yield* fs.writeFile(path, header);
      yield* fs.truncate(path, dataBytes + 44);
      const { thread, controller } = yield* openCodexHarness({
        scenario: "codex-wav-data-url-limit",
        attachmentsDir,
        models: Effect.succeed([
          {
            slug: CODEX_TEST_MODEL_SELECTION.model,
            name: "Test model",
            isCustom: false,
            capabilities: null,
            supportsAudioInput: true,
          },
        ]),
      });
      yield* thread.turn("", { attachments: [clip] });
      const turnStart = controller.requests().find((request) => request.method === "turn/start")
        ?.params as { readonly input?: ReadonlyArray<{ readonly type?: string }> };
      assert.deepEqual(
        (turnStart?.input ?? []).filter((item) => item.type === "localAudio"),
        [],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #60027 chunks before the audio data must not count toward the decoded budget
  it.effect("sends a batch just under Codex's decoded audio budget as native audio", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const attachmentsDir = yield* fs.makeTempDirectoryScoped();
      // Five clips decode to 67,108,800 bytes, 64 under the budget.
      const dataBytes = 4_473_920 * 2;
      const junkBytes = 512 * 1024;
      const fmt = Buffer.from("666d74201000000001000100803e0000007d000002001000", "hex");
      const junk = Buffer.alloc(8);
      junk.write("JUNK", 0, "latin1");
      junk.writeUInt32LE(junkBytes, 4);
      const data = Buffer.from("6461746100000000", "hex");
      data.writeUInt32LE(dataBytes, 4);
      const riff = Buffer.from("524946460000000057415645", "hex");
      const sizeBytes =
        riff.length + fmt.length + junk.length + junkBytes + data.length + dataBytes;
      riff.writeUInt32LE(sizeBytes - 8, 4);
      const clips = Array.from({ length: 5 }, (_, index) => ({
        type: "file" as const,
        id: `voice-${index}`,
        name: `voice-${index}.wav`,
        mimeType: "audio/wav",
        sizeBytes,
      }));
      const paths = clips.map((clip) =>
        resolveAttachmentPath({ attachmentsDir, attachment: clip })!,
      );
      for (const path of paths) {
        yield* fs.writeFile(path, Buffer.concat([riff, fmt, junk, Buffer.alloc(junkBytes), data]));
        yield* fs.truncate(path, sizeBytes);
      }
      const { thread, controller } = yield* openCodexHarness({
        scenario: "codex-wav-under-decoded-budget",
        attachmentsDir,
        models: Effect.succeed([
          {
            slug: CODEX_TEST_MODEL_SELECTION.model,
            name: "Test model",
            isCustom: false,
            capabilities: null,
            supportsAudioInput: true,
          },
        ]),
      });
      yield* thread.turn("", { attachments: clips });
      const turnStart = controller.requests().find((request) => request.method === "turn/start")
        ?.params as {
        readonly input?: ReadonlyArray<{ readonly type?: string; readonly path?: string }>;
      };
      assert.deepEqual(
        (turnStart?.input ?? [])
          .filter((item) => item.type === "localAudio")
          .map((item) => item.path),
        paths,
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #45895 with no effort selected, Codex fell back to config.toml's effort (`none`)
  it.effect(
    "runs an unselected effort at the catalog default and enables background compaction",
    () =>
      Effect.gen(function* () {
        const { thread, controller } = yield* openCodexHarness({
          scenario: "codex-catalog-default-effort",
          models: Effect.succeed<ReadonlyArray<ServerProviderModel>>([
            {
              slug: CODEX_TEST_MODEL_SELECTION.model,
              name: CODEX_TEST_MODEL_SELECTION.model,
              isCustom: false,
              capabilities: {
                optionDescriptors: [
                  {
                    id: "reasoningEffort",
                    label: "Reasoning",
                    type: "select",
                    options: [
                      { id: "low", label: "Low" },
                      { id: "medium", label: "Medium", isDefault: true },
                      { id: "high", label: "High" },
                    ],
                    currentValue: "medium",
                  },
                ],
              },
            },
          ]),
        });
        const threadStart = controller.requests().find((r) => r.method === "thread/start")
          ?.params as {
          readonly config?: Record<string, unknown>;
        };
        assert.equal(threadStart.config?.["model_reasoning_effort"], "medium");
        // Fork: CODEX_THREAD_CONFIG turns native background compaction off rather than omitting it.
        assert.equal(threadStart.config?.["features.async_compaction"], false);
        yield* thread.turn("work");
        const turnStart = controller.requests().find((r) => r.method === "turn/start")?.params as {
          readonly effort?: string;
          readonly collaborationMode?: {
            readonly settings?: { readonly reasoning_effort?: string };
          };
        };
        assert.equal(turnStart.effort, "medium");
        assert.equal(turnStart.collaborationMode?.settings?.reasoning_effort, "medium");

        const compacting = yield* openCodexHarness({
          scenario: "codex-bg-compaction-flag",
          backgroundCompaction: Effect.succeed(true),
        });
        const compactingStart = compacting.controller
          .requests()
          .find((r) => r.method === "thread/start")?.params as {
          readonly config?: Record<string, unknown>;
        };
        assert.deepEqual(compactingStart.config?.["features.async_compaction"], {
          enabled: true,
          model_async_compact_threshold_percent: 85,
        });
        assert.equal(compactingStart.config?.["suppress_unstable_features_warning"], true);

        // Codex before 0.163.0 fails to load a thread whose feature is a table.
        const older = yield* openCodexHarness({
          scenario: "codex-bg-compaction-flag-older",
          backgroundCompaction: Effect.succeed(true),
          client: { userAgent: "T3 Code/0.163.0-alpha.1" },
        });
        const olderStart = older.controller.requests().find((r) => r.method === "thread/start")
          ?.params as {
          readonly config?: Record<string, unknown>;
        };
        assert.equal(olderStart.config?.["features.async_compaction"], true);
        // Codex before 0.164.0 does not know this feature and can refuse the thread over it.
        assert.notProperty(olderStart.config, "features.mcp_tool_list_changed");

        // A user's own compact limit can sit below 85%, where Codex would never start in the background.
        const limited = yield* openCodexHarness({
          scenario: "codex-bg-compaction-flag-limited",
          backgroundCompaction: Effect.succeed(true),
          client: {
            onRequest: (method, _params, _controller, defaultHandle) =>
              method === "config/read"
                ? Effect.succeed({
                    config: { model_auto_compact_token_limit: 200_000 },
                    origins: {},
                  })
                : defaultHandle(),
          },
        });
        const limitedStart = limited.controller.requests().find((r) => r.method === "thread/start")
          ?.params as {
          readonly config?: Record<string, unknown>;
        };
        assert.equal(limitedStart.config?.["features.async_compaction"], true);

        // A failed config read cannot rule that limit out.
        const unread = yield* openCodexHarness({
          scenario: "codex-bg-compaction-flag-unread",
          backgroundCompaction: Effect.succeed(true),
          client: {
            onRequest: (method, _params, _controller, defaultHandle) =>
              method === "config/read"
                ? Effect.fail(codexRpcError(method, -32001, "Server overloaded"))
                : defaultHandle(),
          },
        });
        const unreadStart = unread.controller.requests().find((r) => r.method === "thread/start")
          ?.params as {
          readonly config?: Record<string, unknown>;
        };
        assert.equal(unreadStart.config?.["features.async_compaction"], true);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("resumes a provider thread without requesting history and reports startup phases", () =>
    Effect.gen(function* () {
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: "codex-resume-metadata",
        client: {
          onRequest: (method, params, _ctrl, fallback) =>
            method === "thread/resume"
              ? Effect.succeed({
                  thread: {
                    id: (params as { readonly threadId: string }).threadId,
                    updatedAt: 1_782_622_450,
                  },
                })
              : fallback(),
        },
      });
      const resumed = yield* thread.resume();
      yield* harness.session.resumeThread({
        providerThread: { ...thread.currentProviderThread(), appThreadId: null },
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
      });
      const explicitThreadId = ThreadId.make("thread-resume-explicit");
      yield* harness.session.resumeThread({
        threadId: explicitThreadId,
        providerThread: thread.currentProviderThread(),
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
      });
      assert.equal(resumed.nativeThreadRef?.nativeId, nativeThreadId());
      assert.equal(resumed.status, "idle");
      assert.equal(DateTime.toEpochMillis(resumed.updatedAt), 1_782_622_450_000);
      const resumeRequests = controller.requests().filter((r) => r.method === "thread/resume");
      assert.deepEqual(
        resumeRequests.map((r) => threadEnvOf(r.params)),
        [thread.threadId, undefined, explicitThreadId],
      );
      assert.isTrue(
        resumeRequests.every((r) => (r.params as { readonly excludeTurns?: boolean }).excludeTurns),
      );
      yield* harness.awaitEventOf(
        "provider_session.updated",
        () => harness.eventsOf("provider_session.updated").length >= 4,
      );
      const phases = harness
        .eventsOf("provider_session.updated")
        .map((event) =>
          event.providerSession.startupPhase === undefined
            ? null
            : `${event.providerSession.startupPhase} for ${event.providerSession.startupPhaseThreadId}`,
        );
      assert.deepEqual(phases, [
        `resume for ${thread.threadId}`,
        null,
        `resume for ${explicitThreadId}`,
        null,
      ]);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: a thread loaded without its effort ignored a higher turn/start effort
  it.effect("resumes and forks a thread at the selected reasoning effort", () =>
    Effect.gen(function* () {
      const { thread, controller } = yield* openCodexHarness({ scenario: "codex-load-effort" });
      const modelSelection = {
        ...CODEX_TEST_MODEL_SELECTION,
        options: [{ id: "reasoningEffort", value: "high" }],
      } satisfies ModelSelection;
      yield* thread.resume({ modelSelection });
      const firstTurn = makeSourceTurn({
        id: "provider-turn-first",
        ordinal: 1,
        nativeId: "native-turn-first",
        providerThreadId: thread.currentProviderThread().id,
        now: yield* DateTime.now,
      });
      yield* thread.fork({
        sourceProviderTurns: [firstTurn],
        providerTurnId: firstTurn.id,
        targetThreadId: ThreadId.make("thread-effort-fork"),
        modelSelection,
      });
      for (const method of ["thread/resume", "thread/fork"] as const) {
        const req = controller.requests().find((r) => r.method === method)?.params as {
          readonly config?: Record<string, unknown>;
        };
        assert.equal(req?.config?.["model_reasoning_effort"], "high");
      }
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #15389 archived native Codex sessions resume via thread/unarchive
  it.effect.each([
    {
      name: "recovers archived-session errors",
      resumeError: "session saved is archived",
      failAt: "none" as const,
    },
    {
      name: "preserves missing-thread errors",
      resumeError: "thread not found",
      failAt: "resume" as const,
    },
    {
      name: "propagates unarchive missing-thread errors",
      resumeError: "session saved is archived",
      failAt: "unarchive" as const,
    },
    {
      name: "does not retry archived errors twice",
      resumeError: "session saved is archived",
      failAt: "retry" as const,
    },
    {
      // regression: #56610 the unarchive succeeded, so the thread must be archived again
      name: "archives again after an unarchived thread fails to resume",
      resumeError: "session saved is archived",
      retryError: "failed to load rollout",
      failAt: "retry" as const,
    },
  ])("$name", ({ resumeError, retryError, failAt }) =>
    Effect.gen(function* () {
      let resumeAttempts = 0;
      const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
        scenario: `archived-resume-${failAt}`,
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            if (method === "thread/resume") {
              resumeAttempts += 1;
              if (resumeAttempts === 1 || failAt === "retry") {
                return Effect.fail(
                  codexRpcError(
                    method,
                    -32600,
                    resumeAttempts === 1 ? resumeError : (retryError ?? resumeError),
                  ),
                );
              }
              return Effect.succeed({
                thread: {
                  id: (params as { readonly threadId: string }).threadId,
                  updatedAt: 1_782_622_450,
                  turns: [],
                },
              });
            }
            if (method === "thread/unarchive" && failAt === "unarchive") {
              return Effect.fail(codexRpcError(method, -32600, "thread not found"));
            }
            return fallback();
          },
        },
      });
      const archive = harness.session.unloadThread!({
        providerThread: thread.currentProviderThread(),
        archive: true,
      });
      if (failAt === "retry") yield* archive;
      if (failAt !== "none") {
        const error = yield* Effect.flip(thread.resume());
        assert.equal(error._tag, "ProviderAdapterResumeThreadError");
        assert.nestedPropertyVal(
          error,
          "cause.method",
          failAt === "unarchive" ? "thread/unarchive" : "thread/resume",
        );
        assert.equal(
          controller.requests().filter((r) => r.method === "thread/unarchive").length,
          failAt === "resume" ? 0 : 1,
        );
        if (failAt === "retry") {
          yield* archive;
          assert.equal(
            controller.requests().filter((r) => r.method === "thread/archive").length,
            2,
          );
        }
        return;
      }
      const resumed = yield* thread.resume();
      assert.equal(resumed.nativeThreadRef?.nativeId, nativeThreadId());
      assert.equal(DateTime.toEpochMillis(resumed.updatedAt), 1_782_622_450_000);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #56610 every parent idle pass re-archived finished delegated children
  it.effect("archives a finished thread once across repeated archive unloads", () =>
    Effect.gen(function* () {
      const archived = new Set<string>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "codex-archive-once",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            if (method === "thread/archive") {
              const threadId = (params as { readonly threadId: string }).threadId;
              if (archived.has(threadId)) {
                return Effect.fail(
                  codexRpcError(method, -32600, `no rollout found for thread id ${threadId}`),
                );
              }
              archived.add(threadId);
              return Effect.succeed({});
            }
            return fallback();
          },
        },
      });
      yield* thread.turn("Finish.");
      const unload = harness.session.unloadThread!({
        providerThread: thread.currentProviderThread(),
        archive: true,
      });
      yield* unload;
      yield* unload;
      yield* unload;
      assert.equal(controller.requests().filter((r) => r.method === "thread/archive").length, 1);
      assert.isFalse(controller.requests().some((r) => r.method === "thread/list"));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["archived", "active", "unrelated", "unsupported"] as const)(
    "checks a previous session's archive before unloading a child (%s)",
    (state) =>
      Effect.gen(function* () {
        const previous = yield* openCodexHarness({ scenario: "codex-previous-session" });
        const providerThread = previous.thread.currentProviderThread();
        const id = previous.nativeThreadId();
        const { harness, controller } = yield* openCodexHarness({
          scenario: "codex-restarted-session",
          ensureThread: false,
          client: {
            onRequest: (method, params, _ctrl, fallback) => {
              if (method === "thread/list") {
                assert.deepInclude(params, { archived: true, includedThreadIds: [id], limit: 1 });
                if (state === "unsupported") {
                  return Effect.fail(codexRpcError(method, -32602, "unknown parameter"));
                }
                return Effect.succeed({
                  data: state === "active" ? [] : [{ id: state === "archived" ? id : "other" }],
                });
              }
              if (method === "thread/archive") return Effect.succeed({});
              return fallback();
            },
          },
        });
        const archive = harness.session.unloadThread!({ providerThread, archive: true });
        yield* archive;
        yield* archive;
        assert.isTrue(harness.session.isThreadArchived!(providerThread));
        const requests = controller.requests().map((request) => request.method);
        assert.equal(requests.filter((method) => method === "thread/list").length, 1);
        assert.equal(
          requests.filter((method) => method === "thread/archive").length,
          state === "archived" ? 0 : 1,
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #56610 a rollout archived before this session opened is refused once, not per pass
  it.effect("stops archiving a thread whose rollout Codex no longer finds", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "codex-archive-rollout-gone",
        client: {
          onRequest: (method, params, _ctrl, fallback) =>
            method === "thread/archive"
              ? Effect.fail(
                  codexRpcError(
                    method,
                    -32600,
                    `no rollout found for thread id ${(params as { readonly threadId: string }).threadId}`,
                  ),
                )
              : fallback(),
        },
      });
      yield* thread.turn("Finish.");
      const providerThread = thread.currentProviderThread();
      const archive = harness.session.unloadThread!({ providerThread, archive: true });
      assert.isTrue(Exit.isFailure(yield* Effect.exit(archive)));
      assert.isTrue(harness.session.isThreadArchived!(providerThread));
      yield* archive;
      assert.equal(controller.requests().filter((r) => r.method === "thread/archive").length, 1);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #56610 a fork that unarchives its source must not leave it recorded as archived
  it.effect("archives a thread again after a fork unarchived it", () =>
    Effect.gen(function* () {
      const archived = new Set<string>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "codex-rearchive-after-fork",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            const threadId = (params as { readonly threadId?: string })?.threadId ?? "";
            if (method === "thread/archive") {
              if (archived.has(threadId)) {
                return Effect.fail(
                  codexRpcError(method, -32600, `no rollout found for thread id ${threadId}`),
                );
              }
              archived.add(threadId);
              return Effect.succeed({});
            }
            if (method === "thread/unarchive") archived.delete(threadId);
            if (method === "thread/fork" && archived.has(threadId)) {
              return Effect.fail(codexRpcError(method, -32600, `session ${threadId} is archived`));
            }
            if (method === "thread/turns/list") {
              return Effect.succeed({
                data: [{ id: "native-turn-first", items: [], status: "completed", error: null }],
                nextCursor: null,
              });
            }
            return fallback();
          },
        },
      });
      yield* thread.turn("Finish.");
      const providerThread = thread.currentProviderThread();
      const archive = harness.session.unloadThread!({ providerThread, archive: true });
      const archiveRequests = () =>
        controller.requests().filter((r) => r.method === "thread/archive").length;
      yield* archive;
      assert.isTrue(harness.session.isThreadArchived!(providerThread));

      const firstTurn = makeSourceTurn({
        id: "provider-turn-first",
        ordinal: 1,
        nativeId: "native-turn-first",
        providerThreadId: providerThread.id,
        now: yield* DateTime.now,
      });
      yield* thread.fork({
        sourceProviderTurns: [firstTurn],
        providerTurnId: firstTurn.id,
        targetThreadId: ThreadId.make("thread-rearchive-fork-target"),
      });
      assert.isFalse(harness.session.isThreadArchived!(providerThread));
      yield* archive;
      yield* archive;
      assert.equal(archiveRequests(), 2);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #33747 Codex refuses thread/resume until an unsubscribed thread finishes closing
  it.effect("waits for thread/closed after a closing error on resume", () =>
    Effect.gen(function* () {
      let resumeAttempts = 0;
      const { harness, thread, nativeThreadId } = yield* openCodexHarness({
        scenario: "closing-thread-resume",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "thread/unsubscribe") {
              return Effect.succeed({ status: "unsubscribed" });
            }
            if (method === "thread/resume") {
              resumeAttempts += 1;
              const threadId = (params as { readonly threadId: string }).threadId;
              if (resumeAttempts === 1) {
                return ctrl
                  .schedule(ctrl.emitNotification("thread/closed", { threadId }))
                  .pipe(
                    Effect.andThen(
                      Effect.fail(
                        codexRpcError(
                          method,
                          -32600,
                          `thread ${threadId} is closing; retry thread/resume after the thread is closed`,
                        ),
                      ),
                    ),
                  );
              }
              return Effect.succeed({ thread: { id: threadId, updatedAt: 1_782_622_450 } });
            }
            return fallback();
          },
        },
      });
      yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
      const resumed = yield* thread.resume();
      assert.equal(resumed.nativeThreadRef?.nativeId, nativeThreadId());
      assert.equal(resumeAttempts, 2);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #60618 one thread's slow resume held every other thread's rename and turn/start
  it.effect("sends renames made during another thread's resume once it ends", () =>
    Effect.gen(function* () {
      const resumeSent = yield* Deferred.make<void>();
      const releaseResume = yield* Deferred.make<void>();
      const renameSent = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "rename-during-slow-resume",
        client: {
          onRequest: (method, _params, _ctrl, fallback) => {
            if (method === "thread/resume") {
              return Deferred.succeed(resumeSent, undefined).pipe(
                Effect.andThen(Deferred.await(releaseResume)),
                Effect.andThen(fallback()),
              );
            }
            if (method === "thread/name/set") {
              return Deferred.succeed(renameSent, undefined).pipe(Effect.andThen(fallback()));
            }
            return fallback();
          },
        },
      });
      const other = yield* harness.ensureThread({ threadId: ThreadId.make("thread-other") });
      const renames = () =>
        controller
          .requests()
          .filter((request) => request.method === "thread/name/set")
          .map((request) => request.params);
      yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
      const resuming = yield* thread.resume().pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(resumeSent);

      const { terminal } = yield* other.turn("work");
      assert.equal(terminal.status, "completed");
      yield* other.applyTitle("New title");
      assert.deepEqual(renames(), []);

      yield* Deferred.succeed(releaseResume, undefined);
      yield* Fiber.join(resuming);
      yield* Deferred.await(renameSent);
      assert.deepEqual(renames(), [
        {
          threadId: other.currentProviderThread().nativeThreadRef?.nativeId,
          name: "New title",
        },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("reports a thread another Codex client is writing to as in use", () =>
    Effect.gen(function* () {
      const { thread, nativeThreadId } = yield* openCodexHarness({
        scenario: "codex-resume-active-writer",
        client: {
          onRequest: (method, params, _ctrl, fallback) =>
            method === "thread/resume"
              ? Effect.fail(
                  codexRpcError(
                    method,
                    -32600,
                    `thread ${(params as { readonly threadId: string }).threadId} already has an active writer`,
                  ),
                )
              : fallback(),
        },
      });
      const error = yield* Effect.flip(thread.resume());
      assert.equal(error._tag, "ProviderAdapterThreadInUseError");
      assert.include(error.message, "open in another Codex client");
      assert.nestedPropertyVal(
        error,
        "cause.errorMessage",
        `thread ${nativeThreadId()} already has an active writer`,
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter retries, failure classification, reasoning & media", () => {
  it.effect("gives each native capacity wait and the retries after it their own limit", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "codex-native-capacity-waits",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              const notices = [
                {
                  additionalDetails: "Selected model is at capacity. Please try a different model.",
                  wait: "11 minutes",
                },
                { additionalDetails: "Selected model is at capacity", wait: "6 minutes" },
                { additionalDetails: "The response stream disconnected.", wait: "1 minute" },
              ] as const;
              for (const [index, { additionalDetails, wait }] of notices.entries()) {
                yield* controller.emitError({
                  threadId,
                  turnId,
                  willRetry: true,
                  message: `Reconnecting... ${index + 1}/5`,
                  additionalDetails,
                  codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
                });
                yield* Effect.sleep(wait);
              }
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      const turn = yield* thread.startTurn("Continue.");
      yield* harness.awaitEventOf("turn_item.updated", (e) => e.turnItem.type === "error");
      yield* TestClock.adjust("18 minutes");
      assert.equal((yield* turn.awaitTerminal()).status, "completed");
      assert.isFalse(controller.requests().some((r) => r.method === "turn/interrupt"));
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("fails a silent capacity child once and wakes the idle parent", () =>
    Effect.gen(function* () {
      const { harness, thread, continuationRequests } = yield* openCodexHarness({
        scenario: "silent-child",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitSubagentStarted({
                parentThreadId: threadId,
                parentTurnId: turnId,
                childThreadId: "silent-child",
                childTurnId: "child-turn",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              yield* controller.emitError({
                threadId: "silent-child",
                turnId: "child-turn",
                willRetry: true,
                message: "Selected model is at capacity",
                codexErrorInfo: "serverOverloaded",
              });
            }),
        },
      });
      yield* thread.turn("Spawn child.");
      yield* TestClock.adjust("13 minutes");
      assert.isEmpty(continuationRequests);
      yield* TestClock.adjust("2 minutes");
      assert.equal(harness.subagents().at(-1)?.status, "failed");
      assert.lengthOf(continuationRequests, 1);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["recover", "stop-silent", "stop-backoff", "stop-replacement"] as const)(
    "keeps a silent capacity run open across empty continuations (%s)",
    (phase) =>
      Effect.gen(function* () {
        let count = 0;
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `silent-${phase}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                count++;
                if (count === 109) {
                  yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                  return;
                }
                if (count === 1)
                  yield* controller.emitAgentText({
                    threadId,
                    turnId,
                    text: "Progress before waiting.",
                  });
                yield* controller.emitError({
                  threadId,
                  turnId,
                  willRetry: true,
                  message: "Reconnecting... 1/5",
                  additionalDetails: "Selected model is at capacity",
                  codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
                });
              }),
            onTurnInterrupt: ({ threadId, turnId, controller }) =>
              controller.completeTurn({ threadId, turnId, status: "interrupted" }),
          },
        });
        const turn = yield* thread.startTurn("Continue.");
        const retry = yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) => e.turnItem.type === "error",
        );
        yield* TestClock.adjust("13 minutes");
        assert.equal(count, 1);
        if (phase !== "stop-silent") {
          yield* TestClock.adjust("1 minute");
          assert.isEmpty(harness.terminals());
          assert.lengthOf(
            controller.requests().filter((r) => r.method === "turn/interrupt"),
            1,
          );
        }
        if (phase === "recover") {
          // 108 silent waits of 14 minutes exceed the fork's ordinary 24-hour retry window.
          yield* TestClock.adjust("27 hours");
          assert.equal(count, 109);
          assert.equal(harness.assistantText(), "Progress before waiting.");
          assert.equal((yield* turn.awaitTerminal()).status, "completed");
        } else {
          if (phase === "stop-replacement") yield* TestClock.adjust("10 seconds");
          yield* turn.interrupt({ providerTurnId: retry.turnItem.providerTurnId! });
          assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
          yield* TestClock.adjust("16 minutes");
          assert.equal(count, phase === "stop-replacement" ? 2 : 1);
        }
        for (const start of controller
          .requests()
          .filter((r) => r.method === "turn/start")
          .slice(1)) {
          assert.deepEqual((start.params as { input: unknown }).input, []);
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("resolves retryable app-server errors on resumed provider activity", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-provider-api-retry",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitError({
                threadId,
                turnId,
                willRetry: true,
                message: "Reconnecting... 2/5",
                additionalDetails: "The response stream disconnected.",
                codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: 529 } },
              });
              yield* controller.emitError({
                threadId,
                turnId,
                willRetry: true,
                message: "Reconnecting... waiting for network",
                additionalDetails: "Connection failed: error sending request",
                codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
              });
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "cmd-after-retry",
                command: "pwd",
                status: "inProgress",
              });
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "cmd-after-retry",
                command: "pwd",
                status: "completed",
                aggregatedOutput: "/workspace\n",
                exitCode: 0,
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("Open github.com.");
      const retryItems = harness
        .eventsOf("turn_item.updated")
        .flatMap((event) =>
          event.turnItem.type === "error" && event.turnItem.retry !== undefined
            ? [event.turnItem]
            : [],
        );
      assert.lengthOf(retryItems, 3);
      assert.equal(retryItems[0]?.status, "running");
      assert.equal(
        retryItems[0]?.type === "error" ? retryItems[0].failure.code : undefined,
        "responseStreamDisconnected",
      );
      assert.deepEqual(retryItems[0]?.type === "error" ? retryItems[0].retry : undefined, {
        attempt: 2,
        maxAttempts: 5,
        retryDelayMs: null,
      });
      assert.equal(retryItems[2]?.id, retryItems[0]?.id);
      assert.equal(retryItems[2]?.status, "completed");
      assert.equal(retryItems[2]?.title, "Provider recovered");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("marks a command Auto-review denied as declined with the reviewer's reason", () =>
    Effect.gen(function* () {
      const command = "/bin/bash -lc 'rm -rf /tmp/unknown'";
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-auto-review-denied",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "command-denied",
                command,
                status: "inProgress",
              });
              yield* controller.emitNotification("item/autoApprovalReview/completed", {
                threadId,
                turnId,
                reviewId: "review-1",
                targetItemId: "command-denied",
                startedAtMs: 1_782_622_445_001,
                completedAtMs: 1_782_622_445_002,
                decisionSource: "agent",
                action: { type: "command", source: "unifiedExec", command, cwd: "/workspace" },
                review: {
                  status: "denied",
                  riskLevel: "high",
                  userAuthorization: "low",
                  rationale: "Deletes a directory of unknown contents.",
                },
              });
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "command-denied",
                command,
                status: "declined",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("Delete it.");
      const declined = harness.turnItems().findLast((item) => item.type === "command_execution");
      assert.equal(declined?.status, "cancelled");
      assert.equal(declined?.toolNonExecutionKind, "declined");
      assert.equal(
        declined?.type === "command_execution" ? declined.output : undefined,
        "Auto-review denied this command: Deletes a directory of unknown contents.",
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    {
      name: "message-reset",
      error: {
        message: "You’ve hit your usage limit. Try again at Nov 11th, 2033 3:37 PM.",
        codexErrorInfo: "usageLimitExceeded",
      },
      expectedClass: "usage_limit" as const,
      expectedResetAt: DateTime.formatIso(
        DateTime.makeZonedUnsafe(
          { year: 2033, month: 11, day: 11, hour: 15, minute: 38 },
          { timeZone: DateTime.zoneMakeLocal(), adjustForTimeZone: true },
        ),
      ),
    },
    {
      name: "chatgpt-sharing-prose",
      error: {
        message: CHATGPT_SHARING_LIMIT_MESSAGE,
        codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      },
      expectedClass: "usage_limit" as const,
      expectedCode: "subscription_sharing_usage_limit_exceeded",
      expectedMessage: "Usage settings",
    },
    {
      name: "invalid-encrypted-history",
      error: {
        message:
          '{"error":{"type":"invalid_request_error","code":"invalid_encrypted_content","message":"Encrypted content could not be decrypted."},"headers":{"x-codex-turn-state":"dummy-sensitive"},"status":400}',
        codexErrorInfo: "other",
      },
      expectedClass: "provider_error" as const,
      expectedCode: "invalid_encrypted_content",
      expectedMessage: "encrypted conversation history",
    },
  ])("classifies terminal Codex failure ($name)", (testCase) =>
    Effect.gen(function* () {
      const { thread } = yield* openCodexHarness({
        scenario: `classify-${testCase.name}`,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            controller.completeTurn({
              threadId,
              turnId,
              status: "failed",
              error: testCase.error,
            }),
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "account/rateLimits/read"
              ? Effect.fail(codexRpcError(method, -32600, "Not signed in."))
              : fallback(),
        },
      });
      const { terminal } = yield* thread.turn("Continue.");
      assert.equal(terminal.status, "failed");
      if (terminal.status !== "failed") return;
      assert.equal(terminal.failure.class, testCase.expectedClass);
      if (testCase.name === "disconnected-429") assert.isTrue(terminal.rateLimited);
      assert.notInclude(terminal.failure.message, "dummy-sensitive");
      assert.equal(terminal.threadDisposition, "reusable");
      if ("expectedCode" in testCase) assert.equal(terminal.failure.code, testCase.expectedCode);
      if ("expectedMessage" in testCase)
        assert.include(terminal.failure.message, testCase.expectedMessage);
      if ("expectedResetAt" in testCase)
        assert.equal(terminal.failure.resetAt, testCase.expectedResetAt);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #27773 first-request 429 & late/newer rate-limit snapshot backfill
  it.effect.each([
    "first-request-reset",
    "newer-reset-during-read",
    "late-reset",
    "expired-reset",
    "expired-late-reset",
    "reset-before-handling",
  ] as const)(
    "resolves a direct login's usage-limit resetAt from rate-limit snapshots (%s)",
    (mode) =>
      Effect.gen(function* () {
        const allowance = {
          limitId: "codex",
          primary: { usedPercent: 100, resetsAt: 2_000_100_000, windowDurationMins: 300 },
        };
        const allowanceResetAt = "2033-05-19T07:20:00.000Z";
        // The window of an earlier limit; Codex has sent nothing newer yet.
        const expired = {
          ...allowance,
          primary: {
            ...allowance.primary,
            resetsAt: mode === "reset-before-handling" ? 1_782_622_500 : 1_782_622_000,
          },
        };
        // The fake client ends its turns at 1_782_622_442.
        yield* TestClock.setTime(
          mode === "reset-before-handling" ? 1_782_622_560_000 : 1_782_622_442_000,
        );
        const readStarted = yield* Deferred.make<void>();
        const releaseRead = yield* Deferred.make<void>();
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: `rate-limit-snapshot-${mode}`,
          runtimePolicy: { planUsageOnly: true, codexAdmission: { nativeRoute: true, config: {} } },
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                if (mode.startsWith("expired") || mode === "reset-before-handling") {
                  yield* controller.emitNotification("account/rateLimits/updated", {
                    rateLimits: expired,
                  });
                }
                yield* controller.completeTurn({
                  threadId,
                  turnId,
                  status: "failed",
                  error: { message: "Usage limit reached", codexErrorInfo: "usageLimitExceeded" },
                });
              }),
            onRequest: (method, _params, _ctrl, fallback) => {
              if (method !== "account/rateLimits/read") return fallback();
              if (mode.endsWith("late-reset")) {
                return Effect.fail(codexRpcError(method, -32600, "Not signed in."));
              }
              const read = Effect.succeed({
                rateLimits: { limitId: "premium", primary: { usedPercent: 100 } },
                rateLimitsByLimitId: { codex: allowance },
              });
              return mode === "newer-reset-during-read"
                ? Deferred.succeed(readStarted, undefined).pipe(
                    Effect.andThen(Deferred.await(releaseRead)),
                    Effect.andThen(read),
                  )
                : read;
            },
          },
        });
        const turn = yield* thread.startTurn("Continue.");
        if (mode === "newer-reset-during-read") {
          yield* Deferred.await(readStarted);
          yield* controller.emitNotification("account/rateLimits/updated", {
            rateLimits: {
              ...allowance,
              primary: { ...allowance.primary, resetsAt: 2_000_200_000 },
            },
          });
          yield* Deferred.succeed(releaseRead, undefined);
        }
        const terminal = yield* turn.awaitTerminal();
        assert.equal(terminal.status, "failed");
        if (terminal.status !== "failed") return;
        assert.equal(terminal.failure.class, "usage_limit");
        assert.equal(
          terminal.failure.resetAt,
          {
            "first-request-reset": allowanceResetAt,
            "newer-reset-during-read": "2033-05-20T11:06:40.000Z",
            "late-reset": null,
            "expired-reset": allowanceResetAt,
            "expired-late-reset": null,
            "reset-before-handling": allowanceResetAt,
          }[mode],
        );
        assert.isTrue(terminal.failure.directLogin);
        if (mode === "expired-late-reset") {
          // A repeat of the old window must not fill the reset in, or the real one is ignored.
          yield* controller.emitNotification("account/rateLimits/updated", { rateLimits: expired });
        }
        if (mode.endsWith("late-reset")) {
          yield* controller.emitNotification("account/rateLimits/updated", {
            rateLimits: allowance,
          });
          yield* harness.awaitEventOf(
            "turn_item.updated",
            (event) =>
              event.turnItem.type === "error" &&
              event.turnItem.failure.resetAt === allowanceResetAt,
          );
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #28032 an unlisted codexErrorInfo dropped the failed turn/completed
  it.effect("decodes and fails a turn when Codex reports an unlisted codexErrorInfo", () =>
    Effect.gen(function* () {
      const message =
        "The 'gpt-5-codex' model is not supported when using Codex with a ChatGPT account.";
      const decoded = yield* decodeTurnCompletedNotification({
        threadId: "native-unlisted",
        turn: {
          id: "turn-unlisted",
          items: [],
          status: "failed",
          error: { message, codexErrorInfo: "modelNotFound", additionalDetails: null },
        },
      });
      assert.equal(decoded.turn.status, "failed");
      const { thread } = yield* openCodexHarness({
        scenario: "unlisted-error-info",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            controller.completeTurn({
              threadId,
              turnId,
              status: "failed",
              error: { message, codexErrorInfo: "modelNotFound", additionalDetails: null },
            }),
        },
      });
      const { terminal } = yield* thread.turn("say hi");
      assert.equal(terminal.status, "failed");
      if (terminal.status === "failed") assert.equal(terminal.failure.message, message);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["completed", "interrupted"] as const)(
    "retains Codex reasoning parts when the turn is %s",
    (terminalStatus) =>
      Effect.gen(function* () {
        const { harness, thread } = yield* openCodexHarness({
          scenario: `codex-reasoning-${terminalStatus}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitNotification("item/reasoning/summaryTextDelta", {
                  threadId,
                  turnId,
                  itemId: "thought",
                  summaryIndex: 0,
                  delta: "Summary ",
                });
                yield* controller.emitNotification("item/reasoning/summaryTextDelta", {
                  threadId,
                  turnId,
                  itemId: "thought",
                  summaryIndex: 0,
                  delta: "one",
                });
                yield* controller.emitNotification("item/reasoning/summaryTextDelta", {
                  threadId,
                  turnId,
                  itemId: "thought",
                  summaryIndex: 1,
                  delta: "Summary two",
                });
                yield* controller.emitNotification("item/reasoning/textDelta", {
                  threadId,
                  turnId,
                  itemId: "thought",
                  contentIndex: 0,
                  delta: "Raw trace",
                });
                yield* controller.emitCommand({
                  threadId,
                  turnId,
                  id: "after-thought",
                  command: "pwd",
                  status: "completed",
                  aggregatedOutput: "/workspace",
                });
                if (terminalStatus === "completed") {
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: {
                      type: "reasoning",
                      id: "thought",
                      summary: ["Final summary one", "Summary two"],
                      content: ["Raw trace"],
                    },
                  });
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: {
                      type: "reasoning",
                      id: "completion-only",
                      summary: ["Completion without deltas"],
                      content: [],
                    },
                  });
                  yield* controller.emitNotification("item/reasoning/textDelta", {
                    threadId,
                    turnId,
                    itemId: "delta-only",
                    contentIndex: 0,
                    delta: "Retained when completion omits content",
                  });
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: { type: "reasoning", id: "delta-only", summary: [], content: [] },
                  });
                }
                yield* controller.completeTurn({ threadId, turnId, status: terminalStatus });
              }),
          },
        });
        yield* thread.turn("Explain the check.");
        const latest = new Map(
          harness
            .turnItems()
            .filter((item) => item.type === "reasoning")
            .map((item) => [item.id, item] as const),
        );
        assert.deepEqual(
          [...latest.values()].map((item) => item.text),
          terminalStatus === "completed"
            ? [
                "Final summary one",
                "Summary two",
                "Raw trace",
                "Completion without deltas",
                "Retained when completion omits content",
              ]
            : ["Summary one", "Summary two", "Raw trace"],
        );
        assert.isTrue(
          [...latest.values()].every((item) => item.status === terminalStatus && !item.streaming),
        );
        assert.isEmpty(assistantMessages(harness));
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // Codex 0.178 retries silently: no willRetry notice and no item/completed for the abandoned reply.
  it.effect.each<{
    readonly name: string;
    readonly drafts: ReadonlyArray<string>;
    readonly notice?: boolean;
    readonly completed?: string;
    readonly completedText?: string;
    readonly status?: "completed" | "failed" | "interrupted";
    readonly kept: ReadonlyArray<string>;
  }>([
    {
      name: "retry notice, draft-1 completes",
      drafts: ["Incomplete 1", "Incomplete 2"],
      notice: true,
      completed: "draft-1",
      kept: ["The completed reply"],
    },
    {
      name: "silent retry, final completes",
      drafts: ["Incomplete 1", "Incomplete 2"],
      completed: "final",
      kept: ["The completed reply"],
    },
    {
      name: "silent retries, turn failed",
      drafts: ["Incomplete 1", "Incomplete 2"],
      status: "failed",
      kept: ["Incomplete 2"],
    },
    {
      name: "retry streams only whitespace, turn interrupted",
      drafts: ["Incomplete 1", "\n"],
      status: "interrupted",
      kept: ["Incomplete 1"],
    },
    {
      name: "retry completes empty, turn interrupted",
      drafts: ["Incomplete 1", ""],
      completed: "draft-2",
      completedText: "",
      status: "interrupted",
      kept: ["", "Incomplete 1"],
    },
  ])(
    "persists only the latest reply attempt after stream retries ($name)",
    ({
      name,
      drafts,
      notice,
      completed,
      completedText = "The completed reply",
      status = "completed",
      kept,
    }) =>
      Effect.gen(function* () {
        const draftStarted = yield* Deferred.make<void>();
        const releaseRetry = yield* Deferred.make<void>();
        const { harness, thread } = yield* openCodexHarness({
          scenario: `retried-final-${name.replaceAll(/\W+/g, "-")}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    type: "agentMessage",
                    id: "commentary",
                    text: "Checking the sources",
                    phase: "commentary",
                    memoryCitation: null,
                  },
                });
                for (const [index, delta] of drafts.entries()) {
                  const id = `draft-${index + 1}`;
                  yield* controller.emitItem({
                    phase: "started",
                    threadId,
                    turnId,
                    item: {
                      type: "agentMessage",
                      id,
                      text: "",
                      phase: "final_answer",
                      memoryCitation: null,
                    },
                  });
                  if (delta !== "") {
                    yield* controller.emitNotification("item/agentMessage/delta", {
                      threadId,
                      turnId,
                      itemId: id,
                      delta,
                    });
                  }
                  if (index === 0) {
                    yield* Deferred.succeed(draftStarted, undefined);
                    yield* Deferred.await(releaseRetry);
                  }
                  if (notice) {
                    yield* controller.emitError({
                      threadId,
                      turnId,
                      willRetry: true,
                      message: "Reconnecting... waiting for network",
                      additionalDetails: "Upstream rate limit exceeded",
                      codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: 429 } },
                    });
                  }
                }
                if (completed !== undefined) {
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: {
                      type: "agentMessage",
                      id: completed,
                      text: completedText,
                      phase: "final_answer",
                      memoryCitation: null,
                    },
                  });
                }
                yield* controller.completeTurn({
                  threadId,
                  turnId,
                  status,
                  // Codex 0.178 lists only the completed reply in turn.items.
                  items:
                    completed === undefined
                      ? []
                      : [
                          {
                            type: "agentMessage",
                            id: completed,
                            text: completedText,
                            phase: "final_answer",
                            memoryCitation: null,
                          },
                        ],
                  ...(status === "failed" && {
                    error: { message: "stream disconnected before completion" },
                  }),
                });
              }),
          },
        });
        const turn = yield* thread.startTurn("Reply.");
        yield* Deferred.await(draftStarted);
        yield* TestClock.adjust("50 millis");
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) =>
            e.turnItem.type === "assistant_message" &&
            e.turnItem.nativeItemRef?.nativeId === "draft-1" &&
            e.turnItem.streaming,
        );
        yield* Deferred.succeed(releaseRetry, undefined);
        yield* turn.awaitTerminal();
        assert.deepEqual(
          assistantMessages(harness).map((e) => e.message.text),
          ["Checking the sources", ...kept],
        );
        // A streamed draft shows through its turn item, so a superseded one must end withdrawn.
        const superseded = drafts.flatMap((text, index) =>
          text !== "" && !kept.includes(text) && completed !== `draft-${index + 1}`
            ? [`draft-${index + 1}`]
            : [],
        );
        assert.deepEqual(
          harness
            .turnItems()
            .flatMap((item) =>
              item.type === "assistant_message" &&
              superseded.includes(item.nativeItemRef?.nativeId ?? "")
                ? [[item.nativeItemRef?.nativeId, item.status, item.text]]
                : [],
            ),
          superseded.map((id) => [id, "cancelled", ""]),
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "preserves commentary, partial_answer, final_answer, and phaseless replies across streaming",
    () =>
      Effect.gen(function* () {
        const gates = yield* Effect.forEach(["status", "partial", "final", "phaseless"], (id) =>
          Effect.gen(function* () {
            return {
              id,
              ready: yield* Deferred.make<void>(),
              release: yield* Deferred.make<void>(),
            };
          }),
        );
        const { harness, thread } = yield* openCodexHarness({
          scenario: "codex-reply-phases",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                const specs = [
                  { id: "status", text: "Checking the files", phase: "commentary" as const },
                  { id: "partial", text: "CODEX_RECOVERY_OK", phase: "partial_answer" as const },
                  { id: "final", text: "CODEX_RECOVERY_OK", phase: "final_answer" as const },
                  { id: "phaseless", text: "Checking the files", phase: undefined },
                ];
                for (const [index, spec] of specs.entries()) {
                  const phaseField = spec.phase === undefined ? {} : { phase: spec.phase };
                  yield* controller.emitItem({
                    phase: "started",
                    threadId,
                    turnId,
                    item: {
                      type: "agentMessage",
                      id: spec.id,
                      text: "",
                      ...phaseField,
                      memoryCitation: null,
                    },
                  });
                  yield* controller.emitNotification("item/agentMessage/delta", {
                    threadId,
                    turnId,
                    itemId: spec.id,
                    delta: spec.text,
                  });
                  yield* Deferred.succeed(gates[index]!.ready, undefined);
                  yield* Deferred.await(gates[index]!.release);
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: {
                      type: "agentMessage",
                      id: spec.id,
                      text: spec.text,
                      ...phaseField,
                      memoryCitation: null,
                    },
                  });
                }
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const turn = yield* thread.startTurn("Reply.");
        for (const gate of gates) {
          yield* Deferred.await(gate.ready);
          yield* TestClock.adjust("50 millis");
          yield* harness.awaitEventOf(
            "turn_item.updated",
            (e) =>
              e.turnItem.type === "assistant_message" &&
              e.turnItem.nativeItemRef?.nativeId === gate.id &&
              e.turnItem.streaming,
          );
          yield* Deferred.succeed(gate.release, undefined);
        }
        yield* turn.awaitTerminal();
        assert.deepEqual(
          assistantMessages(harness).map((e) => e.message.text),
          ["Checking the files", "CODEX_RECOVERY_OK", "CODEX_RECOVERY_OK", "Checking the files"],
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("marks a reply cut off by Stop interrupted while keeping completed commentary", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-stopped-reply",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitItem({
                phase: "completed",
                threadId,
                turnId,
                item: {
                  type: "agentMessage",
                  id: "status",
                  text: "Checking the files",
                  phase: "commentary",
                  memoryCitation: null,
                },
              });
              yield* controller.emitItem({
                phase: "started",
                threadId,
                turnId,
                item: {
                  type: "agentMessage",
                  id: "probe-reply",
                  text: "",
                  phase: "final_answer",
                  memoryCitation: null,
                },
              });
              yield* controller.emitNotification("item/agentMessage/delta", {
                threadId,
                turnId,
                itemId: "probe-reply",
                delta: "Partial reply",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "interrupted" });
            }),
        },
      });
      yield* thread.turn("Reply.");
      const finalState = (id: string) => {
        const item = harness
          .turnItems()
          .findLast(
            (candidate) =>
              candidate.type === "assistant_message" && candidate.nativeItemRef?.nativeId === id,
          );
        const node = harness
          .eventsOf("node.updated")
          .findLast((e) => e.node.nativeItemRef?.nativeId === id)?.node;
        return [
          item?.type === "assistant_message" ? item.text : undefined,
          item?.type === "assistant_message" ? item.streaming : undefined,
          item?.status,
          node?.status,
        ];
      };
      assert.deepEqual(finalState("status"), [
        "Checking the files",
        false,
        "completed",
        "completed",
      ]);
      assert.deepEqual(finalState("probe-reply"), [
        "Partial reply",
        false,
        "interrupted",
        "interrupted",
      ]);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    {
      name: "a text reply gains each saved image once",
      reply: "Done.",
      images: [
        { savedPath: "/tmp/a.png" },
        { savedPath: "/tmp/a.png" },
        { savedPath: "/tmp/failed.png", status: "failed" },
        {
          savedPath: "/tmp/limited.png",
          failure: { type: "usageLimitExceeded", limitId: "image-generation" },
        },
        { savedPath: null },
      ],
      expected: "Done.\n\n![](</tmp/a.png>)",
    },
    {
      name: "an image-only result becomes the reply",
      reply: null,
      images: [{ savedPath: "/tmp/a.png" }],
      expected: "![](</tmp/a.png>)",
    },
  ])("projects generated images: $name", ({ reply, images, expected }) =>
    Effect.gen(function* () {
      const secretBytes = "aW1hZ2UtYnl0ZXMtbXVzdC1uZXZlci1yZWFjaC1jbGllbnRz";
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-generated-images",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              if (reply !== null) {
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    type: "agentMessage",
                    id: "answer",
                    text: reply,
                    phase: "final_answer",
                    memoryCitation: null,
                  },
                });
              }
              for (const [index, image] of images.entries()) {
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    type: "imageGeneration",
                    id: `image-${index}`,
                    status: "completed",
                    result: secretBytes,
                    revisedPrompt: "A tree shaped like T3",
                    transparentBackground: true,
                    ...image,
                  },
                });
              }
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("Generate.");
      const imageItems = harness
        .turnItems()
        .filter((item) => item.type === "dynamic_tool" && item.toolName === "image_gen.imagegen");
      assert.lengthOf(imageItems, images.length);
      assert.deepEqual(
        imageItems.map((item) => item.status),
        images.map((image) =>
          ("status" in image && image.status === "failed") || "failure" in image
            ? "failed"
            : "completed",
        ),
      );
      assert.equal(assistantMessages(harness).at(-1)?.message.text, expected);
      assert.notInclude(encodeUnknownJson(harness.events()), secretBytes);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("retains generating images after settlement until all finish", () =>
    Effect.gen(function* () {
      const completeFirst = yield* Deferred.make<void>();
      const completeSecond = yield* Deferred.make<void>();
      const { harness, thread, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "codex-retained-image",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              const emitImage = (id: string, phase: "started" | "completed") =>
                controller.emitItem({
                  phase,
                  threadId,
                  turnId,
                  item: {
                    type: "imageGeneration",
                    id,
                    revisedPrompt: "A friendly green tree",
                    transparentBackground: true,
                    status: phase === "started" ? "inProgress" : "completed",
                    result: "",
                    ...(phase === "completed" ? { savedPath: `/tmp/${id}.png` } : {}),
                  },
                });
              yield* emitImage("first", "started");
              yield* emitImage("second", "started");
              yield* controller.emitItem({
                phase: "completed",
                threadId,
                turnId,
                item: {
                  type: "agentMessage",
                  id: "answer",
                  text: "Done.",
                  phase: "final_answer",
                  memoryCitation: null,
                },
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              yield* controller.schedule(
                Deferred.await(completeFirst).pipe(
                  Effect.andThen(emitImage("first", "completed")),
                  Effect.andThen(Deferred.await(completeSecond)),
                  Effect.andThen(emitImage("second", "completed")),
                ),
              );
            }),
        },
      });
      yield* thread.turn("Generate two.");
      assert.isTrue(yield* hasPendingBackgroundWork);
      yield* Deferred.succeed(completeFirst, undefined);
      yield* harness.awaitEventOf(
        "message.updated",
        (e) => e.message.text === "Done.\n\n![](</tmp/first.png>)",
      );
      assert.isTrue(yield* hasPendingBackgroundWork);
      yield* Deferred.succeed(completeSecond, undefined);
      yield* harness.awaitEventOf("background_work.updated", (e) => !e.pending);
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.equal(
        assistantMessages(harness).at(-1)?.message.text,
        "Done.\n\n![](</tmp/first.png>)\n\n![](</tmp/second.png>)",
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter background commands, Stop containment & MCP apps", () => {
  const BG_COMMAND = "sleep 20 && echo CODEX_BG_WAKE_DONE";

  it.effect("marks a background command with completionWake and wakes when it finishes", () =>
    Effect.gen(function* () {
      const releaseCmd = yield* Deferred.make<void>();
      const { harness, thread, continuationRequests, continuationSignal } = yield* openCodexHarness(
        {
          scenario: "codex-bg-wake",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitCommand({
                  threadId,
                  turnId,
                  id: "bg-cmd",
                  command: BG_COMMAND,
                  processId: "4242",
                  status: "inProgress",
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                yield* controller.schedule(
                  Deferred.await(releaseCmd).pipe(
                    Effect.andThen(
                      controller.emitCommand({
                        threadId,
                        turnId,
                        id: "bg-cmd",
                        command: BG_COMMAND,
                        processId: "4242",
                        status: "completed",
                        aggregatedOutput: "CODEX_BG_WAKE_DONE\n",
                      }),
                    ),
                  ),
                );
              }),
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "thread/backgroundTerminals/list"
                ? Effect.succeed({ data: [{ processId: "4242" }], nextCursor: null })
                : fallback(),
          },
        },
      );
      yield* thread.turn("Start bg.");
      yield* Deferred.succeed(releaseCmd, undefined);
      yield* Queue.take(continuationSignal);
      yield* harness.awaitEventOf(
        "turn_item.updated",
        (e) => e.turnItem.type === "command_execution" && e.turnItem.status === "completed",
      );
      const commands = harness
        .eventsOf("turn_item.updated")
        .flatMap((event) =>
          event.turnItem.type === "command_execution"
            ? [[event.turnItem.status, event.turnItem.completionWake]]
            : [],
        );
      assert.deepEqual(commands, [
        ["running", "always"],
        ["completed", "always"],
      ]);
      assert.lengthOf(continuationRequests, 1);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { stop: "onStop" as const, woken: ["CODEX_BG_OTHER_DONE"] },
    { stop: "onStopAbandoned" as const, woken: ["CODEX_BG_OTHER_DONE", "CODEX_BG_WAKE_DONE"] },
  ])("wakes for every command except one the user stopped ($stop)", ({ stop, woken }) =>
    Effect.gen(function* () {
      const released = yield* Deferred.make<void>();
      const {
        harness,
        thread,
        commandStopWatchers,
        continuationRequests,
        continuationSignal,
        hasPendingBackgroundWork,
      } = yield* openCodexHarness({
        scenario: `codex-bg-user-stop-${stop}`,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "cmd-stopped",
                command: BG_COMMAND,
                processId: "4242",
                status: "inProgress",
              });
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "cmd-other",
                command: BG_COMMAND,
                processId: "4243",
                status: "inProgress",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              yield* controller.schedule(
                Deferred.await(released).pipe(
                  Effect.andThen(
                    controller.emitCommand({
                      threadId,
                      turnId,
                      id: "cmd-other",
                      command: BG_COMMAND,
                      processId: "4243",
                      status: "completed",
                      aggregatedOutput: "CODEX_BG_OTHER_DONE\n",
                    }),
                  ),
                  Effect.andThen(
                    controller.emitCommand({
                      threadId,
                      turnId,
                      id: "cmd-stopped",
                      command: BG_COMMAND,
                      processId: "4242",
                      status: "completed",
                      aggregatedOutput: "CODEX_BG_WAKE_DONE\n",
                    }),
                  ),
                ),
              );
            }),
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "thread/backgroundTerminals/list"
              ? Effect.succeed({
                  data: [{ processId: "4242" }, { processId: "4243" }],
                  nextCursor: null,
                })
              : fallback(),
        },
      });
      yield* thread.turn("Start two.");
      const [watcher] = commandStopWatchers;
      assert.equal(watcher?.variable, "CODEX_TOOL_CALL_ID");
      yield* watcher!.onStop("unrelated");
      yield* watcher!.onStop("cmd-stopped");
      if (stop === "onStopAbandoned") yield* watcher!.onStopAbandoned("cmd-stopped");
      yield* Deferred.succeed(released, undefined);
      for (let i = 0; i < woken.length; i++) {
        yield* Queue.take(continuationSignal);
      }
      yield* harness.awaitEventOf(
        "turn_item.updated",
        (e) =>
          e.turnItem.type === "command_execution" &&
          e.turnItem.nativeItemRef?.nativeId === "cmd-stopped" &&
          e.turnItem.status === "completed",
      );
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.deepEqual(
        continuationRequests.map((request) => request.detail?.trim().split("\n").at(-1)),
        [...woken],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("settles a command Codex never completed once its terminal is gone", () =>
    Effect.gen(function* () {
      const {
        harness,
        thread,
        continuationRequests,
        continuationSignal,
        hasPendingBackgroundWork,
      } = yield* openCodexHarness({
        scenario: "codex-bg-missing-completion",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "bg-cmd",
                command: BG_COMMAND,
                processId: "4242",
                status: "inProgress",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              yield* controller.schedule(
                controller.emitCommand({
                  threadId,
                  turnId,
                  id: "bg-cmd",
                  command: BG_COMMAND,
                  processId: "4242",
                  status: "completed",
                  aggregatedOutput: "CODEX_BG_WAKE_DONE\n",
                }),
              );
            }),
        },
      });
      yield* thread.turn("Start bg.");
      yield* harness.awaitEventOf(
        "turn_item.updated",
        (e) => e.turnItem.type === "command_execution" && e.turnItem.status === "completed",
      );
      yield* Queue.take(continuationSignal);
      assert.deepEqual(
        harness
          .eventsOf("turn_item.updated")
          .flatMap((event) =>
            event.turnItem.type === "command_execution" ? [event.turnItem.status] : [],
          ),
        ["running", "cancelled", "completed"],
      );
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.lengthOf(continuationRequests, 1);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps commands interrupted after native thread closure and waits on awaitClosed", () =>
    Effect.gen(function* () {
      const releaseClose = yield* Deferred.make<void>();
      const {
        harness,
        thread,
        controller,
        hasPendingBackgroundWork,
        nativeThreadId,
        continuationRequests,
      } = yield* openCodexHarness({
        scenario: "codex-bg-thread-closed",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "bg-cmd",
                command: BG_COMMAND,
                processId: "4242",
                status: "inProgress",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
          onRequest: (method, params, ctrl, fallback) => {
            if (method === "thread/backgroundTerminals/list") {
              return Effect.succeed({ data: [{ processId: "4242" }], nextCursor: null });
            }
            if (method === "thread/unsubscribe") {
              const threadId = (params as { readonly threadId: string }).threadId;
              return ctrl
                .schedule(
                  Deferred.await(releaseClose).pipe(
                    Effect.andThen(ctrl.emitNotification("thread/closed", { threadId })),
                  ),
                )
                .pipe(Effect.as({ status: "unsubscribed" }));
            }
            return fallback();
          },
        },
      });
      yield* thread.turn("Start bg.");
      assert.isTrue(yield* hasPendingBackgroundWork);

      const unload = yield* harness.session.unloadThread!({
        providerThread: thread.currentProviderThread(),
        awaitClosed: true,
      }).pipe(Effect.forkScoped);
      yield* controller.emitNotification("thread/closed", { threadId: "unrelated-thread" });
      assert.isTrue(yield* hasPendingBackgroundWork);

      yield* Deferred.succeed(releaseClose, undefined);
      yield* Fiber.join(unload);
      yield* harness.awaitEventOf(
        "turn_item.updated",
        (e) => e.turnItem.type === "command_execution" && e.turnItem.status === "interrupted",
      );
      // A late item/completed after thread/closed must not wake or reopen the command.
      yield* controller.emitCommand({
        threadId: nativeThreadId(),
        turnId: "fake-codex-turn-1",
        id: "bg-cmd",
        command: BG_COMMAND,
        processId: "4242",
        status: "completed",
      });
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.isEmpty(continuationRequests);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([true, "still_running", "thread_unloaded"] as const)(
    "stops a command after root completion when termination returns %s",
    (mode) =>
      Effect.gen(function* () {
        let terminateCalls = 0;
        const { harness, thread, hasPendingBackgroundWork, continuationRequests } =
          yield* openCodexHarness({
            scenario: `codex-bg-stop-${mode}`,
            client: {
              onTurnStart: ({ threadId, turnId, controller }) =>
                Effect.gen(function* () {
                  yield* controller.emitCommand({
                    threadId,
                    turnId,
                    id: "bg-cmd",
                    command: BG_COMMAND,
                    processId: "4242",
                    status: "inProgress",
                  });
                  yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                }),
              onRequest: (method, params, _ctrl, fallback) => {
                if (method === "thread/backgroundTerminals/list") {
                  return Effect.succeed({ data: [{ processId: "4242" }], nextCursor: null });
                }
                if (method === "thread/backgroundTerminals/terminate") {
                  terminateCalls += 1;
                  if (mode === "thread_unloaded") {
                    return Effect.fail(
                      codexRpcError(
                        method,
                        -32600,
                        `thread not found: ${(params as { readonly threadId: string }).threadId}`,
                      ),
                    );
                  }
                  if (mode === "still_running" && terminateCalls <= 2) {
                    return Effect.succeed({ terminated: false });
                  }
                  return Effect.succeed({ terminated: true });
                }
                return fallback();
              },
            },
          });
        const { terminal } = yield* thread.turn("Start bg.");
        assert.isTrue(yield* hasPendingBackgroundWork);
        if (mode === "still_running") {
          const failed = yield* harness.session
            .interruptTurn({
              providerThread: thread.currentProviderThread(),
              providerTurnId: terminal.providerTurnId,
              requestRuntimeRestart: true,
            })
            .pipe(Effect.exit);
          assert.equal(failed._tag, "Failure");
          assert.isTrue(yield* hasPendingBackgroundWork);
        }
        yield* harness.session.interruptTurn({
          providerThread: thread.currentProviderThread(),
          providerTurnId: terminal.providerTurnId,
          requestRuntimeRestart: true,
        });
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) => e.turnItem.type === "command_execution" && e.turnItem.status === "interrupted",
        );
        assert.isFalse(yield* hasPendingBackgroundWork);
        assert.isEmpty(continuationRequests);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #37290 process exit with a running background command must fail the event stream
  it.effect(
    "fails the session event stream when Codex exits with a background command running",
    () =>
      Effect.gen(function* () {
        const { harness, thread, controller, hasPendingBackgroundWork } = yield* openCodexHarness({
          scenario: "codex-bg-process-gone",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitCommand({
                  threadId,
                  turnId,
                  id: "bg-cmd",
                  command: BG_COMMAND,
                  processId: "4242",
                  status: "inProgress",
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "thread/backgroundTerminals/list"
                ? Effect.succeed({ data: [{ processId: "4242" }], nextCursor: null })
                : fallback(),
          },
        });
        yield* thread.turn("Start bg.");
        assert.isTrue(yield* hasPendingBackgroundWork);
        yield* controller.crash(codexTransportError("process exited"));
        const exit = yield* harness.awaitStreamExit();
        assert.isTrue(
          Exit.isFailure(exit) && isProviderAdapterEventStreamError(Cause.squash(exit.cause)),
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("contains commands that start before and after the interrupt response", () =>
    Effect.gen(function* () {
      const { harness, thread, hasPendingBackgroundWork, continuationRequests } =
        yield* openCodexHarness({
          scenario: "codex-interrupt-mid-command",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              controller.emitCommand({
                threadId,
                turnId,
                id: "cmd-1",
                command: "sleep 30",
                processId: "57680",
                status: "inProgress",
              }),
            onTurnInterrupt: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitCommand({
                  threadId,
                  turnId,
                  id: "cmd-2",
                  command: "sleep 20",
                  processId: "57681",
                  status: "inProgress",
                });
                yield* controller.completeTurn({ threadId, turnId, status: "interrupted" });
              }),
          },
        });
      const turn = yield* thread.startTurn("Run command.");
      yield* harness.awaitEventOf(
        "turn_item.updated",
        (e) => e.turnItem.type === "command_execution" && e.turnItem.status === "running",
      );
      yield* turn.interrupt();
      const terminal = yield* turn.awaitTerminal();
      assert.equal(terminal.status, "interrupted");
      const terminalIndex = harness.events().findIndex((e) => e.type === "turn.terminal");
      const interrupted = harness
        .events()
        .slice(0, terminalIndex)
        .flatMap((e) =>
          e.type === "turn_item.updated" &&
          e.turnItem.type === "command_execution" &&
          e.turnItem.status === "interrupted"
            ? [e.turnItem.input]
            : [],
        )
        .toSorted();
      assert.deepEqual(interrupted, ["sleep 20", "sleep 30"]);
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.isEmpty(continuationRequests);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "contains descendant subagent commands and keeps Stop authoritative over late child completion",
    () =>
      Effect.gen(function* () {
        const childThreadId = "native-child-stop";
        const childTurnId = "native-child-turn-stop";
        const { harness, thread, controller, hasPendingBackgroundWork } = yield* openCodexHarness({
          scenario: "codex-interrupt-subagent-command",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitSubagentStarted({
                  parentThreadId: threadId,
                  parentTurnId: turnId,
                  childThreadId,
                  childTurnId,
                  agentPath: "/root/stop_hold",
                });
                yield* controller.emitCommand({
                  threadId: childThreadId,
                  turnId: childTurnId,
                  id: "child-cmd",
                  command: "sleep 30",
                  processId: "57682",
                  status: "inProgress",
                });
              }),
            onTurnInterrupt: ({ threadId, turnId, controller }) =>
              threadId === childThreadId
                ? Effect.void
                : Effect.gen(function* () {
                    yield* controller.completeTurn({ threadId, turnId, status: "interrupted" });
                    yield* controller.completeTurn({
                      threadId: childThreadId,
                      turnId: childTurnId,
                      status: "completed",
                    });
                  }),
          },
        });
        const turn = yield* thread.startTurn("Spawn child.");
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) =>
            e.turnItem.type === "command_execution" &&
            e.turnItem.nativeItemRef?.nativeId === "child-cmd",
        );
        yield* turn.interrupt();
        assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
        assert.equal(harness.subagents().at(-1)?.status, "interrupted");
        assert.isDefined(
          harness
            .eventsOf("subagent.updated")
            .find((e) => e.subagent.status === "running" && e.subagent.progress),
        );
        assert.isFalse(yield* hasPendingBackgroundWork);

        // A late child turn starting after Stop is interrupted without blocking notification reads.
        yield* controller.emitTurnStarted({ threadId: childThreadId, turnId: "late-child-turn" });
        yield* controller.emitGoalUpdated({
          threadId: thread.currentProviderThread().nativeThreadRef!.nativeId!,
          status: "paused",
        });
        yield* harness.awaitEventOf(
          "provider_thread.updated",
          (e) => e.providerThread.goal?.status === "paused",
        );
        assert.isFalse(
          harness.providerTurns().some((t) => t.nativeTurnRef?.nativeId === "late-child-turn"),
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("terminalizes running command items before turn.terminal on failed turns", () =>
    Effect.gen(function* () {
      const { harness, thread, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "codex-failed-mid-command",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitCommand({
                threadId,
                turnId,
                id: "failed-cmd",
                command: "sleep 30",
                processId: "99",
                status: "inProgress",
              });
              yield* controller.completeTurn({
                threadId,
                turnId,
                status: "failed",
                error: { message: "provider failed mid-command" },
              });
            }),
        },
      });
      const { terminal } = yield* thread.turn("Run.");
      assert.equal(terminal.status, "failed");
      const terminalIndex = harness.events().findIndex((e) => e.type === "turn.terminal");
      const failedCmdIndex = harness
        .events()
        .findIndex(
          (e, idx) =>
            idx < terminalIndex &&
            e.type === "turn_item.updated" &&
            e.turnItem.type === "command_execution" &&
            e.turnItem.status === "failed",
        );
      assert.isAtLeast(failedCmdIndex, 0);
      assert.isFalse(yield* hasPendingBackgroundWork);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  const MCP_APP_RESOURCE = "ui://weather/dashboard";
  const MCP_APP_HTML = "<!doctype html><html><body><p>Weather</p><script>1</script></body></html>";
  const mcpResourceResult = {
    contents: [
      {
        uri: MCP_APP_RESOURCE,
        mimeType: "text/html;profile=mcp-app",
        text: MCP_APP_HTML,
        _meta: { ui: { csp: { connectDomains: ["https://api.weather.test"] } } },
      },
    ],
  };

  it.effect("resumes an unloaded native thread and retries an MCP resource read", () =>
    Effect.gen(function* () {
      let readCalls = 0;
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "mcp-resource-recovery",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            if (method === "mcpServer/resource/read") {
              readCalls += 1;
              if (readCalls === 1) {
                return Effect.fail(
                  codexRpcError(
                    method,
                    -32600,
                    `thread not found: ${(params as { readonly threadId: string }).threadId}`,
                  ),
                );
              }
              return Effect.succeed(mcpResourceResult);
            }
            if (method === "thread/read") {
              return Effect.succeed({
                thread: {
                  id: (params as { readonly threadId: string }).threadId,
                  cwd: "/weather-project",
                },
              });
            }
            return fallback();
          },
        },
      });
      const result = yield* harness.session.mcpApps!.readResource({
        providerThread: thread.currentProviderThread(),
        server: "weather",
        uri: MCP_APP_RESOURCE,
      });
      assert.deepEqual(result, mcpResourceResult);
      const resumeReq = controller.requests().find((r) => r.method === "thread/resume");
      assert.ok(!Predicate.hasProperty(resumeReq?.params, "cwd"));
      assert.ok(!Predicate.hasProperty(resumeReq?.params, "model"));
      const lastConfigRead = controller.requests().findLast((r) => r.method === "config/read");
      assert.deepEqual(lastConfigRead?.params, { cwd: "/weather-project", includeLayers: false });
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("finishes a pending Sound download after turn completion", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const attachmentsDir = yield* fs.makeTempDirectoryScoped();
      const wav = Buffer.from(soundWire.wavHex, "hex");
      const response = Promise.withResolvers<Response>();
      const urls: string[] = [];
      // Recorded Sound response with private fields replaced and the byte count matched to the test WAV.
      const url = soundWire.item.result.content[0]!._meta!["openai/downloadUrl"];
      yield* Effect.gen(function* () {
        const { harness, thread, hasPendingBackgroundWork } = yield* openCodexHarness({
          scenario: "codex-sound",
          attachmentsDir,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: soundWire.item,
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        yield* thread.turn("Make a clip.");
        assert.isTrue(yield* hasPendingBackgroundWork);
        response.resolve(new Response(wav));
        const { message } = yield* harness.awaitEventOf("message.updated");
        const attachment = message.attachments[0]!;
        const path = resolveAttachmentPath({ attachmentsDir, attachment })!;
        assert.deepEqual(Buffer.from(yield* fs.readFile(path)), wav);
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) => e.turnItem.type === "dynamic_tool" && e.turnItem.status === "completed",
        );
        assert.isFalse(yield* hasPendingBackgroundWork);
        assert.deepEqual(urls, [url]);
      }).pipe(
        Effect.provideService(FetchHttpClient.Fetch, (input, init) => {
          urls.push(String(input));
          assert.equal(init?.redirect, "manual");
          return response.promise;
        }),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("reports a pending Sound download interrupted before delivery", () =>
    Effect.gen(function* () {
      const { harness, thread, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "codex-sound-interrupted",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitItem({
                phase: "completed",
                threadId,
                turnId,
                item: soundWire.item,
              });
              yield* controller.completeTurn({ threadId, turnId, status: "interrupted" });
            }),
        },
      });
      const { terminal } = yield* thread.turn("Recover my clip.");
      assert.equal(terminal.status, "interrupted");
      const item = harness.turnItems().findLast((entry) => entry.type === "dynamic_tool");
      assert.equal(item?.status, "failed");
      assert.deepEqual(item?.output, {
        error: "The turn ended before T3 Code could deliver the audio.",
      });
      assert.isEmpty(harness.eventsOf("message.updated"));
      assert.isFalse(yield* hasPendingBackgroundWork);
    }).pipe(
      Effect.provideService(FetchHttpClient.Fetch, () => Promise.withResolvers<Response>().promise),
      Effect.scoped,
      Effect.provide(layerAdapterTest),
    ),
  );

  it.effect("shows Sound errors and failed WAV downloads without exposing resource metadata", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-sound-errors",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              const emit = (id: string, content: unknown[]) =>
                controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    ...soundWire.item,
                    tool: "sound.generate_audio",
                    id,
                    result: { content },
                  },
                });
              const link = soundWire.item.result.content[0]!;
              yield* emit("quota", [
                { type: "text", text: "Quota exceeded", isError: true, _meta: link._meta },
              ]);
              yield* emit("invalid-host", [
                {
                  ...link,
                  _meta: {
                    "openai/downloadUrl": "https://sdmnttest.oaiusercontent.com.example.org/clip",
                  },
                },
              ]);
              yield* emit("expired", [link]);
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("Recover my clip.");
      yield* harness.awaitEventOf(
        "turn_item.updated",
        ({ turnItem }) =>
          turnItem.nativeItemRef?.nativeId === "expired" && turnItem.status === "failed",
      );
      const failures = harness
        .turnItems()
        .flatMap((item) =>
          item.type === "dynamic_tool" && item.status === "failed" ? [item.output] : [],
        );
      const notice = { error: "T3 Code could not save the generated audio." };
      assert.deepEqual(failures, [[{ type: "text", text: "Quota exceeded" }], notice, notice]);
      assert.isEmpty(harness.eventsOf("message.updated"));
    }).pipe(
      Effect.provideService(FetchHttpClient.Fetch, (input) => {
        assert.equal(String(input), soundWire.item.result.content[0]!._meta!["openai/downloadUrl"]);
        return Promise.resolve(new Response(null, { status: 403 }));
      }),
      Effect.scoped,
      Effect.provide(layerAdapterTest),
    ),
  );

  it.effect("captures an MCP app's resource and holds the turn open until it lands", () =>
    Effect.gen(function* () {
      const allowCapture = yield* Deferred.make<void>();
      const { harness, thread, serverConfig, hasPendingBackgroundWork } = yield* openCodexHarness({
        scenario: "codex-mcp-app-capture",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              const base = {
                type: "mcpToolCall",
                id: "mcp-weather-call",
                server: "weather",
                tool: "get_weather",
                arguments: { city: "Oslo" },
                mcpAppResourceUri: MCP_APP_RESOURCE,
              };
              yield* controller.emitItem({
                phase: "started",
                threadId,
                turnId,
                item: { ...base, status: "inProgress" },
              });
              yield* controller.emitItem({
                phase: "completed",
                threadId,
                turnId,
                item: {
                  ...base,
                  status: "completed",
                  result: {
                    content: [{ type: "text", text: "Sunny" }],
                    structuredContent: { temp: 21 },
                  },
                },
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
          onRequest: (method, _params, _ctrl, fallback) =>
            method === "mcpServer/resource/read"
              ? Deferred.await(allowCapture).pipe(Effect.as(mcpResourceResult))
              : fallback(),
        },
      });
      yield* thread.turn("Show the weather in Oslo.");
      assert.isTrue(yield* hasPendingBackgroundWork);
      yield* Deferred.succeed(allowCapture, undefined);
      const completedEvent = yield* harness.awaitEventOf(
        "turn_item.updated",
        (e) => e.turnItem.type === "dynamic_tool" && e.turnItem.status === "completed",
      );
      const completed = harness
        .eventsOf("turn_item.updated")
        .flatMap((e) =>
          e.turnItem.type === "dynamic_tool" && e.turnItem.status === "completed"
            ? [e.turnItem]
            : [],
        );
      assert.lengthOf(completed, 1);
      const output =
        completedEvent.turnItem.type === "dynamic_tool"
          ? (completedEvent.turnItem.output as Record<string, unknown>)
          : {};
      const reference = readMcpAppReference(output[MCP_APP_OUTPUT_KEY]);
      assert.deepEqual(
        { ...reference, attachmentId: undefined },
        {
          attachmentId: undefined,
          server: "weather",
          tool: "get_weather",
          resourceUri: MCP_APP_RESOURCE,
          csp: { connectDomains: ["https://api.weather.test"] },
        },
      );
      const stored = yield* (yield* FileSystem.FileSystem).readFileString(
        resolveAttachmentPathById({
          attachmentsDir: serverConfig.attachmentsDir,
          attachmentId: reference!.attachmentId,
        })!,
      );
      assert.include(stored, "connect-src https://api.weather.test");
      assert.isBelow(stored.indexOf("Content-Security-Policy"), stored.indexOf("<script>"));
      assert.isFalse(yield* hasPendingBackgroundWork);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "terminalizes leftover nonpersistent dynamic tools while keeping persistent monitors alive",
    () =>
      Effect.gen(function* () {
        const completeMonitor = yield* Deferred.make<void>();
        const { harness, thread, hasPendingBackgroundWork } = yield* openCodexHarness({
          scenario: "codex-orphan-wait",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitItem({
                  phase: "started",
                  threadId,
                  turnId,
                  item: {
                    type: "mcpToolCall",
                    id: "completed-wait",
                    server: "t3-code",
                    tool: "t3_thread_wait",
                    status: "inProgress",
                    arguments: { threadId: "t-done" },
                  },
                });
                yield* controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    type: "mcpToolCall",
                    id: "completed-wait",
                    server: "t3-code",
                    tool: "t3_thread_wait",
                    status: "completed",
                    arguments: { threadId: "t-done" },
                    result: { content: [{ type: "text", text: "idle" }] },
                  },
                });
                yield* controller.emitItem({
                  phase: "started",
                  threadId,
                  turnId,
                  item: {
                    type: "mcpToolCall",
                    id: "orphan-wait",
                    server: "t3-code",
                    tool: "t3_thread_wait",
                    status: "inProgress",
                    arguments: { threadId: "t-orphan" },
                  },
                });
                yield* controller.emitItem({
                  phase: "started",
                  threadId,
                  turnId,
                  item: {
                    type: "dynamicToolCall",
                    id: "persistent-monitor",
                    namespace: "grok",
                    tool: "monitor",
                    status: "inProgress",
                    arguments: { persistent: true, command: "tail -f" },
                  },
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                yield* controller.schedule(
                  Deferred.await(completeMonitor).pipe(
                    Effect.andThen(
                      controller.emitItem({
                        phase: "completed",
                        threadId,
                        turnId,
                        item: {
                          type: "dynamicToolCall",
                          id: "persistent-monitor",
                          namespace: "grok",
                          tool: "monitor",
                          status: "completed",
                          arguments: { persistent: true, command: "tail -f" },
                          result: { content: [{ type: "text", text: "stopped" }] },
                        },
                      }),
                    ),
                  ),
                );
              }),
          },
        });
        yield* thread.turn("Wait.");
        const statusesFor = (nativeId: string) =>
          harness
            .eventsOf("turn_item.updated")
            .flatMap((event) =>
              event.turnItem.type === "dynamic_tool" &&
              event.turnItem.nativeItemRef?.nativeId === nativeId
                ? [event.turnItem.status]
                : [],
            );
        assert.deepEqual(statusesFor("completed-wait"), ["running", "completed"]);
        assert.deepEqual(statusesFor("orphan-wait"), ["running", "cancelled"]);
        assert.deepEqual(statusesFor("persistent-monitor"), ["running"]);
        assert.isTrue(yield* hasPendingBackgroundWork);

        yield* Deferred.succeed(completeMonitor, undefined);
        yield* harness.awaitEventOf(
          "turn_item.updated",
          (e) =>
            e.turnItem.type === "dynamic_tool" &&
            e.turnItem.nativeItemRef?.nativeId === "persistent-monitor" &&
            e.turnItem.status === "completed",
        );
        assert.isFalse(yield* hasPendingBackgroundWork);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter subagents, rollback, fork & unconfirmed Stop", () => {
  const childThreadId = "native-child-thread";

  it.effect(
    "wakes the parent when a native child finishes after the parent's turn, but not during a second root turn",
    () =>
      Effect.gen(function* () {
        const finishChild = yield* Deferred.make<void>();
        const workers = yield* Ref.make<ReadonlyArray<string>>([childThreadId]);
        const { harness, thread, continuationRequests, continuationSignal } =
          yield* openCodexHarness({
            scenario: "codex-late-child-wake",
            windowsShellThreads: Ref.get(workers),
            client: {
              onTurnStart: ({ threadId, turnId, controller }) =>
                Effect.gen(function* () {
                  yield* controller.emitSubagentStarted({
                    parentThreadId: threadId,
                    parentTurnId: turnId,
                    childThreadId,
                    childTurnId: "child-turn-1",
                  });
                  yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                  yield* controller.schedule(
                    Deferred.await(finishChild).pipe(
                      Effect.andThen(
                        controller.emitAgentText({
                          threadId: childThreadId,
                          turnId: "child-turn-1",
                          text: "NATIVE_CHILD_DONE",
                        }),
                      ),
                      Effect.andThen(
                        controller.completeTurn({
                          threadId: childThreadId,
                          turnId: "child-turn-1",
                          status: "completed",
                        }),
                      ),
                    ),
                  );
                }),
            },
          });
        yield* thread.turn("Spawn child.");
        assert.isEmpty(continuationRequests);
        yield* Deferred.succeed(finishChild, undefined);
        yield* Queue.take(continuationSignal);
        assert.equal(harness.subagents().at(-1)?.result, "NATIVE_CHILD_DONE");
        assert.include(continuationRequests[0]?.detail, "NATIVE_CHILD_DONE");
        assert.equal(continuationRequests[0]?.delivery, "message_text");
        const pending = harness.session.hasPendingBackgroundWork!;
        assert.isTrue(yield* pending);
        yield* Ref.set(workers, []);
        assert.isFalse(yield* pending);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "leaves a late child's result to the root's next turn when one is already running",
    () =>
      Effect.gen(function* () {
        let rootTurns = 0;
        const { harness, thread, continuationRequests } = yield* openCodexHarness({
          scenario: "codex-late-child-during-root2",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                rootTurns += 1;
                if (rootTurns === 1) {
                  yield* controller.emitSubagentStarted({
                    parentThreadId: threadId,
                    parentTurnId: turnId,
                    childThreadId,
                    childTurnId: "child-turn-1",
                  });
                  yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                } else {
                  yield* controller.emitAgentText({
                    threadId: childThreadId,
                    turnId: "child-turn-1",
                    text: "CHILD_DURING_SECOND_TURN",
                  });
                  yield* controller.completeTurn({
                    threadId: childThreadId,
                    turnId: "child-turn-1",
                    status: "completed",
                  });
                  yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                }
              }),
          },
        });
        yield* thread.turn("First.");
        yield* thread.turn("Second.");
        assert.equal(harness.subagents().at(-1)?.result, "CHILD_DURING_SECOND_TURN");
        assert.isEmpty(continuationRequests);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["activity", "spawn", "activity then spawn"] as const)(
    "creates a child from %s without inheriting the parent's effort",
    (source) =>
      Effect.gen(function* () {
        const { harness, thread } = yield* openCodexHarness({
          scenario: `child-effort-${source}`,
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                if (source !== "spawn") {
                  yield* controller.emitSubagentStarted({
                    parentThreadId: threadId,
                    parentTurnId: turnId,
                    childThreadId,
                  });
                }
                if (source !== "activity") {
                  yield* controller.emitItem({
                    phase: "completed",
                    threadId,
                    turnId,
                    item: {
                      type: "collabAgentToolCall",
                      id: `subagent-${childThreadId}`,
                      tool: "spawnAgent",
                      status: "completed",
                      senderThreadId: threadId,
                      receiverThreadIds: [childThreadId],
                      model: "gpt-5.4",
                      reasoningEffort: "high",
                      agentsStates: {
                        [childThreadId]: { status: "completed", message: "finished" },
                      },
                    },
                  });
                }
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        yield* thread.turn("Spawn.", {
          modelSelection: {
            ...CODEX_TEST_MODEL_SELECTION,
            options: [{ id: "reasoningEffort", value: "low" }],
          },
        });
        const created = harness.eventsOf("app_thread.created");
        assert.lengthOf(created, 1);
        assert.equal(
          created[0]?.appThread.modelSelection.options?.find((o) => o.id === "reasoningEffort")
            ?.value,
          source === "spawn" ? "high" : undefined,
        );
        if (source !== "activity") {
          const completed = harness.subagents().find((s) => s.status === "completed");
          assert.equal(
            completed?.modelSelection?.options?.find((o) => o.id === "reasoningEffort")?.value,
            "high",
          );
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "preserves a subagent result across a trailing empty final, resume, and does not register root as child",
    () =>
      Effect.gen(function* () {
        const resumeChild = yield* Deferred.make<void>();
        const {
          harness,
          thread,
          hasPendingBackgroundWork,
          continuationRequests,
          continuationSignal,
        } = yield* openCodexHarness({
          scenario: "codex-resume-subagent",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitSubagentStarted({
                  parentThreadId: threadId,
                  parentTurnId: turnId,
                  childThreadId,
                  childTurnId: "child-turn-1",
                });
                // Child messaging root must never register root as a child thread.
                yield* controller.emitItem({
                  phase: "completed",
                  threadId: childThreadId,
                  turnId: "child-turn-1",
                  item: {
                    type: "subAgentActivity",
                    id: "child-messages-root",
                    kind: "interacted",
                    agentThreadId: threadId,
                    agentPath: "/root",
                  },
                });
                yield* controller.emitAgentText({
                  threadId: childThreadId,
                  turnId: "child-turn-1",
                  text: "CODEX_FIRST_DONE",
                });
                yield* controller.emitItem({
                  phase: "completed",
                  threadId: childThreadId,
                  turnId: "child-turn-1",
                  item: { type: "agentMessage", id: "empty-final", text: "", memoryCitation: null },
                });
                yield* controller.completeTurn({
                  threadId: childThreadId,
                  turnId: "child-turn-1",
                  status: "completed",
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                yield* controller.schedule(
                  Deferred.await(resumeChild).pipe(
                    Effect.andThen(
                      controller.emitTurnStarted({
                        threadId: childThreadId,
                        turnId: "child-turn-2",
                        startedAt: 1_782_622_470,
                      }),
                    ),
                    Effect.andThen(
                      controller.emitAgentText({
                        threadId: childThreadId,
                        turnId: "child-turn-2",
                        text: "CODEX_RESUME_DONE",
                      }),
                    ),
                    Effect.andThen(
                      controller.completeTurn({
                        threadId: childThreadId,
                        turnId: "child-turn-2",
                        status: "completed",
                      }),
                    ),
                  ),
                );
              }),
          },
        });
        yield* thread.turn("Spawn and nudge.");
        assert.lengthOf(harness.eventsOf("app_thread.created"), 1);
        assert.equal(harness.subagents().at(-1)?.result, "CODEX_FIRST_DONE");
        assert.isFalse(yield* hasPendingBackgroundWork);

        yield* Deferred.succeed(resumeChild, undefined);
        yield* Queue.take(continuationSignal);
        assert.equal(harness.subagents().at(-1)?.result, "CODEX_RESUME_DONE");
        assert.isFalse(yield* hasPendingBackgroundWork);
        assert.lengthOf(continuationRequests, 1);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps tracking an existing child resumed on a fresh adapter session", () =>
    Effect.gen(function* () {
      const scenario = "codex-existing-child-after-restart";
      const earlier = yield* openCodexHarness({
        scenario,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitSubagentStarted({
                parentThreadId: threadId,
                parentTurnId: turnId,
                childThreadId,
                childTurnId: "child-turn-1",
              });
              yield* controller.emitAgentText({
                threadId: childThreadId,
                turnId: "child-turn-1",
                text: "CODEX_FIRST_DONE",
              });
              yield* controller.completeTurn({
                threadId: childThreadId,
                turnId: "child-turn-1",
                status: "completed",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* earlier.thread.turn("Spawn.");
      const childAppThreadId = earlier.harness.subagents().at(-1)?.childThreadId;
      const childTurn1 = earlier.harness
        .providerTurns()
        .find((t) => t.providerThreadId !== earlier.thread.currentProviderThread().id);
      assert.equal(childTurn1?.ordinal, 1);

      const restarted = yield* openCodexHarness({
        scenario,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitItem({
                phase: "completed",
                threadId,
                turnId,
                item: {
                  type: "subAgentActivity",
                  id: "followup-after-restart",
                  kind: "interacted",
                  agentThreadId: childThreadId,
                  agentPath: "/root/worker",
                },
              });
              yield* controller.emitTurnStarted({
                threadId: childThreadId,
                turnId: "child-turn-2",
              });
              yield* controller.emitAgentText({
                threadId: childThreadId,
                turnId: "child-turn-2",
                text: "CODEX_AFTER_RESTART",
              });
              yield* controller.completeTurn({
                threadId: childThreadId,
                turnId: "child-turn-2",
                status: "completed",
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      const now = yield* DateTime.now;
      yield* restarted.harness.session.startTurn({
        appThread: restarted.thread.appThread,
        threadId: restarted.thread.threadId,
        runId: RunId.make("run-after-restart"),
        runOrdinal: 1,
        providerTurnOrdinal: 1,
        attemptId: RunAttemptId.make("attempt-after-restart"),
        rootNodeId: NodeId.make("node-after-restart"),
        providerThread: restarted.thread.currentProviderThread(),
        message: AdapterHarness.turnMessage("Nudge."),
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
        readLatestProviderTurnOrdinal: (query) =>
          Effect.succeed(
            query.threadId === childAppThreadId &&
              query.providerThreadId === childTurn1?.providerThreadId
              ? 1
              : 0,
          ),
      });
      void now;
      yield* restarted.harness.awaitEventOf("turn.terminal");
      assert.isTrue(
        restarted.harness
          .eventsOf("message.updated")
          .some(
            (e) =>
              e.message.threadId === childAppThreadId && e.message.text === "CODEX_AFTER_RESTART",
          ),
      );
      assert.isTrue(
        restarted.harness
          .eventsOf("app_thread.created")
          .some((e) => e.appThread.id === childAppThreadId && e.createOnly === true),
      );
      assert.isTrue(
        restarted.harness
          .eventsOf("provider_turn.updated")
          .some((e) => e.threadId === childAppThreadId && e.providerTurn.ordinal === 2),
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("does not leave a finished child running when a fresh session only messages it", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "codex-message-finished-child-after-restart",
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              for (const phase of ["started", "completed"] as const) {
                yield* controller.emitItem({
                  phase,
                  threadId,
                  turnId,
                  item: {
                    type: "subAgentActivity",
                    id: "message-after-restart",
                    kind: "interacted",
                    agentThreadId: childThreadId,
                    agentPath: "/root/worker",
                  },
                });
              }
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("Message the finished worker.");
      assert.notEqual(harness.subagents().at(-1)?.status, "running");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("interrupts a messaged child that wakes after Stop without recording it", () =>
    Effect.gen(function* () {
      const interruptedTurn = yield* Deferred.make<string>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "codex-messaged-child-wakes-after-stop",
        client: {
          onTurnInterrupt: ({ turnId }) => Deferred.succeed(interruptedTurn, turnId),
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitItem({
                phase: "started",
                threadId,
                turnId,
                item: {
                  type: "subAgentActivity",
                  id: "message-before-stop",
                  kind: "interacted",
                  agentThreadId: childThreadId,
                  agentPath: "/root/worker",
                },
              });
              yield* controller.completeTurn({ threadId, turnId, status: "interrupted" });
            }),
        },
      });
      yield* thread.turn("Message the finished worker.");
      yield* controller.emitTurnStarted({ threadId: childThreadId, turnId: "late-child-turn" });
      assert.equal(yield* Deferred.await(interruptedTurn), "late-child-turn");
      assert.lengthOf(harness.subagents(), 0);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { mode: "shutdown" as const, expectedStatus: "cancelled" as const },
    { mode: "stale-running" as const, expectedStatus: "completed" as const },
    { mode: "duplicate-completed" as const, expectedStatus: "completed" as const },
  ])("normalizes subagent $mode without losing its lifecycle", ({ mode, expectedStatus }) =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: `subagent-norm-${mode}`,
        client: {
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitSubagentStarted({
                parentThreadId: threadId,
                parentTurnId: turnId,
                childThreadId,
              });
              const emitState = (status: string, id: string) =>
                controller.emitItem({
                  phase: "completed",
                  threadId,
                  turnId,
                  item: {
                    type: "collabAgentToolCall",
                    id,
                    tool: "listAgents",
                    status: "completed",
                    senderThreadId: threadId,
                    receiverThreadIds: [childThreadId],
                    agentsStates: { [childThreadId]: { status, message: null } },
                  },
                });
              if (mode === "shutdown") {
                yield* emitState("shutdown", "status-update");
              } else {
                yield* emitState("completed", "child-completed");
                yield* emitState(mode === "stale-running" ? "running" : "completed", "trailing");
              }
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
            }),
        },
      });
      yield* thread.turn("Check.");
      const latest = harness.subagents().at(-1)!;
      assert.equal(latest.status, expectedStatus);
      if (mode === "duplicate-completed") {
        const first = harness.subagents().find((s) => s.status === "completed")!;
        assert.equal(
          DateTime.toEpochMillis(latest.completedAt!),
          DateTime.toEpochMillis(first.completedAt!),
        );
      }
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "rolling back a thread interrupts a native subagent still running after its parent turn",
    () =>
      Effect.gen(function* () {
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: "codex-rollback-running-subagent",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitSubagentStarted({
                  parentThreadId: threadId,
                  parentTurnId: turnId,
                  childThreadId,
                  childTurnId: "child-turn-running",
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
            onRequest: (method, _params, _ctrl, fallback) =>
              method === "thread/turns/list"
                ? Effect.succeed({
                    data: [
                      { id: "fake-codex-turn-1", items: [], status: "completed", error: null },
                    ],
                    nextCursor: null,
                  })
                : fallback(),
          },
        });
        yield* thread.turn("Spawn.");
        const parentStillWorks = harness.session.hasPendingBackgroundWorkForThread!(
          thread.currentProviderThread(),
        );
        assert.isTrue(yield* parentStillWorks);
        const rootTurn = makeSourceTurn({
          id: "provider-turn-root",
          ordinal: 1,
          nativeId: "fake-codex-turn-1",
          providerThreadId: thread.currentProviderThread().id,
          now: yield* DateTime.now,
        });
        yield* thread.rollback(
          { type: "thread_start", checkpointId: CheckpointId.make("cp-1"), appRunOrdinal: 0 },
          [rootTurn],
        );
        assert.isTrue(
          controller
            .requests()
            .some(
              (r) =>
                r.method === "turn/interrupt" &&
                (r.params as { threadId?: string })?.threadId === childThreadId,
            ),
        );
        const interruptedChild = yield* harness.awaitEventOf(
          "provider_turn.updated",
          (e) =>
            e.providerTurn.nativeTurnRef?.nativeId === "child-turn-running" &&
            e.providerTurn.status === "interrupted",
        );
        assert.equal(interruptedChild.providerTurn.status, "interrupted");
        assert.isFalse(yield* parentStillWorks);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["idle", "working on a later turn"] as const)(
    "Stop ends native subagents that outlived their parent turn while the root is %s",
    (root) =>
      Effect.gen(function* () {
        let rootTurns = 0;
        const { harness, thread, controller, continuationRequests, hasPendingBackgroundWork } =
          yield* openCodexHarness({
            scenario: `codex-stop-settled-parent-${root.replaceAll(" ", "-")}`,
            client: {
              onTurnStart: ({ threadId, turnId, controller }) =>
                Effect.gen(function* () {
                  rootTurns += 1;
                  if (rootTurns > 1) return;
                  yield* controller.emitSubagentStarted({
                    parentThreadId: threadId,
                    parentTurnId: turnId,
                    childThreadId,
                    childTurnId: "worker-turn",
                  });
                  yield* controller.emitCommand({
                    threadId: childThreadId,
                    turnId: "worker-turn",
                    id: "worker-command",
                    command: "sleep 300",
                    processId: "4242",
                    status: "inProgress",
                  });
                  yield* controller.emitSubagentStarted({
                    parentThreadId: threadId,
                    parentTurnId: turnId,
                    childThreadId: "native-lead-thread",
                    childTurnId: "lead-turn",
                    agentPath: "/root/lead",
                  });
                  yield* controller.emitSubagentStarted({
                    parentThreadId: "native-lead-thread",
                    parentTurnId: "lead-turn",
                    childThreadId: "native-nested-thread",
                    childTurnId: "nested-turn",
                    agentPath: "/root/lead/nested",
                  });
                  yield* controller.completeTurn({
                    threadId: "native-lead-thread",
                    turnId: "lead-turn",
                  });
                  yield* controller.completeTurn({ threadId, turnId });
                }),
              onTurnInterrupt: ({ threadId, turnId, controller }) =>
                controller.completeTurn({
                  threadId,
                  turnId,
                  // A child that fails while being stopped must not wake the parent either.
                  status: turnId === "worker-turn" ? "failed" : "interrupted",
                }),
            },
          });
        const { terminal } = yield* thread.turn("Spawn.");
        assert.isTrue(yield* hasPendingBackgroundWork);
        let providerTurnId = terminal.providerTurnId;
        if (root !== "idle") {
          const later = yield* thread.startTurn("Keep going.");
          yield* later.awaitStarted();
          providerTurnId = yield* deriveCodexTurnId("fake-codex-turn-2");
        }

        yield* harness.session.interruptTurn({
          providerThread: thread.currentProviderThread(),
          providerTurnId,
          requestRuntimeRestart: true,
        });

        const requested = (method: string, key: string) =>
          controller
            .requests()
            .filter((request) => request.method === method)
            .map((request) => (request.params as Record<string, unknown>)[key]);
        assert.sameMembers(requested("turn/interrupt", "turnId"), [
          "worker-turn",
          "nested-turn",
          ...(root === "idle" ? [] : ["fake-codex-turn-2"]),
        ]);
        assert.deepEqual(requested("thread/backgroundTerminals/terminate", "processId"), ["4242"]);
        assert.isFalse(yield* hasPendingBackgroundWork);
        assert.isEmpty(continuationRequests);
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps an outliving subagent open until Codex confirms Stop", () =>
    Effect.gen(function* () {
      const { harness, thread, controller, continuationRequests, hasPendingBackgroundWork } =
        yield* openCodexHarness({
          scenario: "codex-stop-settled-parent-unconfirmed",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.emitSubagentStarted({
                  parentThreadId: threadId,
                  parentTurnId: turnId,
                  childThreadId,
                  childTurnId: "worker-turn",
                });
                yield* controller.completeTurn({ threadId, turnId });
              }),
          },
        });
      const { terminal } = yield* thread.turn("Spawn.");
      const stopping = yield* harness.session
        .interruptTurn({
          providerThread: thread.currentProviderThread(),
          providerTurnId: terminal.providerTurnId,
          requestRuntimeRestart: true,
        })
        .pipe(Effect.result, Effect.forkScoped);
      yield* TestClock.adjust("10 seconds");
      const stopped = yield* Fiber.join(stopping);
      assert.equal(
        stopped._tag === "Failure" ? stopped.failure._tag : "confirmed",
        "ProviderAdapterInterruptTimeoutError",
      );
      assert.equal(harness.subagents().at(-1)?.status, "running");

      yield* controller.completeTurn({ threadId: childThreadId, turnId: "worker-turn" });
      yield* harness.awaitEventOf(
        "subagent.updated",
        (event) => event.subagent.status === "interrupted",
      );
      assert.isFalse(yield* hasPendingBackgroundWork);
      assert.isEmpty(continuationRequests);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("unarchives an unloaded Codex thread before rolling it back or forking it", () =>
    Effect.gen(function* () {
      let resumeAttempts = 0;
      let forkAttempts = 0;
      const { thread, controller } = yield* openCodexHarness({
        scenario: "codex-archived-rollback-and-fork",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            const id =
              (params as { readonly threadId?: string })?.threadId ?? "fake-codex-thread-1";
            if (method === "thread/read") {
              return Effect.succeed({
                thread: {
                  id,
                  historyMode: "paginated",
                  status: { type: "notLoaded" },
                  cwd: "/archived-project",
                },
              });
            }
            if (method === "thread/resume" && resumeAttempts++ === 0) {
              return Effect.fail(codexRpcError(method, -32600, `session ${id} is archived`));
            }
            if (method === "thread/fork" && forkAttempts++ === 0) {
              return Effect.fail(codexRpcError(method, -32600, `session ${id} is archived`));
            }
            if (method === "thread/turns/list") {
              return Effect.succeed({
                data: [
                  { id: "native-turn-second", items: [], status: "completed", error: null },
                  { id: "native-turn-first", items: [], status: "completed", error: null },
                ],
                nextCursor: null,
              });
            }
            return fallback();
          },
        },
      });
      const now = yield* DateTime.now;
      const firstTurn = makeSourceTurn({
        id: "provider-turn-first",
        ordinal: 1,
        nativeId: "native-turn-first",
        providerThreadId: thread.currentProviderThread().id,
        now,
      });
      const secondTurn = makeSourceTurn({
        id: "provider-turn-second",
        ordinal: 2,
        nativeId: "native-turn-second",
        providerThreadId: thread.currentProviderThread().id,
        now,
      });
      const snapshot = yield* thread.rollback(
        {
          type: "provider_turn",
          checkpointId: CheckpointId.make("cp-archived"),
          appRunOrdinal: 1,
          providerTurn: firstTurn,
        },
        [firstTurn, secondTurn],
      );
      assert.deepEqual(snapshot.providerThread.nativeConversationHeadRef, firstTurn.nativeTurnRef);
      const lastConfigRead = controller.requests().findLast((r) => r.method === "config/read");
      assert.deepEqual(lastConfigRead?.params, { cwd: "/archived-project", includeLayers: false });

      const forked = yield* thread.fork({
        sourceProviderTurns: [firstTurn],
        providerTurnId: firstTurn.id,
        targetThreadId: ThreadId.make("thread-archived-fork-target"),
      });
      assert.equal(forked.forkedFrom?.providerTurnId, firstTurn.id);
      assert.equal(controller.requests().filter((r) => r.method === "thread/unarchive").length, 2);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    {
      name: "to thread start keeps imported history",
      initialNativeTurns: ["imported-turn", "first-t3-turn"],
      target: "thread_start" as const,
      turns: [{ id: "first-t3", ordinal: 1, nativeId: "first-t3-turn" }],
      expected: ["imported-turn"],
    },
    {
      name: "to a control turn reverts later recorded turns",
      initialNativeTurns: ["kept", "later", "latest"],
      target: "goal-control" as const,
      turns: [
        { id: "latest", ordinal: 4, nativeId: "latest" },
        { id: "kept", ordinal: 1, nativeId: "kept" },
        { id: "goal-control", ordinal: 2, nativeId: null },
        { id: "later", ordinal: 3, nativeId: "later" },
      ],
      expected: ["kept"],
    },
  ])("rewinding Codex twice $name", ({ initialNativeTurns, target, turns, expected }) =>
    Effect.gen(function* () {
      const nativeTurns = [...initialNativeTurns];
      const { thread } = yield* openCodexHarness({
        scenario: `rewind-retry-${target}`,
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            if (method === "thread/turns/list") {
              return Effect.succeed({
                data: nativeTurns
                  .toReversed()
                  .map((id) => ({ id, items: [], status: "completed", error: null })),
                nextCursor: null,
              });
            }
            if (method === "thread/revert") {
              const beforeTurnId =
                (params as { readonly beforeTurnId?: string }).beforeTurnId ?? "";
              const boundary = nativeTurns.indexOf(beforeTurnId);
              assert.isAtLeast(boundary, 0);
              nativeTurns.splice(boundary);
            }
            return fallback();
          },
        },
      });
      const now = yield* DateTime.now;
      const providerThreadTurns = turns.map((t) =>
        makeSourceTurn({ ...t, providerThreadId: thread.currentProviderThread().id, now }),
      );
      const targetTurn = providerThreadTurns.find((t) => t.id === target);
      const rollbackTarget: ProviderAdapter.ProviderAdapterRollbackTarget =
        targetTurn === undefined
          ? { type: "thread_start", checkpointId: CheckpointId.make("cp-rewind"), appRunOrdinal: 0 }
          : {
              type: "provider_turn",
              checkpointId: CheckpointId.make("cp-rewind"),
              appRunOrdinal: targetTurn.ordinal,
              providerTurn: { ...targetTurn, ordinal: 4 },
            };
      yield* thread.rollback(rollbackTarget, providerThreadTurns);
      assert.deepEqual(nativeTurns, expected);
      yield* thread.rollback(rollbackTarget, providerThreadTurns);
      assert.deepEqual(nativeTurns, expected);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each(["completed-later", "unloaded", "second-stop-fails"] as const)(
    "keeps a turn open after an unconfirmed Stop until %s",
    (ending) =>
      Effect.gen(function* () {
        let interrupts = 0;
        const { harness, thread, controller, nativeThreadId } = yield* openCodexHarness({
          scenario: `unconfirmed-stop-${ending}`,
          client: {
            onTurnStart: () => Effect.void,
            onRequest: (method, _params, _ctrl, fallback) => {
              if (method === "turn/interrupt") {
                interrupts += 1;
                if (ending === "second-stop-fails" && interrupts === 2) {
                  return Effect.fail(codexRpcError(method, -32603, "internal error"));
                }
                return Effect.succeed({});
              }
              if (method === "thread/unsubscribe") {
                return Effect.succeed({ status: "unsubscribed" });
              }
              return fallback();
            },
          },
        });
        const turn = yield* thread.startTurn("work");
        yield* turn.awaitStarted();
        const stopping = yield* turn.interrupt().pipe(Effect.result, Effect.forkScoped);
        yield* TestClock.adjust("10 seconds");
        const stopped = yield* Fiber.join(stopping);
        assert.equal(
          stopped._tag === "Failure" ? stopped.failure._tag : "confirmed",
          "ProviderAdapterInterruptTimeoutError",
        );
        assert.isEmpty(harness.terminals());

        if (ending === "second-stop-fails") {
          const second = yield* turn.interrupt().pipe(Effect.result);
          assert.equal(second._tag, "Failure");
          assert.isEmpty(harness.terminals());
        }
        if (ending === "unloaded") {
          yield* harness.session.unloadThread!({ providerThread: thread.currentProviderThread() });
        } else {
          yield* controller.completeTurn({
            threadId: nativeThreadId(),
            turnId: "fake-codex-turn-1",
            status: "completed",
          });
        }
        assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter native goals", () => {
  const objective = "Ship the feature";
  const codexGoal = (threadId: string, status: string, tokensUsed = 0) => ({
    threadId,
    objective,
    status,
    tokenBudget: null,
    tokensUsed,
    timeUsedSeconds: 3,
    createdAt: 1_782_622_440,
    updatedAt: 1_782_622_450,
  });
  const providerGoals = (harness: AdapterHarness.AdapterHarness) =>
    harness.eventsOf("provider_thread.updated").map((e) => e.providerThread.goal?.status ?? null);

  it.effect("keeps a /goal run open across turns Codex continues on its own", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "goal-continuation",
        client: {
          onRequest: (method, params, _ctrl, fallback) => {
            if (method === "thread/goal/set") {
              const p = params as { readonly threadId: string; readonly status?: string };
              return Effect.succeed({ goal: codexGoal(p.threadId, p.status ?? "active") });
            }
            return fallback();
          },
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitGoalUpdated({ threadId, turnId, status: "active" });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              yield* controller.emitTurnStarted({ threadId, turnId: "goal-turn-2" });
              yield* controller.emitGoalUpdated({
                threadId,
                turnId: "goal-turn-2",
                status: "complete",
                tokensUsed: 1200,
              });
              yield* controller.completeTurn({
                threadId,
                turnId: "goal-turn-2",
                status: "completed",
              });
            }),
        },
      });
      const { terminal } = yield* thread.turn(`/goal ${objective}`);
      assert.equal(terminal.status, "completed");
      assert.equal(terminal.providerTurnId, yield* deriveCodexTurnId("goal-turn-2"));
      assert.lengthOf(
        harness
          .eventsOf("provider_turn.updated")
          .filter((e) => e.providerTurn.status === "running"),
        2,
      );
      assert.notInclude(providerGoals(harness), "paused");
      assert.equal(providerGoals(harness).at(-1), "complete");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "reactivates a blocked goal on /goal resume and skips reactivation if blocked during start",
    () =>
      Effect.gen(function* () {
        const { thread, controller } = yield* openCodexHarness({
          scenario: "goal-resume-blocked",
          client: {
            onRequest: (method, params, _ctrl, fallback) => {
              if (method === "thread/goal/get") {
                const p = params as { readonly threadId: string };
                return Effect.succeed({ goal: codexGoal(p.threadId, "blocked", 10) });
              }
              if (method === "thread/goal/set") {
                const p = params as { readonly threadId: string; readonly status: string };
                return Effect.succeed({ goal: codexGoal(p.threadId, p.status, 10) });
              }
              return fallback();
            },
          },
        });
        yield* thread.startTurn("/goal resume");
        assert.isTrue(
          controller
            .requests()
            .some(
              (r) =>
                r.method === "thread/goal/set" &&
                (r.params as { readonly status?: string })?.status === "active",
            ),
        );

        // If Codex blocks the goal while the first turn starts, T3 must not overwrite it back to active.
        const blocked = yield* openCodexHarness({
          scenario: "goal-blocked-during-start",
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              if (method === "thread/goal/set") {
                const p = params as { readonly threadId: string; readonly status: string };
                return Effect.succeed({ goal: codexGoal(p.threadId, p.status) });
              }
              if (method === "turn/start") {
                const threadId = (params as { readonly threadId: string }).threadId;
                return ctrl
                  .emitGoalUpdated({ threadId, turnId: "fake-codex-turn-1", status: "blocked" })
                  .pipe(Effect.andThen(fallback()));
              }
              return fallback();
            },
          },
        });
        yield* blocked.thread.startTurn(`/goal ${objective}`);
        assert.isFalse(
          blocked.controller
            .requests()
            .some(
              (r) =>
                r.method === "thread/goal/set" &&
                (r.params as { readonly status?: string })?.status === "active",
            ),
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("pauses an active goal before Stop and routes Stop to the continued goal turn", () =>
    Effect.gen(function* () {
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "goal-stop-after-continuation",
        client: {
          onRequest: (method, params, _ctrl, fallback) =>
            method === "thread/goal/set"
              ? Effect.succeed({
                  goal: codexGoal(
                    (params as { readonly threadId: string }).threadId,
                    (params as { readonly status: string }).status,
                    11,
                  ),
                })
              : fallback(),
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitGoalUpdated({
                threadId,
                turnId,
                status: "active",
                tokensUsed: 10,
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              yield* controller.emitTurnStarted({ threadId, turnId: "goal-turn-b" });
              yield* controller.emitGoalUpdated({
                threadId,
                turnId: "goal-turn-b",
                status: "active",
                tokensUsed: 11,
              });
            }),
          onTurnInterrupt: ({ threadId, turnId, controller }) =>
            controller.completeTurn({ threadId, turnId, status: "interrupted" }),
        },
      });
      const turn = yield* thread.startTurn("Keep going");
      yield* harness.awaitEventOf(
        "provider_thread.updated",
        (e) => e.providerThread.goal?.tokensUsed === 11,
      );
      yield* turn.interrupt({
        providerTurnId: yield* deriveCodexTurnId("fake-codex-turn-1"),
        requestRuntimeRestart: true,
      });
      assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
      const methods = controller.requests().map((r) => r.method);
      assert.deepEqual(methods.slice(-2), ["thread/goal/set", "turn/interrupt"]);
      const interruptReq = controller.requests().at(-1)?.params as { readonly turnId?: string };
      assert.equal(interruptReq?.turnId, "goal-turn-b");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("pauses a goal Codex does not continue before its run settles", () =>
    Effect.gen(function* () {
      const { harness, thread } = yield* openCodexHarness({
        scenario: "goal-continuation-expired",
        client: {
          onRequest: (method, params, _ctrl, fallback) =>
            method === "thread/goal/set"
              ? Effect.succeed({
                  goal: codexGoal((params as { readonly threadId: string }).threadId, "paused", 11),
                })
              : fallback(),
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.emitGoalUpdated({
                threadId,
                turnId,
                status: "active",
                tokensUsed: 10,
              });
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              yield* controller.emitGoalUpdated({ threadId, status: "active", tokensUsed: 11 });
            }),
        },
      });
      const turn = yield* thread.startTurn("Keep going");
      yield* harness.awaitEventOf(
        "provider_thread.updated",
        (e) => e.providerThread.goal?.tokensUsed === 11,
      );
      assert.isEmpty(harness.terminals());
      yield* TestClock.adjust("5 seconds");
      assert.equal((yield* turn.awaitTerminal()).status, "completed");
      assert.deepEqual(providerGoals(harness), ["active", "active", "paused"]);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "pauses a goal at once while a delegated task will wake the thread and resumes on wake",
    () =>
      Effect.gen(function* () {
        const lookupStarted = yield* Deferred.make<void>();
        const lookupAnswered = yield* Deferred.make<void>();
        let turnNum = 0;
        const { harness, thread } = yield* openCodexHarness({
          scenario: "goal-paused-for-wake",
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              const p = params as { readonly threadId?: string; readonly status?: string };
              if (method === "thread/goal/get") {
                return Effect.succeed({ goal: codexGoal(p.threadId!, "paused", 10) });
              }
              if (method === "thread/goal/set") {
                const goal = codexGoal(p.threadId!, p.status!, 10);
                return (
                  p.status === "active"
                    ? ctrl.schedule(
                        ctrl.emitGoalUpdated({
                          threadId: p.threadId!,
                          status: "active",
                          tokensUsed: 10,
                        }),
                      )
                    : Effect.void
                ).pipe(Effect.as({ goal }));
              }
              return fallback();
            },
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                if (turnNum++ === 0) {
                  yield* controller.emitGoalUpdated({
                    threadId,
                    turnId,
                    status: "active",
                    tokensUsed: 10,
                  });
                  yield* controller.completeTurn({ threadId, turnId, status: "completed" });
                  yield* controller.emitTurnStarted({ threadId, turnId: "goal-turn-2" });
                  return;
                }
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
            onTurnInterrupt: ({ threadId, turnId, controller }) =>
              controller.completeTurn({ threadId, turnId, status: "interrupted" }),
          },
        });
        yield* (yield* McpProviderSessions.McpProviderSessions).set({
          environmentId: EnvironmentId.make("test"),
          threadId: thread.threadId,
          providerSessionId: "wake-session",
          providerInstanceId: ProviderInstanceId.make("codex"),
          endpoint: "http://127.0.0.1:43123/mcp",
          authorizationHeader: "Bearer test",
          browserToolsAvailable: true,
          hasPendingWake: Deferred.succeed(lookupStarted, undefined).pipe(
            Effect.andThen(Deferred.await(lookupAnswered)),
            Effect.as(true),
          ),
        });
        const turn = yield* thread.startTurn("Delegate and wait");
        yield* Deferred.await(lookupStarted);
        yield* Deferred.succeed(lookupAnswered, undefined);
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        assert.isTrue(
          harness.eventsOf("provider_thread.updated").at(-1)?.providerThread.goal?.resumeOnWake,
        );
        yield* thread.turn("/goal");
        yield* thread.turn("Child finished");
        yield* harness.awaitEventOf(
          "provider_thread.updated",
          (e) => e.providerThread.goal?.status === "active",
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { name: "worker wake", resumeOnWake: true, activates: true },
    { name: "operator pause", resumeOnWake: false, activates: false },
  ])(
    "handles a persisted paused goal after adapter restart ($name)",
    ({ resumeOnWake, activates }) =>
      Effect.gen(function* () {
        const { harness, thread } = yield* openCodexHarness({
          scenario: `durable-goal-${resumeOnWake}`,
          client: {
            onRequest: (method, params, ctrl, fallback) => {
              const p = params as { readonly threadId?: string; readonly status?: string };
              if (method === "thread/goal/get") {
                return Effect.succeed({ goal: codexGoal(p.threadId!, "paused", 10) });
              }
              if (method === "thread/goal/set") {
                return ctrl
                  .schedule(
                    ctrl.emitGoalUpdated({
                      threadId: p.threadId!,
                      status: "complete",
                      tokensUsed: 11,
                    }),
                  )
                  .pipe(Effect.as({ goal: codexGoal(p.threadId!, p.status!, 10) }));
              }
              return fallback();
            },
          },
        });
        const providerThread = {
          ...thread.currentProviderThread(),
          goal: {
            objective,
            status: "paused" as const,
            tokensUsed: 10,
            tokenBudget: null,
            timeUsedSeconds: 3,
            ...(resumeOnWake ? { resumeOnWake: true as const } : {}),
          },
        };
        const turnInput = (yield* thread.startTurn("Child finished")).input;
        void turnInput;
        // Start directly with the persisted goal metadata on a fresh thread object.
        yield* harness.session.startTurn({
          ...turnInput,
          runId: RunId.make("run-durable-goal"),
          attemptId: RunAttemptId.make("attempt-durable-goal"),
          rootNodeId: NodeId.make("node-durable-goal"),
          runOrdinal: 2,
          providerTurnOrdinal: 2,
          providerThread,
        });
        yield* harness.awaitEventOf("turn.terminal", (e) => e.runOrdinal === 2);
        if (activates) {
          assert.equal(providerGoals(harness).at(-1), "complete");
        } else {
          assert.notInclude(providerGoals(harness), "active");
        }
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  // regression: #21865 goal turns Codex continues after a server restart ran with no UI
  it.effect("pauses an orphan goal turn Codex starts on a resumed thread", () =>
    Effect.gen(function* () {
      const interrupted = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: "goal-turn-after-resume",
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const p = params as { readonly threadId?: string };
            if (method === "thread/resume") {
              return ctrl
                .schedule(
                  Effect.gen(function* () {
                    yield* ctrl.emitGoalUpdated({
                      threadId: p.threadId!,
                      status: "active",
                      tokensUsed: 10,
                    });
                    yield* ctrl.emitTurnStarted({
                      threadId: p.threadId!,
                      turnId: "orphan-goal-turn",
                    });
                  }),
                )
                .pipe(Effect.as({ thread: { id: p.threadId!, updatedAt: 1_782_622_450 } }));
            }
            if (method === "thread/goal/set") {
              return Effect.succeed({ goal: codexGoal(p.threadId!, "paused", 10) });
            }
            if (method === "turn/interrupt") {
              return Deferred.succeed(interrupted, undefined).pipe(
                Effect.andThen(
                  ctrl.schedule(
                    ctrl.completeTurn({
                      threadId: p.threadId!,
                      turnId: "orphan-goal-turn",
                      status: "interrupted",
                    }),
                  ),
                ),
                Effect.as({}),
              );
            }
            return fallback();
          },
        },
      });
      yield* thread.resume();
      yield* Deferred.await(interrupted);
      assert.deepEqual(
        controller
          .requests()
          .slice(-2)
          .map((r) => r.method),
        ["thread/goal/set", "turn/interrupt"],
      );
      assert.include(providerGoals(harness), "active");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    {
      name: "continues an active goal on restart",
      goal: "active" as const,
      other: false,
      stopped: false,
    },
    { name: "leaves a paused goal paused", goal: "paused" as const, other: false, stopped: false },
    {
      name: "pauses the goal when another run takes the thread",
      goal: "active" as const,
      other: true,
      stopped: false,
    },
    {
      name: "pauses the goal when the restart run stops first",
      goal: "active" as const,
      other: false,
      stopped: true,
    },
  ])("after a restart, $name", ({ goal, other, stopped }) =>
    Effect.gen(function* () {
      const active = goal === "active";
      const pausesGoal = other || stopped;
      const orphanInterrupted = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: `goal-restart-${goal}-${other}-${stopped}`,
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const p = params as { readonly threadId?: string; readonly turnId?: string };
            if (method === "thread/resume") {
              return ctrl
                .schedule(
                  Effect.gen(function* () {
                    yield* ctrl.emitGoalUpdated({
                      threadId: p.threadId!,
                      status: goal,
                      tokensUsed: 10,
                    });
                    if (active) {
                      yield* ctrl.emitTurnStarted({
                        threadId: p.threadId!,
                        turnId: "codex-goal-turn",
                      });
                    }
                  }),
                )
                .pipe(Effect.as({ thread: { id: p.threadId!, updatedAt: 1_782_622_450 } }));
            }
            if (method === "turn/interrupt") {
              return Deferred.succeed(orphanInterrupted, undefined).pipe(
                Effect.andThen(
                  ctrl.schedule(
                    ctrl.completeTurn({
                      threadId: p.threadId!,
                      turnId: p.turnId ?? "codex-goal-turn",
                      status: "interrupted",
                    }),
                  ),
                ),
                Effect.as({}),
              );
            }
            if (method === "thread/goal/set") {
              return Effect.succeed({ goal: codexGoal(p.threadId!, "paused", 10) });
            }
            return fallback();
          },
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              if (active && !pausesGoal) {
                yield* controller.emitTurnStarted({ threadId, turnId: "goal-turn-2" });
                yield* controller.emitGoalUpdated({
                  threadId,
                  turnId: "goal-turn-2",
                  status: "complete",
                  tokensUsed: 1200,
                });
                yield* controller.completeTurn({
                  threadId,
                  turnId: "goal-turn-2",
                  status: "completed",
                });
              }
            }),
        },
      });
      const restartRunId = RunId.make("run-restart-continuation");
      yield* thread.resume({
        runtimePolicy: { runtimeMode: "approval-required" },
        restartContinuationRunId: restartRunId,
      });
      if (active) yield* Deferred.await(orphanInterrupted);

      if (stopped) {
        yield* harness.session.endRestartLoad!({
          providerThread: thread.currentProviderThread(),
          runId: RunId.make("other"),
        });
        assert.isFalse(controller.requests().some((r) => r.method === "thread/goal/set"));
        yield* harness.session.endRestartLoad!({
          providerThread: thread.currentProviderThread(),
          runId: restartRunId,
        });
        yield* harness.awaitEventOf(
          "provider_thread.updated",
          (e) => e.sessionScoped === true && e.providerThread.goal?.status === "paused",
        );
      } else if (other) {
        yield* thread.turn("What is the status?");
      } else {
        yield* thread.turn("Continue where you left off.", {
          runId: restartRunId,
          restartContinuationOfRunId: RunId.make("run-before-restart"),
        });
      }
      assert.equal(
        controller.requests().filter((r) => r.method === "thread/goal/set").length,
        pausesGoal ? 1 : 0,
      );
      const projectedGoal = harness.eventsOf("provider_thread.updated").at(-1)?.providerThread.goal;
      assert.equal(projectedGoal?.status, pausesGoal || !active ? "paused" : "complete");
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { mode: "read-fails-retries" as const, error: "Internal error" },
    { mode: "goals-disabled" as const, error: "goals feature is disabled" },
    { mode: "pause-fails-retries" as const, error: "Internal error" },
  ])("handles restart-load goal RPC errors ($mode)", ({ mode, error }) =>
    Effect.gen(function* () {
      let goalGets = 0;
      let goalSets = 0;
      const orphanInterrupted = yield* Deferred.make<void>();
      const { harness, thread, controller } = yield* openCodexHarness({
        scenario: `goal-restart-err-${mode}`,
        client: {
          onRequest: (method, params, ctrl, fallback) => {
            const p = params as { readonly threadId?: string; readonly turnId?: string };
            if (method === "thread/resume") {
              return (
                mode === "pause-fails-retries"
                  ? ctrl.schedule(
                      Effect.gen(function* () {
                        yield* ctrl.emitGoalUpdated({
                          threadId: p.threadId!,
                          status: "active",
                          tokensUsed: 10,
                        });
                        yield* ctrl.emitTurnStarted({
                          threadId: p.threadId!,
                          turnId: "codex-goal-turn",
                        });
                      }),
                    )
                  : Effect.void
              ).pipe(Effect.as({ thread: { id: p.threadId!, updatedAt: 1_782_622_450 } }));
            }
            if (method === "turn/interrupt") {
              return Deferred.succeed(orphanInterrupted, undefined).pipe(
                Effect.andThen(
                  ctrl.schedule(
                    ctrl.completeTurn({
                      threadId: p.threadId!,
                      turnId: p.turnId ?? "codex-goal-turn",
                      status: "interrupted",
                    }),
                  ),
                ),
                Effect.as({}),
              );
            }
            if (method === "thread/goal/get") {
              goalGets += 1;
              if (mode === "goals-disabled" || (mode === "read-fails-retries" && goalGets === 1)) {
                return Effect.fail(codexRpcError(method, -32600, error));
              }
              return Effect.succeed({ goal: codexGoal(p.threadId!, "active", 10) });
            }
            if (method === "thread/goal/set") {
              goalSets += 1;
              if (mode === "pause-fails-retries" && goalSets === 1) {
                return Effect.fail(codexRpcError(method, -32600, error));
              }
              return Effect.succeed({ goal: codexGoal(p.threadId!, "paused", 10) });
            }
            return fallback();
          },
          onTurnStart: ({ threadId, turnId, controller }) =>
            Effect.gen(function* () {
              yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              if (mode === "read-fails-retries") {
                yield* controller.emitTurnStarted({ threadId, turnId: "goal-turn-2" });
                yield* controller.emitGoalUpdated({
                  threadId,
                  turnId: "goal-turn-2",
                  status: "complete",
                  tokensUsed: 1200,
                });
                yield* controller.completeTurn({
                  threadId,
                  turnId: "goal-turn-2",
                  status: "completed",
                });
              }
            }),
        },
      });
      const restartRunId = RunId.make("run-restart-err");
      yield* thread.resume({
        runtimePolicy: { runtimeMode: "approval-required" },
        restartContinuationRunId: restartRunId,
      });
      if (mode === "read-fails-retries") {
        const failed = yield* thread
          .startTurn("Continue.", {
            runId: restartRunId,
            restartContinuationOfRunId: RunId.make("prev-run"),
          })
          .pipe(Effect.exit);
        assert.isTrue(Exit.isFailure(failed));
        assert.isFalse(controller.requests().some((r) => r.method === "turn/start"));
        const retryRunId = RunId.make("retry-run");
        yield* harness.session.retryRestartLoad!({
          providerThread: thread.currentProviderThread(),
          runId: restartRunId,
          retryRunId,
        });
        yield* thread.turn("Continue.", {
          runId: retryRunId,
          restartContinuationOfRunId: RunId.make("prev-run"),
        });
        assert.equal(providerGoals(harness).at(-1), "complete");
      } else if (mode === "goals-disabled") {
        yield* thread.turn("Continue.", {
          runId: restartRunId,
          restartContinuationOfRunId: RunId.make("prev-run"),
        });
        assert.isUndefined(harness.eventsOf("provider_thread.updated").at(-1)?.providerThread.goal);
      } else {
        yield* Deferred.await(orphanInterrupted);
        yield* harness.session.endRestartLoad!({
          providerThread: thread.currentProviderThread(),
          runId: restartRunId,
        });
        yield* thread.turn("What is the status?");
        assert.equal(goalSets, 2);
        assert.equal(providerGoals(harness).at(-1), "paused");
      }
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "shows the current goal without clearing or replacing it on /goal edit with extra text",
    () =>
      Effect.gen(function* () {
        const { harness, thread, controller } = yield* openCodexHarness({
          scenario: "goal-edit-with-text",
          client: {
            onRequest: (method, params, _ctrl, fallback) => {
              if (method === "thread/goal/get") {
                const p = params as { readonly threadId: string };
                return Effect.succeed({ goal: codexGoal(p.threadId, "active", 42) });
              }
              if (method === "thread/goal/clear") {
                return Effect.succeed({ cleared: true });
              }
              if (method === "thread/goal/set") {
                const p = params as {
                  readonly threadId: string;
                  readonly objective?: string;
                  readonly status?: string;
                };
                return Effect.succeed({
                  goal: {
                    ...codexGoal(p.threadId, p.status ?? "active", 0),
                    objective: p.objective ?? objective,
                  },
                });
              }
              return fallback();
            },
          },
        });
        const turn = yield* thread.startTurn("/goal edit Add a regression test");
        const methods = controller.requests().map((r) => r.method);
        assert.include(methods, "thread/goal/get");
        assert.notInclude(methods, "thread/goal/clear");
        assert.notInclude(methods, "thread/goal/set");
        assert.notInclude(methods, "turn/start");
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        assert.equal(
          harness.eventsOf("provider_thread.updated").at(-1)?.providerThread.goal?.objective,
          objective,
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

describe("CodexAdapter file-change approval paths", () => {
  type FileUpdateChange = CodexSchema.V2FileUpdateChange;
  const addA: FileUpdateChange = { path: "/w/a.ts", kind: { type: "add" }, diff: "export {};" };
  const updateB: FileUpdateChange = {
    path: "/w/b.ts",
    kind: { type: "update", move_path: null },
    diff: "@@",
  };
  const renameC: FileUpdateChange = {
    path: "/w/c.ts",
    kind: { type: "update", move_path: "/w/d.ts" },
    diff: "@@",
  };
  const deleteE: FileUpdateChange = { path: "/w/e.ts", kind: { type: "delete" }, diff: "gone" };

  const emitFileChange = (
    ctrl: Parameters<NonNullable<FakeCodexClientOptions["onTurnStart"]>>[0]["controller"],
    phase: "started" | "completed",
    threadId: string,
    turnId: string,
    id: string,
    changes: ReadonlyArray<FileUpdateChange>,
  ) =>
    ctrl.emitItem({
      phase,
      threadId,
      turnId,
      item: {
        type: "fileChange",
        id,
        status: phase === "started" ? "inProgress" : "completed",
        changes,
      },
    });

  const approvalItem = (
    harness: AdapterHarness.AdapterHarness,
    request: OrchestrationV2RuntimeRequest,
  ) => approvalTurnItems(harness).find((item) => item.requestId === request.id);

  it.effect(
    "answers file-change approval without borrowing another item's paths and matches out-of-order approvals",
    () =>
      Effect.gen(function* () {
        const { harness, thread } = yield* openCodexHarness({
          scenario: "file-approval-paths",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* emitFileChange(controller, "started", threadId, turnId, "patch-a", [
                  renameC,
                  deleteE,
                  addA,
                ]);
                yield* emitFileChange(controller, "started", threadId, turnId, "patch-b", [
                  updateB,
                ]);
                // patch-late has not started yet: must not borrow patch-a/patch-b paths.
                yield* controller.sendServerRequest("item/fileChange/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "patch-late",
                  startedAtMs: 2,
                  reason: null,
                  grantRoot: null,
                });
                yield* controller.sendServerRequest("item/fileChange/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "patch-b",
                  startedAtMs: 2,
                  reason: null,
                  grantRoot: null,
                });
                yield* controller.sendServerRequest("item/fileChange/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "patch-a",
                  startedAtMs: 2,
                  reason: null,
                  grantRoot: null,
                });
                yield* emitFileChange(controller, "completed", threadId, turnId, "patch-a", [
                  renameC,
                  deleteE,
                  addA,
                ]);
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const turn = yield* thread.startTurn("Edit files.");
        const seen: Array<OrchestrationV2RuntimeRequest> = [];
        for (let i = 0; i < 3; i++) {
          const req = yield* turn.awaitRequest((r) => !seen.some((s) => s.id === r.id));
          seen.push(req);
          yield* turn.respond({ requestId: req.id, decision: "accept" });
        }
        yield* turn.awaitTerminal();
        assert.deepEqual(
          seen.map((req) => [req.nativeRequestRef?.nativeId, approvalItem(harness, req)?.prompt]),
          [
            ["patch-late", undefined],
            ["patch-b", "update /w/b.ts"],
            ["patch-a", "add /w/a.ts\nupdate /w/c.ts -> /w/d.ts\ndelete /w/e.ts"],
          ],
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "keeps every path of a multi-file patch and treats patch-like contents of a lone added file as added lines",
    () =>
      Effect.gen(function* () {
        const patchContents = "--- /dev/null\n+++ b//w/note.patch\n@@ -0,0 +1 @@\n+payload\n";
        const { harness, thread } = yield* openCodexHarness({
          scenario: "file-change-diffs",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* emitFileChange(controller, "started", threadId, turnId, "multi", [
                  renameC,
                  deleteE,
                  addA,
                ]);
                yield* emitFileChange(controller, "completed", threadId, turnId, "multi", [
                  renameC,
                  deleteE,
                  addA,
                ]);
                const single: Array<FileUpdateChange> = [
                  { path: "/w/note.patch", kind: { type: "add" }, diff: patchContents },
                ];
                yield* emitFileChange(controller, "started", threadId, turnId, "single", single);
                yield* emitFileChange(controller, "completed", threadId, turnId, "single", single);
                yield* emitFileChange(controller, "started", threadId, turnId, "moved", [renameC]);
                yield* emitFileChange(controller, "completed", threadId, turnId, "moved", [
                  renameC,
                ]);
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        yield* thread.turn("Edit.");
        const fileChanges = harness.turnItems().filter((item) => item.type === "file_change");
        assert.lengthOf(fileChanges, 3);
        assert.equal(
          fileChanges[0]?.type === "file_change" ? fileChanges[0].fileName : undefined,
          "/w/c.ts",
        );
        assert.deepEqual(
          fileChanges[0]?.type === "file_change" ? fileChanges[0].changes : undefined,
          [
            { operation: "update", path: "/w/d.ts", oldPath: "/w/c.ts" },
            { operation: "delete", path: "/w/e.ts" },
            { operation: "add", path: "/w/a.ts" },
          ],
        );
        assert.equal(
          fileChanges[1]?.type === "file_change" ? fileChanges[1].diffStr : undefined,
          [
            'diff --git "a//w/note.patch" "b//w/note.patch"',
            "new file mode 100644",
            "--- /dev/null",
            '+++ "b//w/note.patch"',
            "@@ -0,0 +1,4 @@",
            "+--- /dev/null",
            "++++ b//w/note.patch",
            "+@@ -0,0 +1 @@",
            "++payload",
            "",
          ].join("\n"),
        );
        assert.equal(
          fileChanges[2]?.type === "file_change" ? fileChanges[2].diffStr : undefined,
          [
            'diff --git "a//w/c.ts" "b//w/d.ts"',
            "similarity index 0%",
            "rename from /w/c.ts",
            "rename to /w/d.ts",
            '--- "a//w/c.ts"',
            '+++ "b//w/d.ts"',
            "@@",
            "",
          ].join("\n"),
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect(
    "shows what an approval grants apart from the model's reason and classifies sandbox entry permissions",
    () =>
      Effect.gen(function* () {
        const reason = "Needed to build the project.";
        const permissions = {
          fileSystem: {
            write: ["/w/out"],
            entries: [
              { access: "write", path: { type: "path", path: "/w/out" } },
              { access: "write", path: { type: "special", value: { kind: "root" } } },
              { access: "read", path: { type: "glob_pattern", pattern: "/w/docs/**/*.md" } },
              { access: "write", path: { type: "special", value: { kind: "unknown", path: "" } } },
            ],
          },
          network: { enabled: true },
        } satisfies CodexSchema.PermissionsRequestApprovalParams["permissions"];
        const manyFiles = Array.from({ length: 21 }, (_, index) => ({
          ...addA,
          path: `/w/${String(index).padStart(2, "0")}.ts`,
        }));
        const { harness, thread } = yield* openCodexHarness({
          scenario: "approval-scope-and-entries",
          client: {
            onTurnStart: ({ threadId, turnId, controller }) =>
              Effect.gen(function* () {
                yield* controller.sendServerRequest("item/permissions/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "permissions",
                  cwd: "/w",
                  startedAtMs: 2,
                  reason,
                  permissions,
                });
                yield* controller.sendServerRequest("item/commandExecution/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "command",
                  cwd: "/w/app",
                  startedAtMs: 2,
                  reason,
                  command: "pnpm install",
                  networkApprovalContext: { host: "example.com", protocol: "https" },
                });
                yield* emitFileChange(controller, "started", threadId, turnId, "patch", manyFiles);
                yield* controller.sendServerRequest("item/fileChange/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "patch",
                  startedAtMs: 2,
                  reason,
                  grantRoot: "/w",
                });
                yield* emitFileChange(
                  controller,
                  "completed",
                  threadId,
                  turnId,
                  "patch",
                  manyFiles,
                );
                yield* controller.sendServerRequest("execCommandApproval", {
                  callId: "legacy",
                  conversationId: threadId,
                  command: ["pnpm", "run", "build"],
                  cwd: "/w/app",
                  parsedCmd: [],
                  reason,
                });
                yield* controller.sendServerRequest("item/permissions/requestApproval", {
                  threadId,
                  turnId,
                  itemId: "read-glob",
                  cwd: "/w",
                  startedAtMs: 2,
                  permissions: {
                    fileSystem: {
                      entries: [
                        { access: "read", path: { type: "glob_pattern", pattern: "/w/docs/**" } },
                      ],
                    },
                  },
                });
                yield* controller.completeTurn({ threadId, turnId, status: "completed" });
              }),
          },
        });
        const turn = yield* thread.startTurn("Approve.");
        const seen: Array<OrchestrationV2RuntimeRequest> = [];
        for (let i = 0; i < 5; i++) {
          const req = yield* turn.awaitRequest((r) => !seen.some((s) => s.id === r.id));
          seen.push(req);
          yield* turn.respond({ requestId: req.id, decision: "accept" });
        }
        yield* turn.awaitTerminal();
        assert.deepEqual(
          seen.slice(0, 4).map((pending) => {
            const item = approvalItem(harness, pending);
            return [item?.prompt, item?.reason];
          }),
          [
            [
              "write /w/out\nwrite / (entire filesystem)\nread /w/docs/**/*.md\nwrite unknown path\nnetwork",
              reason,
            ],
            ["pnpm install\ncwd /w/app\nnetwork https example.com", reason],
            [[...manyFiles.map((file) => `add ${file.path}`), "write /w"].join("\n"), reason],
            ["pnpm run build\ncwd /w/app", reason],
          ],
        );
        assert.equal(seen[0]?.kind, "file-change");
        assert.equal(seen[4]?.kind, "file-read");
      }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );
});

runCodexCancellationForkSuite(openCodexHarness, layerAdapterTest);
runCodexCompactionLoopForkSuite(openCodexHarness, layerAdapterTest);

// Fork: replay-transcript regressions for fork-only Codex behaviour. They also run the
// CodexAdapterV2.fork.testkit.ts suites, which take these harness helpers as inputs.
const replayTranscriptJson = Schema.fromJsonString(CodexReplay.CodexAppServerReplayTranscript);
const encodeReplayTranscriptJson = Schema.encodeEffect(replayTranscriptJson);
const decodeReplayTranscriptJson = Schema.decodeUnknownEffect(replayTranscriptJson);
const encodeStringJson = Schema.encodeEffect(Schema.fromJsonString(Schema.String));

const CODEX_TEST_THREAD_TITLE = "Codex continuation test";

function makeCodexTestAppThread(input: {
  readonly threadId: ThreadId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly now: DateTime.Utc;
}): OrchestrationV2AppThread {
  return {
    createdBy: "user",
    creationSource: "web",
    id: input.threadId,
    projectId: ProjectId.make(`project-${input.threadId}`),
    title: CODEX_TEST_THREAD_TITLE,
    providerInstanceId: CODEX_DEFAULT_INSTANCE_ID,
    modelSelection: CODEX_TEST_MODEL_SELECTION,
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

function makeCodexTestTurnInput(input: {
  readonly threadId: ThreadId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly now: DateTime.Utc;
  readonly attemptId: RunAttemptId;
  readonly text: string;
}): ProviderAdapter.ProviderAdapterTurnInput {
  return {
    appThread: makeCodexTestAppThread(input),
    threadId: input.threadId,
    runId: RunId.make(`run-${input.attemptId}`),
    runOrdinal: 1,
    providerTurnOrdinal: 1,
    attemptId: input.attemptId,
    rootNodeId: NodeId.make(`node-${input.attemptId}`),
    providerThread: input.providerThread,
    message: {
      createdBy: "user",
      creationSource: "web",
      messageId: MessageId.make(`message-${input.attemptId}`),
      text: input.text,
      attachments: [],
    },
    modelSelection: CODEX_TEST_MODEL_SELECTION,
    runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
  };
}

function makeCodexReplayTurn(input: {
  readonly id: string;
  readonly status: "inProgress" | "completed" | "interrupted" | "failed";
}): Record<string, unknown> {
  const terminal =
    input.status === "completed" || input.status === "interrupted" || input.status === "failed";
  return {
    id: input.id,
    items: [],
    itemsView: "notLoaded",
    status: input.status,
    error: null,
    startedAt: 1782622440,
    completedAt: terminal ? 1782622450 : null,
    durationMs: null,
  };
}

function codexReplayPreamble(input: {
  readonly nativeThreadId: string;
  readonly nativeTurnId: string;
  readonly prompt: string;
  readonly sentPrompt?: string;
  /** Fork: queued items that joined the turn, each its own input item. */
  readonly joinedPrompts?: ReadonlyArray<string>;
  readonly inboxBeforePrompt?: boolean;
  readonly turnNotices?: string;
  readonly effort?: string;
  readonly interactionMode?: "plan" | "default";
  readonly turnPolicy?: Pick<
    typeof CodexClient.V2TurnStartParams.Type,
    "approvalPolicy" | "sandboxPolicy" | "additionalContext"
  >;
}): Array<CodexReplay.CodexAppServerReplayEntry> {
  return [
    {
      type: "expect_outbound",
      label: "initialize",
      frame: {
        id: 1,
        method: "initialize",
        params: {
          clientInfo: { name: "T3 Code", title: "T3 Code", version: packageJson.version },
          capabilities: {
            experimentalApi: true,
            optOutNotificationMethods: ["turn/diff/updated"],
            extensions: {
              "io.modelcontextprotocol/ui": { mimeTypes: ["text/html;profile=mcp-app"] },
            },
          },
        },
      },
    },
    {
      type: "emit_inbound",
      label: "initialize",
      frame: {
        id: 1,
        result: {
          userAgent: "T3 Code/0.156.1",
          codexHome: "/tmp/codex-home",
          platformFamily: "unix",
          platformOs: "macos",
        },
      },
    },
    { type: "expect_outbound", label: "initialized", frame: { method: "initialized" } },
    {
      type: "expect_outbound",
      label: "thread/start",
      frame: {
        id: 2,
        method: "thread/start",
        params: { config: CodexAdapter.CODEX_THREAD_CONFIG },
      },
    },
    {
      type: "emit_inbound",
      label: "thread/start",
      frame: {
        id: 2,
        result: {
          thread: {
            id: input.nativeThreadId,
            sessionId: input.nativeThreadId,
            projectId: null,
            forkedFromId: null,
            preview: "",
            ephemeral: false,
            modelProvider: "openai",
            createdAt: 1782622440,
            updatedAt: 1782622440,
            status: { type: "idle" },
            path: `/tmp/${input.nativeThreadId}.jsonl`,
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
        },
      },
    },
    {
      type: "expect_outbound",
      label: "turn/start",
      frame: {
        id: 3,
        method: "turn/start",
        params: {
          threadId: input.nativeThreadId,
          input: [
            ...(input.inboxBeforePrompt
              ? [...(input.joinedPrompts ?? []), input.sentPrompt ?? input.prompt]
              : [input.sentPrompt ?? input.prompt, ...(input.joinedPrompts ?? [])]),
            ...(input.turnNotices === undefined
              ? []
              : [
                  `<t3_code_turn_notices>
${input.turnNotices}
</t3_code_turn_notices>`,
                ]),
          ].map((text) => ({ type: "text", text })),
          cwd: "/workspace",
          model: "gpt-5.4",
          approvalPolicy: "never",
          approvalsReviewer: "user",
          sandboxPolicy: { type: "dangerFullAccess" },
          ...input.turnPolicy,
          summary: "auto",
          ...(input.effort === undefined ? {} : { effort: input.effort }),
          collaborationMode: {
            mode: input.interactionMode ?? "default",
            settings: {
              model: "gpt-5.4",
              ...(input.effort === undefined ? {} : { reasoning_effort: input.effort }),
            },
          },
        },
      },
    },
    {
      type: "emit_inbound",
      label: "turn/start",
      frame: {
        id: 3,
        result: { turn: makeCodexReplayTurn({ id: input.nativeTurnId, status: "inProgress" }) },
      },
    },
    {
      type: "emit_inbound",
      label: "turn/started",
      frame: {
        method: "turn/started",
        params: {
          threadId: input.nativeThreadId,
          turn: makeCodexReplayTurn({ id: input.nativeTurnId, status: "inProgress" }),
        },
      },
    },
  ];
}

/**
 * Every turn/start follows a config/read, and a thread's first turn on a connection names it
 * unless the transcript names it itself. A thread start, resume or fork follows a config/read
 * unless it retries a failed request or the transcript reads config itself. Inserts those
 * exchanges and shifts later client ids.
 */
function withConfigReadBeforeTurnStart(
  entries: ReadonlyArray<CodexReplay.CodexAppServerReplayEntry>,
  threadName = CODEX_TEST_THREAD_TITLE,
  preparedStartRetries = false,
  readConfigForTurn = (_id: number) => true,
): Array<CodexReplay.CodexAppServerReplayEntry> {
  const result: Array<CodexReplay.CodexAppServerReplayEntry> = [];
  let offset = 0;
  let clientIds = new Map<number, number>();
  let namedThreads = new Set<unknown>();
  let transcriptReads = 0;
  let previousOutbound: { readonly method: string; readonly id: number } | undefined;
  let failedMethod: string | undefined;
  for (const entry of entries) {
    const frame = entry.type === "runtime_exit" ? undefined : entry.frame;
    if (!Predicate.isObject(frame) || typeof frame.id !== "number") {
      result.push(entry);
      continue;
    }
    if (entry.type === "expect_outbound" && typeof frame.method === "string") {
      const params = Predicate.isObject(frame.params) ? frame.params : {};
      if (frame.method === "initialize") {
        offset = 0;
        clientIds = new Map();
        namedThreads = new Set();
      }
      if (frame.method === "thread/name/set") namedThreads.add(params.threadId);
      const exchanges: Array<readonly [string, unknown, unknown]> = [];
      const isThreadRequest =
        frame.method === "thread/start" ||
        frame.method === "thread/resume" ||
        frame.method === "thread/fork";
      if (frame.method === "config/read") transcriptReads += 1;
      else if (isThreadRequest && transcriptReads > 0) transcriptReads -= 1;
      else if (
        isThreadRequest &&
        failedMethod !== frame.method &&
        previousOutbound?.method !== "thread/unarchive"
      ) {
        exchanges.push([
          "config/read",
          { ...(params.cwd === undefined ? {} : { cwd: params.cwd }), includeLayers: false },
          { config: {}, origins: {} },
        ]);
      }
      if (
        frame.method === "turn/start" &&
        !(preparedStartRetries && failedMethod === frame.method)
      ) {
        if (!namedThreads.has(params.threadId)) {
          namedThreads.add(params.threadId);
          exchanges.push(["thread/name/set", { threadId: params.threadId, name: threadName }, {}]);
        }
        if (readConfigForTurn(frame.id)) {
          exchanges.push([
            "config/read",
            { cwd: params.cwd, includeLayers: false },
            { config: {}, origins: {} },
          ]);
        }
      }
      for (const [method, requestParams, response] of exchanges) {
        const id = frame.id + offset;
        result.push(
          {
            type: "expect_outbound",
            label: method,
            frame: { id, method, params: requestParams },
          },
          { type: "emit_inbound", label: method, frame: { id, result: response } },
        );
        offset += 1;
      }
      previousOutbound = { method: frame.method, id: frame.id };
      failedMethod = undefined;
      clientIds.set(frame.id, frame.id + offset);
      result.push(withReplayRequestId(entry, frame.id + offset));
      continue;
    }
    if (entry.type === "emit_inbound" && frame.id === previousOutbound?.id && "error" in frame) {
      failedMethod = previousOutbound.method;
    }
    const mapped = clientIds.get(frame.id);
    result.push(
      entry.type === "emit_inbound" && frame.method === undefined && mapped !== undefined
        ? withReplayRequestId(entry, mapped)
        : entry,
    );
  }
  return result;
}

function withConfigReads(
  transcript: CodexReplay.CodexAppServerReplayTranscript,
  threadName?: string,
  preparedStartRetries?: boolean,
): CodexReplay.CodexAppServerReplayTranscript {
  return {
    ...transcript,
    entries: withConfigReadBeforeTurnStart(transcript.entries, threadName, preparedStartRetries),
  };
}

function withOrchestratorConfigReads(
  transcript: CodexReplay.CodexAppServerReplayTranscript,
  threadName: string,
): CodexReplay.CodexAppServerReplayTranscript {
  const configured = withConfigReads(transcript, threadName);
  return {
    ...configured,
    entries: configured.entries.map((entry) => {
      if (
        entry.type !== "expect_outbound" ||
        !Predicate.isObject(entry.frame) ||
        entry.frame.method !== "turn/start" ||
        !Predicate.isObject(entry.frame.params) ||
        !Array.isArray(entry.frame.params.input) ||
        entry.frame.params.input.length === 0
      )
        return entry;
      const { params } = entry.frame;
      return {
        ...entry,
        frame: {
          ...entry.frame,
          params: {
            ...params,
            input: [
              ...entry.frame.params.input,
              {
                type: "text",
                text: "<t3_code_turn_notices>\nLast reported context: unknown tokens used. Advisory compaction threshold: 120000 tokens. Idle before this message: no earlier turn recorded.\n</t3_code_turn_notices>",
              },
            ],
          },
        },
      };
    }),
  };
}

function makeCodexReplayTranscript(input: {
  readonly scenario: string;
  readonly entries: ReadonlyArray<CodexReplay.CodexAppServerReplayEntry>;
}): CodexReplay.CodexAppServerReplayTranscript {
  return {
    provider: "codex",
    protocol: "codex.app-server",
    version: "0.144.0",
    scenario: input.scenario,
    entries: input.entries,
  };
}

function withReplayRequestId(
  entry: CodexReplay.CodexAppServerReplayEntry,
  id: number,
): CodexReplay.CodexAppServerReplayEntry {
  return entry.type !== "runtime_exit" && Predicate.isObject(entry.frame)
    ? { ...entry, frame: { ...entry.frame, id } }
    : entry;
}

describe("CodexAdapter session initialize", () => {
  const openReplaySession = (
    transcript: CodexReplay.CodexAppServerReplayTranscript,
    beforeEmitInbound?: CodexReplay.CodexAppServerReplayDriver["beforeEmitInbound"],
    compatibility?: CodexAdapter.CodexAdapterOptions["compatibility"],
    preparedStartRetries?: boolean,
  ) =>
    Effect.gen(function* () {
      const driver = yield* CodexReplay.makeReplayDriver(
        withConfigReads(transcript, undefined, preparedStartRetries),
        beforeEmitInbound === undefined ? {} : { beforeEmitInbound },
      );
      let initializeRequests = 0;
      const adapter = yield* CodexAdapter.makeCodexAdapter({
        instanceId: CODEX_DEFAULT_INSTANCE_ID,
        settings: DEFAULT_CODEX_SETTINGS,
        environment: {},
        sampleUsage: { record: () => Effect.void },
        ...(compatibility === undefined ? {} : { compatibility }),
        clientFactory: {
          open: (openInput) =>
            Layer.build(CodexReplay.layerReplayWithDriver(driver)).pipe(
              Effect.flatMap((context) =>
                Effect.service(CodexClient.CodexAppServerClient).pipe(Effect.provide(context)),
              ),
              Effect.map(
                (client) =>
                  ({
                    ...client,
                    request: (method, params) =>
                      Effect.sync(() => {
                        if (method === "initialize") initializeRequests++;
                      }).pipe(Effect.andThen(client.request(method, params))),
                  }) satisfies CodexClient.CodexAppServerClient["Service"],
              ),
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterOpenSessionError({
                    driver: CODEX_DRIVER_KIND,
                    providerSessionId: openInput.providerSessionId,
                    cause,
                  }),
              ),
            ),
        },
        digest: yield* Digest.Digest,
        fileSystem: yield* FileSystem.FileSystem,
        idAllocator: yield* IdAllocator.IdAllocatorV2,
        serverConfig: yield* ProviderReplayHarness.makeReplayServerConfig(transcript.scenario).pipe(
          Effect.orDie,
        ),
      });
      const runtime = yield* adapter.openSession({
        threadId: ThreadId.make(`thread-${transcript.scenario}`),
        providerSessionId: ProviderSessionId.make(`provider-session-${transcript.scenario}`),
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
      });
      return {
        ensureThread: (threadId: string) =>
          runtime.ensureThread({
            threadId: ThreadId.make(threadId),
            modelSelection: CODEX_TEST_MODEL_SELECTION,
            runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
          }),
        initializeRequests: () => initializeRequests,
        runtime,
        events: runtime.events,
      };
    });

  // The no-op notification lands right after the request is written, so the
  // test advances the clock only once the app-server is known to be silent.
  const requestWritten: CodexReplay.CodexAppServerReplayEntry = {
    type: "emit_inbound",
    label: "request-written",
    frame: { method: "t3/test/requestWritten", params: {} },
  };
  const awaitRequestWritten =
    (written: Deferred.Deferred<void>) =>
    (
      entry: Parameters<
        NonNullable<CodexReplay.CodexAppServerReplayDriver["beforeEmitInbound"]>
      >[0],
    ) =>
      entry.label === "request-written" ? Deferred.succeed(written, undefined) : Effect.void;
  const UNANSWERED_REQUEST_BUDGET = "5 minutes";
  // ProviderTurnStartService skips retries and fresh-thread fallback on this tag.
  const failedOnDeadline = (exit: Exit.Exit<unknown, unknown>): boolean => {
    if (!Exit.isFailure(exit)) return false;
    let error: unknown = Cause.squash(exit.cause);
    while (Predicate.hasProperty(error, "cause")) {
      if (Predicate.isTagged(error, "CodexAppServerUnresponsiveError")) return true;
      error = error.cause;
    }
    return Predicate.isTagged(error, "CodexAppServerUnresponsiveError");
  };

  const turnPreamble = codexReplayPreamble({
    nativeThreadId: "turn-start-unanswered",
    nativeTurnId: "turn-unanswered",
    prompt: "Hello",
  });
  // regression: #24300 a stopped shared app-server left a loaded thread's next turn pending forever
  it.effect.each([
    {
      method: "config/read",
      response: "none",
      entries: [
        ...turnPreamble.slice(0, 5),
        {
          type: "expect_outbound",
          label: "thread/name/set",
          frame: {
            id: 3,
            method: "thread/name/set",
            params: { threadId: "turn-start-unanswered", name: CODEX_TEST_THREAD_TITLE },
          },
        } satisfies CodexReplay.CodexAppServerReplayEntry,
        {
          type: "emit_inbound",
          label: "thread/name/set",
          frame: { id: 3, result: {} },
        } satisfies CodexReplay.CodexAppServerReplayEntry,
        {
          type: "expect_outbound",
          label: "config/read",
          frame: {
            id: 4,
            method: "config/read",
            params: { cwd: "/workspace", includeLayers: false },
          },
        } satisfies CodexReplay.CodexAppServerReplayEntry,
      ],
    },
    { method: "turn/start", response: "none", entries: turnPreamble.slice(0, 6) },
    { method: "turn/start", response: "late", entries: turnPreamble.slice(0, 6) },
    { method: "turn/start", response: "busy", entries: turnPreamble.slice(0, 6) },
  ])("checks the Codex $method deadline ($response)", ({ method, entries, response }) =>
    Effect.gen(function* () {
      const written = yield* Deferred.make<void>();
      const reply = yield* Deferred.make<void>();
      let reportClaims = 0;
      let creditGates = 0;
      const requestEntry = turnPreamble[5];
      const replyEntry = turnPreamble[6];
      if (
        requestEntry?.type !== "expect_outbound" ||
        replyEntry?.type !== "emit_inbound" ||
        !Predicate.isObject(requestEntry.frame) ||
        !Predicate.isObject(replyEntry.frame)
      ) {
        return yield* Effect.die("Expected replay request and reply");
      }
      const subsequent: ReadonlyArray<CodexReplay.CodexAppServerReplayEntry> =
        response === "busy"
          ? [
              {
                type: "emit_inbound",
                label: "busy",
                frame: { id: 3, error: { code: -32001, message: "Server busy" } },
              },
              { ...requestEntry, frame: { ...requestEntry.frame, id: 4 } },
              { ...replyEntry, frame: { ...replyEntry.frame, id: 4 } },
            ]
          : response === "late"
            ? [replyEntry]
            : [];
      const session = yield* openReplaySession(
        makeCodexReplayTranscript({
          scenario: "turn-start-unanswered",
          entries: [...entries, requestWritten, ...subsequent],
        }),
        (entry) =>
          response === "late" && entry.label === "turn/start"
            ? Deferred.await(reply)
            : awaitRequestWritten(written)(entry),
        undefined,
        response === "busy",
      );
      const threadId = ThreadId.make("thread-turn-start-unanswered");
      const providerThread = yield* session.ensureThread(threadId);

      const budget = method === "turn/start" ? "7 minutes" : UNANSWERED_REQUEST_BUDGET;
      const outcome = yield* session.runtime
        .startTurn({
          ...makeCodexTestTurnInput({
            threadId,
            providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("turn-start-unanswered-attempt"),
            text: "Hello",
          }),
          ...(response === "busy"
            ? {
                preparePrompt: () =>
                  Effect.sync(() => {
                    reportClaims++;
                    return { blocks: [], leadPrefix: "" };
                  }),
                beforeCodexSubmission: () =>
                  Effect.sync(() => {
                    creditGates++;
                  }),
              }
            : {}),
        })
        .pipe(
          Effect.exit,
          Effect.timeoutOption(budget),
          Effect.forkChild({ startImmediately: true }),
        );
      yield* Deferred.await(written);
      if (method === "turn/start") {
        const firstNotice = yield* session.runtime.events.pipe(
          Stream.filter(
            (event) =>
              event.type === "turn_item.updated" &&
              event.turnItem.type === "system_notice" &&
              event.turnItem.title === "Waiting for Codex to confirm startup",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        if (response !== "busy") yield* TestClock.adjust("2 minutes");
        yield* Fiber.join(firstNotice);
        if (response === "late") {
          yield* Deferred.succeed(reply, undefined);
        } else if (response === "busy") {
          yield* TestClock.adjust("5 seconds");
        } else {
          yield* TestClock.adjust("5 minutes");
        }
      } else {
        yield* TestClock.adjust(budget);
      }
      const settled = yield* Fiber.join(outcome);

      assert.isTrue(Option.isSome(settled), `startTurn was still waiting after ${budget}`);
      if (Option.isSome(settled)) {
        if (response !== "none") {
          assert.isTrue(Exit.isSuccess(settled.value), "Codex should eventually confirm the start");
          const notice = yield* session.runtime.events.pipe(
            Stream.filter(
              (event) =>
                event.type === "turn_item.updated" &&
                event.turnItem.type === "system_notice" &&
                event.turnItem.title === "Codex confirmed startup" &&
                event.turnItem.level === "info",
            ),
            Stream.runHead,
          );
          assert.isTrue(Option.isSome(notice));
        } else {
          assert.isTrue(failedOnDeadline(settled.value), "startTurn did not fail on the deadline");
        }
      }
      if (response === "busy") {
        assert.equal(reportClaims, 1);
        // The credit gate admits the prepared prompt once; overload retries resend it.
        assert.equal(creditGates, 1);
      }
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
  runCodexStartForkSuite({
    makeCodexReplayTranscript,
    makeCodexTestTurnInput,
    openReplaySession,
    turnPreamble,
    requestWritten,
    awaitRequestWritten,
  });
});

describe("CodexAdapter post-settle continuation", () => {
  // The harness notifies after every recorded event or continuation, so a wait
  // re-checks exactly when the state it reads changes. Subscribing before the
  // first check means a change that lands in between is not lost.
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

  const makeCodexReplayHarness = (
    transcript: CodexReplay.CodexAppServerReplayTranscript & { readonly exactRequests?: true },
    onEvent: (event: ProviderAdapter.ProviderAdapterEvent) => Effect.Effect<unknown> = () =>
      Effect.void,
    onRequest: (method: string, params: unknown) => Effect.Effect<void> = () => Effect.void,
    readChildMetadata?: Parameters<typeof withCodexReplayChildMetadata>[2],
    adapterOptions: Partial<Pick<CodexAdapter.CodexAdapterOptions, "settings">> = {},
    decorateClient: (
      client: CodexClient.CodexAppServerClient["Service"],
    ) => CodexClient.CodexAppServerClient["Service"] = (client) => client,
    beforeEmitInbound?: CodexReplay.CodexAppServerReplayDriver["beforeEmitInbound"],
    onUsageLimits?: CodexAdapter.CodexAdapterOptions["onUsageLimits"],
    promptSuggestions: Effect.Effect<boolean> = Effect.succeed(false),
    onNotification: (method: string) => Effect.Effect<void> = () => Effect.void,
    models?: CodexAdapter.CodexAdapterOptions["models"],
  ) =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const serverConfig = yield* ProviderReplayHarness.makeReplayServerConfig(
        transcript.scenario,
      ).pipe(Effect.orDie);
      const changes = yield* makeChangeSignal;
      const continuationRequests: Array<ProviderContinuationRequests.ProviderContinuationRequest> =
        [];
      const commandStopWatchers: Array<PortScanner.AgentCommandStopWatcher> = [];
      const driver = yield* CodexReplay.makeReplayDriver(
        transcript.exactRequests ? transcript : withConfigReads(transcript),
        beforeEmitInbound === undefined ? {} : { beforeEmitInbound },
      );
      const clientFactory: CodexAppServerClientFactoryShape = {
        open: (openInput) =>
          Layer.build(CodexReplay.layerReplayWithDriver(driver)).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterOpenSessionError({
                  driver: CODEX_DRIVER_KIND,
                  providerSessionId: openInput.providerSessionId,
                  cause,
                }),
            ),
            Effect.flatMap((context) =>
              Effect.service(CodexClient.CodexAppServerClient).pipe(
                Effect.map((client) =>
                  withCodexReplayChildMetadata(client, transcript, readChildMetadata),
                ),
                Effect.map(
                  (client) =>
                    ({
                      ...client,
                      request: (method, params, onEnqueued) =>
                        onRequest(method, params).pipe(
                          Effect.andThen(client.request(method, params, onEnqueued)),
                        ),
                      handleServerNotification: (method, handler) =>
                        client.handleServerNotification(method, (payload) =>
                          onNotification(method).pipe(Effect.andThen(handler(payload))),
                        ),
                      raw: {
                        ...client.raw,
                        request: (method, params) =>
                          onRequest(method, params).pipe(
                            Effect.andThen(client.raw.request(method, params)),
                          ),
                      },
                    }) satisfies CodexClient.CodexAppServerClient["Service"],
                ),
                Effect.provide(context),
                Effect.map(decorateClient),
              ),
            ),
          ),
      };
      const adapter = yield* CodexAdapter.makeCodexAdapter({
        instanceId: CODEX_DEFAULT_INSTANCE_ID,
        settings: DEFAULT_CODEX_SETTINGS,
        environment: {},
        sampleUsage: { record: () => Effect.void },
        clientFactory,
        ...(onUsageLimits ? { onUsageLimits } : {}),
        ...(models ? { models } : {}),
        digest: yield* Digest.Digest,
        fileSystem,
        idAllocator,
        serverConfig,
        continuationRequests: {
          offer: (request) =>
            Effect.sync(() => {
              continuationRequests.push(request);
            }).pipe(Effect.andThen(changes.notify)),
        },
        watchCommandStops: (watcher) =>
          Effect.sync(() => {
            commandStopWatchers.push(watcher);
          }),
        ...adapterOptions,
      });
      const threadId = ThreadId.make(`thread-${transcript.scenario}`);
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make(`provider-session-${transcript.scenario}`),
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
        promptSuggestions,
      });
      const providerThread = yield* runtime.ensureThread({
        threadId,
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
      });
      const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
      const firstTerminal = yield* Deferred.make<void>();
      yield* runtime.events.pipe(
        Stream.runForEach((event) =>
          Effect.sync(() => {
            events.push(event);
            // As in AdapterHarness: a recorded result is a delivered one.
            if (event.type === "turn_item.updated") runtime.onTurnItemDelivered?.(event.turnItem);
          }).pipe(
            Effect.andThen(
              event.type === "turn.terminal"
                ? Deferred.succeed(firstTerminal, undefined)
                : Effect.void,
            ),
            Effect.andThen(changes.notify),
            Effect.andThen(onEvent(event)),
          ),
        ),
        Effect.forkScoped,
      );
      if (runtime.hasPendingBackgroundWork === undefined) {
        return yield* Effect.die("Codex adapter runtime must expose hasPendingBackgroundWork.");
      }
      const hasPendingBackgroundWork = runtime.hasPendingBackgroundWork;
      const terminalEvents = () =>
        events.filter(
          (
            event,
          ): event is Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }> =>
            event.type === "turn.terminal",
        );
      const subagentUpdates = () =>
        events.filter(
          (
            event,
          ): event is Extract<ProviderAdapter.ProviderAdapterEvent, { type: "subagent.updated" }> =>
            event.type === "subagent.updated",
        );
      return {
        runtime,
        providerThread,
        threadId,
        serverConfig,
        events,
        continuationRequests,
        commandStopWatchers,
        terminalEvents,
        subagentUpdates,
        hasPendingBackgroundWork,
        firstTerminal: Deferred.await(firstTerminal),
        until: changes.until,
        awaitTerminal: (count: number) => changes.until(() => terminalEvents().length >= count),
      };
    });

  it.effect.each([
    { serverName: "t3-code", asked: true, expected: { own: true } },
    // A server T3 Code did not register, or a request T3 Code did not make: named as ever.
    { serverName: "deploys", asked: true, expected: { own: false } },
    { serverName: "t3-code", asked: false, expected: { own: false } },
  ] as const)(
    "shows an approval from $serverName (asked by T3 Code: $asked) as T3 Code's own: $expected.own",
    ({ serverName, asked, expected }) =>
      Effect.gen(function* () {
        const nativeThreadId = "own-approval-thread";
        const nativeTurnId = "own-approval-turn";
        const prompt = "Open a pull request.";
        const message = "Push tools and run this repository's hook file .husky/pre-push?";
        const pushHooks = { branch: "tools", files: [".husky/pre-push"], commands: [] };
        const pending = yield* Queue.unbounded<OrchestrationV2RuntimeRequest>();
        const scenario = `own-approval-${serverName}-${asked}`;
        const sessions = yield* McpProviderSessions.McpProviderSessions;
        const approvalSessionId = `mcp-session-${scenario}`;
        yield* sessions.set({
          environmentId: EnvironmentId.make("env-codex-approval"),
          threadId: ThreadId.make(`thread-${scenario}`),
          providerInstanceId: CODEX_DEFAULT_INSTANCE_ID,
          providerSessionId: approvalSessionId,
          endpoint: "http://127.0.0.1:43123/mcp",
          authorizationHeader: "Bearer approval-fixture",
          browserToolsAvailable: false,
        });
        const expectedTurn = yield* CodexAdapter.buildCodexTurnStartParams({
          nativeThreadId,
          codexInput: [{ type: "text", text: prompt }],
          runtimePolicy: { ...CODEX_TEST_RUNTIME_POLICY, runtimeMode: "auto-accept-edits" },
          modelSelection: CODEX_TEST_MODEL_SELECTION,
          hasT3Mcp: true,
          browserToolsAvailable: false,
        });
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({
            scenario,
            entries: [
              ...codexReplayPreamble({
                nativeThreadId,
                nativeTurnId,
                prompt,
                turnPolicy: {
                  approvalPolicy: "on-request",
                  sandboxPolicy: { type: "workspaceWrite" },
                  ...(expectedTurn.additionalContext === undefined
                    ? {}
                    : { additionalContext: expectedTurn.additionalContext }),
                },
              }),
              {
                type: "emit_inbound",
                frame: {
                  id: 0,
                  method: "mcpServer/elicitation/request",
                  params: {
                    threadId: nativeThreadId,
                    turnId: nativeTurnId,
                    serverName,
                    mode: "form",
                    message,
                    requestedSchema: { type: "object", properties: {} },
                  },
                },
              },
              {
                type: "expect_outbound",
                frame: { id: 0, result: { action: "accept", content: {} } },
              },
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
          (event) =>
            event.type === "runtime_request.updated" && event.runtimeRequest.status === "pending"
              ? Queue.offer(pending, event.runtimeRequest)
              : Effect.void,
        );
        const ownAsked = asked
          ? yield* sessions.recordApprovalRequest(harness.threadId, {
              message,
              pushHooks,
              providerSessionId: approvalSessionId,
            })
          : undefined;
        const turnInput = makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("own-approval-attempt"),
          text: prompt,
        });
        yield* harness.runtime.startTurn({
          ...turnInput,
          runtimePolicy: { ...turnInput.runtimePolicy, runtimeMode: "auto-accept-edits" },
        });
        const request = yield* Queue.take(pending);
        const item = harness.events.findLast(
          (event) =>
            event.type === "runtime_request.updated" && event.runtimeRequest.id === request.id,
        );
        const card =
          item?.type === "runtime_request.updated" ? item.artifacts?.turnItem : undefined;
        assert.deepInclude(card, { prompt: message });
        if (expected.own) {
          assert.deepInclude(card, { pushHooks });
          assert.notProperty(card, "appName");
        } else {
          assert.deepInclude(card, { appName: serverName });
          assert.notProperty(card, "pushHooks");
        }
        if (ownAsked !== undefined) {
          assert.notProperty(
            yield* sessions.findApprovalRequest(harness.threadId, message, approvalSessionId),
            "approved",
          );
        }
        yield* harness.runtime.respondToRuntimeRequest({
          requestId: request.id,
          decision: "accept",
        });
        yield* harness.firstTerminal;
        // What the person answered in the app stays with the request T3 Code made, and with
        // no other: a request under T3's server name that T3 Code did not make gets none.
        if (ownAsked !== undefined) {
          const kept = yield* sessions.takeApprovalRequest(
            harness.threadId,
            ownAsked,
            approvalSessionId,
          );
          if (expected.own) assert.deepInclude(kept, { approved: true });
          else assert.notProperty(kept, "approved");
        }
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

  it.effect.each(["default"] as const)(
    "shows what T3 Code's own tool asks to the person in a Full access turn (%s mode)",
    (interactionMode) =>
      Effect.gen(function* () {
        const nativeThreadId = "own-approval-full-access-thread";
        const nativeTurnId = "own-approval-full-access-turn";
        const prompt = "Open a pull request.";
        const message = "Push tools and run this repository's hook file .husky/pre-push?";
        const pushHooks = { branch: "tools", files: [".husky/pre-push"], commands: [] };
        const pending = yield* Queue.unbounded<OrchestrationV2RuntimeRequest>();
        const scenario = `own-approval-full-access-${interactionMode}`;
        const sessions = yield* McpProviderSessions.McpProviderSessions;
        const approvalSessionId = `mcp-session-${scenario}`;
        yield* sessions.set({
          environmentId: EnvironmentId.make("env-codex-approval"),
          threadId: ThreadId.make(`thread-${scenario}`),
          providerInstanceId: CODEX_DEFAULT_INSTANCE_ID,
          providerSessionId: approvalSessionId,
          endpoint: "http://127.0.0.1:43123/mcp",
          authorizationHeader: "Bearer approval-fixture",
          browserToolsAvailable: false,
        });
        const expectedTurn = yield* CodexAdapter.buildCodexTurnStartParams({
          nativeThreadId,
          codexInput: [{ type: "text", text: prompt }],
          runtimePolicy: {
            ...CODEX_TEST_RUNTIME_POLICY,
            runtimeMode: "full-access",
            interactionMode,
          },
          modelSelection: CODEX_TEST_MODEL_SELECTION,
          hasT3Mcp: true,
          browserToolsAvailable: false,
        });
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({
            scenario,
            entries: [
              ...codexReplayPreamble({
                nativeThreadId,
                nativeTurnId,
                prompt,
                interactionMode,
                turnPolicy: {
                  ...(expectedTurn.approvalPolicy === undefined
                    ? {}
                    : { approvalPolicy: expectedTurn.approvalPolicy }),
                  ...(expectedTurn.additionalContext === undefined
                    ? {}
                    : { additionalContext: expectedTurn.additionalContext }),
                },
              }),
              {
                type: "emit_inbound",
                frame: {
                  id: 0,
                  method: "mcpServer/elicitation/request",
                  params: {
                    threadId: nativeThreadId,
                    turnId: nativeTurnId,
                    serverName: "t3-code",
                    mode: "form",
                    message,
                    requestedSchema: { type: "object", properties: {} },
                  },
                },
              },
              { type: "expect_outbound", frame: { id: 0, result: { action: "decline" } } },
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
          (event) =>
            event.type === "runtime_request.updated" && event.runtimeRequest.status === "pending"
              ? Queue.offer(pending, event.runtimeRequest)
              : Effect.void,
        );
        const ownAsked = yield* sessions.recordApprovalRequest(harness.threadId, {
          providerSessionId: approvalSessionId,
          message,
          pushHooks,
        });
        // Another call's request, answered while this one waits, leaves this one T3 Code's own.
        const answered = yield* sessions.recordApprovalRequest(harness.threadId, {
          providerSessionId: approvalSessionId,
          message: "Push docs and run this repository's hook file .husky/pre-push?",
        });
        yield* sessions.forgetApprovalRequest(harness.threadId, answered, approvalSessionId);
        const turnInput = makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make(`own-approval-full-access-${interactionMode}-attempt`),
          text: prompt,
        });
        yield* harness.runtime.startTurn({
          ...turnInput,
          runtimePolicy: {
            ...turnInput.runtimePolicy,
            runtimeMode: "full-access",
            interactionMode,
          },
        });
        const request = yield* Effect.raceFirst(
          Queue.take(pending),
          harness.firstTerminal.pipe(
            Effect.andThen(Effect.die("T3 Code's own request was answered without the person")),
          ),
        );
        const item = harness.events.findLast(
          (event) =>
            event.type === "runtime_request.updated" && event.runtimeRequest.id === request.id,
        );
        const card =
          item?.type === "runtime_request.updated" ? item.artifacts?.turnItem : undefined;
        assert.deepInclude(card, {
          prompt: message,
          pushHooks,
        });
        yield* harness.runtime.respondToRuntimeRequest({
          requestId: request.id,
          decision: "decline",
        });
        yield* harness.firstTerminal;
        assert.deepInclude(
          yield* sessions.takeApprovalRequest(harness.threadId, ownAsked, approvalSessionId),
          {
            approved: false,
          },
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
    { runtimeMode: "full-access", turnIdKind: "present" },
    { runtimeMode: "auto-accept-edits", turnIdKind: "null" },
  ] as const)(
    "handles MCP access approvals in $runtimeMode with a $turnIdKind turn id",
    ({ runtimeMode, turnIdKind }) =>
      Effect.gen(function* () {
        const nativeThreadId = "mcp-approval-thread";
        const nativeTurnId = "mcp-approval-turn";
        const prompt = "Read the dashboard in Chrome.";
        const pending = yield* Queue.unbounded<OrchestrationV2RuntimeRequest>();
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({
            scenario: `mcp-approval-${turnIdKind}`,
            entries: [
              ...codexReplayPreamble({
                nativeThreadId,
                nativeTurnId,
                prompt,
                ...(runtimeMode === "full-access"
                  ? {}
                  : {
                      turnPolicy: {
                        approvalPolicy: "on-request",
                        sandboxPolicy: { type: "workspaceWrite" },
                      },
                    }),
              }),
              {
                type: "emit_inbound",
                frame: {
                  id: 0,
                  method: "mcpServer/elicitation/request",
                  params: {
                    threadId: nativeThreadId,
                    turnId: turnIdKind === "null" ? null : nativeTurnId,
                    serverName: "browser",
                    mode: "form",
                    message: "Allow ChatGPT to use Google Chrome?",
                    requestedSchema: {
                      type: "object",
                      properties: { approval: { type: "string", enum: ["once", "always"] } },
                      required: ["approval"],
                    },
                  },
                },
              },
              {
                type: "expect_outbound",
                frame: { id: 0, result: { action: "accept", content: { approval: "once" } } },
              },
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
          (event) =>
            event.type === "runtime_request.updated" && event.runtimeRequest.status === "pending"
              ? Queue.offer(pending, event.runtimeRequest)
              : Effect.void,
        );
        const turnInput = makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make(`mcp-approval-${turnIdKind}-attempt`),
          text: prompt,
        });
        yield* harness.runtime.startTurn({
          ...turnInput,
          runtimePolicy: { ...turnInput.runtimePolicy, runtimeMode },
        });
        if (runtimeMode === "full-access") {
          const request = yield* Effect.raceFirst(
            harness.firstTerminal.pipe(Effect.as(undefined)),
            Queue.take(pending),
          );
          assert.isUndefined(request, "Full access must not wait for an MCP approval");
          assert.deepEqual(
            harness.terminalEvents().map((event) => event.status),
            ["completed"],
          );
          return;
        }
        const request = yield* Effect.raceFirst(
          Queue.take(pending),
          harness.firstTerminal.pipe(Effect.andThen(Effect.die("MCP approval was not presented"))),
        );
        assert.equal(request.kind, "mcp-elicitation");
        const approvals = harness.events.flatMap((event) => {
          const item =
            event.type === "runtime_request.updated" ? event.artifacts?.turnItem : undefined;
          return item?.type === "approval_request" && item.requestId === request.id ? [item] : [];
        });
        assert.deepEqual(
          approvals.map((approval) => [approval.threadId, approval.appName, approval.prompt]),
          [[harness.threadId, "Google Chrome", "Allow ChatGPT to use Google Chrome?"]],
        );
        yield* harness.runtime.respondToRuntimeRequest({
          requestId: request.id,
          decision: "accept",
        });
        yield* harness.firstTerminal;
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

  const dangerousCommand = {
    method: "item/commandExecution/requestApproval",
    params: {
      itemId: "full-access-command",
      startedAtMs: 2,
      kind: "command",
      availableDecisions: ["accept", "cancel"],
      commandActions: [{ type: "unknown", command: "git status --short" }],
      command: "/bin/zsh -lc 'tmpdir=$(mktemp -d); rm -rf \"$tmpdir\"'",
    },
  } as const;
  // Full access sends a granular policy, under which Codex still asks before some commands.
  it.effect.each([
    { name: "command, default policy", ...dangerousCommand, override: {}, asks: false },
    {
      name: "command, approval policy override",
      ...dangerousCommand,
      override: { approvalPolicy: "on-request" },
      asks: true,
    },
    {
      name: "command, sandbox policy override",
      ...dangerousCommand,
      override: { sandboxPolicy: { type: "workspaceWrite" } },
      asks: true,
    },
    {
      name: "managed-network command, default policy",
      method: dangerousCommand.method,
      params: {
        ...dangerousCommand.params,
        command: "curl https://example.com",
        networkApprovalContext: { host: "example.com", protocol: "https" },
      },
      override: {},
      asks: true,
    },
    {
      name: "network amendment proposal, default policy",
      method: dangerousCommand.method,
      params: {
        ...dangerousCommand.params,
        proposedNetworkPolicyAmendments: [{ action: "allow", host: "example.com" }],
      },
      override: {},
      asks: true,
    },
    {
      name: "execution policy amendment, default policy",
      ...dangerousCommand,
      params: { ...dangerousCommand.params, proposedExecpolicyAmendment: ["git", "status"] },
      override: {},
      asks: true,
    },
    {
      name: "terminal input, default policy",
      method: dangerousCommand.method,
      params: { ...dangerousCommand.params, kind: "writeStdin" },
      override: {},
      asks: true,
    },
  ] as const)(
    "full access asks the user only when it must: $name",
    ({ name, method, params, override, asks }) =>
      Effect.gen(function* () {
        const nativeThreadId = "full-access-approval-thread";
        const nativeTurnId = "full-access-approval-turn";
        const prompt = "Clean up the scratch directory.";
        const pending = yield* Queue.unbounded<OrchestrationV2RuntimeRequest>();
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({
            scenario: `full-access-${name}`,
            entries: [
              ...codexReplayPreamble({
                nativeThreadId,
                nativeTurnId,
                prompt,
                turnPolicy: override,
              }),
              {
                type: "emit_inbound",
                frame: {
                  id: 0,
                  method,
                  params: { threadId: nativeThreadId, turnId: nativeTurnId, ...params },
                },
              },
              { type: "expect_outbound", frame: { id: 0, result: { decision: "accept" } } },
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
          (event) =>
            event.type === "runtime_request.updated" && event.runtimeRequest.status === "pending"
              ? Queue.offer(pending, event.runtimeRequest)
              : Effect.void,
        );
        const turnInput = makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make(`full-access-${params.itemId}-attempt`),
          text: prompt,
        });
        yield* harness.runtime.startTurn({
          ...turnInput,
          runtimePolicy: { ...turnInput.runtimePolicy, ...override },
        });
        const request = yield* Effect.raceFirst(
          harness.firstTerminal.pipe(Effect.as(undefined)),
          Queue.take(pending),
        );
        if (asks) {
          assert.isDefined(request, "This approval must reach the user");
          yield* harness.runtime.respondToRuntimeRequest({
            requestId: request.id,
            decision: "accept",
          });
          yield* harness.firstTerminal;
        } else {
          assert.isUndefined(request, "Full access must not wait for an approval");
        }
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

  // regression: #38541 an MCP app note that changes mid-turn reaches the next steer, once.
  runCodexAdapterForkSuite({
    CODEX_TEST_RUNTIME_POLICY,
    CODEX_TEST_MODEL_SELECTION,
    CODEX_TEST_THREAD_TITLE,
    codexReplayThreadResult: (input) => codexReplayThreadResult(input),
    makeCodexReplayHarness,
    makeCodexReplayTranscript,
    codexReplayPreamble,
    makeCodexReplayTurn,
    makeCodexTestTurnInput,
    withReplayRequestId,
  });

  // regression: #15839 launch-arg MCP servers survive the thread's t3-code server
  it.effect("replays historical and dotted MCP config while enforcing other thread config", () =>
    Effect.gen(function* () {
      const recordedServer = {
        url: "http://127.0.0.1:41000/mcp",
        http_headers: { Authorization: "Bearer recorded-token" },
      };
      const currentConfig = {
        "tools.update_plan.enabled": true,
        "mcp_servers.t3-code": {
          url: "http://127.0.0.1:42000/mcp",
          http_headers: { Authorization: "Bearer current-token" },
        },
        "mcp_servers.extra.command": "cat",
      };
      for (const recordedMcp of [
        { mcp_servers: { "t3-code": recordedServer } },
        { "mcp_servers.t3-code": recordedServer, "mcp_servers.extra.command": "echo" },
      ]) {
        const entries = codexReplayPreamble({
          nativeThreadId: "replayed-mcp-thread",
          nativeTurnId: "unused",
          prompt: "unused",
        })
          .slice(3, 5)
          .map((entry) => withReplayRequestId(entry, 1));
        entries[0] = {
          type: "expect_outbound",
          frame: {
            id: 1,
            method: "thread/start",
            params: { config: { "tools.update_plan.enabled": true, ...recordedMcp } },
          },
        };
        entries.push({
          ...entries[0],
          frame: {
            id: 2,
            method: "thread/start",
            params: { config: { "tools.update_plan.enabled": true, ...recordedMcp } },
          },
        });
        const driver = yield* CodexReplay.makeReplayDriver(
          makeCodexReplayTranscript({
            scenario: "mcp-config-normalization",
            entries,
          }),
        );
        yield* Effect.gen(function* () {
          const client = yield* CodexClient.CodexAppServerClient;
          const response = yield* client.request("thread/start", { config: currentConfig });
          assert.equal(response.thread.id, "replayed-mcp-thread");
          assert.isNull((yield* Ref.get(driver.state)).failure);
          yield* client
            .request("thread/start", {
              config: { ...currentConfig, "tools.update_plan.enabled": false },
            })
            .pipe(Effect.flip);
          assert.instanceOf(
            (yield* Ref.get(driver.state)).failure,
            CodexReplay.CodexAppServerReplayFrameMismatchError,
          );
        }).pipe(Effect.provide(CodexReplay.layerReplayWithDriver(driver)));
      }
    }).pipe(Effect.scoped),
  );

  it.effect.each(["awaiting reply", "preparing queued reports"] as const)(
    "stops an abandoned Codex start (%s)",
    (phase) =>
      Effect.gen(function* () {
        const nativeThreadId = "abandoned-start-thread";
        const nativeTurnId = "abandoned-start-turn";
        const prompt = "Run a command.";
        const preamble = codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt });
        const transcript = makeCodexReplayTranscript({
          scenario: "abandoned-turn-start",
          entries: [
            // Codex never answers turn/start, then starts the turn anyway.
            ...preamble.slice(0, -2),
            {
              type: "emit_inbound",
              label: "turn/started",
              afterMs: 1000,
              frame: {
                method: "turn/started",
                params: {
                  threadId: nativeThreadId,
                  turn: makeCodexReplayTurn({ id: nativeTurnId, status: "inProgress" }),
                },
              },
            },
            {
              type: "expect_outbound",
              label: "turn/interrupt",
              frame: {
                id: 4,
                method: "turn/interrupt",
                params: { threadId: nativeThreadId, turnId: nativeTurnId },
              },
            },
            { type: "emit_inbound", label: "turn/interrupt", frame: { id: 4, result: {} } },
          ],
        });
        const interruptSent = yield* Deferred.make<void>();
        const startRequested = yield* Deferred.make<void>();
        const preparing = yield* Deferred.make<void>();
        const releasePrompt = yield* Deferred.make<void>();
        const callerStopped = yield* Deferred.make<void>();
        const harness = yield* makeCodexReplayHarness(
          transcript,
          () => Effect.void,
          (method) =>
            method === "turn/start"
              ? Deferred.succeed(startRequested, undefined)
              : method === "turn/interrupt"
                ? Deferred.succeed(interruptSent, undefined).pipe(Effect.asVoid)
                : Effect.void,
        );
        const starting = yield* harness.runtime
          .startTurn({
            ...makeCodexTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make("abandoned-start-attempt"),
              text: prompt,
            }),
            ...(phase === "preparing queued reports"
              ? {
                  preparePrompt: () =>
                    Deferred.succeed(preparing, undefined).pipe(
                      Effect.andThen(Deferred.await(releasePrompt)),
                      Effect.as({ blocks: [], leadPrefix: "" }),
                    ),
                }
              : {}),
          })
          .pipe(Effect.forkScoped);
        if (phase === "preparing queued reports") {
          yield* Deferred.await(preparing);
          const interrupting = yield* Fiber.interrupt(starting).pipe(
            Effect.andThen(Deferred.succeed(callerStopped, undefined)),
            Effect.forkScoped,
          );
          yield* TestClock.adjust("0 millis");
          assert.isFalse(yield* Deferred.isDone(callerStopped));
          yield* Deferred.succeed(releasePrompt, undefined);
          yield* Fiber.join(interrupting);
          yield* Deferred.await(startRequested);
          yield* TestClock.adjust("500 millis");
        } else {
          yield* Deferred.await(startRequested);
          yield* TestClock.adjust("0 millis");
          yield* TestClock.adjust("500 millis");
          yield* Fiber.interrupt(starting);
        }
        assert.isFalse(yield* Deferred.isDone(interruptSent));
        yield* TestClock.adjust("500 millis");
        yield* Deferred.await(interruptSent);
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

  it.effect("keeps a newer start from adopting the turn of an abandoned start", () =>
    Effect.gen(function* () {
      const nativeThreadId = "abandoned-then-retried-thread";
      const abandonedTurnId = "abandoned-turn";
      const retriedTurnId = "retried-turn";
      const prompt = "Run a command.";
      const preamble = codexReplayPreamble({
        nativeThreadId,
        nativeTurnId: abandonedTurnId,
        prompt,
      });
      const firstStart = preamble.at(-3)!;
      if (firstStart.type !== "expect_outbound") return yield* Effect.die("expected turn/start");
      const retryFrame = { ...(firstStart.frame as object), id: 5 };
      const transcript = makeCodexReplayTranscript({
        scenario: "abandoned-turn-start-then-retry",
        entries: [
          ...preamble.slice(0, -2),
          {
            type: "emit_inbound",
            label: "turn/started/abandoned",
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
            label: "turn/interrupt",
            frame: {
              id: 4,
              method: "turn/interrupt",
              params: { threadId: nativeThreadId, turnId: abandonedTurnId },
            },
          },
          { type: "emit_inbound", label: "turn/interrupt", frame: { id: 4, result: {} } },
          {
            type: "emit_inbound",
            frame: {
              method: "turn/completed",
              params: {
                threadId: nativeThreadId,
                turn: makeCodexReplayTurn({ id: abandonedTurnId, status: "interrupted" }),
              },
            },
          },
          { type: "expect_outbound", label: "turn/start/retry", frame: retryFrame },
          {
            type: "emit_inbound",
            label: "turn/start/retry",
            frame: {
              id: 5,
              result: { turn: makeCodexReplayTurn({ id: retriedTurnId, status: "inProgress" }) },
            },
          },
        ],
      });
      const registeredTurns: Array<string> = [];
      const startRequested = yield* Deferred.make<void>();
      const retriedTurnRegistered = yield* Deferred.make<void>();
      const harness = yield* makeCodexReplayHarness(
        transcript,
        (event) => {
          if (event.type !== "provider_turn.updated") return Effect.void;
          const nativeId = event.providerTurn.nativeTurnRef?.nativeId;
          if (nativeId == null || registeredTurns.includes(nativeId)) return Effect.void;
          registeredTurns.push(nativeId);
          return nativeId === retriedTurnId
            ? Deferred.succeed(retriedTurnRegistered, undefined)
            : Effect.void;
        },
        (method) =>
          method === "turn/start"
            ? Deferred.succeed(startRequested, undefined).pipe(Effect.asVoid)
            : Effect.void,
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
        .startTurn(yield* turnInput("abandoned-attempt"))
        .pipe(Effect.forkScoped);
      yield* Deferred.await(startRequested);
      yield* TestClock.adjust("0 millis");
      yield* TestClock.adjust("500 millis");
      yield* Fiber.interrupt(starting);
      const retry = yield* harness.runtime
        .startTurn(yield* turnInput("retried-attempt"))
        .pipe(Effect.forkScoped);
      yield* TestClock.adjust("500 millis");
      yield* Fiber.join(retry);
      yield* Deferred.await(retriedTurnRegistered);
      assert.deepEqual(registeredTurns, [retriedTurnId]);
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

  it.effect("does not suggest a sample that imitates a delegated task wake", () =>
    Effect.gen(function* () {
      const nativeThreadId = "suggest-wake-thread";
      const prompt = "Delegate the README check.";
      const first = codexReplayPreamble({ nativeThreadId, nativeTurnId: "wake-turn-1", prompt });
      const second = codexReplayPreamble({ nativeThreadId, nativeTurnId: "wake-turn-2", prompt });
      const completedAndSampled = (
        nativeTurnId: string,
        id: number,
        text: string,
      ): Array<CodexReplay.CodexAppServerReplayEntry> => [
        {
          type: "emit_inbound",
          label: `${nativeTurnId} completed`,
          frame: {
            method: "turn/completed",
            params: {
              threadId: nativeThreadId,
              turn: makeCodexReplayTurn({ id: nativeTurnId, status: "completed" }),
            },
          },
        },
        {
          type: "expect_outbound",
          label: `${nativeTurnId} thread/sample`,
          frame: {
            id,
            method: "thread/sample",
            params: {
              threadId: nativeThreadId,
              expectedTurnId: nativeTurnId,
              turnTrigger: "automation",
              prompt: PROMPT_SUGGESTION_INSTRUCTION,
              effort: "low",
            },
          },
        },
        {
          type: "emit_inbound",
          label: `${nativeTurnId} thread/sample`,
          frame: { id, result: { sourceTurnId: nativeTurnId, text } },
        },
      ];
      // The second turn's ordinary suggestion is the barrier for the first turn's sample.
      const firstSampleAnswered = yield* Deferred.make<void>();
      const harness = yield* makeCodexReplayHarness(
        makeCodexReplayTranscript({
          scenario: "prompt-suggestion-delegated-wake",
          entries: [
            ...first,
            ...completedAndSampled(
              "wake-turn-1",
              4,
              "Delegated task (Read README) [completed]: Here is the first line of the README.",
            ),
            ...second.slice(5, 7).map((entry) => withReplayRequestId(entry, 5)),
            ...completedAndSampled("wake-turn-2", 6, "add tests for subtract"),
          ],
        }),
        undefined,
        undefined,
        undefined,
        {},
        undefined,
        (entry) =>
          entry.label === "wake-turn-1 thread/sample"
            ? Deferred.succeed(firstSampleAnswered, undefined).pipe(Effect.asVoid)
            : Effect.void,
        undefined,
        Effect.succeed(true),
      );
      const turn = makeCodexTestTurnInput({
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now: yield* DateTime.now,
        attemptId: RunAttemptId.make("wake-attempt-1"),
        text: prompt,
      });
      yield* harness.runtime.startTurn(turn);
      yield* harness.awaitTerminal(1);
      yield* Deferred.await(firstSampleAnswered);
      yield* harness.runtime.startTurn({
        ...turn,
        runId: RunId.make("wake-run-2"),
        attemptId: RunAttemptId.make("wake-attempt-2"),
        rootNodeId: NodeId.make("wake-root-2"),
        runOrdinal: 2,
        providerTurnOrdinal: 2,
      });
      yield* harness.until(() =>
        harness.events.some(
          (event) =>
            event.type === "prompt_suggestion.updated" && event.text === "add tests for subtract",
        ),
      );
      assert.deepEqual(
        harness.events.flatMap((event) =>
          event.type === "prompt_suggestion.updated" ? [event.text] : [],
        ),
        ["add tests for subtract"],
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

  const assistantMessages = (events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) =>
    events.filter(
      (
        event,
      ): event is Extract<ProviderAdapter.ProviderAdapterEvent, { type: "message.updated" }> =>
        event.type === "message.updated" && event.message.role === "assistant",
    );

  it.effect("reports MCP servers starting only until the thread's turn opens", () =>
    Effect.gen(function* () {
      const nativeThreadId = "mcp-startup-phase-thread";
      const nativeTurnId = "mcp-startup-phase-turn";
      const status = (name: string, value: "starting" | "ready" | "failed") =>
        ({
          type: "emit_inbound",
          label: `mcp-${name}-${value}`,
          frame: {
            method: "mcpServer/startupStatus/updated",
            params: {
              threadId: nativeThreadId,
              name,
              status: value,
              error: value === "failed" ? "boom" : null,
              failureReason: null,
            },
          },
        }) satisfies CodexReplay.CodexAppServerReplayEntry;
      const preamble = codexReplayPreamble({
        nativeThreadId,
        nativeTurnId,
        prompt: "use the tools",
      });
      // Recorded Codex reports `starting` while turn/start is in flight and `ready` after the turn runs.
      const turnStart =
        preamble.findIndex(
          (entry) => entry.type === "expect_outbound" && entry.label === "turn/start",
        ) + 1;
      const transcript = makeCodexReplayTranscript({
        scenario: "codex-mcp-startup-phase",
        entries: [
          ...preamble.slice(0, turnStart),
          status("docs", "starting"),
          status("search", "starting"),
          ...preamble.slice(turnStart),
          // Codex may answer without these, so once the turn is open they are not startup.
          status("late", "starting"),
          status("docs", "ready"),
          status("search", "failed"),
          {
            type: "emit_inbound",
            label: "complete",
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
      let runtime: ProviderAdapter.ProviderAdapterSessionRuntime | undefined;
      // Turn start republishes the session record, so it must carry the phase until the turn opens.
      const reported = yield* Deferred.make<void>();
      let republished: OrchestrationV2ProviderSession | undefined;
      const harness = yield* makeCodexReplayHarness(
        transcript,
        (event) =>
          event.type === "provider_session.updated" &&
          event.providerSession.startupPhase !== undefined
            ? Deferred.succeed(reported, undefined)
            : Effect.void,
        undefined,
        undefined,
        undefined,
        undefined,
        (entry) =>
          entry.label === "turn/start"
            ? Deferred.await(reported).pipe(
                Effect.andThen(
                  Effect.sync(() => {
                    republished = runtime?.providerSession;
                  }),
                ),
              )
            : Effect.void,
      );
      runtime = harness.runtime;
      yield* harness.runtime.startTurn(
        makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("mcp-startup-phase-attempt"),
          text: "use the tools",
        }),
      );
      yield* harness.firstTerminal;
      const updates = harness.events.flatMap((event) =>
        event.type === "provider_session.updated"
          ? [
              event.providerSession.startupPhase === undefined
                ? null
                : `${event.providerSession.startupPhase} for ${event.providerSession.startupPhaseThreadId}`,
            ]
          : event.type === "provider_turn.updated" && event.providerTurn.status === "running"
            ? ["turn running"]
            : [],
      );
      assert.deepEqual(updates, [`mcp for ${harness.threadId}`, null, "turn running"]);
      assert.equal(republished?.startupPhase, "mcp");
      assert.equal(republished?.startupPhaseThreadId, harness.threadId);
      assert.isUndefined(harness.runtime.providerSession.startupPhase);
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
  );

  it.effect.each(["fresh estimate", "resumed estimate", "no estimate"] as const)(
    "compacts Codex with the native RPC (%s)",
    (sample) =>
      Effect.scoped(
        Effect.gen(function* () {
          const nativeThreadId = "compact-thread";
          const nativeTurnId = "compact-turn";
          const item = { type: "contextCompaction", id: "compact-item" };
          const usage = {
            inputTokens: 139_000,
            cachedInputTokens: 100_000,
            outputTokens: 1_000,
            reasoningOutputTokens: 800,
            totalTokens: 140_000,
          };
          const estimate = {
            inputTokens: 0,
            cachedInputTokens: 0,
            outputTokens: 0,
            reasoningOutputTokens: 0,
            totalTokens: 19_000,
          };
          const usageFrame = (last: typeof usage) => ({
            type: "emit_inbound" as const,
            label: "token usage",
            frame: {
              method: "thread/tokenUsage/updated",
              params: {
                threadId: nativeThreadId,
                turnId: nativeTurnId,
                tokenUsage: { total: usage, last, modelContextWindow: 200_000 },
              },
            },
          });
          const itemFrame = (method: "item/started" | "item/completed") => ({
            type: "emit_inbound" as const,
            label: method,
            frame: { method, params: { threadId: nativeThreadId, turnId: nativeTurnId, item } },
          });
          const transcript = makeCodexReplayTranscript({
            scenario: "native-compaction",
            entries: [
              ...codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt: "unused" }).slice(
                0,
                5,
              ),
              {
                type: "expect_outbound",
                label: "compact",
                frame: {
                  id: 3,
                  method: "thread/compact/start",
                  params: { threadId: nativeThreadId },
                },
              },
              { type: "emit_inbound", label: "compact", frame: { id: 3, result: {} } },
              {
                type: "emit_inbound",
                label: "start",
                frame: {
                  method: "turn/started",
                  params: {
                    threadId: nativeThreadId,
                    turn: makeCodexReplayTurn({ id: nativeTurnId, status: "inProgress" }),
                  },
                },
              },
              ...(sample === "fresh estimate" ? [usageFrame(usage)] : []),
              itemFrame("item/started"),
              usageFrame(sample === "no estimate" ? usage : estimate),
              itemFrame("item/completed"),
              {
                type: "emit_inbound",
                label: "complete",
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
          assert.isDefined(harness.runtime.compactThread);
          yield* harness.runtime.compactThread!(
            makeCodexTestTurnInput({
              threadId: harness.threadId,
              providerThread: { ...harness.providerThread, contextUsage: { usedTokens: 135_000 } },
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make("compact-attempt"),
              text: "/compact",
            }),
          );
          yield* harness.firstTerminal;
          const items = harness.events.flatMap((event) =>
            event.type === "turn_item.updated" && event.turnItem.type === "compaction"
              ? [event.turnItem]
              : [],
          );
          assert.deepEqual(
            items.map((entry) => entry.status),
            ["running", "completed"],
          );
          assert.equal(items[0]?.id, items[1]?.id);
          assert.deepEqual(
            [items[1]?.beforeTokenCount, items[1]?.afterTokenCount],
            sample === "no estimate"
              ? [undefined, undefined]
              : [sample === "fresh estimate" ? 140_000 : 135_000, 19_000],
          );
          assert.equal(harness.terminalEvents()[0]?.status, "completed");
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

  // regression: #33747 Codex refuses thread/resume until an unsubscribed thread finishes closing
  it.effect.each([
    { name: "waits for thread/closed after a closing error", closedFirst: false },
    { name: "retries at once when the thread already closed", closedFirst: true },
  ])("$name", ({ name, closedFirst }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const nativeThreadId = "closing-thread";
        const params = {
          threadId: nativeThreadId,
          excludeTurns: true,
          cwd: CODEX_TEST_RUNTIME_POLICY.cwd,
          model: CODEX_TEST_MODEL_SELECTION.model,
          config: CodexAdapter.CODEX_THREAD_CONFIG,
        };
        const closed: CodexReplay.CodexAppServerReplayEntry = {
          type: "emit_inbound",
          label: "thread closed",
          frame: { method: "thread/closed", params: { threadId: nativeThreadId } },
        };
        const closingError: CodexReplay.CodexAppServerReplayEntry = {
          type: "emit_inbound",
          label: "resume closing error",
          frame: {
            id: 4,
            error: {
              code: -32600,
              message: `thread ${nativeThreadId} is closing; retry thread/resume after the thread is closed`,
            },
          },
        };
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({
            scenario: name,
            entries: [
              ...codexReplayPreamble({
                nativeThreadId,
                nativeTurnId: "unused-turn",
                prompt: "unused-prompt",
              }).slice(0, 5),
              {
                type: "expect_outbound",
                label: "unsubscribe",
                frame: {
                  id: 3,
                  method: "thread/unsubscribe",
                  params: { threadId: nativeThreadId },
                },
              },
              {
                type: "emit_inbound",
                label: "unsubscribe result",
                frame: { id: 3, result: { status: "unsubscribed" } },
              },
              {
                type: "expect_outbound",
                label: "resume closing thread",
                frame: { id: 4, method: "thread/resume", params },
              },
              ...(closedFirst ? [closed, closingError] : [closingError, closed]),
              {
                type: "expect_outbound",
                label: "retry identical resume",
                frame: { id: 5, method: "thread/resume", params },
              },
              {
                type: "emit_inbound",
                label: "retry result",
                frame: {
                  id: 5,
                  result: {
                    thread: {
                      id: nativeThreadId,
                      updatedAt: 1782622450,
                      turns: [{ type: "unknown-history-item" }],
                    },
                  },
                },
              },
            ],
          }),
        );
        yield* harness.runtime.unloadThread!({ providerThread: harness.providerThread });
        const resumed = yield* harness.runtime.resumeThread({
          providerThread: harness.providerThread,
          modelSelection: CODEX_TEST_MODEL_SELECTION,
          runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
        });
        assert.equal(resumed.nativeThreadRef?.nativeId, nativeThreadId);
        assert.equal(resumed.status, "idle");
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

  it.effect.each([
    "recover",
    "completion-only",
    "past-limit",
    "silent-recover",
    "stop",
    "stop-continued",
    "stop-starting",
    "started-first",
    "completed-first",
    "new-run",
    "steer",
    "start-fails",
    "keep-changed-tier",
    "switch-model",
    "usage-limit",
  ] as const)("handles terminal Codex capacity failures when retries %s", (outcome) =>
    Effect.scoped(
      Effect.gen(function* () {
        const scenario = `capacity-${outcome}`;
        const nativeThreadId = `native-${scenario}`;
        const nativeTurnId = (attempt: number) => `${nativeThreadId}-${attempt}`;
        const prompt = "Continue the task.";
        const capacityError = {
          message: "Selected model is at capacity. Please try a different model.",
          codexErrorInfo: "serverOverloaded",
        };
        const failureEntries = (
          attempt: number,
          firstNoticeDelayMs?: number,
          error = capacityError,
        ): Array<CodexReplay.CodexAppServerReplayEntry> => [
          {
            type: "emit_inbound",
            ...(firstNoticeDelayMs === undefined ? {} : { afterMs: firstNoticeDelayMs }),
            frame: {
              method: "error",
              params: {
                threadId: nativeThreadId,
                turnId: nativeTurnId(attempt),
                willRetry: false,
                error,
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
                  ...makeCodexReplayTurn({ id: nativeTurnId(attempt), status: "failed" }),
                  error,
                },
              },
            },
          },
        ];
        const entries = codexReplayPreamble({
          nativeThreadId,
          nativeTurnId: nativeTurnId(0),
          prompt,
        });
        // A speed picked while the first attempt runs; the retry must not send the old one.
        const changedTier = outcome === "keep-changed-tier" ? "fast" : undefined;
        // A model picked while the run waits to retry; the retry turn must use it.
        const switchModel = outcome === "switch-model" || outcome === "usage-limit";
        const retryModel = switchModel ? "gpt-5.5" : "gpt-5.4";
        if (changedTier !== undefined) {
          entries.push(
            {
              type: "expect_outbound",
              label: "thread/settings/update",
              frame: {
                id: 4,
                method: "thread/settings/update",
                params: { threadId: nativeThreadId, serviceTier: changedTier },
              },
            },
            { type: "emit_inbound", frame: { id: 4, result: {} } },
          );
        }
        const silent = outcome === "silent-recover";
        if (silent) {
          entries.push(
            {
              type: "emit_inbound",
              frame: {
                method: "error",
                params: {
                  threadId: nativeThreadId,
                  turnId: nativeTurnId(0),
                  willRetry: true,
                  error: capacityError,
                },
              },
            },
            {
              type: "expect_outbound",
              frame: {
                id: 4,
                method: "turn/interrupt",
                params: { threadId: nativeThreadId, turnId: nativeTurnId(0) },
              },
            },
            { type: "emit_inbound", frame: { id: 4, result: {} } },
            {
              type: "emit_inbound",
              frame: {
                method: "turn/completed",
                params: {
                  threadId: nativeThreadId,
                  turn: makeCodexReplayTurn({ id: nativeTurnId(0), status: "interrupted" }),
                },
              },
            },
          );
        } else {
          entries.push(
            ...(outcome === "completion-only" ? failureEntries(0).slice(1) : failureEntries(0)),
          );
        }
        if (outcome === "completion-only") entries.push(...failureEntries(0).slice(1));
        const retryTwice = changedTier !== undefined || outcome === "switch-model";
        const retries = outcome === "past-limit" ? 5 : outcome === "stop" ? 0 : retryTwice ? 2 : 1;
        const longCapacityWaitMs = 25 * 60 * 60 * 1_000;
        const steeredText = "Use the smaller change.";
        for (let attempt = 1; attempt <= retries; attempt++) {
          const startId = 3 + attempt + (changedTier === undefined && !silent ? 0 : 1);
          const start = codexReplayPreamble({
            nativeThreadId,
            nativeTurnId: nativeTurnId(attempt),
            prompt,
          }).slice(-3);
          if (
            outcome === "started-first" ||
            outcome === "stop-starting" ||
            outcome === "completed-first" ||
            outcome === "new-run"
          ) {
            start.splice(1, 0, ...start.splice(2, 1));
          }
          for (const entry of start) {
            if (entry.type === "expect_outbound") {
              entries.push({
                ...entry,
                frame: {
                  id: startId,
                  method: "turn/start",
                  params: {
                    threadId: nativeThreadId,
                    input: [],
                    cwd: "/workspace",
                    model: retryModel,
                    approvalPolicy: "never",
                    approvalsReviewer: "user",
                    sandboxPolicy: { type: "dangerFullAccess" },
                    summary: outcome === "completion-only" ? "concise" : "auto",
                    collaborationMode: { mode: "default", settings: { model: retryModel } },
                    ...(changedTier === undefined ? {} : { serviceTier: changedTier }),
                  },
                },
              });
            } else if (entry.type === "emit_inbound" && entry.label === "turn/start") {
              if (outcome === "completed-first" || outcome === "new-run")
                entries.push({
                  type: "emit_inbound",
                  frame: {
                    method: "turn/completed",
                    params: {
                      threadId: nativeThreadId,
                      turn: makeCodexReplayTurn({ id: nativeTurnId(attempt), status: "completed" }),
                    },
                  },
                });
              if (outcome === "new-run") {
                entries.push(
                  ...codexReplayPreamble({
                    nativeThreadId,
                    nativeTurnId: nativeTurnId(2),
                    prompt: "Next task.",
                  })
                    .slice(-3)
                    .map((next, index) => (index < 2 ? withReplayRequestId(next, 5) : next)),
                  ...failureEntries(2),
                );
              }
              entries.push(
                outcome === "start-fails"
                  ? {
                      type: "emit_inbound",
                      frame: {
                        id: startId,
                        error: { code: -32603, message: "Start failed" },
                      },
                    }
                  : withReplayRequestId(entry, startId),
              );
            } else if (outcome !== "start-fails") {
              entries.push(
                outcome === "stop-starting" && entry.type === "emit_inbound"
                  ? { ...entry, afterMs: 1_000 }
                  : entry,
              );
              if (outcome === "stop-starting") {
                entries.push(
                  {
                    type: "expect_outbound",
                    frame: {
                      id: 5,
                      method: "turn/interrupt",
                      params: { threadId: nativeThreadId, turnId: nativeTurnId(attempt) },
                    },
                  },
                  { type: "emit_inbound", frame: { id: 5, result: {} } },
                );
              }
            }
          }
          if (outcome === "past-limit" || (retryTwice && attempt < retries)) {
            if (outcome === "past-limit" && attempt === retries) {
              // Codex 0.171 reports the capacity cause in additionalDetails on
              // native retry notices, then sends serverOverloaded on exhaustion.
              const interval = 12 * 60_000;
              for (let elapsed = 0; elapsed < longCapacityWaitMs; elapsed += interval) {
                entries.push({
                  type: "emit_inbound",
                  afterMs: elapsed === 0 ? 0 : interval,
                  frame: {
                    method: "error",
                    params: {
                      threadId: nativeThreadId,
                      turnId: nativeTurnId(attempt),
                      willRetry: true,
                      error: {
                        message: "Reconnecting... 3/5",
                        codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
                        additionalDetails: capacityError.message,
                      },
                    },
                  },
                });
              }
              entries.push(...failureEntries(attempt, interval));
            } else {
              entries.push(...failureEntries(attempt));
            }
          }
          if (outcome === "usage-limit") {
            entries.push(
              {
                type: "emit_inbound",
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
              ...failureEntries(attempt, undefined, {
                message: "You’ve hit your usage limit. Try again at May 19th, 2099 12:03 PM.",
                codexErrorInfo: "usageLimitExceeded",
              }),
            );
          }
          if (
            outcome === "recover" ||
            silent ||
            (retryTwice && attempt === retries) ||
            outcome === "completion-only" ||
            outcome === "started-first" ||
            outcome === "stop-starting"
          ) {
            entries.push({
              type: "emit_inbound",
              frame: {
                method: "turn/completed",
                params: {
                  threadId: nativeThreadId,
                  turn: makeCodexReplayTurn({
                    id: nativeTurnId(attempt),
                    status: outcome === "stop-starting" ? "interrupted" : "completed",
                  }),
                },
              },
            });
          }
          if (outcome === "stop-continued" || outcome === "steer") {
            const steering = outcome === "steer";
            entries.push(
              {
                type: "expect_outbound",
                frame: {
                  id: 5,
                  method: steering ? "turn/steer" : "turn/interrupt",
                  params: steering
                    ? {
                        threadId: nativeThreadId,
                        clientUserMessageId: "message-capacity-steer",
                        expectedTurnId: nativeTurnId(attempt),
                        input: [{ type: "text", text: steeredText }],
                      }
                    : { threadId: nativeThreadId, turnId: nativeTurnId(attempt) },
                },
              },
              {
                type: "emit_inbound",
                frame: { id: 5, result: steering ? { turnId: nativeTurnId(attempt) } : {} },
              },
              {
                type: "emit_inbound",
                frame: {
                  method: "turn/completed",
                  params: {
                    threadId: nativeThreadId,
                    turn: makeCodexReplayTurn({
                      id: nativeTurnId(attempt),
                      status: steering ? "completed" : "interrupted",
                    }),
                  },
                },
              },
            );
          }
        }
        const milestones = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const starts: Array<unknown> = [];
        let interrupts = 0;
        const retryStarted = yield* Deferred.make<void>();
        const nativeCapacityWait = yield* Deferred.make<void>();
        const harness = yield* makeCodexReplayHarness(
          outcome === "completion-only"
            ? {
                exactRequests: true,
                ...makeCodexReplayTranscript({
                  scenario,
                  entries: withConfigReadBeforeTurnStart(
                    entries,
                    undefined,
                    false,
                    (id) => id !== 4,
                  ),
                }),
              }
            : makeCodexReplayTranscript({ scenario, entries }),
          (event) => {
            if (event.type === "turn.terminal") return Queue.offer(milestones, event);
            if (
              event.type !== "turn_item.updated" ||
              event.turnItem.type !== "error" ||
              event.turnItem.status !== "running"
            ) {
              return Effect.void;
            }
            return event.turnItem.retry?.retryDelayMs != null
              ? Queue.offer(milestones, event)
              : Deferred.succeed(nativeCapacityWait, undefined);
          },
          (method, params) =>
            Effect.gen(function* () {
              if (method === "turn/start") {
                starts.push(params);
                if (starts.length === 2) yield* Deferred.succeed(retryStarted, undefined);
              }
              if (method === "turn/interrupt") interrupts++;
            }),
        );
        const turnInput = makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make(scenario),
          text: prompt,
        });
        yield* harness.runtime.startTurn(
          outcome === "completion-only"
            ? {
                ...turnInput,
                recheckCodexUsage: () =>
                  Effect.succeed({
                    kind: "allow",
                    planUsageOnly: false,
                    codexAdmission: {
                      nativeRoute: true,
                      config: { model_reasoning_summary: "concise" },
                    },
                  }),
              }
            : turnInput,
        );
        if (changedTier !== undefined) {
          yield* harness.until(() =>
            harness.events.some(
              (event) =>
                event.type === "provider_turn.updated" &&
                event.providerTurn.nativeTurnRef?.nativeId === nativeTurnId(0),
            ),
          );
          yield* (
            harness.runtime.applyModelSelection?.({
              providerThread: harness.providerThread,
              modelSelection: {
                ...CODEX_TEST_MODEL_SELECTION,
                options: [{ id: "serviceTier", value: changedTier }],
              },
            }) ?? Effect.void
          );
        }
        if (silent) {
          yield* Deferred.await(nativeCapacityWait);
          yield* TestClock.adjust("14 minutes");
          assert.equal(interrupts, 1);
        }
        for (let attempt = 1; attempt <= Math.max(retries, 1); attempt++) {
          const milestone = yield* Queue.take(milestones);
          assert.equal(milestone.type, "turn_item.updated");
          if (milestone.type !== "turn_item.updated" || milestone.turnItem.type !== "error") return;
          const providerTurnId = milestone.turnItem.providerTurnId;
          assert.isNotNull(providerTurnId);
          if (providerTurnId === null) return;
          const retry = milestone.turnItem.retry!;
          assert.equal(retry.attempt, attempt);
          assert.isNull(retry.maxAttempts);
          const step = Math.min(10_000 * 2 ** (attempt - 1), 60_000);
          assert.isAtLeast(retry.retryDelayMs!, step / 2);
          assert.isAtMost(retry.retryDelayMs!, step);
          assert.isEmpty(harness.terminalEvents());
          if (outcome === "stop") {
            yield* harness.runtime.interruptTurn({
              providerThread: harness.providerThread,
              providerTurnId,
            });
          }
          const steering =
            outcome === "steer"
              ? yield* harness.runtime
                  .steerTurn({
                    ...turnInput,
                    providerTurnId,
                    message: { ...turnInput.message, text: steeredText },
                  })
                  .pipe(Effect.forkScoped)
              : undefined;
          if (switchModel && attempt === 1) {
            yield* (
              harness.runtime.applyModelSelection?.({
                providerThread: harness.providerThread,
                modelSelection: { ...CODEX_TEST_MODEL_SELECTION, model: retryModel },
              }) ?? Effect.void
            );
          }
          yield* TestClock.adjust(retry.retryDelayMs!);
          if (outcome === "stop-starting") {
            yield* Deferred.await(retryStarted);
            const stopping = yield* harness.runtime
              .interruptTurn({ providerThread: harness.providerThread, providerTurnId })
              .pipe(Effect.forkScoped);
            yield* TestClock.adjust("1 second");
            yield* Fiber.join(stopping);
          }
          if (steering !== undefined) yield* Fiber.join(steering);
          if (outcome === "stop-continued") {
            yield* harness.until(() =>
              harness.events.some(
                (event) =>
                  event.type === "provider_turn.updated" &&
                  event.providerTurn.nativeTurnRef?.nativeId === nativeTurnId(1),
              ),
            );
            yield* harness.runtime.interruptTurn({
              providerThread: harness.providerThread,
              providerTurnId,
            });
          }
        }
        if (outcome === "past-limit") {
          yield* Deferred.await(nativeCapacityWait);
          const beyondWatchdogMs = 11 * 60_000;
          yield* TestClock.adjust(beyondWatchdogMs);
          assert.equal(interrupts, 0, "T3 interrupted an in-flight native capacity retry");
          assert.isEmpty(harness.terminalEvents(), "the native capacity retry was interrupted");
          yield* TestClock.adjust(longCapacityWaitMs - beyondWatchdogMs);
          const continuing = yield* Queue.take(milestones);
          assert.equal(continuing.type, "turn_item.updated");
          if (continuing.type !== "turn_item.updated" || continuing.turnItem.type !== "error")
            return;
          assert.equal(continuing.turnItem.retry?.attempt, 6);
          assert.isAtMost(continuing.turnItem.retry?.retryDelayMs ?? Infinity, 60_000);
          assert.isEmpty(harness.terminalEvents());
          yield* harness.runtime.interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: continuing.turnItem.providerTurnId!,
          });
        }
        yield* harness.awaitTerminal(1);
        if (outcome === "new-run") {
          assert.equal((yield* Queue.take(milestones)).type, "turn.terminal");
          yield* harness.runtime.startTurn({
            ...turnInput,
            attemptId: RunAttemptId.make("capacity-next-task"),
            message: { ...turnInput.message, text: "Next task." },
          });
          const nextRetry = yield* Queue.take(milestones);
          assert.equal(nextRetry.type, "turn_item.updated");
          if (nextRetry.type !== "turn_item.updated" || nextRetry.turnItem.type !== "error") return;
          assert.equal(nextRetry.turnItem.retry?.attempt, 1);
          return;
        }
        const terminal = harness.terminalEvents()[0];
        assert.equal(
          terminal?.status,
          outcome === "recover" ||
            silent ||
            outcome === "switch-model" ||
            outcome === "keep-changed-tier" ||
            outcome === "completion-only" ||
            outcome === "steer" ||
            outcome === "started-first" ||
            outcome === "completed-first"
            ? "completed"
            : outcome === "stop" ||
                outcome === "stop-continued" ||
                outcome === "stop-starting" ||
                outcome === "past-limit"
              ? "interrupted"
              : "failed",
        );
        assert.lengthOf(starts, 1 + retries);
        assert.lengthOf(harness.terminalEvents(), 1);
        assert.lengthOf(
          harness.events.filter(
            (event) =>
              event.type === "provider_turn.updated" && event.providerTurn.status === "running",
          ),
          outcome === "start-fails" || outcome === "stop-starting" ? 1 : 1 + retries,
        );
        const retryItems = harness.events.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "error"
            ? [event.turnItem]
            : [],
        );
        assert.isTrue(
          ["completed", "failed", "interrupted"].includes(retryItems.at(-1)?.status ?? ""),
        );
        assert.lengthOf(new Set(retryItems.map((item) => item.id)), 1);
        if (outcome === "usage-limit") {
          assert(terminal?.status === "failed");
          assert.equal(terminal.failure.class, "usage_limit");
          assert.equal(terminal.submittedModel, retryModel);
          assert.isAbove(terminal.failureItemOrdinal, retryItems.at(-1)!.ordinal);
        }

        if (outcome === "recover" || silent) {
          const fs = yield* FileSystem.FileSystem;
          const cwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-capacity-retry-" });
          const localTranscript = yield* decodeReplayTranscriptJson(
            (yield* encodeReplayTranscriptJson(
              makeCodexReplayTranscript({ scenario, entries }),
            )).replaceAll(yield* encodeStringJson("/workspace"), yield* encodeStringJson(cwd)),
          );
          const driver = yield* CodexReplay.makeReplayDriver(
            withOrchestratorConfigReads(localTranscript, "Capacity retry"),
          );
          yield* Effect.gen(function* () {
            const orchestrator = yield* Orchestrator.OrchestratorV2;
            const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
            const threadId = ThreadId.make("thread:capacity-retry");
            yield* orchestrator.dispatch({
              type: "thread.create",
              commandId: CommandId.make("create-capacity-retry"),
              threadId,
              projectId: ProjectId.make("project:capacity-retry"),
              title: "Capacity retry",
              modelSelection: CODEX_TEST_MODEL_SELECTION,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: cwd,
              createdBy: "user",
              creationSource: "web",
            });
            const retrying = yield* orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "turn-item.updated" &&
                  event.payload.type === "error" &&
                  event.payload.retry != null &&
                  event.payload.status === "running",
              ),
              Stream.runHead,
              Effect.forkChild({ startImmediately: true }),
            );
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("start-capacity-retry"),
              threadId,
              messageId: MessageId.make("message:capacity-retry"),
              text: prompt,
              attachments: [],
              createdBy: "user",
              creationSource: "web",
              dispatchMode: { type: "start_immediately" },
            });
            yield* worker.drain();
            yield* Fiber.join(retrying);
            assert.equal(
              (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)?.status,
              "running",
            );
            const completed = yield* orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) => event.type === "run.updated" && event.payload.status === "completed",
              ),
              Stream.runHead,
              Effect.forkChild({ startImmediately: true }),
            );
            if (silent) yield* TestClock.adjust("14 minutes");
            yield* TestClock.adjust("10 seconds");
            yield* Fiber.join(completed);
            yield* worker.drain();
            const projection = yield* orchestrator.getThreadProjection(threadId);
            assert.equal(projection.runs.at(-1)?.status, "completed");
            assert.deepEqual(
              projection.providerTurns.map((turn) => turn.status),
              ["failed", "completed"],
            );
            assert.lengthOf(
              projection.messages.filter((message) => message.role === "user"),
              1,
            );
            assert.isNull((yield* Ref.get(driver.state)).failure);
          }).pipe(
            Effect.provide(
              ProviderReplayHarness.layerWithRegistry(
                { name: "codex-capacity-retry", runtimePolicyOverride: { cwd } },
                CodexAdapterV2Testkit.layer({ transcript: localTranscript, driver }),
                { runEffectWorker: false },
              ),
            ),
          );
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

  it.effect("retries a stalled 429 without a quota reset after stopping the native turn", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const scenario = "codex-provider-retry-stall";
        const nativeThreadId = `native-${scenario}-thread`;
        const nativeTurnId = `native-${scenario}-turn`;
        const transcript = makeCodexReplayTranscript({
          scenario,
          entries: [
            ...codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt: "Continue." }),
            {
              type: "emit_inbound",
              label: "error/retry",
              frame: {
                method: "error",
                params: {
                  threadId: nativeThreadId,
                  turnId: nativeTurnId,
                  willRetry: true,
                  error: {
                    message: "Reconnecting... 1/5",
                    additionalDetails: "exceeded retry limit, last status: 429 Too Many Requests",
                    codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: 429 } },
                  },
                },
              },
            },
            {
              type: "expect_outbound",
              label: "turn/interrupt",
              frame: {
                id: 4,
                method: "turn/interrupt",
                params: { threadId: nativeThreadId, turnId: nativeTurnId },
              },
            },
            { type: "emit_inbound", label: "turn/interrupt", frame: { id: 4, result: {} } },
            {
              type: "emit_inbound",
              label: "turn/completed",
              frame: {
                method: "turn/completed",
                params: {
                  threadId: nativeThreadId,
                  turn: makeCodexReplayTurn({ id: nativeTurnId, status: "interrupted" }),
                },
              },
            },
          ],
        });
        const retryShown = yield* Deferred.make<void>();
        const interruptSent = yield* Deferred.make<void>();
        const harness = yield* makeCodexReplayHarness(
          transcript,
          (event) =>
            event.type === "turn_item.updated" && event.turnItem.type === "error"
              ? Deferred.succeed(retryShown, undefined)
              : Effect.void,
          (method) =>
            method === "turn/interrupt" ? Deferred.succeed(interruptSent, undefined) : Effect.void,
        );
        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            text: "Continue.",
            attemptId: RunAttemptId.make(`attempt-${scenario}`),
          }),
        );
        yield* Deferred.await(retryShown);
        yield* TestClock.adjust("9 minutes");
        assert.isEmpty(harness.terminalEvents());
        yield* TestClock.adjust("1 minute");
        yield* Deferred.await(interruptSent);
        assert.isEmpty(harness.terminalEvents());
        const retry = harness.events
          .flatMap((event) =>
            event.type === "turn_item.updated" && event.turnItem.type === "error"
              ? [event.turnItem]
              : [],
          )
          .at(-1);
        assert.equal(retry?.status, "running");
        assert.equal(retry?.failure.class, "transport_error");
        assert.equal(retry?.failure.code, "responseStreamDisconnected");
        assert.equal(
          retry?.failure.message,
          "exceeded retry limit, last status: 429 Too Many Requests",
        );
        assert.equal(retry?.retry?.attempt, 1);
        assert.equal(retry?.retry?.maxAttempts, null);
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

  const finalAnswerTranscript = (
    scenario: string,
    answers: ReadonlyArray<{
      readonly id: string;
      readonly text: string;
      readonly phase?: "commentary" | "partial_answer" | "final_answer" | null;
      readonly omitPhase?: boolean;
      readonly streamed?: boolean;
      readonly completionDelayMs?: number;
      readonly retry?: boolean;
    }>,
  ) => {
    const nativeThreadId = `native-${scenario}-thread`;
    const nativeTurnId = `native-${scenario}-turn`;
    const prompt = "Reply with the requested recovery marker.";
    return makeCodexReplayTranscript({
      scenario,
      entries: [
        ...codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt }),
        ...answers.flatMap(
          (answer, index): ReadonlyArray<CodexReplay.CodexAppServerReplayEntry> => {
            const phase = answer.omitPhase
              ? {}
              : { phase: answer.phase === undefined ? ("final_answer" as const) : answer.phase };
            const completed: CodexReplay.CodexAppServerReplayEntry = {
              type: "emit_inbound",
              label: `item/completed/${answer.id}`,
              ...(answer.completionDelayMs === undefined
                ? {}
                : { afterMs: answer.completionDelayMs }),
              frame: {
                method: "item/completed",
                params: {
                  item: {
                    type: "agentMessage",
                    id: answer.id,
                    text: answer.text,
                    ...phase,
                    memoryCitation: null,
                  },
                  threadId: nativeThreadId,
                  turnId: nativeTurnId,
                  completedAtMs: 1782622441000 + index,
                },
              },
            };
            if (!answer.streamed) {
              return [completed];
            }
            return [
              {
                type: "emit_inbound",
                label: `item/started/${answer.id}`,
                frame: {
                  method: "item/started",
                  params: {
                    item: {
                      type: "agentMessage",
                      id: answer.id,
                      text: "",
                      ...phase,
                      memoryCitation: null,
                    },
                    threadId: nativeThreadId,
                    turnId: nativeTurnId,
                    startedAtMs: 1782622440500 + index,
                  },
                },
              },
              {
                type: "emit_inbound",
                label: `item/agentMessage/delta/${answer.id}`,
                frame: {
                  method: "item/agentMessage/delta",
                  params: {
                    threadId: nativeThreadId,
                    turnId: nativeTurnId,
                    itemId: answer.id,
                    delta: answer.text,
                  },
                },
              },
              answer.retry
                ? {
                    type: "emit_inbound",
                    label: `error/retry/${answer.id}`,
                    frame: {
                      method: "error",
                      params: {
                        threadId: nativeThreadId,
                        turnId: nativeTurnId,
                        willRetry: true,
                        error: {
                          message: "Reconnecting... waiting for network",
                          additionalDetails: "Upstream rate limit exceeded",
                          codexErrorInfo: {
                            responseStreamDisconnected: { httpStatusCode: 429 },
                          },
                        },
                      },
                    },
                  }
                : completed,
            ];
          },
        ),
        {
          type: "emit_inbound",
          label: "turn/completed",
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
  };

  it.effect.each([false, true])(
    "retains explicit answer phases without inferring missing phases (streamed: %s)",
    (streamed) =>
      Effect.scoped(
        Effect.gen(function* () {
          const transcript = finalAnswerTranscript("codex-answer-phases", [
            { id: "commentary", text: "Checking.", phase: "commentary", streamed },
            { id: "answer-first", text: "First answer.", phase: "final_answer", streamed },
            { id: "unknown-null", text: "Unknown null.", phase: null, streamed },
            { id: "answer-second", text: "Second answer.", phase: "final_answer", streamed },
            { id: "unknown-omitted", text: "Unknown omitted.", omitPhase: true, streamed },
          ]);
          const harness = yield* makeCodexReplayHarness(transcript);
          yield* harness.runtime.startTurn(
            makeCodexTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make("attempt-codex-answer-phases"),
              text: "Reply with the requested recovery marker.",
            }),
          );
          yield* harness.awaitTerminal(1);
          assert.deepEqual(
            harness.events.flatMap((event) =>
              event.type === "turn_item.updated" &&
              event.turnItem.type === "assistant_message" &&
              event.turnItem.status === "completed"
                ? [[event.turnItem.text, event.turnItem.phase]]
                : [],
            ),
            [
              ["Checking.", "commentary"],
              ["First answer.", "final_answer"],
              ["Unknown null.", undefined],
              ["Second answer.", "final_answer"],
              ["Unknown omitted.", undefined],
            ],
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

  it.effect.each(["completed", "interrupted"] as const)(
    "does not confirm unfinished final-answer text when the turn is %s",
    (status) =>
      Effect.gen(function* () {
        const scenario = `codex-unfinished-answer-${status}`;
        const base = finalAnswerTranscript(scenario, [
          { id: "answer", text: "Unfinished answer", phase: "final_answer", streamed: true },
        ]);
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({
            scenario,
            entries: [
              ...base.entries.slice(0, -2),
              {
                type: "emit_inbound",
                frame: {
                  method: "turn/completed",
                  params: {
                    threadId: `native-${scenario}-thread`,
                    turn: makeCodexReplayTurn({ id: `native-${scenario}-turn`, status }),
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
            attemptId: RunAttemptId.make(`attempt-${scenario}`),
            text: "Reply with the requested recovery marker.",
          }),
        );
        yield* harness.awaitTerminal(1);
        const items = harness.events.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "assistant_message"
            ? [event.turnItem]
            : [],
        );
        assert.equal(items.at(-1)?.text, "Unfinished answer");
        assert.equal(items.at(-1)?.phase, "partial_answer");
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
        Effect.scoped,
      ),
  );

  it.effect("confirms a retained answer completed after the turn cleanup flush", () =>
    Effect.gen(function* () {
      const scenario = "codex-late-answer-completion";
      const base = finalAnswerTranscript(scenario, [
        { id: "answer", text: "Done.", phase: "final_answer", streamed: true },
      ]);
      const completion = yield* Deferred.make<void>();
      const drained = yield* Deferred.make<void>();
      const notification = (type: "imageGeneration" | "contextCompaction", id: string) => ({
        type: "emit_inbound" as const,
        frame: {
          method: type === "imageGeneration" ? "item/started" : "item/completed",
          params: {
            threadId: `native-${scenario}-thread`,
            turnId: `native-${scenario}-turn`,
            item:
              type === "imageGeneration"
                ? { type, id, status: "inProgress", result: "" }
                : { type, id },
          },
        },
      });
      const harness = yield* makeCodexReplayHarness(
        makeCodexReplayTranscript({
          scenario,
          entries: [
            ...base.entries.slice(0, -2),
            notification("imageGeneration", "background-image"),
            ...base.entries.slice(-1),
            ...base.entries.slice(-2, -1),
            notification("contextCompaction", "drained"),
          ],
        }),
        (event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.type === "compaction" &&
          event.turnItem.nativeItemRef?.nativeId === "drained"
            ? Deferred.succeed(drained, undefined)
            : Effect.void,
        undefined,
        undefined,
        {},
        undefined,
        (entry) =>
          entry.label === "item/completed/answer" ? Deferred.await(completion) : Effect.void,
      );
      yield* harness.runtime.startTurn(
        makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make(`attempt-${scenario}`),
          text: "Reply with the requested recovery marker.",
        }),
      );
      yield* harness.firstTerminal;
      yield* Deferred.succeed(completion, undefined);
      yield* Deferred.await(drained);
      const items = harness.events.flatMap((event) =>
        event.type === "turn_item.updated" && event.turnItem.type === "assistant_message"
          ? [event.turnItem]
          : [],
      );
      assert.deepEqual(
        items.map((item) => item.phase),
        ["partial_answer", "final_answer"],
      );
      assert.equal(items[0]?.id, items[1]?.id);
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
      Effect.scoped,
    ),
  );

  it.effect.each([false, true])("marks a reply cut off by Stop interrupted (image: %s)", (image) =>
    Effect.gen(function* () {
      const scenario = "codex-stopped-reply";
      const base = finalAnswerTranscript(scenario, [
        { id: "status", text: "Checking the files", phase: "commentary", streamed: true },
        { id: "probe-reply", text: "Partial reply", streamed: true },
      ]);
      const [threadId, turnId] = [`native-${scenario}-thread`, `native-${scenario}-turn`];
      const harness = yield* makeCodexReplayHarness(
        makeCodexReplayTranscript({
          scenario,
          entries: [
            ...base.entries.slice(0, -2),
            ...(image
              ? [
                  {
                    type: "emit_inbound" as const,
                    frame: {
                      method: "item/completed",
                      params: {
                        threadId,
                        turnId,
                        item: {
                          type: "imageGeneration",
                          id: "image",
                          status: "completed",
                          result: "aW1n",
                          savedPath: "/tmp/a.png",
                        },
                      },
                    },
                  },
                ]
              : []),
            {
              type: "emit_inbound",
              frame: {
                method: "turn/completed",
                params: {
                  threadId,
                  turn: makeCodexReplayTurn({ id: turnId, status: "interrupted" }),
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
          attemptId: RunAttemptId.make("attempt-codex-stopped-reply"),
          text: "Reply with the requested recovery marker.",
        }),
      );
      yield* harness.awaitTerminal(1);
      const finalState = (id: string) => {
        const item = harness.events
          .flatMap((event) =>
            event.type === "turn_item.updated" && event.turnItem.type === "assistant_message"
              ? [event.turnItem]
              : [],
          )
          .findLast((turnItem) => turnItem.nativeItemRef?.nativeId === id);
        const node = harness.events
          .flatMap((event) => (event.type === "node.updated" ? [event.node] : []))
          .findLast((candidate) => candidate.nativeItemRef?.nativeId === id);
        return [item?.text, item?.streaming, item?.status, node?.status];
      };
      assert.deepEqual(finalState("status"), [
        "Checking the files",
        false,
        "completed",
        "completed",
      ]);
      assert.deepEqual(finalState("probe-reply"), [
        image ? "Partial reply\n\n![](</tmp/a.png>)" : "Partial reply",
        false,
        "interrupted",
        "interrupted",
      ]);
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
  );

  it.effect.each([
    {
      name: "a text reply gains each saved image once",
      reply: "Done.",
      images: [
        { savedPath: "/tmp/a.png" },
        { savedPath: "/tmp/a.png" },
        { savedPath: "/tmp/failed.png", status: "failed" },
        {
          savedPath: "/tmp/limited.png",
          failure: { type: "usageLimitExceeded", limitId: "image-generation" },
        },
        { savedPath: null },
      ],
      expected: "Done.\n\n![](</tmp/a.png>)",
    },
    {
      name: "an image-only result becomes the reply",
      reply: null,
      images: [{ savedPath: "/tmp/a.png" }],
      expected: "![](</tmp/a.png>)",
    },
  ])("projects generated images: $name", ({ reply, images, expected }) =>
    Effect.gen(function* () {
      const scenario = "codex-generated-images";
      const result = "aW1hZ2UtYnl0ZXMtbXVzdC1uZXZlci1yZWFjaC1jbGllbnRz";
      const base = finalAnswerTranscript(
        scenario,
        reply === null ? [] : [{ id: "answer", text: reply }],
      );
      const harness = yield* makeCodexReplayHarness(
        makeCodexReplayTranscript({
          scenario,
          entries: [
            ...base.entries.slice(0, -1),
            ...images.map((image, index) => ({
              type: "emit_inbound" as const,
              frame: {
                method: "item/completed",
                params: {
                  threadId: `native-${scenario}-thread`,
                  turnId: `native-${scenario}-turn`,
                  item: {
                    type: "imageGeneration",
                    id: `image-${index}`,
                    status: "completed",
                    result,
                    revisedPrompt: "A tree shaped like T3",
                    transparentBackground: true,
                    ...image,
                  },
                },
              },
            })),
            ...base.entries.slice(-1),
          ],
        }),
      );
      yield* harness.runtime.startTurn(
        makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("attempt-generated-images"),
          text: "Reply with the requested recovery marker.",
        }),
      );
      yield* harness.firstTerminal;

      const imageItems = harness.events
        .flatMap((event) => (event.type === "turn_item.updated" ? [event.turnItem] : []))
        .filter((item) => item.type === "dynamic_tool" && item.toolName === "image_gen.imagegen");
      const latestItems = new Map(
        harness.events.flatMap((event) =>
          event.type === "turn_item.updated" ? [[event.turnItem.id, event.turnItem] as const] : [],
        ),
      );
      assert.strictEqual(
        [...latestItems.values()].filter((item) => item.type === "dynamic_tool").length,
        images.length,
      );
      assert.strictEqual(imageItems.length, images.length);
      assert.deepEqual(
        imageItems.map((item) => item.status),
        images.map((image) =>
          ("status" in image && image.status === "failed") || "failure" in image
            ? "failed"
            : "completed",
        ),
      );
      for (const [index, item] of imageItems.entries()) {
        assert.strictEqual(item.title, "Generate image");
        if (item.type !== "dynamic_tool") continue;
        assert.deepEqual(item.input, {
          prompt: "A tree shaped like T3",
          transparent_background: true,
        });
        const image = images[index]!;
        assert.deepEqual(
          item.output,
          Object.fromEntries(
            Object.entries({ status: "completed", ...image }).filter(([, value]) => value != null),
          ),
        );
      }
      const messages = assistantMessages(harness.events);
      assert.strictEqual(messages.at(-1)?.message.text, expected);
      assert.strictEqual(messages.at(-1)?.message.streaming, false);
      assert.strictEqual(new Set(messages.map(({ message }) => message.id)).size, 1);
      assert.deepEqual(
        harness.events.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "assistant_message"
            ? [event.turnItem.phase]
            : [],
        ),
        reply === null ? [undefined] : ["final_answer", "final_answer"],
      );
      // Image bytes stay with Codex; clients load the saved file.
      assert.notInclude(encodeUnknownJson(harness.events), result);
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

  it.effect("suppresses a trailing empty final answer after a non-empty final answer", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const transcript = finalAnswerTranscript("codex-redundant-empty-final", [
          { id: "answer-non-empty", text: "CODEX_RECOVERY_OK" },
          { id: "answer-empty", text: "" },
        ]);
        const harness = yield* makeCodexReplayHarness(transcript);
        const now = yield* DateTime.now;

        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-codex-redundant-empty-final"),
            text: "Reply with the requested recovery marker.",
          }),
        );
        yield* harness.awaitTerminal(1);

        assert.deepEqual(
          assistantMessages(harness.events).map((event) => event.message.text),
          ["CODEX_RECOVERY_OK"],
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

  const BG_SCENARIO = "codex-bg-exec-wake";
  const BG_NATIVE_THREAD = "native-codex-bg-thread";
  const BG_NATIVE_TURN = "native-codex-bg-turn";
  const BG_COMMAND_ITEM = "call-codex-bg-command";
  const BG_COMMAND = "sleep 20 && echo CODEX_BG_WAKE_DONE";
  const BG_PROMPT = "Start the sleep in the background and reply STARTED.";

  const backgroundCommandItem = (status: "inProgress" | "completed"): Record<string, unknown> => ({
    type: "commandExecution",
    id: BG_COMMAND_ITEM,
    command: BG_COMMAND,
    cwd: "/workspace",
    processId: "4242",
    source: "unifiedExecStartup",
    status,
    commandActions: [{ type: "unknown", command: BG_COMMAND }],
    aggregatedOutput: status === "completed" ? "CODEX_BG_WAKE_DONE\n" : null,
    exitCode: status === "completed" ? 0 : null,
    durationMs: status === "completed" ? 25_000 : null,
  });

  const backgroundExecTranscript = makeCodexReplayTranscript({
    scenario: BG_SCENARIO,
    entries: [
      ...codexReplayPreamble({
        nativeThreadId: BG_NATIVE_THREAD,
        nativeTurnId: BG_NATIVE_TURN,
        prompt: BG_PROMPT,
      }),
      {
        type: "emit_inbound",
        label: "item/started/command",
        frame: {
          method: "item/started",
          params: {
            item: backgroundCommandItem("inProgress"),
            threadId: BG_NATIVE_THREAD,
            turnId: BG_NATIVE_TURN,
            startedAtMs: 1782622440500,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "item/completed/root-answer",
        frame: {
          method: "item/completed",
          params: {
            item: {
              type: "agentMessage",
              id: "root-answer-bg",
              text: "STARTED",
              phase: "final_answer",
              memoryCitation: null,
            },
            threadId: BG_NATIVE_THREAD,
            turnId: BG_NATIVE_TURN,
            completedAtMs: 1782622441000,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/completed",
        frame: {
          method: "turn/completed",
          params: {
            threadId: BG_NATIVE_THREAD,
            turn: makeCodexReplayTurn({ id: BG_NATIVE_TURN, status: "completed" }),
          },
        },
      },
      {
        type: "emit_inbound",
        label: "item/completed/command-late",
        afterMs: 30_000,
        frame: {
          method: "item/completed",
          params: {
            item: backgroundCommandItem("completed"),
            threadId: BG_NATIVE_THREAD,
            turnId: BG_NATIVE_TURN,
            completedAtMs: 1782622465500,
          },
        },
      },
    ],
  });

  // A completed turn asks Codex which retained commands still have a live terminal.
  const backgroundTerminalLive = (id: number) => [
    {
      type: "expect_outbound" as const,
      label: "list-live-background-terminals",
      frame: {
        id,
        method: "thread/backgroundTerminals/list",
        params: { threadId: BG_NATIVE_THREAD },
      },
    },
    {
      type: "emit_inbound" as const,
      label: "list-live-background-terminals",
      frame: { id, result: { data: [{ processId: "4242" }], nextCursor: null } },
    },
  ];
  runCodexBackgroundForkSuite({
    makeCodexReplayTranscript,
    makeCodexTestTurnInput,
    makeCodexReplayHarness,
    codexReplayPreamble,
    makeCodexReplayTurn,
    CODEX_TEST_RUNTIME_POLICY,
    withReplayRequestId,
    codexReplayThreadResult: (input) => codexReplayThreadResult(input),
    CODEX_TEST_THREAD_TITLE,
    BG_NATIVE_THREAD,
    BG_NATIVE_TURN,
    BG_PROMPT,
    backgroundExecTranscript,
    backgroundTerminalLive,
  });

  it.effect("marks a root command it wakes the agent for once the command finishes", () =>
    Effect.gen(function* () {
      const commandMayFinish = yield* Deferred.make<void>();
      const harness = yield* makeCodexReplayHarness(
        {
          ...backgroundExecTranscript,
          entries: backgroundExecTranscript.entries.map((entry) =>
            entry.type === "emit_inbound" && entry.label === "item/completed/command-late"
              ? { ...entry, afterMs: 0 }
              : entry,
          ),
        },
        undefined,
        undefined,
        undefined,
        {},
        undefined,
        (entry) =>
          entry.label === "item/completed/command-late"
            ? Deferred.await(commandMayFinish)
            : Effect.void,
      );
      yield* harness.runtime.startTurn(
        makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("attempt-command-completion-wake"),
          text: BG_PROMPT,
        }),
      );
      const commands = () =>
        harness.events.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "command_execution"
            ? [[event.turnItem.status, event.turnItem.completionWake]]
            : [],
        );
      yield* harness.firstTerminal;
      const providerThread = {
        ...harness.providerThread,
        nativeThreadRef: {
          driver: harness.providerThread.driver,
          nativeId: BG_NATIVE_THREAD,
          strength: "strong" as const,
        },
      };
      const roster = () =>
        harness.events.filter((event) => event.type === "provider_thread.updated").at(-1)
          ?.providerThread.pendingBackgroundTasks ?? [];
      const marked = yield* harness.runtime.awaitBackgroundTasks!({
        providerThread,
        taskIds: ["4242", "other-session"],
        awaited: true,
      });
      assert.deepEqual(marked.matched, ["4242"]);
      yield* harness.until(() => roster().some((work) => work.taskId === "4242" && work.awaited));
      assert.isUndefined(roster()[0]?.needsUserAction);
      for (const [awaited, needsUserAction, shown] of [
        [true, true, true],
        [true, false, undefined],
        [true, true, true],
        [false, false, "unmarked"],
        [true, true, true],
      ] as const) {
        yield* harness.runtime.awaitBackgroundTasks!({
          providerThread,
          taskIds: ["4242"],
          awaited,
          needsUserAction,
        });
        yield* harness.until(() => {
          const [work] = roster();
          return (work === undefined ? "unmarked" : work.needsUserAction) === shown;
        });
      }
      yield* Deferred.succeed(commandMayFinish, undefined);
      yield* harness.until(
        () =>
          harness.continuationRequests.length === 1 &&
          commands().length === 2 &&
          roster().length === 0,
      );
      // Restart recovery reads this to keep the wake the restart cut.
      assert.deepEqual(commands(), [
        ["running", "always"],
        ["completed", "always"],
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
        ),
      ),
    ),
  );

  it.effect("wakes with well-formed text when the cuts split an emoji", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({
            scenario: "codex-bg-wake-surrogate",
            entries: [
              ...backgroundExecTranscript.entries.slice(0, -1),
              {
                type: "emit_inbound",
                label: "item/completed/command-late",
                frame: {
                  method: "item/completed",
                  params: {
                    item: {
                      ...backgroundCommandItem("completed"),
                      command: `${"c".repeat(199)}🚀`,
                      aggregatedOutput: `🚀${"x".repeat(999)}\n`,
                    },
                    threadId: BG_NATIVE_THREAD,
                    turnId: BG_NATIVE_TURN,
                    completedAtMs: 1782622465500,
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
            attemptId: RunAttemptId.make("attempt-codex-bg-wake-surrogate"),
            text: BG_PROMPT,
          }),
        );
        yield* harness.until(() => harness.continuationRequests.length > 0);
        assert.isTrue(harness.continuationRequests[0]?.detail?.isWellFormed());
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

  it.effect("records a command's late result after its run stopped listening", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const cwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-bg-late-result-workspace-" });
      const transcript = makeCodexReplayTranscript({
        scenario: "codex-bg-late-result",
        entries: [
          ...backgroundExecTranscript.entries.slice(0, -1),
          {
            type: "expect_outbound",
            label: "list-background-terminals",
            frame: {
              id: 4,
              method: "thread/backgroundTerminals/list",
              params: { threadId: BG_NATIVE_THREAD },
            },
          },
          {
            type: "emit_inbound",
            label: "list-background-terminals",
            frame: { id: 4, result: { data: [], nextCursor: null } },
          },
          {
            type: "emit_inbound",
            label: "item/completed/command-late",
            frame: {
              method: "item/completed",
              params: {
                item: backgroundCommandItem("completed"),
                threadId: BG_NATIVE_THREAD,
                turnId: BG_NATIVE_TURN,
              },
            },
          },
        ],
      });
      const localTranscript = withOrchestratorConfigReads(
        yield* decodeReplayTranscriptJson(
          (yield* encodeReplayTranscriptJson(transcript)).replaceAll(
            yield* encodeStringJson("/workspace"),
            yield* encodeStringJson(cwd),
          ),
        ),
        "Background late result",
      );
      const released = yield* Deferred.make<void>();
      const replayDriver = yield* CodexReplay.makeReplayDriver(localTranscript, {
        beforeEmitInbound: (entry) =>
          entry.label === "item/completed/command-late" ? Deferred.await(released) : Effect.void,
      });
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      for (const args of [
        ["init", "--quiet"],
        [
          "-c",
          "user.name=Test",
          "-c",
          "user.email=test@example.com",
          "commit",
          "--allow-empty",
          "--quiet",
          "-m",
          "Initial commit",
        ],
      ]) {
        assert.equal(Number(yield* spawner.exitCode(ChildProcess.make("git", args, { cwd }))), 0);
      }
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const threadId = ThreadId.make("thread:background-late-result");
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create-background-late-result"),
          threadId,
          projectId: ProjectId.make("project:background-late-result"),
          title: "Background late result",
          modelSelection: CODEX_TEST_MODEL_SELECTION,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
          createdBy: "user",
          creationSource: "web",
        });
        const commandStatus = (status: string) =>
          orchestrator.streamDomainEvents.pipe(
            Stream.filter(
              (event) =>
                event.type === "turn-item.updated" &&
                event.payload.type === "command_execution" &&
                event.payload.status === status,
            ),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
        const cancelled = yield* commandStatus("cancelled");
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("start-background-late-result"),
          threadId,
          messageId: MessageId.make("message:background-late-result"),
          text: BG_PROMPT,
          attachments: [],
          createdBy: "user",
          creationSource: "web",
          dispatchMode: { type: "start_immediately" },
        });
        yield* worker.drain();
        yield* Fiber.join(cancelled);
        yield* worker.drain();
        assert.equal(
          (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)?.status,
          "completed",
        );
        assert.deepEqual(
          (yield* orchestrator.getThreadShell(threadId))?.pendingBackgroundTasks,
          [],
        );
        const completed = yield* commandStatus("completed");
        yield* Deferred.succeed(released, undefined);
        yield* Fiber.join(completed);
        yield* worker.drain();
        assert.isNull((yield* Ref.get(replayDriver.state)).failure);
        assert.deepEqual(
          (yield* orchestrator.getThreadProjection(threadId)).turnItems.flatMap((item) =>
            item.type === "command_execution" ? [[item.status, item.exitCode, item.output]] : [],
          ),
          [["completed", 0, "CODEX_BG_WAKE_DONE\n"]],
        );
      }).pipe(
        Effect.provide(
          ProviderReplayHarness.layerWithRegistry(
            { name: "codex-background-late-result", runtimePolicyOverride: { cwd } },
            CodexAdapterV2Testkit.layer({ transcript: localTranscript, driver: replayDriver }),
            { runEffectWorker: false },
          ),
        ),
      );
    }).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
  );

  const INTERRUPT_NATIVE_THREAD = "native-codex-interrupt-thread";
  const INTERRUPT_NATIVE_TURN = "native-codex-interrupt-turn";
  const INTERRUPT_COMMAND_ITEM = "exec-codex-interrupt-command";
  const INTERRUPT_CHILD_COMMAND_ITEM = "exec-codex-interrupt-child-command";
  const INTERRUPT_CHILD_NATIVE_THREAD = "native-codex-interrupt-child-thread";
  const INTERRUPT_CHILD_NATIVE_TURN = "native-codex-interrupt-child-turn";
  const INTERRUPT_LATE_CHILD_NATIVE_TURN = "native-codex-interrupt-late-child-turn";
  const INTERRUPT_COMMAND = "bash -c 'sleep 30; echo SHOULD_NOT_FINISH_CMD_INTERRUPT_FIXTURE'";
  const INTERRUPT_PROMPT = "Run a long foreground command and wait until interrupted.";

  const interruptCommandItem = (status: "inProgress" | "completed"): Record<string, unknown> => ({
    type: "commandExecution",
    id: INTERRUPT_COMMAND_ITEM,
    command: INTERRUPT_COMMAND,
    cwd: "/workspace",
    processId: "57680",
    source: "unifiedExecStartup",
    status,
    commandActions: [{ type: "unknown", command: INTERRUPT_COMMAND }],
    aggregatedOutput: status === "completed" ? "SHOULD_NOT_FINISH_CMD_INTERRUPT_FIXTURE\n" : null,
    exitCode: status === "completed" ? 0 : null,
    durationMs: status === "completed" ? 30_000 : null,
  });

  const interruptSubagentCommandTranscript = makeCodexReplayTranscript({
    scenario: "codex-interrupt-subagent-command",
    entries: [
      ...codexReplayPreamble({
        nativeThreadId: INTERRUPT_NATIVE_THREAD,
        nativeTurnId: INTERRUPT_NATIVE_TURN,
        prompt: INTERRUPT_PROMPT,
      }),
      {
        type: "emit_inbound",
        label: "item/completed/subAgentActivity-started",
        frame: {
          method: "item/completed",
          params: {
            item: {
              type: "subAgentActivity",
              id: "call-codex-interrupt-subagent",
              kind: "started",
              agentThreadId: INTERRUPT_CHILD_NATIVE_THREAD,
              agentPath: "/root/stop_hold",
            },
            threadId: INTERRUPT_NATIVE_THREAD,
            turnId: INTERRUPT_NATIVE_TURN,
            completedAtMs: 1782622441000,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/started/child",
        frame: {
          method: "turn/started",
          params: {
            threadId: INTERRUPT_CHILD_NATIVE_THREAD,
            turn: makeCodexReplayTurn({
              id: INTERRUPT_CHILD_NATIVE_TURN,
              status: "inProgress",
            }),
          },
        },
      },
      {
        type: "emit_inbound",
        label: "item/started/child-command",
        frame: {
          method: "item/started",
          params: {
            item: {
              ...interruptCommandItem("inProgress"),
              id: INTERRUPT_CHILD_COMMAND_ITEM,
              processId: "57682",
            },
            threadId: INTERRUPT_CHILD_NATIVE_THREAD,
            turnId: INTERRUPT_CHILD_NATIVE_TURN,
            startedAtMs: 1782622441500,
          },
        },
      },
      {
        type: "expect_outbound",
        label: "turn/interrupt/root",
        frame: {
          id: 4,
          method: "turn/interrupt",
          params: {
            threadId: INTERRUPT_NATIVE_THREAD,
            turnId: INTERRUPT_NATIVE_TURN,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/interrupt/root",
        frame: { id: 4, result: {} },
      },
      {
        type: "expect_outbound",
        label: "turn/interrupt/child",
        frame: {
          id: 5,
          method: "turn/interrupt",
          params: {
            threadId: INTERRUPT_CHILD_NATIVE_THREAD,
            turnId: INTERRUPT_CHILD_NATIVE_TURN,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/interrupt/child",
        frame: { id: 5, result: {} },
      },
      {
        type: "expect_outbound",
        label: "thread/backgroundTerminals/terminate/child",
        frame: {
          id: 6,
          method: "thread/backgroundTerminals/terminate",
          params: { threadId: INTERRUPT_CHILD_NATIVE_THREAD, processId: "57682" },
        },
      },
      {
        type: "emit_inbound",
        label: "thread/backgroundTerminals/terminate/child",
        frame: { id: 6, result: { terminated: true } },
      },
      {
        type: "emit_inbound",
        label: "turn/completed/root",
        frame: {
          method: "turn/completed",
          params: {
            threadId: INTERRUPT_NATIVE_THREAD,
            turn: makeCodexReplayTurn({ id: INTERRUPT_NATIVE_TURN, status: "interrupted" }),
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/completed/child-completed-race",
        frame: {
          method: "turn/completed",
          params: {
            threadId: INTERRUPT_CHILD_NATIVE_THREAD,
            turn: makeCodexReplayTurn({
              id: INTERRUPT_CHILD_NATIVE_TURN,
              status: "completed",
            }),
          },
        },
      },
      { type: "runtime_exit", status: "success" },
    ],
  });

  const assertChildProviderTerminalBeforeRoot = (
    events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
    rootThreadId: ThreadId,
  ) => {
    const terminalIndex = events.findIndex((event) => event.type === "turn.terminal");
    const childProviderTurnIndex = events.findIndex(
      (event) =>
        event.type === "provider_turn.updated" &&
        event.threadId !== rootThreadId &&
        event.providerTurn.status === "interrupted",
    );
    const childProviderThreadIndex = events.findIndex(
      (event) =>
        event.type === "provider_thread.updated" &&
        event.providerThread.appThreadId !== rootThreadId &&
        event.providerThread.status === "idle",
    );
    assert.isAtLeast(childProviderTurnIndex, 0, "child provider turn must terminalize");
    assert.isAtLeast(childProviderThreadIndex, 0, "child provider thread must become idle");
    assert.isAbove(
      terminalIndex,
      childProviderTurnIndex,
      "child provider turn must terminalize before the root run",
    );
    assert.isAbove(
      terminalIndex,
      childProviderThreadIndex,
      "child provider thread must become idle before the root run",
    );
  };

  const rootCompletionIndex = interruptSubagentCommandTranscript.entries.findIndex(
    (entry) => entry.type === "emit_inbound" && entry.label === "turn/completed/root",
  );
  const interruptLateSubagentTurnTranscript = makeCodexReplayTranscript({
    scenario: "codex-interrupt-late-subagent-turn",
    entries: [
      ...interruptSubagentCommandTranscript.entries.slice(0, rootCompletionIndex),
      {
        type: "emit_inbound",
        label: "turn/started/late-child",
        frame: {
          method: "turn/started",
          params: {
            threadId: INTERRUPT_CHILD_NATIVE_THREAD,
            turn: makeCodexReplayTurn({
              id: INTERRUPT_LATE_CHILD_NATIVE_TURN,
              status: "inProgress",
            }),
          },
        },
      },
      ...interruptSubagentCommandTranscript.entries.slice(rootCompletionIndex, -1),
      {
        type: "expect_outbound",
        label: "turn/interrupt/late-child",
        frame: {
          id: 7,
          method: "turn/interrupt",
          params: {
            threadId: INTERRUPT_CHILD_NATIVE_THREAD,
            turnId: INTERRUPT_LATE_CHILD_NATIVE_TURN,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/interrupt/late-child",
        frame: { id: 7, result: {} },
      },
      { type: "runtime_exit", status: "success" },
    ],
  });

  it.effect("interrupts descendants that start after the initial Stop snapshot", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* makeCodexReplayHarness(interruptLateSubagentTurnTranscript);
        const now = yield* DateTime.now;

        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-codex-interrupt-late-subagent-turn"),
            text: INTERRUPT_PROMPT,
          }),
        );
        yield* harness.until(() =>
          harness.events.some(
            (event) =>
              event.type === "turn_item.updated" &&
              event.turnItem.type === "command_execution" &&
              event.turnItem.nativeItemRef?.nativeId === INTERRUPT_CHILD_COMMAND_ITEM &&
              event.turnItem.status === "running",
          ),
        );
        const providerTurnId = harness.events.find(
          (
            event,
          ): event is Extract<
            ProviderAdapter.ProviderAdapterEvent,
            { type: "provider_turn.updated" }
          > => event.type === "provider_turn.updated" && event.threadId === harness.threadId,
        )?.providerTurn.id;
        assert.isDefined(providerTurnId);

        const interruptFiber = yield* harness.runtime
          .interruptTurn({ providerThread: harness.providerThread, providerTurnId })
          .pipe(Effect.forkScoped);
        yield* harness.until(() =>
          harness.events.some(
            (event) =>
              event.type === "provider_turn.updated" &&
              event.providerTurn.nativeTurnRef?.nativeId === INTERRUPT_LATE_CHILD_NATIVE_TURN,
          ),
        );
        yield* Fiber.join(interruptFiber);

        yield* harness.awaitTerminal(1);
        const lateChildUpdates = harness.events.filter(
          (
            event,
          ): event is Extract<
            ProviderAdapter.ProviderAdapterEvent,
            { type: "provider_turn.updated" }
          > =>
            event.type === "provider_turn.updated" &&
            event.providerTurn.nativeTurnRef?.nativeId === INTERRUPT_LATE_CHILD_NATIVE_TURN,
        );
        assert.equal(lateChildUpdates.at(-1)?.providerTurn.status, "interrupted");
        assertChildProviderTerminalBeforeRoot(harness.events, harness.threadId);
        assert.isFalse(yield* harness.hasPendingBackgroundWork);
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

  it.effect.each([
    {
      name: "router-429-without-rate-limit-headers",
      code: "usageLimitExceeded",
      message: "You’ve hit your usage limit. Try again at May 19th, 2099 12:03 PM.",
      notification: false,
      expectedClass: "usage_limit",
    },
    {
      name: "usage-without-native-snapshot",
      forkRetry: true,
      code: "usageLimitExceeded",
      notification: false,
      expectedClass: "usage_limit",
    },
    {
      name: "replacement",
      code: "usageLimitExceeded",
      completionMessage: "A different failure.",
      notification: true,
      expectedClass: "provider_error",
    },
    {
      name: "matching-details",
      code: "usageLimitExceeded",
      notification: true,
      expectedClass: "usage_limit",
    },
    {
      name: "deferred-reset",
      code: "usageLimitExceeded",
      notification: false,
      expectedClass: "usage_limit",
    },
    { name: "retry", code: "usageLimitExceeded", notification: true, expectedClass: "usage_limit" },
    {
      name: "client-error",
      code: "httpConnectionFailed",
      errorInfo: { httpConnectionFailed: { httpStatusCode: 403 } },
      notification: false,
      expectedClass: "provider_error",
    },
    {
      name: "chatgpt-workspace-limit",
      code: "other",
      details: "subscription_sharing_workplace_individual_usage_limit_exceeded",
      notification: true,
      usedBefore: 100,
      expectedClass: "usage_limit",
      expectedCode: "subscription_sharing_workplace_individual_usage_limit_exceeded",
      expectedMessage: "workspace admin",
    },
    // regression: #25333 ChatGPT sharing limit prose classifies as a usage limit
    {
      name: "chatgpt-sharing-prose-retry",
      code: "responseStreamDisconnected",
      errorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      message: CHATGPT_SHARING_LIMIT_MESSAGE,
      notification: true,
      willRetry: true,
      usedBefore: 100,
      expectedClass: "usage_limit",
      expectedCode: "subscription_sharing_usage_limit_exceeded",
      expectedMessage: "Usage settings",
    },
    {
      name: "chatgpt-sharing-prose",
      code: "responseStreamDisconnected",
      errorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      message: CHATGPT_SHARING_LIMIT_MESSAGE,
      notification: false,
      resetAfter: true,
      expectedClass: "usage_limit",
      expectedCode: "subscription_sharing_usage_limit_exceeded",
      expectedMessage: "Usage settings",
    },
    {
      name: "invalid-encrypted-history",
      code: "other",
      message: JSON.stringify({
        error: {
          type: "invalid_request_error",
          code: "invalid_encrypted_content",
          message: "Encrypted content could not be decrypted or parsed.",
        },
        headers: { "x-codex-turn-state": "dummy-sensitive" },
        status: 400,
      }),
      notification: true,
      expectedClass: "provider_error",
      expectedCode: "invalid_encrypted_content",
      expectedMessage: "encrypted conversation history",
    },
    {
      name: "sharing-details",
      code: "responseStreamDisconnected",
      errorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      message: "Provider stopped this request.",
      details: "subscription_sharing_usage_limit_exceeded",
      notification: true,
      expectedClass: "usage_limit",
      expectedCode: "subscription_sharing_usage_limit_exceeded",
      expectedMessage: "Usage settings",
    },
    {
      name: "sharing-details-replacement",
      forkRetry: true,
      code: "responseStreamDisconnected",
      errorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      message: "Provider stopped this request.",
      completionMessage: "A different failure.",
      details: "subscription_sharing_usage_limit_exceeded",
      notification: true,
      expectedClass: "transport_error",
    },
    {
      name: "sharing-code-mention",
      forkRetry: true,
      code: "responseStreamDisconnected",
      errorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      message: "Transport unavailable; this is not subscription_sharing_usage_limit_exceeded.",
      notification: false,
      expectedClass: "transport_error",
    },
    {
      name: "sharing-code-mention-retry",
      code: "responseStreamDisconnected",
      errorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      message: "Transport unavailable; this is not subscription_sharing_usage_limit_exceeded.",
      notification: true,
      willRetry: true,
      expectedClass: "transport_error",
    },
    ...([false, true] as const).map(
      (notification) =>
        ({
          name: `disconnected-${notification ? "notification" : "completion"}`,
          code: "responseStreamDisconnected",
          errorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
          notification,
          forkRetry: true,
          expectedClass: "transport_error",
        }) as const,
    ),
    {
      name: "connection-failed",
      code: "responseStreamConnectionFailed",
      errorInfo: { responseStreamConnectionFailed: { httpStatusCode: null } },
      notification: false,
      forkRetry: true,
      expectedClass: "transport_error",
    },
    {
      name: "http-connection-failed",
      code: "httpConnectionFailed",
      errorInfo: { httpConnectionFailed: { httpStatusCode: null } },
      notification: false,
      forkRetry: true,
      expectedClass: "transport_error",
    },
    {
      name: "exhausted-500",
      code: "responseTooManyFailedAttempts",
      errorInfo: { responseTooManyFailedAttempts: { httpStatusCode: 500 } },
      notification: false,
      forkRetry: true,
      expectedClass: "provider_error",
    },
    {
      name: "http-provider-failure",
      code: "httpConnectionFailed",
      errorInfo: { httpConnectionFailed: { httpStatusCode: 503 } },
      notification: false,
      forkRetry: true,
      expectedClass: "provider_error",
    },
    {
      name: "terminal-disconnection",
      code: "responseStreamDisconnected",
      notification: false,
      terminalMessage: "Connection lost.",
      terminalErrorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      expectedClass: "transport_error",
    },
    ...(
      [
        {
          name: "generic-disconnection",
          status: null,
          terminalMessage: "Connection lost.",
          expectedClass: "transport_error",
        },
        {
          name: "generic-replacement",
          status: null,
          terminalMessage: "A different failure.",
          expectedClass: "provider_error",
        },
        {
          name: "generic-http-status",
          status: 503,
          terminalMessage: "Connection lost.",
          expectedClass: "provider_error",
        },
        {
          name: "generic-truncated-replacement",
          status: null,
          details: `${"Connection lost. ".repeat(300)}Network cause.`,
          terminalMessage: `${"Connection lost. ".repeat(300)}Different cause.`,
          expectedClass: "provider_error",
        },
        {
          name: "generic-terminal-status",
          status: null,
          terminalMessage: "Connection lost.",
          terminalErrorInfo: { responseStreamDisconnected: { httpStatusCode: 503 } },
          expectedClass: "provider_error",
        },
        {
          name: "generic-exhaustion",
          status: null,
          terminalMessage: "Connection lost.",
          terminalErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: null } },
          completionErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: null } },
          expectedClass: "transport_error",
        },
        {
          name: "generic-blank-details",
          status: null,
          details: " ",
          terminalMessage: "Provider stopped this request.",
          expectedClass: "transport_error",
        },
        {
          name: "generic-exhaustion-status",
          status: null,
          terminalMessage: "Connection lost.",
          terminalErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: 503 } },
          completionErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: null } },
          expectedClass: "provider_error",
        },
      ] as const
    ).map((scenario) => ({
      ...scenario,
      code: "responseStreamDisconnected" as const,
      errorInfo: { responseStreamDisconnected: { httpStatusCode: scenario.status } },
      notification: true,
      ...("completionErrorInfo" in scenario ? { forkRetry: true } : {}),
      details: "details" in scenario ? scenario.details : "Connection lost.",
    })),
  ] as const)("classifies Codex terminal failures from $name evidence", (scenario) =>
    Effect.scoped(
      Effect.gen(function* () {
        const nativeThreadId = `native-limit-${scenario.name}`;
        const nativeTurnId = `turn-limit-${scenario.name}`;
        const message = "message" in scenario ? scenario.message : "Provider stopped this request.";
        const errorInfo = "errorInfo" in scenario ? scenario.errorInfo : scenario.code;
        const resetAt = "2033-05-19T07:20:00.000Z";
        if (scenario.name === "matching-details") {
          yield* TestClock.setTime(Date.parse(resetAt) - 60_000);
        }
        const snapshot = {
          type: "emit_inbound" as const,
          label: "account/rateLimits/updated",
          frame: {
            method: "account/rateLimits/updated",
            params: {
              rateLimits: {
                limitId: "codex",
                ...(scenario.name === "matching-details"
                  ? { rateLimitReachedType: "rate_limit_reached" as const }
                  : {}),
                primary: { usedPercent: 100, resetsAt: 2000100000, windowDurationMins: 300 },
              },
            },
          },
        };
        const transcript = makeCodexReplayTranscript({
          scenario: `codex-limit-${scenario.name}`,
          entries: [
            ...codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt: "Continue." }),
            ...("usedBefore" in scenario
              ? [
                  {
                    ...snapshot,
                    frame: {
                      method: "account/rateLimits/updated",
                      params: {
                        rateLimits: {
                          limitId: "codex",
                          primary: {
                            usedPercent: scenario.usedBefore,
                            resetsAt: 2000100000,
                            windowDurationMins: 300,
                          },
                        },
                      },
                    },
                  },
                ]
              : []),
            ...(["usage", "replacement", "matching-details", "retry", "deferred-reset"].includes(
              scenario.name,
            )
              ? [snapshot]
              : []),
            ...(scenario.name === "deferred-reset"
              ? [
                  {
                    type: "emit_inbound" as const,
                    label: "item/completed/subAgentActivity-started",
                    frame: {
                      method: "item/completed",
                      params: {
                        threadId: nativeThreadId,
                        turnId: nativeTurnId,
                        item: {
                          type: "subAgentActivity",
                          id: "limit-child-spawn",
                          kind: "started",
                          agentThreadId: "native-limit-child",
                          agentPath: "/root/limit_child",
                        },
                      },
                    },
                  },
                  {
                    type: "emit_inbound" as const,
                    label: "turn/started/child",
                    frame: {
                      method: "turn/started",
                      params: {
                        threadId: "native-limit-child",
                        turn: makeCodexReplayTurn({
                          id: "limit-child-turn",
                          status: "inProgress",
                        }),
                      },
                    },
                  },
                ]
              : []),
            ...(scenario.notification
              ? [
                  {
                    type: "emit_inbound" as const,
                    label: "error",
                    frame: {
                      method: "error",
                      params: {
                        threadId: nativeThreadId,
                        turnId: nativeTurnId,
                        willRetry:
                          scenario.name === "retry" ||
                          "willRetry" in scenario ||
                          "terminalMessage" in scenario,
                        error: {
                          message,
                          codexErrorInfo: errorInfo,
                          additionalDetails:
                            "details" in scenario
                              ? scenario.details
                              : scenario.name === "matching-details"
                                ? "Detailed provider allowance explanation."
                                : null,
                        },
                      },
                    },
                  },
                ]
              : []),
            ...("terminalMessage" in scenario
              ? [
                  {
                    type: "emit_inbound" as const,
                    label: "error/terminal",
                    frame: {
                      method: "error",
                      params: {
                        threadId: nativeThreadId,
                        turnId: nativeTurnId,
                        willRetry: false,
                        error: {
                          message: scenario.terminalMessage,
                          codexErrorInfo:
                            "terminalErrorInfo" in scenario ? scenario.terminalErrorInfo : "other",
                        },
                      },
                    },
                  },
                ]
              : []),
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
                      message:
                        "terminalMessage" in scenario
                          ? scenario.terminalMessage
                          : "completionMessage" in scenario
                            ? scenario.completionMessage
                            : message,
                      ...("terminalMessage" in scenario
                        ? {
                            codexErrorInfo:
                              "completionErrorInfo" in scenario
                                ? scenario.completionErrorInfo
                                : "other",
                          }
                        : scenario.notification &&
                            scenario.name !== "matching-details" &&
                            !("details" in scenario)
                          ? {}
                          : { codexErrorInfo: errorInfo }),
                    },
                  },
                },
              },
            },
            ...("resetAfter" in scenario ? [snapshot] : []),
            ...(scenario.name === "deferred-reset"
              ? [
                  {
                    ...snapshot,
                    frame: {
                      method: "account/rateLimits/updated",
                      params: {
                        rateLimits: {
                          limitId: "codex",
                          primary: {
                            usedPercent: 100,
                            resetsAt: 2000200000,
                            windowDurationMins: 300,
                          },
                        },
                      },
                    },
                  },
                  {
                    type: "emit_inbound" as const,
                    label: "turn/completed/child",
                    frame: {
                      method: "turn/completed",
                      params: {
                        threadId: "native-limit-child",
                        turn: makeCodexReplayTurn({
                          id: "limit-child-turn",
                          status: "completed",
                        }),
                      },
                    },
                  },
                ]
              : []),
          ],
        });
        const snapshotReceipt =
          yield* Deferred.make<
            Parameters<NonNullable<CodexAdapter.CodexAdapterOptions["onUsageLimits"]>>[0]
          >();
        const methods: string[] = [];
        const direct =
          scenario.name === "matching-details" ||
          scenario.name === "deferred-reset" ||
          scenario.name === "retry" ||
          scenario.name === "chatgpt-workspace-limit";
        const harness = yield* makeCodexReplayHarness(
          direct
            ? {
                ...transcript,
                exactRequests: true,
                // Admission already read the config this turn launches with.
                entries: withConfigReadBeforeTurnStart(
                  transcript.entries,
                  undefined,
                  false,
                  (id) => id !== 3,
                ),
              }
            : transcript,
          undefined,
          (method) =>
            Effect.sync(() => {
              methods.push(method);
            }),
          undefined,
          undefined,
          undefined,
          undefined,
          (update) => Deferred.succeed(snapshotReceipt, update),
        );
        yield* harness.runtime.startTurn({
          ...makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            text: "Continue.",
            attemptId: RunAttemptId.make(`attempt-limit-${scenario.name}`),
          }),
          runtimePolicy: direct
            ? { ...CODEX_TEST_RUNTIME_POLICY, codexAdmission: { nativeRoute: true } }
            : CODEX_TEST_RUNTIME_POLICY,
        });
        if ("forkRetry" in scenario) {
          yield* harness.until(() =>
            harness.events.some(
              (event) =>
                event.type === "turn_item.updated" &&
                event.turnItem.type === "error" &&
                event.turnItem.retry?.retryDelayMs != null,
            ),
          );
          const retry = harness.events.findLast(
            (event) => event.type === "turn_item.updated" && event.turnItem.type === "error",
          );
          assert.equal(retry?.type, "turn_item.updated");
          if (retry?.type !== "turn_item.updated" || retry.turnItem.type !== "error") return;
          assert.notInclude(retry.turnItem.failure.message, "dummy-sensitive");
          assert.equal(retry.turnItem.failure.class, scenario.expectedClass);
          assert.equal(
            retry.turnItem.failure.code,
            "completionErrorInfo" in scenario ? "responseTooManyFailedAttempts" : scenario.code,
          );
          yield* harness.runtime.interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: retry.turnItem.providerTurnId!,
          });
          yield* harness.firstTerminal;
          assert.equal(harness.terminalEvents()[0]?.threadDisposition, "reusable");
          assert.equal(harness.terminalEvents()[0]?.status, "interrupted");
          return;
        }
        yield* harness.firstTerminal;
        const terminal = harness.terminalEvents()[0];
        assert.equal(terminal?.status, "failed");
        if (terminal?.status !== "failed") return;
        assert.equal(terminal.failure.class, scenario.expectedClass);
        if (scenario.name === "matching-details") {
          const update = yield* Deferred.await(snapshotReceipt);
          assert.equal(update.rateLimitReached, true);
          assert.equal(terminal.failure.resetAt, resetAt);
        }
        if (scenario.name === "router-429-without-rate-limit-headers") {
          assert.equal(terminal.failure.code, "usageLimitExceeded");
          assert.match(terminal.failure.resetAt ?? "", /^2099-05-19T/);
          assert.notInclude(methods, "account/rateLimits/read");
        }
        assert.notInclude(terminal.failure.message, "dummy-sensitive");
        assert.equal(terminal.threadDisposition, "reusable");
        if (scenario.name === "deferred-reset") assert.equal(terminal.failure.resetAt, resetAt);
        if (scenario.name === "matching-details")
          assert.equal(terminal.failure.message, "Detailed provider allowance explanation.");
        if ("resetAfter" in scenario) {
          yield* Deferred.await(snapshotReceipt);
          assert.isFalse(
            harness.events.some(
              (event) =>
                event.type === "turn_item.updated" &&
                event.turnItem.type === "error" &&
                event.turnItem.failure.resetAt != null,
            ),
          );
        }
        if (scenario.name === "retry" || "willRetry" in scenario)
          assert.equal(terminal.retry?.attempt, 1);
        if ("expectedCode" in scenario && "expectedMessage" in scenario) {
          assert.equal(terminal.failure.code, scenario.expectedCode);
          assert.include(terminal.failure.message, scenario.expectedMessage);
          assert.equal(terminal.failure.resetAt, null);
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

  // regression: #28032 an unlisted codexErrorInfo dropped the failed turn/completed
  it.effect.each([
    {
      code: "responseTooManyFailedAttempts",
      notificationStatus: 500,
      completionStatus: 429,
      willRetry: false,
      expectedClass: "provider_error",
    },
    {
      code: "responseTooManyFailedAttempts",
      notificationStatus: 429,
      completionStatus: null,
      willRetry: false,
      expectedClass: "provider_error",
    },
  ] as const)(
    "honors $code completion HTTP status from $notificationStatus to $completionStatus (retry: $willRetry)",
    ({ code, notificationStatus, completionStatus, expectedClass, willRetry }) =>
      Effect.scoped(
        Effect.gen(function* () {
          const name = `${code}-${notificationStatus}-${completionStatus}-${willRetry}`;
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
                        [code]: { httpStatusCode: notificationStatus },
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
                          [code]: { httpStatusCode: completionStatus },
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
          yield* harness.until(() =>
            harness.events.some(
              (event) =>
                event.type === "turn_item.updated" &&
                event.turnItem.type === "error" &&
                event.turnItem.retry?.retryDelayMs != null,
            ),
          );
          const retry = harness.events.findLast(
            (event) => event.type === "turn_item.updated" && event.turnItem.type === "error",
          );
          assert.equal(retry?.type, "turn_item.updated");
          if (retry?.type !== "turn_item.updated" || retry.turnItem.type !== "error") return;
          assert.notInclude(retry.turnItem.failure.message, "dummy-sensitive");
          assert.equal(retry.turnItem.failure.class, expectedClass);
          assert.equal(retry.turnItem.failure.code, code);
          const notificationClass =
            code === "responseTooManyFailedAttempts"
              ? "provider_error"
              : notificationStatus === null
                ? "transport_error"
                : "provider_error";
          assert.equal(
            retry.turnItem.failure.message,
            expectedClass === notificationClass ? additionalDetails : message,
          );
          yield* harness.runtime.interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: retry.turnItem.providerTurnId!,
          });
          yield* harness.firstTerminal;
          assert.equal(harness.terminalEvents()[0]?.threadDisposition, "reusable");
          assert.equal(harness.terminalEvents()[0]?.status, "interrupted");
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

  const MCP_APP_SCENARIO = "codex-mcp-app-capture";
  const MCP_APP_NATIVE_THREAD = "native-codex-mcp-app-thread";
  const MCP_APP_NATIVE_TURN = "native-codex-mcp-app-turn";
  const MCP_APP_ITEM = "mcp-weather-call";
  const MCP_APP_PROMPT = "Show the weather in Oslo.";
  const MCP_APP_RESOURCE = "ui://weather/dashboard";
  const MCP_APP_HTML = "<!doctype html><html><body><p>Weather</p><script>1</script></body></html>";
  const mcpAppToolItem = (status: "inProgress" | "completed") => ({
    type: "mcpToolCall",
    id: MCP_APP_ITEM,
    server: "weather",
    tool: "get_weather",
    status,
    arguments: { city: "Oslo" },
    mcpAppResourceUri: MCP_APP_RESOURCE,
    ...(status === "completed"
      ? { result: { content: [{ type: "text", text: "Sunny" }], structuredContent: { temp: 21 } } }
      : {}),
  });

  const mcpAppTranscript = makeCodexReplayTranscript({
    scenario: MCP_APP_SCENARIO,
    entries: [
      ...codexReplayPreamble({
        nativeThreadId: MCP_APP_NATIVE_THREAD,
        nativeTurnId: MCP_APP_NATIVE_TURN,
        prompt: MCP_APP_PROMPT,
      }),
      {
        type: "emit_inbound",
        label: "item/started/app-tool",
        frame: {
          method: "item/started",
          params: {
            item: mcpAppToolItem("inProgress"),
            threadId: MCP_APP_NATIVE_THREAD,
            turnId: MCP_APP_NATIVE_TURN,
            startedAtMs: 1782622440500,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "item/completed/app-tool",
        frame: {
          method: "item/completed",
          params: {
            item: mcpAppToolItem("completed"),
            threadId: MCP_APP_NATIVE_THREAD,
            turnId: MCP_APP_NATIVE_TURN,
            completedAtMs: 1782622441500,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/completed",
        frame: {
          method: "turn/completed",
          params: {
            threadId: MCP_APP_NATIVE_THREAD,
            turn: makeCodexReplayTurn({ id: MCP_APP_NATIVE_TURN, status: "completed" }),
          },
        },
      },
      {
        type: "expect_outbound",
        label: "mcpServer/resource/read",
        frame: {
          id: 4,
          method: "mcpServer/resource/read",
          params: { threadId: MCP_APP_NATIVE_THREAD, server: "weather", uri: MCP_APP_RESOURCE },
        },
      },
      {
        type: "emit_inbound",
        label: "mcpServer/resource/read",
        frame: {
          id: 4,
          result: {
            contents: [
              {
                uri: MCP_APP_RESOURCE,
                mimeType: "text/html;profile=mcp-app",
                text: MCP_APP_HTML,
                _meta: { ui: { csp: { connectDomains: ["https://api.weather.test"] } } },
              },
            ],
          },
        },
      },
    ],
  });

  it.effect("resumes an unloaded native thread and retries an MCP resource read", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const scenario = "mcp-resource-thread-recovery";
        const nativeThreadId = `native-${scenario}`;
        const config = {
          ...CodexAdapter.CODEX_THREAD_CONFIG,
        };
        const preamble = codexReplayPreamble({
          nativeThreadId,
          nativeTurnId: "unused-turn",
          prompt: "unused-prompt",
        })
          .slice(0, 5)
          .map((entry) =>
            entry.type === "expect_outbound" && entry.label === "thread/start"
              ? { ...entry, frame: { id: 2, method: "thread/start", params: { config } } }
              : entry,
          );

        const resourceResult = {
          contents: [
            {
              uri: MCP_APP_RESOURCE,
              mimeType: "text/html;profile=mcp-app",
              text: MCP_APP_HTML,
              _meta: { ui: { csp: { connectDomains: ["https://api.weather.test"] } } },
            },
          ],
        };

        const transcript = makeCodexReplayTranscript({
          scenario,
          entries: [
            ...preamble,
            {
              type: "expect_outbound",
              label: "initial MCP resource read",
              frame: {
                id: 3,
                method: "mcpServer/resource/read",
                params: {
                  threadId: nativeThreadId,
                  server: "weather",
                  uri: MCP_APP_RESOURCE,
                },
              },
            },
            {
              type: "emit_inbound",
              label: "native thread is unloaded",
              frame: {
                id: 3,
                error: {
                  code: -32600,
                  message: `thread not found: ${nativeThreadId}`,
                },
              },
            },
            // Codex resumes in the thread's saved cwd, so the adapter reads it first.
            {
              type: "expect_outbound",
              label: "read saved thread cwd",
              frame: {
                id: 4,
                method: "thread/read",
                params: { threadId: nativeThreadId, includeTurns: false },
              },
            },
            {
              type: "emit_inbound",
              label: "saved thread has no cwd",
              frame: {
                id: 4,
                result: { thread: { id: nativeThreadId, status: { type: "notLoaded" } } },
              },
            },
            {
              type: "expect_outbound",
              label: "resume unloaded native thread",
              frame: {
                id: 5,
                method: "thread/resume",
                params: {
                  threadId: nativeThreadId,
                  excludeTurns: true,
                  config,
                },
              },
            },
            {
              type: "emit_inbound",
              label: "native thread resumed",
              frame: {
                id: 5,
                result: {
                  thread: { id: nativeThreadId, updatedAt: 1782622450 },
                },
              },
            },
            {
              type: "expect_outbound",
              label: "retry MCP resource read",
              frame: {
                id: 6,
                method: "mcpServer/resource/read",
                params: {
                  threadId: nativeThreadId,
                  server: "weather",
                  uri: MCP_APP_RESOURCE,
                },
              },
            },
            {
              type: "emit_inbound",
              label: "MCP resource read succeeds",
              frame: { id: 6, result: resourceResult },
            },
          ],
        });

        const resumeParams: Array<unknown> = [];
        const harness = yield* makeCodexReplayHarness(
          transcript,
          undefined,
          (method, params) =>
            Effect.sync(() => {
              if (method === "thread/resume") resumeParams.push(params);
            }),
          undefined,
          {
            settings: {
              ...DEFAULT_CODEX_SETTINGS,
            },
          },
        );
        const mcpApps = harness.runtime.mcpApps;
        assert.ok(mcpApps, "Codex runtime should expose MCP apps");

        const result = yield* mcpApps.readResource({
          providerThread: harness.providerThread,
          server: "weather",
          uri: MCP_APP_RESOURCE,
        });

        assert.deepEqual(result, resourceResult);
        // The shared app-server session's cwd and model belong to whichever thread opened it.
        // Codex must resume this thread with its own saved cwd, or it loads another
        // project's MCP servers and drops this project's.
        assert.equal(resumeParams.length, 1);
        assert.ok(!Predicate.hasProperty(resumeParams[0], "cwd"), "resume must not send a cwd");
        assert.ok(!Predicate.hasProperty(resumeParams[0], "model"), "resume must not send a model");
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

  const MCP_APP_DEFERRED_RESULT = {
    content: [{ type: "text", text: "An interactive form is being shown to the user." }],
    structuredContent: { status: "awaiting_user_submission" },
  };
  const mcpAppDeferredTranscript = makeCodexReplayTranscript({
    scenario: MCP_APP_SCENARIO,
    entries: mcpAppTranscript.entries.map((entry) =>
      entry.type === "emit_inbound" && entry.label === "item/completed/app-tool"
        ? {
            ...entry,
            frame: {
              method: "item/completed",
              params: {
                item: {
                  ...mcpAppToolItem("inProgress"),
                  status: "failed",
                  result: MCP_APP_DEFERRED_RESULT,
                },
                threadId: MCP_APP_NATIVE_THREAD,
                turnId: MCP_APP_NATIVE_TURN,
                completedAtMs: 1782622441500,
              },
            },
          }
        : entry,
    ),
  });

  it.effect("captures the app of a tool call that defers to its form", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const appCaptured = yield* Deferred.make<OrchestrationV2TurnItem>();
        const harness = yield* makeCodexReplayHarness(mcpAppDeferredTranscript, (event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.type === "dynamic_tool" &&
          event.turnItem.status === "failed"
            ? Deferred.succeed(appCaptured, event.turnItem)
            : Effect.void,
        );
        const now = yield* DateTime.now;

        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-codex-mcp-app-deferred"),
            text: MCP_APP_PROMPT,
          }),
        );
        const item = yield* Deferred.await(appCaptured);

        const output = item.type === "dynamic_tool" ? (item.output as Record<string, unknown>) : {};
        assert.equal(
          readMcpAppReference(output[MCP_APP_OUTPUT_KEY])?.resourceUri,
          MCP_APP_RESOURCE,
        );
        assert.deepEqual(output.result, { ...MCP_APP_DEFERRED_RESULT, isError: true });
        assert.isFalse(yield* harness.hasPendingBackgroundWork);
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

  const RESUME_SCENARIO = "codex-resume-subagent";
  const RESUME_NATIVE_THREAD = "native-codex-resume-thread";
  const RESUME_NATIVE_TURN = "native-codex-resume-root-turn";
  const RESUME_CHILD_THREAD = "native-codex-resume-child-thread";
  const RESUME_CHILD_TURN_1 = "native-codex-resume-child-turn-1";
  const RESUME_CHILD_TURN_2 = "native-codex-resume-child-turn-2";
  const RESUME_PROMPT = "Spawn a sub-agent, nudge it, and reply NUDGED.";

  const childAgentMessage = (input: {
    readonly id: string;
    readonly text: string;
    readonly turnId: string;
    readonly completedAtMs: number;
    readonly afterMs?: number;
    readonly omitPhase?: boolean;
  }): CodexReplay.CodexAppServerReplayEntry => ({
    type: "emit_inbound",
    label: `item/completed/${input.id}`,
    ...(input.afterMs === undefined ? {} : { afterMs: input.afterMs }),
    frame: {
      method: "item/completed",
      params: {
        item: {
          type: "agentMessage",
          id: input.id,
          text: input.text,
          ...(input.omitPhase ? {} : { phase: "final_answer" as const }),
          memoryCitation: null,
        },
        threadId: RESUME_CHILD_THREAD,
        turnId: input.turnId,
        completedAtMs: input.completedAtMs,
      },
    },
  });

  const childTurnStarted = (
    turnId: string,
    afterMs?: number,
  ): CodexReplay.CodexAppServerReplayEntry => ({
    type: "emit_inbound",
    label: `turn/started/${turnId}`,
    ...(afterMs === undefined ? {} : { afterMs }),
    frame: {
      method: "turn/started",
      params: {
        threadId: RESUME_CHILD_THREAD,
        turn: {
          ...makeCodexReplayTurn({ id: turnId, status: "inProgress" }),
          startedAt: turnId === RESUME_CHILD_TURN_2 ? 1782622470 : 1782622440,
        },
      },
    },
  });

  const childTurnCompleted = (
    turnId: string,
    afterMs?: number,
  ): CodexReplay.CodexAppServerReplayEntry => ({
    type: "emit_inbound",
    label: `turn/completed/${turnId}`,
    ...(afterMs === undefined ? {} : { afterMs }),
    frame: {
      method: "turn/completed",
      params: {
        threadId: RESUME_CHILD_THREAD,
        turn: makeCodexReplayTurn({ id: turnId, status: "completed" }),
      },
    },
  });

  const resumeSubagentTranscript = makeCodexReplayTranscript({
    scenario: RESUME_SCENARIO,
    entries: [
      ...codexReplayPreamble({
        nativeThreadId: RESUME_NATIVE_THREAD,
        nativeTurnId: RESUME_NATIVE_TURN,
        prompt: RESUME_PROMPT,
      }),
      {
        type: "emit_inbound",
        label: "item/completed/subAgentActivity-started",
        frame: {
          method: "item/completed",
          params: {
            item: {
              type: "subAgentActivity",
              id: "call-codex-resume-spawn",
              kind: "started",
              agentThreadId: RESUME_CHILD_THREAD,
              agentPath: "/root/resume_agent",
            },
            threadId: RESUME_NATIVE_THREAD,
            turnId: RESUME_NATIVE_TURN,
            completedAtMs: 1782622441000,
          },
        },
      },
      childTurnStarted(RESUME_CHILD_TURN_1),
      childAgentMessage({
        id: "child-first-answer",
        text: "CODEX_FIRST_DONE",
        turnId: RESUME_CHILD_TURN_1,
        completedAtMs: 1782622442000,
      }),
      childAgentMessage({
        id: "child-first-answer-empty",
        text: "",
        turnId: RESUME_CHILD_TURN_1,
        completedAtMs: 1782622442001,
        omitPhase: true,
      }),
      childAgentMessage({
        id: "child-first-answer-duplicate",
        text: "CODEX_FIRST_DONE",
        turnId: RESUME_CHILD_TURN_1,
        completedAtMs: 1782622442002,
      }),
      childTurnCompleted(RESUME_CHILD_TURN_1, 100),
      {
        type: "emit_inbound",
        label: "item/completed/root-answer",
        frame: {
          method: "item/completed",
          params: {
            item: {
              type: "agentMessage",
              id: "root-answer-resume",
              text: "NUDGED",
              phase: "final_answer",
              memoryCitation: null,
            },
            threadId: RESUME_NATIVE_THREAD,
            turnId: RESUME_NATIVE_TURN,
            completedAtMs: 1782622443000,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/completed/root",
        frame: {
          method: "turn/completed",
          params: {
            threadId: RESUME_NATIVE_THREAD,
            turn: makeCodexReplayTurn({ id: RESUME_NATIVE_TURN, status: "completed" }),
          },
        },
      },
      childTurnStarted(RESUME_CHILD_TURN_2, 30_000),
      childAgentMessage({
        id: "child-resume-answer",
        text: "CODEX_RESUME_DONE",
        turnId: RESUME_CHILD_TURN_2,
        completedAtMs: 1782622480000,
        afterMs: 30_000,
      }),
      childTurnCompleted(RESUME_CHILD_TURN_2),
    ],
  });

  const lateChildPrefix = () => {
    const entries = resumeSubagentTranscript.entries;
    const labelIndex = (label: string) =>
      entries.findIndex((entry) => entry.type === "emit_inbound" && entry.label === label);
    const rootCompleted = labelIndex("turn/completed/root");
    return {
      spawned: entries.slice(0, labelIndex(`turn/started/${RESUME_CHILD_TURN_1}`) + 1),
      rootFinished: entries.slice(rootCompleted - 1, rootCompleted + 1),
    };
  };

  it.effect.each(["completed", "failed", "interrupted", "starting", "replied-last"] as const)(
    "handles a late native child after the capacity retry %s",
    (parentStatus) =>
      Effect.scoped(
        Effect.gen(function* () {
          const retriedTurnId = "native-capacity-recovered-parent";
          const retrying = yield* Deferred.make<void>();
          const entries: Array<CodexReplay.CodexAppServerReplayEntry> = [
            // Active children delay the fork's retry; this one starts during retry startup.
            ...lateChildPrefix().spawned.slice(0, -1),
            {
              type: "emit_inbound",
              frame: {
                method: "turn/completed",
                params: {
                  threadId: RESUME_NATIVE_THREAD,
                  turn: {
                    ...makeCodexReplayTurn({ id: RESUME_NATIVE_TURN, status: "failed" }),
                    error: {
                      message: "Selected model is at capacity.",
                      codexErrorInfo: "serverOverloaded",
                    },
                  },
                },
              },
            },
            {
              type: "expect_outbound",
              frame: {
                id: 4,
                method: "turn/start",
                params: {
                  threadId: RESUME_NATIVE_THREAD,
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
            ...lateChildPrefix().spawned.slice(-1),
            ...(parentStatus === "starting" ? [childTurnCompleted(RESUME_CHILD_TURN_1)] : []),
            {
              type: "emit_inbound",
              frame: {
                id: 4,
                result: {
                  turn: makeCodexReplayTurn({ id: retriedTurnId, status: "inProgress" }),
                },
              },
            },
            {
              type: "emit_inbound",
              frame: {
                method: "turn/started",
                params: {
                  threadId: RESUME_NATIVE_THREAD,
                  turn: makeCodexReplayTurn({ id: retriedTurnId, status: "inProgress" }),
                },
              },
            },
            {
              type: "emit_inbound",
              frame: {
                method: "turn/completed",
                params: {
                  threadId: RESUME_NATIVE_THREAD,
                  turn: {
                    ...makeCodexReplayTurn({
                      id: retriedTurnId,
                      status:
                        parentStatus === "starting" || parentStatus === "replied-last"
                          ? "completed"
                          : parentStatus,
                    }),
                    error:
                      parentStatus === "failed"
                        ? { message: "Recovery failed.", codexErrorInfo: "other" }
                        : null,
                  },
                },
              },
            },
            childAgentMessage({
              id: "child-after-capacity",
              text: "CAPACITY_CHILD_DONE",
              turnId: RESUME_CHILD_TURN_1,
              completedAtMs: 1782622480000,
              afterMs: 60_000,
            }),
            childTurnCompleted(RESUME_CHILD_TURN_1),
          ];
          if (parentStatus === "replied-last") {
            entries.push(...entries.splice(lateChildPrefix().spawned.length + 2, 1));
          }
          const harness = yield* makeCodexReplayHarness(
            makeCodexReplayTranscript({ scenario: "capacity-late-child", entries }),
            (event) =>
              event.type === "turn_item.updated" &&
              event.turnItem.type === "error" &&
              event.turnItem.status === "running"
                ? Deferred.succeed(retrying, undefined)
                : Effect.void,
          );
          yield* harness.runtime.startTurn(
            makeCodexTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make("capacity-late-child"),
              text: RESUME_PROMPT,
            }),
          );
          yield* Deferred.await(retrying);
          yield* TestClock.adjust("10 seconds");
          if (parentStatus === "interrupted") assert.isEmpty(harness.terminalEvents());
          else {
            yield* harness.awaitTerminal(1);
            const terminal = harness.terminalEvents()[0];
            if (terminal?.status === "failed") assert.isTrue(terminal.childTurnsContinue);
          }
          yield* TestClock.adjust("60 seconds");
          yield* harness.until(
            () => harness.subagentUpdates().at(-1)?.subagent.status === "completed",
          );
          yield* harness.awaitTerminal(1);
          assert.lengthOf(
            harness.continuationRequests,
            parentStatus === "completed" || parentStatus === "replied-last" ? 1 : 0,
          );
          if (parentStatus === "completed" || parentStatus === "replied-last")
            assert.include(harness.continuationRequests[0]?.detail, "CAPACITY_CHILD_DONE");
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

  it.effect("stops native children when capacity retry startup fails", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const retrying = yield* Deferred.make<number>();
        const starting = yield* Deferred.make<void>();
        const interrupts: unknown[] = [];
        let starts = 0;
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({
            scenario: "capacity-start-fails-stop-child",
            entries: [
              ...lateChildPrefix().spawned.slice(0, -1),
              {
                type: "emit_inbound",
                frame: {
                  method: "turn/completed",
                  params: {
                    threadId: RESUME_NATIVE_THREAD,
                    turn: {
                      ...makeCodexReplayTurn({ id: RESUME_NATIVE_TURN, status: "failed" }),
                      error: { message: "At capacity", codexErrorInfo: "serverOverloaded" },
                    },
                  },
                },
              },
              {
                type: "expect_outbound",
                frame: {
                  id: 4,
                  method: "turn/start",
                  params: {
                    threadId: RESUME_NATIVE_THREAD,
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
              ...lateChildPrefix().spawned.slice(-1),
              {
                type: "emit_inbound",
                afterMs: 1_000,
                frame: { id: 4, error: { code: -32603, message: "Start failed" } },
              },
              {
                type: "expect_outbound",
                frame: {
                  id: 5,
                  method: "turn/interrupt",
                  params: { threadId: RESUME_CHILD_THREAD, turnId: RESUME_CHILD_TURN_1 },
                },
              },
              { type: "emit_inbound", frame: { id: 5, result: {} } },
              {
                type: "emit_inbound",
                frame: {
                  method: "turn/completed",
                  params: {
                    threadId: RESUME_CHILD_THREAD,
                    turn: makeCodexReplayTurn({ id: RESUME_CHILD_TURN_1, status: "interrupted" }),
                  },
                },
              },
            ],
          }),
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.type === "error" &&
            event.turnItem.status === "running" &&
            event.turnItem.retry?.retryDelayMs != null
              ? Deferred.succeed(retrying, event.turnItem.retry.retryDelayMs)
              : Effect.void,
          (method, params) =>
            Effect.gen(function* () {
              if (method === "turn/interrupt") interrupts.push(params);
              if (method === "turn/start" && ++starts === 2) {
                yield* Deferred.succeed(starting, undefined);
              }
            }),
        );
        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("capacity-start-fails-stop-child"),
            text: RESUME_PROMPT,
          }),
        );
        const retryDelayMs = yield* Deferred.await(retrying);
        const root = harness.events.find((event) => event.type === "provider_turn.updated");
        assert.equal(root?.type, "provider_turn.updated");
        if (root?.type !== "provider_turn.updated") return;
        yield* TestClock.adjust(retryDelayMs);
        yield* Deferred.await(starting);
        yield* harness.until(() => harness.subagentUpdates().at(-1)?.subagent.status === "running");
        const stopping = yield* harness.runtime
          .interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: root.providerTurn.id,
          })
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("1 second");
        yield* Fiber.join(stopping);
        assert.lengthOf(interrupts, 1);
        assert.equal(harness.subagentUpdates().at(-1)?.subagent.status, "interrupted");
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

  it.effect("names a late child spawned without a prompt in its wake", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { spawned, rootFinished } = lateChildPrefix();
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({
            scenario: RESUME_SCENARIO,
            entries: [
              ...spawned.map((entry) =>
                entry.type === "emit_inbound" &&
                entry.label === "item/completed/subAgentActivity-started"
                  ? {
                      ...entry,
                      frame: {
                        method: "item/completed",
                        params: {
                          item: {
                            type: "collabAgentToolCall",
                            id: "call-codex-resume-spawn",
                            tool: "spawnAgent",
                            status: "completed",
                            senderThreadId: RESUME_NATIVE_THREAD,
                            receiverThreadIds: [RESUME_CHILD_THREAD],
                            agentsStates: {},
                          },
                          threadId: RESUME_NATIVE_THREAD,
                          turnId: RESUME_NATIVE_TURN,
                          completedAtMs: 1782622441000,
                        },
                      },
                    }
                  : entry,
              ),
              ...rootFinished,
              childAgentMessage({
                id: "child-late-answer",
                text: "UNPROMPTED_CHILD_DONE",
                turnId: RESUME_CHILD_TURN_1,
                completedAtMs: 1782622480000,
                afterMs: 60_000,
              }),
              childTurnCompleted(RESUME_CHILD_TURN_1),
            ],
          }),
        );

        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-codex-unprompted-child"),
            text: RESUME_PROMPT,
          }),
        );
        yield* harness.awaitTerminal(1);
        yield* TestClock.adjust("60 seconds");
        yield* harness.until(() => harness.continuationRequests.length > 0);
        const subagent = harness.subagentUpdates().at(-1)?.subagent;
        assert.equal(subagent?.prompt, "");
        assert.equal(
          harness.continuationRequests[0]?.detail,
          `Subagent completed: ${subagent?.id}\n\nResult:\nUNPROMPTED_CHILD_DONE`,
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

  it.effect("wakes the root only when its direct child finishes, not a grandchild", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const grandchildThread = "native-codex-resume-grandchild-thread";
        const grandchildTurn = "native-codex-resume-grandchild-turn";
        const { spawned, rootFinished } = lateChildPrefix();
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({
            scenario: RESUME_SCENARIO,
            entries: [
              ...spawned,
              {
                type: "emit_inbound",
                label: "item/completed/grandchild-spawn",
                frame: {
                  method: "item/completed",
                  params: {
                    item: {
                      type: "subAgentActivity",
                      id: "call-codex-grandchild-spawn",
                      kind: "started",
                      agentThreadId: grandchildThread,
                      agentPath: "/root/resume_agent/grandchild",
                    },
                    threadId: RESUME_CHILD_THREAD,
                    turnId: RESUME_CHILD_TURN_1,
                    completedAtMs: 1782622441500,
                  },
                },
              },
              {
                type: "emit_inbound",
                label: "turn/started/grandchild",
                frame: {
                  method: "turn/started",
                  params: {
                    threadId: grandchildThread,
                    turn: makeCodexReplayTurn({ id: grandchildTurn, status: "inProgress" }),
                  },
                },
              },
              ...rootFinished,
              {
                type: "emit_inbound",
                label: "item/completed/grandchild-answer",
                afterMs: 30_000,
                frame: {
                  method: "item/completed",
                  params: {
                    item: {
                      type: "agentMessage",
                      id: "grandchild-answer",
                      text: "GRANDCHILD_DONE",
                      phase: "final_answer",
                      memoryCitation: null,
                    },
                    threadId: grandchildThread,
                    turnId: grandchildTurn,
                    completedAtMs: 1782622470000,
                  },
                },
              },
              {
                type: "emit_inbound",
                label: "turn/completed/grandchild",
                frame: {
                  method: "turn/completed",
                  params: {
                    threadId: grandchildThread,
                    turn: makeCodexReplayTurn({ id: grandchildTurn, status: "completed" }),
                  },
                },
              },
              childAgentMessage({
                id: "child-late-answer",
                text: "CHILD_AFTER_GRANDCHILD",
                turnId: RESUME_CHILD_TURN_1,
                completedAtMs: 1782622500000,
                afterMs: 30_000,
              }),
              childTurnCompleted(RESUME_CHILD_TURN_1),
            ],
          }),
        );

        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-codex-late-grandchild"),
            text: RESUME_PROMPT,
          }),
        );
        yield* harness.awaitTerminal(1);

        yield* TestClock.adjust("30 seconds");
        yield* harness.until(() =>
          harness.subagentUpdates().some((event) => event.subagent.result === "GRANDCHILD_DONE"),
        );
        assert.lengthOf(harness.continuationRequests, 0);

        yield* TestClock.adjust("30 seconds");
        yield* harness.until(() => harness.continuationRequests.length > 0);
        assert.lengthOf(harness.continuationRequests, 1);
        assert.include(harness.continuationRequests[0]?.detail, "CHILD_AFTER_GRANDCHILD");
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

  it.effect.each(["model/rerouted"] as const)(
    "keeps %s child metadata when an older lookup finishes later",
    (method) =>
      Effect.scoped(
        Effect.gen(function* () {
          const releaseMetadata = yield* Deferred.make<void>();
          const observed = yield* Deferred.make<void>();
          const model = "gpt-5.6-sol";
          const notification: CodexReplay.CodexAppServerReplayEntry = {
            type: "emit_inbound",
            frame: {
              method,
              params: {
                threadId: RESUME_CHILD_THREAD,
                turnId: RESUME_CHILD_TURN_1,
                fromModel: "gpt-6-astra",
                toModel: model,
                reason: "highRiskCyberActivity",
              },
            },
          };
          const initialSettings: CodexReplay.CodexAppServerReplayEntry = {
            type: "emit_inbound",
            frame: {
              method: "thread/settings/updated",
              params: {
                threadId: RESUME_CHILD_THREAD,
                threadSettings: {
                  model: "gpt-6-astra",
                  effort: "low",
                  serviceTier: "ultrafast",
                  modelProvider: "openai",
                  cwd: "/workspace",
                  approvalPolicy: "never",
                  approvalsReviewer: "auto_review",
                  collaborationMode: { mode: "default", settings: { model: "gpt-6-astra" } },
                  sandboxPolicy: { type: "dangerFullAccess" },
                },
              },
            },
          };
          const harness = yield* makeCodexReplayHarness(
            {
              ...resumeSubagentTranscript,
              entries: resumeSubagentTranscript.entries.flatMap((entry) =>
                entry.type === "emit_inbound" && entry.label === "turn/completed/root"
                  ? [entry, initialSettings, notification]
                  : [entry],
              ),
            },
            (event) =>
              event.type === "subagent.updated" && event.subagent.model === model
                ? Deferred.succeed(observed, undefined)
                : Effect.void,
            undefined,
            (threadId) =>
              Deferred.await(releaseMetadata).pipe(
                Effect.as({ thread: { id: threadId }, model: "gpt-6-astra" }),
              ),
          );
          yield* harness.runtime.startTurn(
            makeCodexTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make("attempt-child-model-update"),
              text: RESUME_PROMPT,
            }),
          );
          yield* TestClock.adjust("100 millis");
          yield* Deferred.await(observed);
          assert.equal(harness.subagentUpdates().at(-1)?.subagent.status, "completed");
          yield* Deferred.succeed(releaseMetadata, undefined);
          yield* TestClock.adjust("30 seconds");
          assert.equal(harness.subagentUpdates().at(-1)?.subagent.model, model);
          assert.deepEqual(harness.subagentUpdates().at(-1)?.subagent.modelSelection?.options, [
            { id: "reasoningEffort", value: "low" },
            { id: "serviceTier", value: "ultrafast" },
          ]);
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

  const codexReplayThreadResult = (input: {
    readonly nativeThreadId: string;
    readonly forkedFromId: string | null;
  }) => ({
    thread: {
      id: input.nativeThreadId,
      sessionId: input.nativeThreadId,
      forkedFromId: input.forkedFromId,
      preview: "",
      ephemeral: false,
      modelProvider: "openai",
      createdAt: 1782622440,
      updatedAt: 1782622440,
      status: { type: "idle" },
      path: `/tmp/${input.nativeThreadId}.jsonl`,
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
  });

  const codexReplaySourceTurn = (input: {
    readonly id: string;
    readonly ordinal: number;
    readonly nativeId: string | null;
    readonly providerThreadId: ProviderThreadId;
    readonly now: DateTime.Utc;
  }): OrchestrationV2ProviderTurn => ({
    id: ProviderTurnId.make(input.id),
    providerThreadId: input.providerThreadId,
    nodeId: NodeId.make(`node-${input.id}`),
    runAttemptId: RunAttemptId.make(`run-attempt-${input.id}`),
    nativeTurnRef:
      input.nativeId === null
        ? { driver: CODEX_DRIVER_KIND, nativeId: null, strength: "none" }
        : {
            driver: CODEX_DRIVER_KIND,
            nativeId: input.nativeId,
            strength: "strong",
          },
    ordinal: input.ordinal,
    status: "completed",
    startedAt: input.now,
    completedAt: input.now,
  });

  it.effect("unarchives an unloaded Codex thread before rolling it back", () =>
    Effect.gen(function* () {
      const nativeThreadId = "archived-rollback-thread";
      const resumeParams = {
        threadId: nativeThreadId,
        excludeTurns: true,
        config: {
          ...CodexAdapter.CODEX_THREAD_CONFIG,
        },
      };
      const thread = codexReplayThreadResult({ nativeThreadId, forkedFromId: null });
      const exchange = (
        id: number,
        method: string,
        params: unknown,
        reply: { readonly result: unknown } | { readonly error: unknown },
      ): Array<CodexReplay.CodexAppServerReplayEntry> => [
        { type: "expect_outbound", label: method, frame: { id, method, params } },
        { type: "emit_inbound", label: method, frame: { id, ...reply } },
      ];
      const transcript = makeCodexReplayTranscript({
        scenario: "codex-archived-rollback",
        entries: [
          ...codexReplayPreamble({
            nativeThreadId,
            nativeTurnId: "archived-rollback-turn",
            prompt: "unused",
          }).slice(0, 5),
          ...exchange(
            3,
            "thread/read",
            { threadId: nativeThreadId, includeTurns: false },
            {
              result: {
                thread: {
                  id: nativeThreadId,
                  historyMode: "paginated",
                  status: { type: "notLoaded" },
                },
              },
            },
          ),
          ...exchange(4, "thread/resume", resumeParams, {
            error: { code: -32600, message: `session ${nativeThreadId} is archived` },
          }),
          ...exchange(5, "thread/unarchive", { threadId: nativeThreadId }, { result: thread }),
          ...exchange(6, "thread/resume", resumeParams, { result: thread }),
          ...exchange(
            7,
            "thread/turns/list",
            {
              threadId: nativeThreadId,
              cursor: null,
              limit: 2,
              sortDirection: "desc",
              itemsView: "summary",
            },
            {
              result: {
                data: [
                  { id: "native-turn-second", items: [], status: "completed", error: null },
                  { id: "native-turn-first", items: [], status: "completed", error: null },
                ],
                nextCursor: null,
              },
            },
          ),
          ...exchange(
            8,
            "thread/revert",
            { threadId: nativeThreadId, beforeTurnId: "native-turn-second" },
            { result: thread },
          ),
        ],
      });
      const resumeRequests: Array<unknown> = [];
      const harness = yield* makeCodexReplayHarness(transcript, undefined, (method, params) =>
        Effect.sync(() => {
          if (method === "thread/resume") resumeRequests.push(params);
        }),
      );
      const now = yield* DateTime.now;
      const firstTurn = codexReplaySourceTurn({
        id: "provider-turn-first",
        ordinal: 1,
        nativeId: "native-turn-first",
        providerThreadId: harness.providerThread.id,
        now,
      });
      const secondTurn = codexReplaySourceTurn({
        id: "provider-turn-second",
        ordinal: 2,
        nativeId: "native-turn-second",
        providerThreadId: harness.providerThread.id,
        now,
      });

      const snapshot = yield* harness.runtime.rollbackThread({
        providerThread: harness.providerThread,
        target: {
          type: "provider_turn",
          checkpointId: CheckpointId.make("checkpoint-archived-rollback"),
          appRunOrdinal: 1,
          providerTurn: firstTurn,
        },
        providerThreadTurns: [firstTurn, secondTurn],
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
      });

      assert.lengthOf(resumeRequests, 2);
      for (const params of resumeRequests) {
        assert.isFalse(Predicate.hasProperty(params, "cwd"));
        assert.isFalse(Predicate.hasProperty(params, "model"));
      }
      assert.equal(snapshot.providerThread.nativeThreadRef?.nativeId, nativeThreadId);
      assert.deepEqual(snapshot.providerThread.nativeConversationHeadRef, firstTurn.nativeTurnRef);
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

  describe("native goals", () => {
    const nativeThreadId = "goal-thread";
    const objective = "Ship the feature";
    const codexGoal = (status: string, tokensUsed: number) => ({
      threadId: nativeThreadId,
      objective,
      status,
      tokenBudget: null,
      tokensUsed,
      timeUsedSeconds: 3,
      createdAt: 1782622440,
      updatedAt: 1782622450,
    });
    const notification = (
      label: string,
      method: string,
      params: unknown,
    ): CodexReplay.CodexAppServerReplayEntry => ({
      type: "emit_inbound",
      label,
      frame: { method, params },
    });
    const request = (id: number, method: string, params: unknown, result: unknown) =>
      [
        { type: "expect_outbound", label: method, frame: { id, method, params } },
        { type: "emit_inbound", label: method, frame: { id, result } },
      ] satisfies Array<CodexReplay.CodexAppServerReplayEntry>;
    const sessionStart = codexReplayPreamble({
      nativeThreadId,
      nativeTurnId: "unused",
      prompt: "unused",
    }).slice(0, 5);

    runCodexGoalsForkSuite({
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
    });
  });
});
