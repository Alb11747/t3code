import * as ClaudeSdk from "@anthropic-ai/claude-agent-sdk";
import type { Query as ClaudeQuery, SDKMessage } from "@anthropic-ai/claude-agent-sdk";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { vi } from "vite-plus/test";
import { EnvironmentId, ProviderSessionId, RunAttemptId, ThreadId } from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import type * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as TestClock from "effect/testing/TestClock";

import * as PortScanner from "../../preview/PortScanner.ts";
import * as ProviderInstallationGate from "../../provider/ProviderInstallationGate.ts";
import * as ClaudeAdapterV2 from "./ClaudeAdapterV2.ts";
import {
  captureSdkExecutablePaths,
  CLAUDE_TEST_MODEL_SELECTION,
  CLAUDE_TEST_RUNTIME_POLICY,
  claudeSdkFrame,
  DEFAULT_CLAUDE_SETTINGS,
  deployQuestion,
  makeAssistantErrorFrame,
  makeAssistantTextFrame,
  makeClaudeTestTurnInput,
  makeResultFrame,
  makeSubagentNotificationFrame,
  makeWakeHarness,
  makeWakeHarnessWithOptions,
  NOOP_RESOLVE_SETTINGS,
  offerApiRetry,
  providerThreadRosterEvents,
  runClaudeAdapterForkSuite,
  turnOneResult,
  usageSnapshotFrame,
  usageStreamFrame,
  WAKE_NATIVE_SESSION,
  WAKE_TASK_ID,
  WAKE_TOOL_USE_ID,
  wakeAssistant,
  wakeNotification,
  wakeResult,
  wakeTaskStarted,
  wakeTurnInit,
  zeroUsage,
} from "./ClaudeAdapterV2.fork.testkit.ts";
import { runClaudeThinkingRecoverySuite } from "./ClaudeThinkingRecovery.fork.testkit.ts";

// Fork: the legacy harness spies on the SDK's `query` and `resolveSettings`, which needs a mockable
// module namespace.
vi.mock("@anthropic-ai/claude-agent-sdk", async (importOriginal) => ({
  ...(await importOriginal<typeof ClaudeSdk>()),
}));

describe("ClaudeAdapterV2 runtime query policy", () => {
  it("turns a thread's auto-compact limit into a window capped at the model's", () => {
    // Claude compacts 33,000 tokens short of its window.
    assert.equal(ClaudeAdapterV2.claudeAutoCompactWindow(250_000, 1_000_000), 283_000);
    assert.equal(ClaudeAdapterV2.claudeAutoCompactWindow(900_000, 200_000), 200_000);
    // Claude Code's own floor, and its ceiling when the model's window is unknown.
    assert.equal(ClaudeAdapterV2.claudeAutoCompactWindow(50_000, 200_000), 100_000);
    assert.equal(ClaudeAdapterV2.claudeAutoCompactWindow(2_000_000, null), 1_000_000);
    assert.isUndefined(ClaudeAdapterV2.claudeAutoCompactWindow(undefined, 200_000));
  });
});
describe("ClaudeAdapterV2 context usage", () => {
  it("refreshes a fully cached request using the native session's earlier TTL", () => {
    const start = DateTime.makeUnsafe("2026-12-05T12:00:00Z");
    const cacheHit = {
      input_tokens: 20,
      cache_read_input_tokens: 5_000,
      cache_creation_input_tokens: 0,
      cache_creation: { ephemeral_5m_input_tokens: 0, ephemeral_1h_input_tokens: 0 },
    };
    const updatedAt = "2026-12-05T12:01:00.000Z";
    const previousTtl = 5 * 60_000;
    assert.include(
      ClaudeAdapterV2.claudeProviderTurnTokenUsage(
        cacheHit,
        null,
        updatedAt,
        "",
        start,
        previousTtl,
      ),
      { promptCacheTtlMs: previousTtl, promptCacheExpiresAt: "2026-12-05T12:05:00.000Z" },
    );
    assert.notProperty(
      ClaudeAdapterV2.claudeProviderTurnTokenUsage(cacheHit, null, updatedAt, "", start),
      "promptCacheExpiresAt",
    );
  });
});
describe("ClaudeAdapterV2 context usage", () => {
  it("dates the shortest cache expiry from the request start", () => {
    const usage = ClaudeAdapterV2.claudeProviderTurnTokenUsage(
      {
        input_tokens: 1,
        output_tokens: 1,
        cache_creation: { ephemeral_1h_input_tokens: 200, ephemeral_5m_input_tokens: 300 },
      },
      null,
      "2026-08-29T00:03:00.000Z",
      "",
      DateTime.makeUnsafe("2026-08-29T00:00:00.000Z"),
    );
    assert.strictEqual(usage.promptCacheExpiresAt, "2026-08-29T00:05:00.000Z");
  });
});

// Moved from ClaudeAdapterV2.test.ts once upstream retired the SDK-mock harness.
describe("ClaudeAdapterV2 fork suites (legacy harness)", () => {
  it.effect(
    "restores the compaction reminder and tool-boundary claims after a fresh MCP registration retry",
    () =>
      Effect.gen(function* () {
        const registrationStarted = Promise.withResolvers<void>();
        const retryFrames = Promise.withResolvers<ReadonlyArray<SDKMessage>>();
        const framesProcessed = Promise.withResolvers<void>();
        const interruptedSteps: Array<unknown> = [];
        const logger = Logger.make(({ message }) => {
          if (Array.isArray(message) && message[0] === "Claude turn startup step interrupted") {
            interruptedSteps.push(message[1]);
          }
        });
        const querySpy = vi.spyOn(ClaudeSdk, "query").mockImplementation(() => {
          const firstLaunch = querySpy.mock.calls.length === 1;
          const messages = Promise.withResolvers<IteratorResult<SDKMessage>>();
          const endMessages = () => messages.resolve({ done: true, value: undefined });
          let nextFrame = 0;
          return {
            initializationResult: async () => ({}),
            setMcpServers: () => {
              registrationStarted.resolve();
              return firstLaunch
                ? new Promise<ClaudeSdk.McpSetServersResult>(() => {})
                : Promise.resolve({ added: ["t3-code"], removed: [], errors: {} });
            },
            next: () =>
              firstLaunch
                ? messages.promise
                : Promise.race([
                    messages.promise,
                    retryFrames.promise.then((frames) => {
                      const frame = frames[nextFrame++];
                      if (frame !== undefined) return { done: false as const, value: frame };
                      framesProcessed.resolve();
                      return messages.promise;
                    }),
                  ]),
            return: async () => {
              endMessages();
              return messages.promise;
            },
            close: endMessages,
            [Symbol.asyncDispose]: async () => {},
          } as unknown as ClaudeQuery;
        });
        yield* Effect.addFinalizer(() => Effect.sync(() => querySpy.mockRestore()));
        const fileSystem = yield* FileSystem.FileSystem;
        const cwd = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-claude-mcp-retry-" });
        const queryRunner = yield* ClaudeAdapterV2.ClaudeAgentSdkQueryRunner.pipe(
          Effect.provide(
            ClaudeAdapterV2.layerQueryRunner.pipe(
              Layer.provide(PortScanner.layerTest),
              Layer.provide(
                Layer.succeed(ProviderEventLoggers.ProviderEventLoggers, {
                  native: undefined,
                  canonical: undefined,
                }),
              ),
            ),
          ),
        );
        const threadId = ThreadId.make("thread-claude-reminder-retry");
        const claimAgentMessages = vi.fn<ProviderContinuationRequests.ClaimAgentMessages>(() =>
          Effect.succeed([]),
        );
        yield* (yield* McpProviderSessions.McpProviderSessions).set({
          environmentId: EnvironmentId.make("environment-claude-reminder-retry"),
          threadId,
          providerSessionId: "mcp-session-claude-reminder-retry",
          providerInstanceId: ClaudeAdapterV2.CLAUDE_DEFAULT_INSTANCE_ID,
          endpoint: "http://127.0.0.1:43123/mcp",
          authorizationHeader: "Bearer test",
          browserToolsAvailable: true,
        });
        const adapter = yield* ClaudeAdapterV2.makeClaudeAdapterV2({
          resolveSettings: NOOP_RESOLVE_SETTINGS,
          instanceId: ClaudeAdapterV2.CLAUDE_DEFAULT_INSTANCE_ID,
          settings: DEFAULT_CLAUDE_SETTINGS,
          environment: { CLAUDE_CONFIG_DIR: cwd },
          attachmentsDir: cwd,
          fileSystem,
          path: yield* Path.Path,
          random: yield* SecureRandom.SecureRandom,
          idAllocator: yield* IdAllocator.IdAllocatorV2,
          queryRunner,
          continuationRequests: { offer: () => Effect.void, claimAgentMessages },
        });
        const modelSelection = { ...CLAUDE_TEST_MODEL_SELECTION, options: [] };
        const runtimePolicy = { ...CLAUDE_TEST_RUNTIME_POLICY, cwd };
        const runtime = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("provider-session-claude-reminder-retry"),
          modelSelection,
          runtimePolicy,
        });
        const providerThread = yield* runtime.ensureThread({
          threadId,
          modelSelection,
          runtimePolicy,
        });
        const turn = makeClaudeTestTurnInput({
          threadId,
          providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("attempt-claude-reminder-retry"),
          text: "First prompt after registration.",
          attachments: [],
          modelSelection,
          runtimePolicy,
        });
        const starting = yield* runtime
          .startTurn({ ...turn, threadIdleBeforeMessageMs: null })
          .pipe(Effect.provide(Logger.layer([logger])), Effect.forkChild);
        yield* Effect.promise(() => registrationStarted.promise);
        yield* TestClock.adjust("90 seconds");
        yield* Fiber.join(starting);

        assert.deepInclude(interruptedSteps, {
          threadId,
          runId: turn.runId,
          step: "registerMcpServers",
          durationMs: 90_000,
        });
        assert.lengthOf(querySpy.mock.calls, 2);
        const first = querySpy.mock.calls[0]![0];
        const replacement = querySpy.mock.calls[1]![0];
        const sessionId = replacement.options?.sessionId;
        assert.isString(sessionId);
        assert.notEqual(sessionId, first.options?.sessionId);
        assert.isUndefined(replacement.options?.resume);
        if (typeof replacement.prompt === "string") throw new Error("Expected streaming input");
        const promptStream = replacement.prompt;
        const { value: message } = yield* Effect.promise(() =>
          promptStream[Symbol.asyncIterator]().next(),
        );
        assert.equal(message?.message.content, "First prompt after registration.");
        const hook = replacement.options?.hooks?.UserPromptSubmit?.[0]?.hooks[0];
        assert.isDefined(hook);
        const result = yield* Effect.promise(() =>
          hook!(
            {
              hook_event_name: "UserPromptSubmit",
              prompt: "First prompt after registration.",
              session_id: sessionId!,
              source: "sdk",
              transcript_path: "",
              cwd,
            },
            undefined,
            { signal: new AbortController().signal },
          ),
        );
        assert.deepEqual(result, {
          hookSpecificOutput: {
            hookEventName: "UserPromptSubmit",
            additionalContext:
              "Last reported context: unknown tokens used. Advisory compaction threshold: 200000 tokens. Idle before this message: no earlier turn recorded.",
          },
        });

        retryFrames.resolve([
          claudeSdkFrame({
            type: "system",
            subtype: "init",
            capabilities: ["interrupt_cancel_queued_v1"],
            session_id: sessionId!,
          }),
          claudeSdkFrame({
            type: "system",
            subtype: "status",
            status: null,
            user_message_uuid: message?.uuid,
            session_id: sessionId!,
          }),
        ]);
        yield* Effect.promise(() => framesProcessed.promise);
        const boundary = replacement.options?.hooks?.PostToolBatch?.[0]?.hooks[0];
        assert.isDefined(boundary);
        yield* Effect.promise(() =>
          boundary!(
            {
              hook_event_name: "PostToolBatch",
              session_id: sessionId!,
              transcript_path: "",
              cwd,
              tool_calls: [],
            },
            undefined,
            { signal: new AbortController().signal },
          ),
        );
        assert.lengthOf(claimAgentMessages.mock.calls, 1);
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
    "matches delayed stop metadata to its native message across blocks and continuations",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-delayed-answer-phase"),
            text: "Continue.",
            attachments: [],
          }),
        );
        const frames = [
          usageStreamFrame({ type: "message_start", message: { id: "msg_answer" } }),
          usageSnapshotFrame("msg_answer", "answer-block-1", zeroUsage),
          usageSnapshotFrame("msg_answer", "answer-block-2", zeroUsage),
          usageStreamFrame({ type: "message_start", message: { id: "msg_progress" } }),
          usageSnapshotFrame("msg_progress", "progress-block", zeroUsage),
          usageStreamFrame(
            { type: "message_delta", delta: { stop_reason: "end_turn" } },
            null,
            "msg_answer",
          ),
          usageStreamFrame(
            { type: "message_delta", delta: { stop_reason: "end_turn" } },
            "child-tool",
            "msg_progress",
          ),
          usageStreamFrame(
            { type: "message_delta", delta: { stop_reason: "tool_use" } },
            null,
            "msg_progress",
          ),
          usageSnapshotFrame("msg_answer", "answer-block-3", zeroUsage),
          makeResultFrame({ uuid: "result-delayed-answer-phase", result: "Done." }),
        ];
        for (const frame of frames) yield* Queue.offer(harness.sdkMessages, frame);
        yield* Queue.take(harness.terminalReceipts);
        const phases = new Map(
          harness.events.flatMap((event) =>
            event.type === "turn_item.updated" && event.turnItem.type === "assistant_message"
              ? [[event.turnItem.nativeItemRef?.nativeId, event.turnItem.phase] as const]
              : [],
          ),
        );
        assert.deepEqual(
          [...phases],
          [
            ["answer-block-1", "final_answer"],
            ["answer-block-2", "final_answer"],
            ["progress-block", "commentary"],
            ["answer-block-3", "final_answer"],
          ],
        );
        assert.equal(
          harness.events.some(
            (event) =>
              event.type === "turn_item.updated" &&
              event.turnItem.type === "assistant_message" &&
              event.turnItem.nativeItemRef?.nativeId === "progress-block" &&
              event.turnItem.phase === "final_answer",
          ),
          false,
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
  // Upstream's migrated suite covers the other levels; this keeps the fork-only case.
  it.effect.each(
    (["none", "before", "after", "sibling", "Bash acknowledgement only"] as const).filter(
      (level): boolean => level === "Bash acknowledgement only",
    ),
  )(
    "keeps an exited background command on the roster until its wake run starts (empty level %s notification)",
    (emptyLevel) =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        const now = yield* DateTime.now;
        const secondTaskId = "second-owed-wake";
        const taskIds = emptyLevel === "sibling" ? [WAKE_TASK_ID, secondTaskId] : [WAKE_TASK_ID];
        const wakeAttemptId = RunAttemptId.make("attempt-claude-wake-roster-2");
        const emptyRoster = claudeSdkFrame({
          type: "system",
          subtype: "background_tasks_changed",
          tasks: [],
          uuid: "00000000-0000-4000-8000-000000000204",
          session_id: WAKE_NATIVE_SESSION,
        });

        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-claude-wake-roster-1"),
            text: "Run the build in the background.",
            attachments: [],
          }),
        );
        if (emptyLevel === "Bash acknowledgement only") {
          yield* harness.offerAndWait(
            claudeSdkFrame({
              type: "assistant",
              message: {
                id: "msg-shell-launch",
                model: "claude-sonnet-4-6",
                type: "message",
                role: "assistant",
                content: [
                  {
                    type: "tool_use",
                    id: WAKE_TOOL_USE_ID,
                    name: "Bash",
                    input: { command: "vp run build", run_in_background: true },
                  },
                ],
              },
              parent_tool_use_id: null,
              uuid: "00000000-0000-4000-8000-000000000207",
              session_id: WAKE_NATIVE_SESSION,
            }),
          );
          yield* harness.offerAndWait(
            claudeSdkFrame({
              type: "user",
              message: {
                role: "user",
                content: [
                  {
                    type: "tool_result",
                    tool_use_id: WAKE_TOOL_USE_ID,
                    content: `Command running in background with ID: ${WAKE_TASK_ID}.`,
                  },
                ],
              },
              tool_use_result: { stdout: "", stderr: "", backgroundTaskId: WAKE_TASK_ID },
              parent_tool_use_id: null,
              uuid: "00000000-0000-4000-8000-000000000208",
              session_id: WAKE_NATIVE_SESSION,
            }),
          );
          assert.isTrue(yield* harness.hasPendingBackgroundWork);
        } else {
          yield* harness.offerAndWait(wakeTaskStarted);
        }
        if (emptyLevel === "sibling")
          yield* harness.offerAndWait(
            claudeSdkFrame({
              ...wakeTaskStarted,
              task_id: secondTaskId,
              tool_use_id: "toolu_second_owed_wake",
              uuid: "00000000-0000-4000-8000-000000000205",
            }),
          );
        const awaitBackgroundTasks = harness.runtime.awaitBackgroundTasks;
        assert.isDefined(awaitBackgroundTasks);
        yield* awaitBackgroundTasks!({
          providerThread: harness.providerThread,
          taskIds,
          awaited: true,
        });
        yield* Queue.offer(harness.sdkMessages, turnOneResult);
        yield* harness.awaitTerminal(1);
        const afterFirstTurn = harness.events.length;
        if (emptyLevel === "before" || emptyLevel === "sibling")
          yield* harness.offerAndWait(emptyRoster);
        yield* harness.offerAndWait(wakeNotification);
        if (emptyLevel === "after") yield* harness.offerAndWait(emptyRoster);
        // Query replacement reads the internal roster, which the exit already cleared.
        assert.isFalse(yield* harness.hasPendingBackgroundWork);
        yield* harness.offerAndWait(wakeTurnInit);
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: wakeAttemptId,
            text: "Background task completed.",
            attachments: [],
            providerTurnOrdinal: 2,
            messageCreatedBy: "agent",
            messageCreationSource: "provider",
          }),
        );
        yield* harness.offerAndWait(wakeAssistant);
        yield* harness.offerAndWait(wakeResult);
        yield* harness.awaitTerminal(2);

        const wakeStart = harness.events.findIndex(
          (event) =>
            event.type === "provider_turn.updated" &&
            event.providerTurn.runAttemptId === wakeAttemptId,
        );
        assert.isAbove(wakeStart, -1);
        const rosters = harness.events.flatMap((event, index) =>
          event.type === "provider_thread.updated" &&
          event.providerThread.id === harness.providerThread.id &&
          index >= afterFirstTurn
            ? [
                {
                  beforeWake: index < wakeStart,
                  pendingWork: event.pendingBackgroundWork === true,
                  taskIds: (event.providerThread.pendingBackgroundTasks ?? []).map((task) => [
                    task.taskId,
                    task.awaited === true,
                  ]),
                },
              ]
            : [],
        );
        assert.deepEqual(
          rosters.filter((roster) => roster.beforeWake).map((roster) => roster.taskIds),
          rosters.filter((roster) => roster.beforeWake).map(() => taskIds.map((id) => [id, true])),
        );
        assert.isTrue(
          rosters.filter((roster) => roster.beforeWake).every((roster) => roster.pendingWork),
        );
        assert.deepEqual(
          rosters.at(-1)?.taskIds,
          emptyLevel === "sibling" ? [[secondTaskId, true]] : [],
        );
        if (emptyLevel === "sibling") {
          assert.isTrue(rosters.at(-1)?.pendingWork);
          yield* harness.offerAndWait(
            claudeSdkFrame({
              ...wakeNotification,
              task_id: secondTaskId,
              tool_use_id: "toolu_second_owed_wake",
              uuid: "00000000-0000-4000-8000-000000000206",
            }),
          );
          yield* harness.offerAndWait(
            claudeSdkFrame({ ...wakeTurnInit, uuid: "00000000-0000-4000-8000-000000000207" }),
          );
          yield* harness.runtime.startTurn(
            makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now,
              attemptId: RunAttemptId.make("attempt-claude-owed-sibling-3"),
              text: "Second command completed.",
              attachments: [],
              providerTurnOrdinal: 3,
              messageCreatedBy: "agent",
              messageCreationSource: "provider",
            }),
          );
          yield* harness.offerAndWait(
            makeAssistantTextFrame({
              uuid: "00000000-0000-4000-8000-000000000208",
              text: "Second command finished.",
            }),
          );
          yield* harness.offerAndWait(
            makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000000209",
              result: "Second command finished.",
              origin: { kind: "task-notification" },
            }),
          );
          yield* harness.awaitTerminal(3);
          assert.deepEqual(
            providerThreadRosterEvents(harness.events).at(-1)?.providerThread
              .pendingBackgroundTasks,
            [],
          );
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
  runClaudeThinkingRecoverySuite({
    makeHarness: (environment, interrupt, launchArgs) =>
      makeWakeHarnessWithOptions({
        environment,
        ...(interrupt === undefined ? {} : { interrupt }),
        ...(launchArgs === undefined
          ? {}
          : { settings: { ...DEFAULT_CLAUDE_SETTINGS, launchArgs } }),
        freshQueueOnReopen: true,
        close: Queue.shutdown,
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            NodeServices.layer,
            NodeCrypto.layer,
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
            McpProviderSessions.layer,
          ),
        ),
      ),
    makeTurn: makeClaudeTestTurnInput,
    makeResult: makeResultFrame,
  });
  runClaudeAdapterForkSuite({
    usageStreamFrame,
    zeroUsage,
    deployQuestion,
    CLAUDE_TEST_RUNTIME_POLICY,
    offerApiRetry,
    makeSubagentNotificationFrame,
    makeWakeHarnessWithOptions,
    makeClaudeTestTurnInput,
    captureSdkExecutablePaths: (binaryPath, environment) =>
      captureSdkExecutablePaths(binaryPath, environment).pipe(
        Effect.provide(ProviderInstallationGate.layer),
      ),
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
  });
});
