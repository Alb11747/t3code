// Fork cases from ClaudeAutomaticDelivery.integration.test.ts, which upstream folded into stories.
// They drive the real Claude adapter over a fake SDK stream to prove tool-boundary delivery
// (rules.md#steer-delivery) and unread-steer requeue, notice and recovery.
import type { SDKMessage, SDKUserMessage } from "@anthropic-ai/claude-agent-sdk";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { ClaudeSettings } from "@t3tools/contracts/settings";
import {
  CommandId,
  ContextHandoffId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  type RunId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import { protectedWorkLabels } from "./ParkRefusedClaudeRun.fork.ts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { agentTools } from "../mcp/resolveAgentTools.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ClaudeAdapter from "./Adapters/ClaudeAdapter.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import type { ProviderContinuationRequest } from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { selfSelection } from "./PendingSelection.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";

const sessionId = "automatic-delivery-session";

const settings = Schema.decodeSync(ClaudeSettings)({});

const refusal =
  "The user doesn't want to take this action right now. STOP what you are doing and wait for the user to tell you how to proceed.";

const statusIds = ["status-1", "status-2", "status-3", "status-4"];

const modelSelection = {
  instanceId: ProviderInstanceId.make("claudeAgent"),
  model: "claude-sonnet-4-6",
};

function frame(value: unknown): SDKMessage {
  return value as SDKMessage;
}

const batch = frame({
  type: "assistant",
  uuid: "batch",
  session_id: sessionId,
  parent_tool_use_id: null,
  message: {
    id: "tool-batch",
    role: "assistant",
    type: "message",
    model: modelSelection.model,
    content: [
      { type: "tool_use", id: "build", name: "Bash", input: { command: "make" } },
      ...statusIds.map((id) => ({
        type: "tool_use",
        id,
        name: "mcp__t3-code__task_status",
        input: { taskId: id },
      })),
    ],
    stop_reason: "tool_use",
    stop_sequence: null,
    usage: { input_tokens: 1, output_tokens: 1 },
  },
});

const toolResult = (id: string, cancelled: boolean) =>
  frame({
    type: "user",
    uuid: `result-${id}`,
    session_id: sessionId,
    parent_tool_use_id: null,
    message: {
      role: "user",
      content: [
        {
          type: "tool_result",
          tool_use_id: id,
          is_error: cancelled,
          content: cancelled ? refusal : id === "build" ? "build OK" : "Task completed normally",
        },
      ],
    },
    ...(cancelled ? { tool_result_meta: [{ id, non_execution_kind: "cancelled" }] } : {}),
  });

const result = (uuid: string, aborted = false) =>
  frame({
    type: "result",
    subtype: "success",
    uuid,
    session_id: sessionId,
    is_error: false,
    num_turns: 1,
    result: "",
    stop_reason: "end_turn",
    terminal_reason: aborted ? "aborted_tools" : "completed",
    permission_denials: [],
    duration_ms: 1,
    duration_api_ms: 1,
    total_cost_usd: 0,
    usage: { input_tokens: 1, output_tokens: 1 },
    modelUsage: {},
  });

it("bounds published Claude labels and signals missing work without copying other fields", () => {
  const labels = ["Build\nreports", "Check", "Watch", "Test", "Lint", "Extra"];
  const tasks = labels.map((description) => ({ description }));
  const unnamed = { description: undefined, prompt: "private" };
  assert.deepEqual(protectedWorkLabels([unnamed]), ["Claude background or scheduled work"]);
  assert.deepEqual(protectedWorkLabels([tasks[0]!, unnamed]), ["Build reports", "and other work"]);
  assert.deepEqual(protectedWorkLabels(tasks), [
    "Build reports",
    "Check",
    "Watch",
    "Test",
    "Lint",
    "and other work",
  ]);
  assert.deepEqual(protectedWorkLabels([{ description: "x".repeat(110) }]), ["x".repeat(100)]);
});

const deliveries = [
  "MCP addition",
  "agent removal",
  "stop before removal",
  "stop during removal",
  "cancel after removal",
  "wake after removal",
  "wake first removal",
  "early wake removal",
  "direct wake removal",
  "failed wake removal",
  "settings removal",
  "race removal",
  "cron removal",
  "ordinary removal",
  "scheduled removal",
  "fresh removal",
  "child completion",
  "scheduled message",
  "user steering",
  "promoted queued message",
] as const;

it.effect.each(deliveries)(
  "handles %s without interrupting Claude tools or background work",
  (delivery) =>
    Effect.scoped(
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("claude-automatic-delivery");
        const sdkMessages = yield* Queue.unbounded<SDKMessage>();
        const wakes = yield* Queue.unbounded<ProviderContinuationRequest>();
        const offers: SDKUserMessage[] = [];
        const nativeQueue: SDKUserMessage[] = [];
        // oxlint-disable-next-line effecttsgo/abort-controller-in-effect -- The fake SDK interrupts its batch independently of the test fiber.
        const batchAbort = new AbortController();
        const sessions = yield* McpProviderSessions.McpProviderSessions;
        let opens = 0;
        let options: ClaudeAdapter.ClaudeAgentSdkQueryOptions | undefined;
        const adapter = yield* ClaudeAdapter.makeClaudeAdapter({
          instanceId: modelSelection.instanceId,
          settings,
          environment: {},
          attachmentsDir: cwd,
          fileSystem: yield* FileSystem.FileSystem,
          path: yield* Path.Path,
          random: yield* SecureRandom.SecureRandom,
          idAllocator: yield* IdAllocator.IdAllocatorV2,
          continuationRequests: {
            offer: (request) => Queue.offer(wakes, request).pipe(Effect.asVoid),
          },
          queryRunner: {
            allocateSessionId: Effect.sync(() =>
              opens === 0 ? sessionId : sessionId + "-restarted",
            ),
            open: (input) => {
              options = input.options;
              opens++;
              return Effect.succeed({
                messages: Stream.fromQueue(sdkMessages),
                offer: (message) =>
                  Effect.sync(() => {
                    offers.push(message);
                    nativeQueue.push(message);
                    // Claude Code 2.1.289 aborts on now-priority commands even while Bash blocks reads.
                    if (nativeQueue.some((command) => command.priority === "now")) {
                      batchAbort.abort({ kind: "interrupt" });
                    }
                  }),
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
                interrupt: Effect.die("automatic delivery must never interrupt"),
                close: Effect.void,
              });
            },
            forkSession: () => Effect.die("unused"),
            subagentLaunchToolUseId: () => Effect.succeed(null),
            subagentModel: () => Effect.succeed(null),
            assertComplete: Effect.void,
          },
        });
        const settingsLayer = ServerSettings.layerTest({
          promptSuggestionsEnabled: false,
          responseStreamingMode: "turn",
          providerInstances: {
            [modelSelection.instanceId]: {
              driver: adapter.driver,
              config: { steerDelivery: "toolBoundary" },
            },
          },
        }).pipe(Layer.orDie);
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const config = yield* ServerSettings.ServerSettingsService;
          const threadId = ThreadId.make("thread:automatic-delivery");
          const projectId = ProjectId.make("project:automatic-delivery");
          const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
            orchestrator.streamDomainEvents.pipe(
              Stream.filter(predicate),
              Stream.take(1),
              Stream.runDrain,
              Effect.forkScoped({ startImmediately: true }),
            );
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create"),
            threadId,
            projectId,
            title: "Automatic delivery",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          const session = {
            threadId,
            environmentId: EnvironmentId.make("test"),
            providerSessionId: "synthetic",
            providerInstanceId: modelSelection.instanceId,
            endpoint: "https://example.invalid/t3",
            authorizationHeader: "test",
            browserToolsAvailable: true,
            tools: agentTools([], []),
          };
          const removal = delivery.endsWith(" removal");
          const stop = (runId: RunId) =>
            orchestrator.dispatch({
              type: "run.interrupt",
              commandId: CommandId.make("stop-refusal"),
              threadId,
              runId,
              holdQueue: true,
            });
          const original = {
            ...session,
            tools: agentTools(
              [
                {
                  name: "original",
                  transport: {
                    type: "http",
                    url: "https://example.invalid/original",
                    headers: [],
                  },
                },
              ],
              [],
            ),
          };
          if (removal) yield* sessions.set(original);
          if (delivery === "MCP addition") yield* sessions.set(session);
          const running = yield* watch(
            (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("first"),
            threadId,
            messageId: MessageId.make("first"),
            text: "Build and check all four tasks.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          yield* Fiber.join(running);
          if (delivery === "MCP addition" || removal) {
            const finish = Effect.fnUntraced(function* (id: string) {
              const done = yield* watch(
                (event) => event.type === "run.updated" && event.payload.status === "completed",
              );
              yield* Queue.offer(
                sdkMessages,
                opens === 1
                  ? result(id)
                  : frame({ ...result(id), session_id: sessionId + "-restarted" }),
              );
              yield* Fiber.join(done);
              yield* worker.drain();
            });
            const addTask = (name: string) =>
              Queue.offer(
                sdkMessages,
                frame({
                  type: "system",
                  subtype: "task_started",
                  task_id: name,
                  tool_use_id: "bash-" + name,
                  is_backgrounded: true,
                  task_type: "local_bash",
                  description: name,
                  uuid: "task-start-" + name,
                  session_id: sessionId,
                }),
              );
            const watchTask = (name: string) =>
              watch(
                (event) =>
                  event.type === "provider-thread.updated" &&
                  event.payload.pendingBackgroundTasks?.some((task) => task.taskId === name) ===
                    true,
              );
            const cron = Effect.fnUntraced(function* (enabled: boolean) {
              const hooks = options?.hooks?.Stop?.flatMap((m) => m.hooks) ?? [];
              assert.isNotEmpty(hooks);
              for (const hook of hooks)
                yield* Effect.promise((signal) =>
                  hook(
                    {
                      hook_event_name: "Stop",
                      session_id: sessionId,
                      transcript_path: "/tmp/transcript.jsonl",
                      cwd,
                      stop_hook_active: false,
                      session_crons: enabled
                        ? [{ id: "job", schedule: "13 0 * * *", recurring: true, prompt: "Check" }]
                        : [],
                    },
                    undefined,
                    { signal },
                  ),
                );
            });
            if (delivery === "cron removal") yield* cron(true);
            else yield* addTask("shell");
            yield* finish("first-result");
            if (
              delivery === "cron removal" ||
              delivery === "wake first removal" ||
              delivery === "failed wake removal" ||
              delivery === "direct wake removal" ||
              delivery === "early wake removal" ||
              delivery === "fresh removal"
            )
              yield* sessions.set(session);
            else if (removal) {
              const during = yield* watchTask("during");
              yield* sessions.set({
                ...session,
                refreshGatewayTools: () =>
                  Effect.gen(function* () {
                    yield* addTask("during");
                    yield* Fiber.join(during).pipe(Effect.orDie);
                    if (delivery === "race removal") {
                      yield* sessions.set(original);
                      yield* config.updateSettings({ codexPaused: true }).pipe(Effect.orDie);
                    }
                    if (delivery === "stop during removal") {
                      const active = yield* orchestrator
                        .getThreadProjection(threadId)
                        .pipe(Effect.orDie);
                      yield* stop(active.runs.at(-1)!.id).pipe(Effect.orDie);
                    }
                    return session;
                  }),
              });
            } else {
              yield* sessions.set({
                ...session,
                tools: agentTools(
                  [
                    {
                      name: "extra",
                      transport: { type: "http", url: "https://example.invalid/mcp", headers: [] },
                    },
                  ],
                  [],
                ),
              });
            }
            const threads = yield* ThreadManagementService.ThreadManagementService;
            const senders = ["ordinary", "agent", "scheduled"];
            const sender =
              delivery === "fresh removal"
                ? "scheduled"
                : (senders.find((name) => delivery === name + " removal") ?? "ordinary");
            for (const id of removal ? [sender] : senders) {
              yield* threads.sendToThread({
                projectId,
                commandId: CommandId.make(id),
                threadId,
                messageId: MessageId.make(id),
                ...(id === "scheduled"
                  ? { scheduledTaskId: ScheduledTaskId.make("scheduled-task:check") }
                  : {}),
                ...(delivery === "fresh removal" ? { freshContext: true } : {}),
                text: "Message " + id,
                attachments: [],
                mode: "auto",
                createdBy: id === "agent" ? "agent" : "user",
                creationSource: id === "agent" ? "mcp" : "web",
              });
              if (removal) {
                const pending = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
                  (r) => r.userMessageId === MessageId.make(id),
                )!;
                const reporterId = ThreadId.make("thread:reporter");
                if (id === "agent") {
                  yield* orchestrator.dispatch({
                    type: "thread.create",
                    commandId: CommandId.make("create-reporter"),
                    threadId: reporterId,
                    projectId,
                    title: "Reporter",
                    modelSelection,
                    runtimeMode: "auto",
                    interactionMode: "default",
                    branch: null,
                    worktreePath: null,
                    reportTo: { threadId },
                    createdBy: "user",
                    creationSource: "web",
                  });
                  const now = yield* DateTime.now;
                  yield* (yield* EventSink.EventSinkV2).write({
                    events: [
                      {
                        id: EventId.make("test-handoff"),
                        type: "context-handoff.updated",
                        threadId,
                        runId: pending.id,
                        occurredAt: now,
                        payload: {
                          id: ContextHandoffId.make("test-handoff"),
                          threadId,
                          targetRunId: pending.id,
                          fromProviderThreadIds: [],
                          toProviderThreadId: pending.providerThreadId!,
                          coveredRunOrdinals: { from: 1, to: 1 },
                          strategy: "full_thread_summary",
                          status: "ready",
                          summaryMessageId: null,
                          summaryText: "HANDOFF_UNIQUE",
                          createdByProviderInstanceId: null,
                          createdAt: now,
                          updatedAt: now,
                        },
                      },
                    ],
                  });
                  yield* orchestrator.dispatch({
                    type: "message.dispatch",
                    commandId: CommandId.make("report"),
                    threadId,
                    messageId: MessageId.make("report"),
                    text: "REPORT_UNIQUE",
                    attachments: [],
                    dispatchMode: { type: "queue_after_active" },
                    createdBy: "agent",
                    creationSource: "server",
                    notification: {
                      source: { kind: "reporting_thread", childThreadId: reporterId },
                      outcome: "completed",
                      summary: "Report ready",
                    },
                  });
                }
                const watchRetry = () =>
                  watch(
                    (e) =>
                      e.type === "run.updated" &&
                      e.payload.id === pending.id &&
                      e.payload.status === "starting",
                  );
                const sendWake = Effect.fnUntraced(function* () {
                  yield* Queue.offer(
                    sdkMessages,
                    frame({
                      type: "system",
                      subtype: "task_notification",
                      task_id: "shell",
                      tool_use_id: "bash-shell",
                      status: "completed",
                      output_file: "/tmp/shell.output",
                      summary: "done",
                      uuid: "shell-end",
                      session_id: sessionId,
                    }),
                  );
                  yield* Queue.offer(
                    sdkMessages,
                    frame({
                      type: "system",
                      subtype: "init",
                      uuid: "wake-init",
                      session_id: sessionId,
                    }),
                  );
                  const wake = yield* Queue.take(wakes);

                  const started = yield* watch(
                    (e) =>
                      e.type === "run.updated" &&
                      e.payload.userMessageId === wake.messageId &&
                      e.payload.status === "starting",
                  );
                  yield* orchestrator.dispatch({
                    type: "message.dispatch",
                    threadId,
                    commandId: CommandId.make("wake"),
                    messageId: wake.messageId!,
                    text: "Buffered",
                    notification: wake.notification ?? {
                      source: { kind: "background_task" },
                      outcome: "updated",
                      summary: "Ready",
                    },
                    attachments: [],
                    dispatchMode: { type: "queue_after_active" },
                    createdBy: "agent",
                    creationSource: "provider",
                  });

                  return { ...wake, started };
                });
                const earlyWake = delivery === "early wake removal" ? yield* sendWake() : undefined;
                const racing = delivery === "race removal" ? yield* watchRetry() : undefined;
                if (delivery === "stop before removal") yield* stop(pending.id);
                yield* worker.drain();
                if (racing) {
                  yield* Fiber.join(racing);
                  yield* worker.drain();
                  assert.lengthOf(offers, 2);
                  yield* finish("race-result");
                  return;
                }
                const projection = yield* orchestrator.getThreadProjection(threadId);
                if (delivery === "fresh removal") {
                  assert.equal(opens, 2);
                  assert.equal(pending.freshContext, true);
                  assert.lengthOf(offers, 2);
                  assert.include(JSON.stringify(offers[1]?.message.content), "Message scheduled");
                  assert.lengthOf(
                    projection.runs.filter((r) => r.id === pending.id),
                    1,
                  );
                  return;
                }
                assert.equal(opens, 1);
                assert.lengthOf(offers, 1);
                const run = projection.runs.find((r) => r.id === pending.id)!;
                assert.equal(run.userMessageId, pending.userMessageId);
                if (delivery.startsWith("stop ") || delivery === "cancel after removal") {
                  if (delivery === "cancel after removal") {
                    assert.equal(run.waitsForBackgroundWork?.reason, "claude_replacement");
                    yield* orchestrator.dispatch({
                      type: "queued-run.cancel",
                      commandId: CommandId.make("cancel-refusal"),
                      threadId,
                      runId: run.id,
                    });
                  }
                  yield* sessions.set(original);
                  yield* orchestrator.resumeQueuedRuns;
                  yield* worker.drain();
                  const final = yield* orchestrator.getThreadProjection(threadId);
                  assert.equal(
                    final.runs.find((r) => r.id === pending.id)?.status,
                    delivery === "cancel after removal" ? "cancelled" : "interrupted",
                  );
                  assert.lengthOf(offers, 1);
                  return;
                }
                assert.equal(run.status, "queued");
                assert.equal(run.activeAttemptId, pending.activeAttemptId);
                assert.equal(
                  projection.attempts.find((a) => a.id === run.activeAttemptId)?.status,
                  "pending",
                );
                assert.equal(projection.nodes.find((n) => n.runId === run.id)?.status, "pending");
                assert.equal(
                  projection.turnItems.find(
                    (i) =>
                      i.runId === run.id &&
                      (i.type === "user_message" || i.type === "notification"),
                  )?.status,
                  "pending",
                );
                assert.equal(run.queuePosition, 1);
                assert.equal(run.waitsForBackgroundWork?.reason, "claude_replacement");
                assert.isFalse(projection.turnItems.some((item) => item.type === "error"));
                const provider = projection.providerThreads.find(
                  (t) => t.id === run.providerThreadId,
                )!;
                if (!earlyWake) assert.equal(provider.status, "idle");
                if (delivery === "cron removal")
                  assert.deepEqual(run.waitsForBackgroundWork?.work, [
                    "Scheduled job (13 0 * * *)",
                  ]);
                if (delivery === "settings removal")
                  assert.include(run.waitsForBackgroundWork?.work ?? [], "shell");
                if (delivery === "settings removal" || delivery === "cron removal") {
                  if (delivery === "settings removal") {
                    yield* sessions.set(session);
                    const retry = yield* watchRetry();
                    yield* config.updateSettings({ codexPaused: true });
                    yield* Fiber.join(retry);
                    yield* worker.drain();
                    assert.equal(
                      (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)?.status,
                      "queued",
                    );
                  }
                  for (let i = 0; i < 5; i++) yield* orchestrator.resumeQueuedRuns;
                  yield* worker.drain();
                  assert.lengthOf(offers, 1);
                  assert.equal(
                    (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)?.status,
                    "queued",
                  );
                  const retry = yield* watchRetry();
                  yield* sessions.set(original);
                  if (delivery === "settings removal")
                    yield* config.updateSettings({ codexPaused: false });
                  else yield* cron(false);
                  yield* Fiber.join(retry);
                  yield* worker.drain();
                  assert.lengthOf(offers, 2);
                  assert.equal(opens, 1);
                  yield* finish("released");
                  return;
                }
                if (
                  delivery === "wake first removal" ||
                  delivery === "direct wake removal" ||
                  delivery === "early wake removal" ||
                  delivery === "failed wake removal"
                ) {
                  if (delivery === "wake first removal") {
                    yield* orchestrator.dispatch({
                      type: "thread.account-choice.set",
                      commandId: CommandId.make("move-while-parked"),
                      threadId,
                      accountChoice: null,
                      accountMove: {
                        providerThreadId: provider.id,
                        nativeThreadId: sessionId,
                        movedAt: "2026-12-28T14:00:00.000Z",
                      },
                    });
                    yield* worker.drain();
                    assert.equal(
                      (yield* orchestrator.getThreadProjection(threadId)).runs.find(
                        (r) => r.id === run.id,
                      )?.waitsForBackgroundWork?.reason,
                      "claude_replacement",
                    );
                  }
                  yield* orchestrator.dispatch({
                    type: "message.dispatch",
                    threadId,
                    commandId: CommandId.make("later"),
                    messageId: MessageId.make("later"),
                    text: "After parked",
                    attachments: [],
                    dispatchMode: { type: "queue_after_active" },
                    createdBy: "agent",
                    creationSource: "mcp",
                  });
                  const later = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
                    (r) => r.userMessageId === "later",
                  )!;
                  assert.equal(later.status, "queued");
                  assert.isUndefined(later.waitsForBackgroundWork);
                  const wake = earlyWake ?? (yield* sendWake());
                  assert.equal(wake.providerThreadId, provider.id);
                  yield* Fiber.join(wake.started);
                  yield* worker.drain();
                  const waking = yield* orchestrator.getThreadProjection(threadId);
                  assert.equal(
                    waking.runs.find((r) => r.userMessageId === wake.messageId)?.status,
                    "running",
                  );
                  assert.equal(
                    waking.runs.find((r) => r.id === run.id)?.waitsForBackgroundWork?.reason,
                    "claude_replacement",
                  );
                  assert.lengthOf(offers, 1);
                  const targetRunId = waking.runs.find(
                    (r) => r.userMessageId === wake.messageId,
                  )!.id;
                  if (delivery === "direct wake removal") {
                    const messageId = MessageId.make("direct-steer");
                    yield* orchestrator.dispatch({
                      type: "message.dispatch",
                      commandId: CommandId.make("direct-steer"),
                      threadId,
                      messageId,
                      text: "Change direction now.",
                      attachments: [],
                      dispatchMode: { type: "steer_active", targetRunId },
                      createdBy: "user",
                      creationSource: "web",
                    });
                    const direct = (yield* orchestrator.getThreadProjection(
                      threadId,
                    )).messages.find((m) => m.id === messageId);
                    assert.isTrue(direct?.runId === targetRunId || direct?.atToolBoundary === true);
                    return;
                  }
                  if (delivery === "early wake removal") {
                    for (const caller of ["user", "agent"] as const) {
                      const rejection = yield* orchestrator
                        .dispatch({
                          type: "queued-message.promote-to-steer",
                          commandId: CommandId.make("skip-" + caller),
                          threadId,
                          queuedRunId: later.id,
                          targetRunId,
                          ...(caller === "agent" ? { requestedBy: caller } : { interrupt: true }),
                        })
                        .pipe(Effect.flip);
                      assert.equal(rejection._tag, "OrchestratorCommandRejectedError");
                      assert.include(String(rejection.cause), "waiting for Claude");
                    }
                    yield* worker.drain();
                    assert.lengthOf(offers, 1);
                  }
                  yield* sessions.set(original);
                  if (delivery === "failed wake removal") {
                    const failed = yield* watch(
                      (e) =>
                        e.type === "run.updated" &&
                        e.payload.userMessageId === wake.messageId &&
                        (e.payload.status === "failed" || e.payload.status === "completed"),
                    );
                    yield* Queue.offer(
                      sdkMessages,
                      frame({
                        ...result("wake-failure"),
                        is_error: true,
                        terminal_reason: "api_error",
                        api_error_status: 403,
                        result: "API Error: 403 Permission denied",
                      }),
                    );
                    yield* Fiber.join(failed);
                    yield* orchestrator.resumeQueuedRuns;
                    yield* worker.drain();
                    const final = yield* orchestrator.getThreadProjection(threadId);
                    assert.equal(
                      final.runs.find((r) => r.userMessageId === wake.messageId)?.status,
                      "failed",
                    );
                    assert.equal(final.runs.find((r) => r.id === run.id)?.queueHeld, true);
                    assert.lengthOf(offers, 1);
                    return;
                  }
                  const resumed = yield* watchRetry();
                  yield* finish("wake-done");
                  yield* Fiber.join(resumed);
                  yield* worker.drain();
                  assert.lengthOf(offers, 2);
                  assert.include(JSON.stringify(offers[1]?.message.content), "Message ordinary");
                  const next = yield* watch(
                    (e) =>
                      e.type === "run.updated" &&
                      e.payload.id === later.id &&
                      e.payload.status === "starting",
                  );
                  yield* finish("resumed");
                  yield* Fiber.join(next);
                  yield* worker.drain();
                  assert.lengthOf(offers, 3);
                  assert.include(JSON.stringify(offers[2]?.message.content), "After parked");
                  yield* finish("later-done");
                  return;
                }
                assert.include(
                  provider.pendingBackgroundTasks?.map((t) => t.taskId) ?? [],
                  "during",
                );
                if (delivery === "wake after removal") {
                  // The old turn still receives completions after the rejected start unsubscribes.
                  yield* Queue.offer(
                    sdkMessages,
                    frame({
                      type: "system",
                      subtype: "task_notification",
                      task_id: "shell",
                      tool_use_id: "bash-shell",
                      status: "completed",
                      output_file: "/tmp/shell.output",
                      summary: "done",
                      uuid: "task-finished",
                      session_id: sessionId,
                    }),
                  );
                }
                // The next frame proves the completion was consumed. Owed wakes stay on the roster.
                const after = yield* watchTask("after");
                yield* addTask("after");
                yield* Fiber.join(after);
                if (delivery === "wake after removal") {
                  const manager = yield* ProviderSessionManager.ProviderSessionManagerV2;
                  const live = Option.getOrThrow(yield* manager.get(provider.providerSessionId!));
                  assert.isTrue(yield* live.owesAnyBackgroundWake!);
                  return;
                }
                if (id === "agent") {
                  const reporter = yield* orchestrator.getThreadProjection(reporterId);
                  assert.isFalse(
                    reporter.turnItems.some(
                      (item) =>
                        item.type === "system_notice" && item.title === "Report delivery issue",
                    ),
                  );
                  assert.lengthOf(projection.contextHandoffs, 1);
                  assert.isUndefined(projection.contextHandoffs[0]?.delivery);
                  const report = projection.runs.find((r) => r.userMessageId === "report");
                  assert.equal(report?.status, "queued");
                  assert.equal(report?.queuePosition, 2);
                }
                if (id === "scheduled") {
                  yield* (yield* ProviderSessionManager.ProviderSessionManagerV2).close(
                    provider.providerSessionId!,
                  );
                  yield* (yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService).recover;
                  yield* orchestrator.resumeQueuedRuns;
                } else {
                  yield* sessions.set(original);
                  yield* orchestrator.dispatch({
                    type: "queued-run.start",
                    commandId: CommandId.make("retry"),
                    threadId,
                    runId: run.id,
                  });
                }
                yield* worker.drain();
                assert.lengthOf(offers, 2);
                assert.equal(opens, id === "scheduled" ? 2 : 1);
                assert.include(JSON.stringify(offers[1]?.message.content), "Message " + id);
                yield* finish("retry-result");
                const completed = yield* orchestrator.getThreadProjection(threadId);
                assert.equal(completed.runs.find((r) => r.id === run.id)?.status, "completed");
                assert.lengthOf(
                  completed.messages.filter((m) => m.id === pending.userMessageId),
                  1,
                );
                if (id === "scheduled") {
                  yield* orchestrator.resumeQueuedRuns;
                  yield* worker.drain();
                  assert.lengthOf(offers, 2);
                }
                if (id === "agent") {
                  yield* orchestrator.resumeQueuedRuns;
                  yield* worker.drain();
                  assert.lengthOf(offers, 3);
                  yield* finish("report-result");
                  const texts = JSON.stringify(offers.map((o) => o.message.content));
                  assert.lengthOf(texts.match(/HANDOFF_UNIQUE/g) ?? [], 1, texts);
                  assert.lengthOf(texts.match(/REPORT_UNIQUE/g) ?? [], 1, texts);
                }
                return;
              }
              yield* worker.drain();
              assert.include(JSON.stringify(offers.at(-1)?.message.content), "Message " + id);
              yield* finish(id + "-result");
            }
            const projection = yield* orchestrator.getThreadProjection(threadId);
            assert.deepEqual(
              projection.runs.map((run) => run.status),
              Array(4).fill("completed"),
            );
            assert.lengthOf(offers, 4);
            assert.equal(opens, 1);
            return;
          }
          const pending = yield* watch(
            (event) =>
              event.type === "turn-item.updated" &&
              event.payload.nativeItemRef?.nativeId === "status-4",
          );
          yield* Queue.offer(sdkMessages, batch);
          yield* Fiber.join(pending);
          const before = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(before.turnItems.filter((item) => item.status === "running").length, 5);
          const parent = before.runs[0]!;
          if (parent.rootNodeId === null) return yield* Effect.die("parent has no root node");
          const messageId = MessageId.make("automatic-notice");
          if (delivery === "child completion") {
            const taskId = NodeId.make("completed-child");
            const now = yield* DateTime.now;
            const sink = yield* EventSink.EventSinkV2;
            yield* sink.write({
              events: [
                {
                  id: EventId.make("cohort"),
                  type: "run.updated",
                  threadId,
                  runId: parent.id,
                  occurredAt: now,
                  payload: {
                    ...parent,
                    delegatedCompletion: {
                      disposition: "open",
                      nextGeneration: 2,
                      delivery: { generation: 1, messageId, taskIds: [taskId] },
                    },
                  },
                },
                {
                  id: EventId.make("child"),
                  type: "subagent.updated",
                  threadId,
                  runId: parent.id,
                  nodeId: taskId,
                  occurredAt: now,
                  payload: {
                    id: taskId,
                    threadId,
                    runId: parent.id,
                    parentNodeId: parent.rootNodeId,
                    origin: "app_owned",
                    createdBy: "agent",
                    driver: ClaudeAdapter.CLAUDE_PROVIDER,
                    providerInstanceId: modelSelection.instanceId,
                    providerThreadId: null,
                    childThreadId: null,
                    nativeTaskRef: null,
                    prompt: "Background work",
                    title: "Child",
                    model: null,
                    completionWake: "always",
                    completionDelivery: { state: "claimed", observedByRunId: null },
                    status: "completed",
                    result: "done",
                    startedAt: now,
                    completedAt: now,
                    updatedAt: now,
                  },
                },
              ],
            });
            const command = {
              type: "message.dispatch" as const,
              commandId: CommandId.make("completion"),
              threadId,
              messageId,
              text: "Child completed",
              attachments: [],
              dispatchMode: { type: "queue_after_active" as const },
              createdBy: "agent" as const,
              creationSource: "server" as const,
              delegatedCompletion: { parentRunId: parent.id, generation: 1, taskIds: [taskId] },
            };
            yield* orchestrator.dispatch(command);
            yield* orchestrator.dispatch(command);
            yield* orchestrator.recoverDelegatedTasks;
          } else if (delivery === "scheduled message") {
            const threads = yield* ThreadManagementService.ThreadManagementService;
            yield* threads.sendToThread({
              projectId,
              commandId: CommandId.make("scheduled-run"),
              threadId,
              messageId,
              scheduledTaskId: ScheduledTaskId.make("scheduled-task:status-check"),
              text: "Check the four tasks.",
              attachments: [],
              // A scheduled task set to automatic delivery sends this way.
              mode: "auto",
              createdBy: "user",
              creationSource: "web",
            });
          } else if (delivery === "user steering") {
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("steer"),
              threadId,
              messageId,
              text: "Change direction now.",
              attachments: [],
              dispatchMode: { type: "steer_active", targetRunId: parent.id },
              createdBy: "user",
              creationSource: "web",
            });
          } else {
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("queue"),
              threadId,
              messageId,
              text: "Change direction now.",
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "user",
              creationSource: "web",
            });
            const queuedRun = (yield* orchestrator.getThreadProjection(threadId)).runs[1]!;
            yield* orchestrator.dispatch({
              type: "queued-message.promote-to-steer",
              commandId: CommandId.make("promote"),
              threadId,
              queuedRunId: queuedRun.id,
              targetRunId: parent.id,
            });
            const promoted = yield* orchestrator.getThreadProjection(threadId);
            assert.equal(promoted.runs.find((run) => run.id === queuedRun.id)?.status, "queued");
            assert.equal(
              promoted.messages.find((message) => message.id === messageId)?.runId,
              queuedRun.id,
            );
          }
          yield* worker.drain();
          assert.equal(batchAbort.signal.aborted, false);
          assert.equal(offers.length, 1);
          const finished = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === parent.id &&
              event.payload.status === "completed",
          );
          yield* Queue.offer(sdkMessages, toolResult("build", false));
          for (const id of statusIds)
            yield* Queue.offer(sdkMessages, toolResult(id, batchAbort.signal.aborted));
          yield* Queue.offer(sdkMessages, result("completed"));
          yield* Fiber.join(finished);
          yield* worker.drain();
          yield* orchestrator.resumeQueuedRuns;
          yield* worker.drain();
          const queued = (yield* orchestrator.getThreadProjection(threadId)).runs[1]!;
          const noticeFinished = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === queued.id &&
              event.payload.status === "completed",
          );
          const delivered =
            delivery === "child completion"
              ? yield* watch(
                  (event) =>
                    event.type === "subagent.updated" &&
                    event.payload.completionDelivery?.state === "delivered",
                )
              : null;
          yield* Queue.offer(sdkMessages, result("notice-completed"));
          yield* Fiber.join(noticeFinished);
          yield* worker.drain();
          if (delivered !== null) yield* Fiber.join(delivered);
          const after = yield* orchestrator.getThreadProjection(threadId);
          const reads = after.turnItems.filter((item) =>
            statusIds.includes(item.nativeItemRef?.nativeId ?? ""),
          );
          assert.equal(reads.length, 4);
          for (const read of reads) {
            assert.equal(read.status, "completed");
            assert.equal(read.toolNonExecutionKind, undefined);
            assert.equal(read.type === "dynamic_tool" && read.output === refusal, false);
          }
          assert.equal(offers.length, 2);
          assert.equal(offers.filter((offer) => offer.priority === "now").length, 0);
          assert.equal(after.runs.length, 2);
          if (delivery === "child completion") {
            assert.equal(after.messages.filter((message) => message.id === messageId).length, 1);
            assert.equal(after.subagents[0]?.completionDelivery?.state, "delivered");
          } else if (delivery === "scheduled message") {
            assert.equal(
              after.messages.filter((message) => message.scheduledTaskId !== undefined).length,
              1,
            );
          } else {
            const notice = after.messages.filter((message) => message.id === messageId);
            assert.lengthOf(notice, 1);
            assert.notEqual(notice[0]?.runId, parent.id);
            assert.equal(notice[0]?.createdBy, "user");
            assert.equal(notice[0]?.creationSource, "web");
          }
          yield* orchestrator.recoverDelegatedTasks;
          yield* orchestrator.resumeQueuedRuns;
          yield* worker.drain();
          assert.equal(offers.length, 2);
        }).pipe(
          Effect.provide(
            ProviderReplayHarness.layerWithRegistry(
              { name: "claude-automatic-delivery" },
              ProviderAdapterRegistry.layerSingle(adapter),
              {
                runEffectWorker: false,
                settingsLayer,
              },
            ).pipe(Layer.provideMerge(settingsLayer)),
          ),
        );
      }).pipe(
        Effect.provide(
          Layer.mergeAll(IdAllocator.layer, McpProviderSessions.layer).pipe(
            Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          ),
        ),
      ),
    ),
);

// A steer Claude dropped unread runs next, between the messages sent before and after it, even in
// one millisecond and on another model; one whose fate is unknown ends with a notice. Claude steers
// wait for a tool boundary in this fork, so the steer here is a person's Send now, read at once.
it.effect.each([
  "Claude cancels it twice",
  "a self-switch follows the turn",
  "background work prevents a self-switch",
  "the Claude process exits",
  "the server restarts",
  "the retry input carrying it is still queued when another result ends the turn",
  "Claude cancels it and the user stops",
  "Claude cancels it while the thread is archived",
] as const)("handles an unread steer when %s", (outcome) =>
  Effect.gen(function* () {
    const blocked = outcome === "background work prevents a self-switch";
    const switching = blocked || outcome === "a self-switch follows the turn";
    const target = { ...modelSelection, instanceId: ProviderInstanceId.make("claude-other") };
    const cwd = yield* checkpointWorkspace("claude-unread-steer");
    const sdkMessages = yield* Queue.unbounded<SDKMessage, Cause.Done>();
    const offers: SDKUserMessage[] = [];
    const retryCase =
      outcome === "the retry input carrying it is still queued when another result ends the turn";
    const retryOffer = yield* Deferred.make<{
      message: SDKUserMessage;
      handoff: NonNullable<Parameters<ClaudeAdapter.ClaudeAgentSdkQuerySession["offer"]>[2]>;
      isOpen: () => boolean;
    }>();
    const written: SDKUserMessage[] = [];
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const home = yield* fs.makeTempDirectoryScoped();
    const adapter = yield* ClaudeAdapter.makeClaudeAdapter({
      instanceId: modelSelection.instanceId,
      settings,
      environment: { CLAUDE_CONFIG_DIR: home },
      attachmentsDir: cwd,
      fileSystem: yield* FileSystem.FileSystem,
      path: yield* Path.Path,
      random: yield* SecureRandom.SecureRandom,
      idAllocator: yield* IdAllocator.IdAllocatorV2,
      queryRunner: {
        allocateSessionId: Effect.succeed(sessionId),
        open: () =>
          Effect.sync(() => {
            let open = true;
            return {
              messages: Stream.fromQueue(sdkMessages),
              offer: (message, onQueued, handoff) =>
                Effect.gen(function* () {
                  offers.push(message);
                  onQueued?.();
                  if (retryCase && offers.length === 2 && handoff !== undefined) {
                    yield* Deferred.succeed(retryOffer, { message, handoff, isOpen: () => open });
                    return;
                  }
                  if (!retryCase || offers.length === 1) written.push(message);
                }),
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
              interrupt: Queue.shutdown(sdkMessages),
              close: Effect.sync(() => {
                open = false;
              }),
            };
          }),
        forkSession: () => Effect.die("unused"),
        subagentLaunchToolUseId: () => Effect.succeed(null),
        subagentModel: () => Effect.succeed(null),
        assertComplete: Effect.void,
      },
    });
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const threadId = ThreadId.make("thread:unread-steer");
      const steerId = MessageId.make("steer");
      const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
        orchestrator.streamDomainEvents.pipe(
          Stream.filter(predicate),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
      const settled = (runId: RunId) =>
        watch(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === runId &&
            event.payload.status === "completed",
        );
      const pending = () =>
        watch(
          (event) =>
            event.type === "turn-item.updated" &&
            event.payload.type === "user_message" &&
            event.payload.messageId === steerId &&
            event.payload.status === "pending",
        );
      const answer = (offer: SDKUserMessage) =>
        Queue.offer(
          sdkMessages,
          frame({
            ...(result(`result-${offer.uuid}`, false) as object),
            user_message_uuid: offer.uuid,
          }),
        );
      const cancel = (offer: SDKUserMessage) =>
        Queue.offer(
          sdkMessages,
          frame({
            type: "command_lifecycle",
            command_uuid: offer.uuid,
            state: "cancelled",
            uuid: `cancelled-${offer.uuid}`,
            session_id: sessionId,
          }),
        );
      const offeredText = (offer: SDKUserMessage | undefined) =>
        JSON.stringify(offer?.message.content ?? null);
      const queued = Effect.map(orchestrator.getThreadProjection(threadId), (projection) =>
        projection.runs
          .filter((run) => run.status === "queued")
          .toSorted(
            (left, right) =>
              (left.queuePosition ?? left.ordinal) - (right.queuePosition ?? right.ordinal),
          ),
      );
      const expectUnconfirmed = () =>
        Effect.gen(function* () {
          const { turnItems } = yield* orchestrator.getThreadProjection(threadId);
          assert.equal(
            turnItems.find((item) => item.type === "user_message" && item.messageId === steerId)
              ?.status,
            "cancelled",
          );
          assert.isTrue(
            turnItems.some(
              (item) =>
                item.type === "system_notice" &&
                item.title === "Steer delivery not confirmed" &&
                item.message.includes("Message steer"),
            ),
          );
        });
      const queuedOrder = Effect.map(queued, (runs) =>
        runs.map((run) => [run.userMessageId, run.queueHeld === true]),
      );
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create"),
        threadId,
        projectId: ProjectId.make("project:unread-steer"),
        title: "Unread steer",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: cwd,
        createdBy: "user",
        creationSource: "web",
      });
      const running = yield* watch(
        (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
      );
      const send = (
        id: string,
        dispatchMode:
          | { readonly type: "start_immediately" | "queue_after_active" }
          | { readonly type: "steer_active"; readonly targetRunId: RunId },
        model?: string,
      ) =>
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(id),
          threadId,
          messageId: MessageId.make(id),
          text: `Message ${id}`,
          attachments: [],
          ...(model === undefined ? {} : { modelSelection: { ...modelSelection, model } }),
          dispatchMode,
          createdBy: "user",
          creationSource: "web",
        });
      yield* send("first", { type: "start_immediately" });
      yield* worker.drain();
      yield* Fiber.join(running);
      const parent = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
      if (retryCase) {
        const retryScheduled = yield* watch(
          (event) =>
            event.type === "turn-item.updated" &&
            event.payload.type === "error" &&
            event.payload.runId === parent.id &&
            event.payload.retry?.retryDelayMs != null,
        );
        yield* Queue.offer(
          sdkMessages,
          frame({
            ...result("overloaded"),
            is_error: true,
            terminal_reason: "api_error",
            api_error_status: 529,
            result: "API Error: Repeated 529 Overloaded errors",
          }),
        );
        yield* Fiber.join(retryScheduled);
        const unread = yield* pending();
        yield* send("steer", { type: "queue_after_active" });
        const queuedSteer = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.userMessageId === steerId,
        )!;
        yield* orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make("send-now"),
          threadId,
          queuedRunId: queuedSteer.id,
          targetRunId: parent.id,
          interrupt: true,
        });
        yield* worker.drain();
        yield* Fiber.join(unread);
        assert.lengthOf(offers, 1);
        yield* TestClock.adjust("1 minute");
        const original = yield* Deferred.await(retryOffer);
        assert.include(offeredText(original.message), "Message steer");
        const completed = yield* settled(parent.id);
        // A result from the live process arrives while the retry's input is still waiting to be pulled.
        yield* Queue.offer(sdkMessages, result("prior-native-result"));
        yield* Fiber.join(completed);
        yield* worker.drain();
        // Dispatch checks for unread steers under the same thread lock as the run-end reaction.
        yield* send("after-race", { type: "queue_after_active" });
        yield* worker.drain();
        // Claude never confirmed it, so the notice replaces any second copy; then let the
        // original input be written, followed by any later offers in their order.
        if (original.isOpen() && original.handoff.isCurrent()) {
          original.handoff.onPulled();
          written.push(original.message);
          original.handoff.onConsumed();
        }
        written.push(...offers.slice(2));
        assert.isAtMost(
          written.filter((message) => offeredText(message).includes("Message steer")).length,
          1,
        );
        yield* expectUnconfirmed();
        return;
      }
      yield* send("before", { type: "queue_after_active" });
      const unread = yield* pending();
      yield* send("steer", { type: "queue_after_active" });
      const sendNow = (queuedRunId: RunId, targetRunId: RunId, id: string) =>
        orchestrator.dispatch({
          type: "queued-message.promote-to-steer",
          commandId: CommandId.make(id),
          threadId,
          queuedRunId,
          targetRunId,
          interrupt: true,
        });
      const steerRun = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
        (run) => run.userMessageId === steerId,
      )!;
      yield* sendNow(steerRun.id, parent.id, "send-now");
      yield* worker.drain();
      yield* Fiber.join(unread);
      yield* send("after", { type: "queue_after_active" }, "claude-opus-4-1");
      assert.deepEqual(
        offers.map((offer) => offer.priority),
        [undefined, "now"],
      );

      if (switching) {
        const commandId = CommandId.make("self-switch");
        yield* orchestrator
          .dispatch({
            type: "provider.switch",
            commandId,
            threadId,
            modelSelection: target,
          })
          .pipe(Effect.provideService(selfSelection, { threadId, commandId }));
        const ended = yield* settled(parent.id);
        const nextStarting = yield* watch(
          (event) =>
            event.type === "run.updated" &&
            event.payload.userMessageId === MessageId.make("before") &&
            event.payload.status === "starting",
        );
        yield* answer(offers[0]!);
        yield* cancel(offers[1]!);
        yield* Fiber.join(ended);
        yield* worker.drain();
        yield* Fiber.join(nextStarting);
        const after = yield* orchestrator.getThreadProjection(threadId);
        const expected = blocked ? modelSelection : target;
        assert.deepEqual(after.thread.modelSelection, expected);
        assert.isUndefined(after.thread.pendingModelSelection);
        assert.lengthOf(
          after.turnItems.filter(
            (item) => item.type === "system_notice" && item.title === "Provider switch cancelled",
          ),
          blocked ? 1 : 0,
        );
        const behind = yield* queued;
        assert.deepEqual(
          behind.map((run) => run.userMessageId),
          [steerId, MessageId.make("after")],
        );
        assert.deepEqual(behind[0]?.modelSelection, expected);
        assert.equal(behind[1]?.modelSelection.model, "claude-opus-4-1");
        return;
      }

      if (outcome === "Claude cancels it twice") {
        const ended = yield* settled(parent.id);
        const nextRunning = yield* watch(
          (event) =>
            event.type === "provider-turn.updated" &&
            event.payload.status === "running" &&
            event.payload.runAttemptId !== parent.activeAttemptId,
        );
        const nextStarting = yield* watch(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id !== parent.id &&
            event.payload.status === "starting",
        );
        yield* answer(offers[0]!);
        yield* cancel(offers[1]!);
        yield* Fiber.join(ended);
        yield* worker.drain();
        yield* Fiber.join(nextStarting);
        yield* worker.drain();
        yield* Fiber.join(nextRunning);
        // The older message runs first; the steer waits right behind it on its own model.
        const behind = yield* queued;
        assert.deepEqual(
          behind.map((run) => run.userMessageId),
          [steerId, MessageId.make("after")],
        );
        assert.deepEqual(behind[0]?.modelSelection, modelSelection);
        assert.include(offeredText(offers[2]), "Message before");
        // Promoted into that run, Claude drops it again; it is queued again, then reaches Claude.
        const before = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
          (run) => run.userMessageId === MessageId.make("before"),
        )!;
        yield* sendNow(behind[0]!.id, before.id, "promote");
        yield* worker.drain();
        assert.equal(offers[3]?.priority, "now");
        const beforeEnded = yield* settled(before.id);
        const steerStarting = yield* watch(
          (event) =>
            event.type === "run.updated" &&
            event.payload.userMessageId === steerId &&
            event.payload.status === "starting",
        );
        yield* answer(offers[2]!);
        yield* cancel(offers[3]!);
        yield* Fiber.join(beforeEnded);
        yield* worker.drain();
        yield* Fiber.join(steerStarting);
        yield* worker.drain();
        assert.deepEqual(yield* queuedOrder, [[MessageId.make("after"), false]]);
        assert.equal(offers.length, 5);
        assert.equal(offers[4]?.priority, undefined);
        assert.include(offeredText(offers[4]), "Message steer");
        return;
      }

      if (outcome === "the Claude process exits") {
        // The run-end reaction places the failure hold after the run fails.
        const held = yield* watch(
          (event) =>
            event.type === "run.updated" &&
            event.payload.userMessageId === MessageId.make("after") &&
            event.payload.queueHeld === true,
        );
        yield* Queue.end(sdkMessages);
        yield* Fiber.join(held);
        yield* worker.drain();
        // Claude may have read it before it exited, so it is not sent again.
        yield* expectUnconfirmed();
        // The provider failure holds the queue until someone resumes it.
        assert.deepEqual(yield* queuedOrder, [
          [MessageId.make("before"), true],
          [MessageId.make("after"), true],
        ]);
        assert.equal(offers.length, 2);
        return;
      }

      // The archived thread turns the first requeue into a no-op; a later one must still run.
      if (outcome === "Claude cancels it while the thread is archived") {
        const archive = (type: "thread.archive" | "thread.unarchive") =>
          orchestrator.dispatch({ type, commandId: CommandId.make(type), threadId });
        // The fake SDK does not persist the conversation that unarchive resumes.
        const project = path.join(home, "projects", "test");
        yield* fs.makeDirectory(project, { recursive: true });
        yield* fs.writeFileString(path.join(project, `${sessionId}.jsonl`), '{"type":"user"}\n');
        yield* archive("thread.archive");
        const ended = yield* settled(parent.id);
        yield* answer(offers[0]!);
        yield* cancel(offers[1]!);
        yield* Fiber.join(ended);
        yield* worker.drain();
        assert.equal(offers.length, 2);
        yield* archive("thread.unarchive");
        yield* TestClock.adjust("1 second");
        yield* send("later", { type: "queue_after_active" });
        yield* worker.drain();
        assert.equal(offers.length, 3);
        assert.include(offeredText(offers[2]), "Message steer");
        return;
      }

      if (outcome === "Claude cancels it and the user stops") {
        // Frames are handled in order, so the reply after the cancel shows Claude dropped it first.
        const replied = yield* watch(
          (event) => event.type === "message.updated" && event.payload.text === "Still working.",
        );
        yield* cancel(offers[1]!);
        yield* Queue.offer(
          sdkMessages,
          frame({
            type: "assistant",
            uuid: "after-cancel",
            session_id: sessionId,
            parent_tool_use_id: null,
            message: {
              id: "after-cancel",
              role: "assistant",
              type: "message",
              model: modelSelection.model,
              content: [{ type: "text", text: "Still working." }],
              stop_reason: null,
              stop_sequence: null,
              usage: { input_tokens: 1, output_tokens: 1 },
            },
          }),
        );
        yield* Fiber.join(replied);
        const dropped = yield* watch(
          (event) =>
            event.type === "turn-item.updated" &&
            event.payload.type === "user_message" &&
            event.payload.messageId === steerId &&
            event.payload.status === "cancelled",
        );
        yield* orchestrator.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("stop"),
          threadId,
          runId: parent.id,
          holdQueue: true,
        });
        yield* worker.drain();
        yield* Fiber.join(dropped);
        const after = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(
          after.turnItems.find((item) => item.type === "user_message" && item.messageId === steerId)
            ?.status,
          "cancelled",
        );
        // The adapter no longer held the steer, so the orchestrator posts the notice.
        assert.deepEqual(
          after.turnItems.flatMap((item) =>
            item.type === "system_notice" && item.message.includes("Message steer")
              ? [item.message.startsWith("The agent did not confirm")]
              : [],
          ),
          [true],
        );
        assert.deepEqual(yield* queuedOrder, [
          [MessageId.make("before"), true],
          [MessageId.make("after"), true],
        ]);
        return;
      }

      // Recovery cancels the run, holds the queue and leaves the unread steer pending; startup
      // ends it with a notice before the queue resumes.
      const projection = yield* orchestrator.getThreadProjection(threadId);
      const now = yield* DateTime.now;
      yield* (yield* EventSink.EventSinkV2).write({
        commandId: CommandId.make("command:runtime-reconcile:startup:unread-steer"),
        events: projection.runs.map((run, index) => ({
          id: EventId.make(`recovered-run-${index}`),
          type: "run.updated" as const,
          threadId,
          runId: run.id,
          occurredAt: now,
          payload:
            run.id === parent.id
              ? { ...run, status: "cancelled" as const, completedAt: now }
              : { ...run, queueHeld: true },
        })),
      });
      yield* orchestrator.recoverUnreadSteers;
      yield* worker.drain();
      yield* expectUnconfirmed();
      assert.deepEqual(yield* queuedOrder, [
        [MessageId.make("before"), true],
        [MessageId.make("after"), true],
      ]);
      assert.equal(offers.length, 2);
    }).pipe(
      Effect.provide(
        ProviderReplayHarness.layerWithRegistry(
          { name: "claude-unread-steer" },
          switching
            ? ProviderAdapterRegistry.layerFromAdapters([
                blocked
                  ? {
                      ...adapter,
                      openSession: (input) =>
                        adapter.openSession(input).pipe(
                          Effect.map((session) => ({
                            ...session,
                            hasPendingBackgroundWork: Effect.succeed(true),
                            hasPendingBackgroundWorkForThread: () => Effect.succeed(true),
                          })),
                        ),
                    }
                  : adapter,
                { ...adapter, instanceId: target.instanceId },
              ])
            : ProviderAdapterRegistry.layerSingle(adapter),
          { runEffectWorker: false },
        ),
      ),
    );
  }).pipe(
    Effect.provide(
      Layer.mergeAll(IdAllocator.layer, McpProviderSessions.layer).pipe(
        Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
      ),
    ),
  ),
);
