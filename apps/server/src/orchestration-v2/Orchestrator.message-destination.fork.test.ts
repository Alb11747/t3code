import { expect, it } from "@effect/vitest";
import {
  CommandId,
  ChatAttachmentId,
  EventId,
  MessageId,
  NodeId,
  type OrchestrationV2ProviderThread,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapterSupport.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import { queuedAgentReportBatch } from "./QueuedRunOrder.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";

const driver = ProviderDriverKind.make("claudeAgent");
const firstInstanceId = ProviderInstanceId.make("claude_first");
const targetInstanceId = ProviderInstanceId.make("claude_target");
const threadId = ThreadId.make("thread:message-destination");
const modelSelection = { instanceId: targetInstanceId, model: "test" };

function providerThread(
  id: string,
  instanceId: ProviderInstanceId,
  usedTokens: number,
  lastRunOrdinal: number,
  updatedAt: DateTime.Utc,
  providerDriver = driver,
): OrchestrationV2ProviderThread {
  return {
    id: ProviderThreadId.make(id),
    driver: providerDriver,
    providerInstanceId: instanceId,
    providerSessionId: null,
    appThreadId: threadId,
    ownerNodeId: null,
    nativeThreadRef: { driver: providerDriver, nativeId: id, strength: "strong" },
    nativeConversationHeadRef: null,
    status: "idle",
    firstRunOrdinal: 1,
    lastRunOrdinal,
    handoffIds: [],
    forkedFrom: null,
    contextUsage: { usedTokens },
    createdAt: DateTime.makeUnsafe(0),
    updatedAt,
  };
}

function layerTest(
  compatibleAccounts: boolean,
  providerDriver = driver,
  settings: { readonly idleCompaction?: "off" } = {},
) {
  const capabilities =
    providerDriver === "codex" ? CodexProviderCapabilities : ClaudeProviderCapabilities;
  const adapters = [firstInstanceId, targetInstanceId].map(
    (instanceId): ProviderAdapter.ProviderAdapter["Service"] => ({
      instanceId,
      driver: providerDriver,
      getCapabilities: () => Effect.succeed(capabilities),
      planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
      openSession: () => Effect.die("Destination resolution must not open provider sessions"),
    }),
  );
  const registry = Layer.succeed(
    ProviderAdapterRegistry.ProviderAdapterRegistryV2,
    ProviderAdapterRegistry.ProviderAdapterRegistryV2.of({
      get: (instanceId) => {
        const adapter = adapters.find((candidate) => candidate.instanceId === instanceId);
        return adapter === undefined
          ? Effect.fail(
              new ProviderAdapterRegistry.ProviderAdapterRegistryLookupError({ instanceId }),
            )
          : Effect.succeed(adapter);
      },
      list: () => Effect.succeed([firstInstanceId, targetInstanceId]),
      getMetadata: (instanceId) =>
        Effect.succeed({
          driver: providerDriver,
          continuationKey: compatibleAccounts ? "claude:shared-history" : `claude:${instanceId}`,
          enabled: true,
          capabilities,
        }),
    }),
  );
  const database = SqlitePersistence.layerMemory;
  return ThreadManagement.layer.pipe(
    Layer.provideMerge(
      ProviderReplayHarness.layerWithRegistry({ name: "message-destination" }, registry, {
        databaseLayer: database,
        runEffectWorker: false,
        ...(settings.idleCompaction === undefined
          ? {}
          : { settingsLayer: ServerSettings.layerTest(settings).pipe(Layer.orDie) }),
      }),
    ),
    Layer.provide(
      ServerSettings.layerTest({
        ...settings,
        providerInstances: {
          [firstInstanceId]: { driver: providerDriver, enabled: true },
          [targetInstanceId]: { driver: providerDriver, enabled: true },
        },
      }),
    ),
    Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(database))),
  );
}

const scenarios = [
  "compatible-account",
  "retained-order",
  "same-instance-active",
  "missing-session-binding",
  "mismatched-session-binding",
  "missing-active",
  "busy-queue",
  "cold queued root without a predecessor binding",
  "missing queued binding after confirmed compaction",
  "missing-queued-provider-thread",
  "busy-same-conversation",
  "busy-self-compact",
  "compact-backlog-refused",
  "compact-backlog-grew",
  "compact-backlog-provider-failed",
  "compact-backlog-usage-limit",
  "queued-context-policies",
  "warm",
  "small",
  "human",
  "reported-expiry",
  "warm-reported",
  "busy-preparing",
  "compact-attachment",
  "scheduled",
  "compact",
]
  .map((scenario) => ({ scenario, providerDriver: driver }))
  .concat(
    ["compact", "busy-self-compact"].map((scenario) => ({
      scenario,
      providerDriver: ProviderDriverKind.make("codex"),
    })),
  );

it.effect.each(scenarios)("resumes $providerDriver $scenario", ({ scenario, providerDriver }) =>
  Effect.gen(function* () {
    const missingSession = scenario === "missing-session-binding";
    const mismatchedSession = scenario === "mismatched-session-binding";
    const brokenSessionId = ProviderSessionId.make("session:broken-destination");
    const queuedContextPolicies = scenario === "queued-context-policies";
    const busySameConversation = scenario === "busy-same-conversation";
    const usageLimited = scenario === "compact-backlog-usage-limit";
    const providerFailed = usageLimited || scenario === "compact-backlog-provider-failed";
    const guardedCompact =
      providerFailed ||
      scenario === "compact-backlog-refused" ||
      scenario === "compact-backlog-grew";
    const coldQueuedRoot = scenario === "cold queued root without a predecessor binding";
    const missingBindingAfterCompact =
      scenario === "missing queued binding after confirmed compaction";
    const missingQueuedProviderThread = scenario === "missing-queued-provider-thread";
    const busyQueue =
      guardedCompact ||
      coldQueuedRoot ||
      scenario === "busy-queue" ||
      missingQueuedProviderThread ||
      busySameConversation ||
      scenario === "busy-self-compact" ||
      queuedContextPolicies;
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const messages = yield* ThreadManagement.ThreadManagementService;
    const sink = yield* EventSink.EventSinkV2;
    const projectId = ProjectId.make("project:message-destination");
    const epoch = DateTime.makeUnsafe(0);
    const first = providerThread(
      "native:first",
      firstInstanceId,
      busyQueue && !busySameConversation ? 1_000 : 500_000,
      20,
      epoch,
      providerDriver,
    );
    const retained = {
      ...providerThread(
        "native:retained",
        targetInstanceId,
        scenario === "small"
          ? 199_999
          : scenario === "busy-preparing" || queuedContextPolicies || guardedCompact
            ? 1_000
            : 500_000,
        20,
        epoch,
        providerDriver,
      ),
      ...(missingSession || mismatchedSession ? { providerSessionId: brokenSessionId } : {}),
    };
    const recent = providerThread(
      "native:recent",
      targetInstanceId,
      1_000,
      10,
      DateTime.makeUnsafe(69 * 60_000),
      providerDriver,
    );
    const active =
      scenario === "same-instance-active" || providerFailed || missingSession || mismatchedSession
        ? retained
        : first;
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create:message-destination"),
      threadId,
      projectId,
      title: "Message destination",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const { thread } = yield* orchestrator.getThreadRecords(threadId, []);
    yield* sink.write({
      events: [
        ...(mismatchedSession
          ? [
              {
                id: EventId.make("event:mismatched-session"),
                type: "provider-session.attached" as const,
                threadId,
                occurredAt: epoch,
                payload: {
                  id: brokenSessionId,
                  driver: providerDriver,
                  providerInstanceId: firstInstanceId,
                  status: "ready" as const,
                  cwd: "/workspace",
                  model: modelSelection.model,
                  capabilities: ClaudeProviderCapabilities,
                  createdAt: epoch,
                  updatedAt: epoch,
                  lastError: null,
                },
              },
            ]
          : []),
        ...[first, retained, recent].map((payload) => ({
          id: EventId.make(`event:${payload.id}`),
          type: "provider-thread.updated" as const,
          threadId,
          occurredAt: epoch,
          payload,
        })),
        {
          id: EventId.make("event:active-provider"),
          type: "thread.metadata-updated",
          threadId,
          occurredAt: epoch,
          payload: {
            ...thread,
            activeProviderThreadId: scenario === "missing-active" ? null : active.id,
          },
        },
      ],
    });
    if (busyQueue || scenario === "busy-preparing") {
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("send:busy-work"),
        threadId,
        messageId: MessageId.make("message:busy-work"),
        text: "Earlier work",
        attachments: [],
        modelSelection: providerFailed
          ? modelSelection
          : { instanceId: firstInstanceId, model: "test" },
        dispatchMode: { type: "defer_start" },
        createdBy: "user",
        creationSource: "web",
      });
      const current = yield* orchestrator.getThreadRecords(threadId, []);
      // busy-same-conversation queues onto the busy run's own conversation.
      yield* sink.write({
        events: busySameConversation
          ? []
          : [
              {
                id: EventId.make("event:select-queued-account"),
                type: "thread.provider-switched",
                threadId,
                occurredAt: epoch,
                payload: {
                  ...current.thread,
                  modelSelection,
                  providerInstanceId: targetInstanceId,
                },
              },
            ],
      });
    }
    if (scenario === "reported-expiry" || scenario === "warm-reported") {
      yield* sink.write({
        events: [
          {
            id: EventId.make("event:reported-cache-expiry"),
            type: "provider-turn.updated",
            threadId,
            occurredAt: epoch,
            payload: {
              id: ProviderTurnId.make("turn:cache-expiry"),
              providerThreadId: retained.id,
              nodeId: NodeId.make("node:cache-expiry"),
              runAttemptId: RunAttemptId.make("attempt:cache-expiry"),
              nativeTurnRef: null,
              ordinal: 1,
              status: "completed",
              startedAt: epoch,
              completedAt: epoch,
              tokenUsage: {
                usedTokens: 500_000,
                updatedAt: "1970-01-01T00:02:00.000Z",
                promptCacheTtlMs: 300_000,
                promptCacheExpiresAt: "1970-01-01T00:05:00.000Z",
              },
            },
          },
        ],
      });
    }
    yield* TestClock.adjust(
      scenario === "warm"
        ? "69 minutes"
        : scenario === "reported-expiry"
          ? "5 minutes"
          : scenario === "warm-reported"
            ? "4 minutes"
            : "70 minutes",
    );
    const input: ThreadManagement.ThreadManagementSendInput = {
      projectId,
      threadId,
      commandId: CommandId.make("send:message-destination"),
      messageId: MessageId.make("message:message-destination"),
      text: scenario === "compact-attachment" ? "/compact" : "Continue",
      attachments:
        scenario === "compact-attachment"
          ? [
              {
                type: "image",
                id: ChatAttachmentId.make("attachment_compact"),
                name: "frame.png",
                mimeType: "image/png",
                sizeBytes: 3,
              },
            ]
          : [],
      mode: busyQueue ? "queue" : "auto",
      createdBy: scenario === "human" ? "user" : "agent",
      creationSource: "mcp",
      ...(scenario === "scheduled"
        ? { scheduledTaskId: ScheduledTaskId.make("scheduled:control") }
        : {}),
    };
    if (missingSession || mismatchedSession) {
      const sent = yield* messages.sendToThread(input);
      expect(sent.delivery).toBe("started");
      expect(sent.run.providerThreadId).toBe(retained.id);
      const { providerThreads } = yield* orchestrator.getThreadRecords(threadId, [
        "providerThreads",
      ]);
      expect(providerThreads.find((row) => row.id === retained.id)?.providerSessionId).not.toBe(
        brokenSessionId,
      );
      return;
    }
    if (scenario === "compact" || missingBindingAfterCompact) {
      const fyi = yield* messages.sendToThread({
        ...input,
        commandId: CommandId.make("send:passive-inbox"),
        messageId: MessageId.make("message:passive-inbox"),
        inboxOnly: true,
      });
      expect(fyi.run.status).toBe("queued");
      const sent = yield* messages.sendToThread({ ...input, contextPolicy: "compact" });
      expect(sent.delivery).toBe("queued");
      expect(sent.run.afterCompactionMessageId).toBe(MessageId.make(`${input.messageId}:compact`));
      const replay = yield* messages.sendToThread({ ...input, contextPolicy: "compact" });
      expect(replay.run.id).toBe(sent.run.id);
      const stored = yield* orchestrator.getThreadRecords(threadId, ["messages"]);
      expect(stored.messages.filter((message) => message.text === "/compact")).toHaveLength(1);
      expect(stored.messages.filter((message) => message.id === input.messageId)).toHaveLength(1);
      if (!missingBindingAfterCompact) return;
      const { thread, runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
      const compact = runs.find((run) => run.userMessageId === sent.run.afterCompactionMessageId)!;
      expect(compact.providerThreadId).toBe(retained.id);
      const now = yield* DateTime.now;
      yield* sink.write({
        events: [
          {
            id: EventId.make("event:completed-compact"),
            type: "run.updated",
            threadId,
            runId: compact.id,
            occurredAt: now,
            payload: { ...compact, status: "completed", completedAt: now },
          },
          {
            id: EventId.make("event:compact-success"),
            type: "turn-item.updated",
            threadId,
            runId: compact.id,
            occurredAt: now,
            payload: {
              id: TurnItemId.make("item:compact-success"),
              type: "compaction",
              driver: providerDriver,
              threadId,
              runId: compact.id,
              nodeId: compact.rootNodeId,
              providerThreadId: compact.providerThreadId,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 50,
              status: "completed",
              title: null,
              startedAt: now,
              completedAt: now,
              updatedAt: now,
            },
          },
          {
            id: EventId.make("event:lost-queued-destination"),
            type: "run.updated",
            threadId,
            runId: sent.run.id,
            occurredAt: now,
            payload: {
              ...sent.run,
              providerThreadId: ProviderThreadId.make("native:missing-queued"),
            },
          },
          {
            id: EventId.make("event:valid-uncompacted-destination"),
            type: "thread.metadata-updated",
            threadId,
            occurredAt: now,
            payload: {
              ...thread,
              activeProviderThreadId: recent.id,
              modelSelection,
              providerInstanceId: targetInstanceId,
            },
          },
        ],
      });
      yield* orchestrator.resumeQueuedRuns;
      const resumed = (yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs.find(
        (run) => run.id === sent.run.id,
      );
      expect(resumed).toMatchObject({ status: "starting", providerThreadId: retained.id });

      return;
    }
    if (coldQueuedRoot) {
      const { thread, runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
      const busy = runs.find((run) => run.userMessageId === "message:busy-work")!;
      const missing = ProviderThreadId.make("native:missing-busy");
      yield* sink.write({
        events: [
          {
            id: EventId.make("event:missing-busy-thread"),
            type: "run.updated",
            threadId,
            runId: busy.id,
            occurredAt: epoch,
            payload: { ...busy, providerThreadId: missing },
          },
          {
            id: EventId.make("event:missing-active-pointer"),
            type: "thread.metadata-updated",
            threadId,
            occurredAt: epoch,
            payload: { ...thread, activeProviderThreadId: missing },
          },
        ],
      });
      const failure = yield* Effect.flip(messages.sendToThread(input));
      expect(failure).toBeInstanceOf(ThreadManagement.ThreadManagementContextPolicyError);
      return;
    }
    if (queuedContextPolicies) {
      const senderThreadId = ThreadId.make("thread:agent-report-sender");
      const send = (
        label: string,
        overrides: Partial<ThreadManagement.ThreadManagementSendInput> = {},
      ) =>
        messages.sendToThread({
          ...input,
          commandId: CommandId.make("send:" + label),
          messageId: MessageId.make("message:" + label),
          text: label,
          senderThreadId,
          mode: "auto",
          ...overrides,
        });
      const firstReport = yield* send("first report");
      const secondReport = yield* send("second report");
      const keep = yield* send("retain full history", { contextPolicy: "keep", mode: "queue" });
      const compact = yield* send("resume after compaction", {
        contextPolicy: "compact",
        senderThreadId: threadId,
      });
      const fresh = yield* send("new context", { freshContext: true });
      const outputSchema = { type: "object", properties: {} };
      const structured = yield* send("structured output", { outputSchema });
      expect(keep.delivery).toBe("queued");
      expect(keep.run.deliveryIntent).toBeUndefined();
      expect(keep.message.atToolBoundary).toBeUndefined();
      expect(compact.delivery).toBe("queued");
      expect(compact.run.afterCompactionMessageId).toBe(
        MessageId.make("message:resume after compaction:compact"),
      );
      expect(fresh.run.freshContext).toBe(true);
      expect(structured.run.outputSchema).toEqual(outputSchema);

      const persisted = yield* orchestrator.getThreadRecords(threadId, ["runs", "messages"]);
      expect(
        queuedAgentReportBatch(persisted, firstReport.run, firstReport.message).map(
          ({ message }) => message.id,
        ),
      ).toEqual([secondReport.message.id]);
      return;
    }
    if (guardedCompact) {
      const enqueue = (text: string) =>
        messages.sendToThread({
          ...input,
          commandId: CommandId.make(`send:${text}`),
          messageId: MessageId.make(`message:${text}`),
          text,
          mode: "queue",
        });
      if (scenario === "compact-backlog-refused") {
        const steer = yield* enqueue("Waiting at a tool boundary");
        const held = yield* enqueue("Held after Stop");
        yield* enqueue("Queued for a later turn");
        const now = yield* DateTime.now;
        yield* sink.write({
          events: [
            {
              id: EventId.make("event:mark-boundary-steer"),
              type: "message.updated",
              threadId,
              runId: steer.run.id,
              occurredAt: now,
              payload: { ...steer.message, atToolBoundary: true },
            },
            {
              id: EventId.make("event:hold-queued-run"),
              type: "run.updated",
              threadId,
              runId: held.run.id,
              occurredAt: now,
              payload: { ...held.run, queueHeld: true },
            },
          ],
        });
        const request = { ...input, contextPolicy: "compact", senderThreadId: threadId } as const;
        const failure = yield* Effect.flip(
          messages.sendToThread({ ...request, maxPendingMessages: 2 }),
        );
        expect(failure).toBeInstanceOf(ThreadManagement.ThreadManagementContextPolicyError);
        expect(failure.message).toContain("3 pending or queued messages");
        expect(failure.message).toContain("1 pending steers, 1 queued turns, 1 held messages");
        expect(
          (yield* orchestrator.getThreadRecords(threadId, ["messages"])).messages,
        ).toHaveLength(4);
        const sent = yield* messages.sendToThread({ ...request, maxPendingMessages: 3 });
        expect(sent.delivery).toBe("queued");
        return;
      }
      const sent = yield* messages.sendToThread({
        ...input,
        senderThreadId: threadId,
        contextPolicy: "compact",
        maxPendingMessages: 0,
      });
      const later = yield* enqueue("Arrived after the guarded request");
      const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
      const active = runs.find((run) => run.userMessageId === "message:busy-work")!;
      const now = yield* DateTime.now;
      yield* sink.write({
        events: [
          ...(providerFailed
            ? [
                {
                  id: EventId.make("event:calling-turn-provider-error"),
                  type: "turn-item.updated" as const,
                  threadId,
                  runId: active.id,
                  nodeId: active.rootNodeId!,
                  occurredAt: now,
                  payload: {
                    id: TurnItemId.make("item:calling-turn-provider-error"),
                    type: "error" as const,
                    threadId,
                    runId: active.id,
                    nodeId: active.rootNodeId!,
                    providerThreadId: active.providerThreadId!,
                    providerTurnId: null,
                    nativeItemRef: null,
                    parentItemId: null,
                    ordinal: 1,
                    status: "failed" as const,
                    title: null,
                    startedAt: now,
                    completedAt: now,
                    updatedAt: now,
                    failure: {
                      class: usageLimited ? ("usage_limit" as const) : ("unknown" as const),
                      code: null,
                      message: "The provider failed during the active turn.",
                      retryable: null,
                    },
                  },
                },
              ]
            : []),
          {
            id: EventId.make("event:guarded-compaction-calling-turn-ended"),
            type: "run.updated",
            threadId,
            runId: active.id,
            occurredAt: now,
            payload: {
              ...active,
              status: providerFailed ? "failed" : "completed",
              completedAt: now,
            },
          },
        ],
      });
      yield* orchestrator.resumeQueuedRuns;
      const result = yield* orchestrator.getThreadRecords(threadId, ["runs", "turnItems"]);
      const compact = result.runs.find(
        (run) => run.userMessageId === sent.run.afterCompactionMessageId,
      );
      if (providerFailed) {
        for (const run of [
          compact,
          result.runs.find((run) => run.id === sent.run.id),
          result.runs.find((run) => run.id === later.run.id),
        ]) {
          expect(run).toMatchObject({
            status: "queued",
            startedAt: null,
            ...(usageLimited ? {} : { queueHeld: true }),
          });
        }
        return;
      }
      expect(compact).toMatchObject({ status: "cancelled", startedAt: null });
      expect(result.turnItems).toContainEqual(
        expect.objectContaining({
          type: "error",
          runId: compact?.id,
          failure: expect.objectContaining({
            code: "compaction_backlog",
            message: expect.stringContaining("0 pending steers, 1 queued turns, 0 held messages"),
          }),
        }),
      );
      expect(result.runs.find((run) => run.id === sent.run.id)).toMatchObject({
        status: "queued",
        queueHeld: true,
      });
      expect(result.runs.find((run) => run.id === later.run.id)?.queueHeld).not.toBe(true);
      const waiting = yield* messages
        .waitForThread({ projectId, threadId, runId: sent.run.id, timeoutMs: 100 })
        .pipe(Effect.flip, Effect.forkChild);
      yield* TestClock.adjust("100 millis");
      const refusal = yield* Fiber.join(waiting);
      expect(refusal).toBeInstanceOf(ThreadManagement.ThreadManagementContextPolicyError);
      expect(refusal.message).toContain("exceed maxPendingMessages 0");
      expect(refusal.message).toContain("The follow-up message is held in the queue.");
      return;
    }
    if (scenario === "busy-self-compact") {
      // The calling agent's own turn is the busy run: compact after it, then deliver.
      const sent = yield* messages.sendToThread({
        ...input,
        mode: "steer",
        senderThreadId: threadId,
        contextPolicy: "compact",
      });
      expect(sent.delivery).toBe("queued");
      expect(sent.run.deliveryIntent).toBeUndefined();
      const compactId = MessageId.make(`${input.messageId}:compact`);
      expect(sent.run.afterCompactionMessageId).toBe(compactId);
      const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
      expect(runs.find((run) => run.userMessageId === compactId)?.status).toBe("queued");
      return;
    }
    if (scenario === "missing-active") {
      const sent = yield* messages.sendToThread(input);
      expect(sent.run.providerThreadId).not.toBe(retained.id);
      expect(sent.run.providerThreadId).not.toBe(first.id);
      return;
    }
    if (
      scenario === "warm" ||
      scenario === "small" ||
      scenario === "human" ||
      scenario === "scheduled" ||
      scenario === "warm-reported"
    ) {
      expect((yield* messages.sendToThread(input)).delivery).toBe("started");
      return;
    }
    if (scenario === "busy-preparing") {
      const sent = yield* messages.sendToThread(input);
      expect(sent.run.providerThreadId).toBe(retained.id);
      expect(sent.delivery).toBe("queued");
      expect(
        (yield* orchestrator.getThreadRecords(threadId, ["messages"])).messages.find(
          (message) => message.id === input.messageId,
        )?.atToolBoundary,
      ).not.toBe(true);
      const fresh = yield* messages.sendToThread({
        ...input,
        commandId: CommandId.make("command:fresh-boundary"),
        messageId: MessageId.make("message:fresh-boundary"),
        freshContext: true,
        contextPolicy: "compact",
      });
      expect(fresh.delivery).toBe("queued");
      expect(fresh.run.providerThreadId).not.toBe(retained.id);
      expect(fresh.run.afterCompactionMessageId).toBeUndefined();
      expect(fresh.message.atToolBoundary).not.toBe(true);
      return;
    }
    if (busySameConversation) {
      // A turn still active on the cold conversation re-reads it anyway (2026-11-27 stall).
      const sent = yield* messages.sendToThread(input);
      const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
      expect(sent.delivery).toBe("queued");
      expect(sent.run.providerThreadId).toBe(first.id);
      expect(runs.find((run) => run.id !== sent.run.id)?.providerThreadId).toBe(first.id);
      return;
    }
    const error = yield* Effect.flip(messages.sendToThread(input));
    expect(error).toBeInstanceOf(ThreadManagement.ThreadManagementContextPolicyError);
    expect(
      (yield* orchestrator.getThreadRecords(threadId, ["messages"])).messages.some(
        (message) => message.id === input.messageId,
      ),
    ).toBe(false);
    if (scenario === "busy-queue") {
      const busyError = yield* Effect.flip(
        messages.sendToThread({ ...input, contextPolicy: "compact" }),
      );
      expect(busyError.message).toContain("busy");
    }
    const sent = yield* messages.sendToThread({ ...input, contextPolicy: "keep" });
    expect(sent.run.providerThreadId).toBe(
      scenario === "compatible-account" ? first.id : retained.id,
    );
    if (scenario === "busy-queue" || missingQueuedProviderThread) {
      expect(sent.delivery).toBe("queued");
      const { runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
      const busy = runs.find((run) => run.id !== sent.run.id)!;
      const now = yield* DateTime.now;
      yield* sink.write({
        events: [
          ...(missingQueuedProviderThread
            ? [
                {
                  id: EventId.make("event:queued-provider-thread-missing"),
                  type: "run.updated" as const,
                  threadId,
                  runId: sent.run.id,
                  occurredAt: now,
                  payload: {
                    ...sent.run,
                    providerThreadId: ProviderThreadId.make("native:missing-queued"),
                  },
                },
              ]
            : []),
          {
            id: EventId.make("event:busy-work-ended"),
            type: "run.updated",
            threadId,
            runId: busy.id,
            occurredAt: now,
            payload: { ...busy, status: "completed", completedAt: now },
          },
        ],
      });
      yield* orchestrator.resumeQueuedRuns;
      const released = (yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs.find(
        (run) => run.id === sent.run.id,
      )!;
      expect(released.status).toBe("starting");
      expect(released.providerThreadId).toBe(retained.id);
    }
  }).pipe(
    Effect.provide(
      layerTest(
        scenario === "compatible-account" ||
          scenario === "busy-queue" ||
          scenario === "missing-queued-provider-thread" ||
          scenario === "busy-same-conversation" ||
          scenario === "busy-self-compact" ||
          scenario === "busy-preparing",
        providerDriver,
      ),
    ),
  ),
);

it.effect.each(["cold", "with-fyi", "warm", "off", "never", "snoozed", "issue-watch"] as const)(
  "a server wake into a cold large Claude conversation compacts it first ($0)",
  (scenario) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const epoch = DateTime.makeUnsafe(0);
      const retained = providerThread("native:wake", targetInstanceId, 500_000, 1, epoch);
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create:server-wake"),
        threadId,
        projectId: ProjectId.make("project:server-wake"),
        title: "Server wake",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const { thread } = yield* orchestrator.getThreadRecords(threadId, []);
      yield* sink.write({
        events: [
          {
            id: EventId.make("event:wake-provider"),
            type: "provider-thread.updated",
            threadId,
            occurredAt: epoch,
            payload: retained,
          },
          {
            id: EventId.make("event:wake-active"),
            type: "thread.metadata-updated",
            threadId,
            occurredAt: epoch,
            payload: {
              ...thread,
              activeProviderThreadId: retained.id,
              ...(scenario === "never" ? { compactBeforeCacheExpires: false } : {}),
              ...(scenario === "snoozed"
                ? { snoozedAt: epoch, snoozedUntil: DateTime.makeUnsafe(10 * 3_600_000) }
                : {}),
            },
          },
        ],
      });
      yield* TestClock.adjust(scenario === "warm" ? "69 minutes" : "70 minutes");
      if (scenario === "with-fyi") {
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("send:passive-fyi"),
          threadId,
          messageId: MessageId.make("message:passive-fyi"),
          text: "Saved for the next turn.",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "mcp",
          inboxOnly: true,
        });
      }
      const messageId = MessageId.make("message:server-wake");
      const notice = {
        commandId: CommandId.make("send:server-wake"),
        threadId,
        messageId,
        text: "Background activity updated",
        notification: {
          source: { kind: "background_task" },
          outcome: "updated",
          summary: "Background activity updated",
        },
      } as const;
      // Watches dispatch their own command types, which must compact the same way.
      yield* orchestrator.dispatch(
        scenario === "issue-watch"
          ? { ...notice, type: "thread.issue-watch.wake" }
          : {
              ...notice,
              type: "message.dispatch",
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "agent",
              creationSource: "server",
            },
      );
      const { runs, messages } = yield* orchestrator.getThreadRecords(threadId, [
        "runs",
        "messages",
      ]);
      const wake = runs.find((run) => run.userMessageId === messageId);
      const compaction = messages.find((message) => message.text === "/compact");
      if (scenario === "warm" || scenario === "off" || scenario === "never") {
        expect(compaction).toBeUndefined();
        expect(wake?.status).toBe("starting");
        return;
      }
      expect(runs.find((run) => run.userMessageId === compaction?.id)?.status).toBe("starting");
      // A failed compaction must not strand the wake, so it only queues behind it.
      expect(wake).toMatchObject({ status: "queued", providerThreadId: retained.id });
      expect(wake?.afterCompactionMessageId).toBeUndefined();
      if (scenario === "snoozed") {
        const { thread: after } = yield* orchestrator.getThreadRecords(threadId, []);
        expect(after.snoozedUntil).not.toBeNull();
      }
    }).pipe(
      Effect.provide(layerTest(false, driver, scenario === "off" ? { idleCompaction: "off" } : {})),
    ),
);
