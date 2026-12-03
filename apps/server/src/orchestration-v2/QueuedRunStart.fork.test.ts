import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";

// Agents start a queued message through `t3_queue` `start`, the same command as Send now.
const instanceId = ProviderInstanceId.make("codex");
const layerTest = ProviderReplayHarness.layerWithRegistry(
  { name: "queued-run-start" },
  ProviderAdapterRegistry.layerFromAdapters([
    {
      instanceId,
      driver: ProviderDriverKind.make("codex"),
      getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
      planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
      openSession: () => Effect.die("Queued-run tests must not open a provider process"),
    } as ProviderAdapter.ProviderAdapterV2["Service"],
  ]),
  { runEffectWorker: false },
);

/** An idle thread whose pacing holds every later message in the queue. */
const pacedIdleThread = (name: string) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    const threadId = ThreadId.make(`thread:${name}`);
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`create:${name}`),
      projectId: ProjectId.make(`project:${name}`),
      threadId,
      title: name,
      modelSelection: { instanceId, model: "test" },
      runtimeMode: "full-access",
      interactionMode: "default",
      paced: { windows: ["5h"] },
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const send = (id: string, extra: object = {}) =>
      orchestrator
        .dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`dispatch:${name}:${id}`),
          messageId: MessageId.make(`${name}:${id}`),
          threadId,
          text: `Message ${id}`,
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
          ...extra,
        })
        .pipe(
          Effect.andThen(orchestrator.getThreadProjection(threadId)),
          Effect.map((projection) =>
            projection.runs.find((run) => run.userMessageId === MessageId.make(`${name}:${id}`))!,
          ),
        );
    const first = yield* send("first");
    const now = yield* DateTime.now;
    const end = (status: "completed" | "failed", extra: object = {}) =>
      sink.write({
        events: [
          {
            id: EventId.make(`event:${name}:first-${status}`),
            type: "run.updated",
            threadId,
            runId: first.id,
            occurredAt: now,
            payload: { ...first, status, startedAt: now, completedAt: now, ...extra },
          },
        ],
      });
    yield* orchestrator.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make(`hold:${name}`),
      threadId,
      pacedUntil: DateTime.formatIso(DateTime.add(now, { hours: 1 })),
    });
    const start = (runId: (typeof first)["id"], id = "start") =>
      orchestrator.dispatch({
        type: "queued-run.start",
        commandId: CommandId.make(`${id}:${name}`),
        threadId,
        runId,
        requestedBy: "agent",
      });
    const statusOf = (runId: (typeof first)["id"]) =>
      orchestrator
        .getThreadProjection(threadId)
        .pipe(Effect.map((projection) => projection.runs.find((run) => run.id === runId)?.status));
    return { orchestrator, sink, threadId, first, now, send, end, start, statusOf };
  });

it.effect("an agent starts an idle thread's queued user message past its pacing", () =>
  Effect.gen(function* () {
    const { send, end, start, statusOf } = yield* pacedIdleThread("agent-start");
    const running = yield* send("while-running");
    expect(yield* statusOf(running.id)).toBe("queued");
    // While the first turn runs, the message can only steer, as in the client.
    const busy = yield* Effect.flip(start(running.id, "busy"));
    expect(busy).toBeInstanceOf(Orchestrator.OrchestratorDispatchError);
    yield* end("completed");
    expect(yield* statusOf(running.id)).toBe("queued");
    yield* start(running.id);
    expect(yield* statusOf(running.id)).toBe("starting");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("an agent cannot start a queued notice or delegated result", () =>
  Effect.gen(function* () {
    const { orchestrator, sink, threadId, first, send, end, start, statusOf } =
      yield* pacedIdleThread("agent-refused");
    yield* end("completed");
    const notice = yield* send("notice", {
      createdBy: "agent",
      creationSource: "server",
      dispatchMode: { type: "queue_after_active" },
      notification: {
        source: { kind: "command" },
        outcome: "completed",
        summary: 'Command "build" finished',
      },
    });
    // A delegated result cannot be dispatched here without a live parent task, so an ordinary
    // queued message takes on its marker, as the projection stores one.
    const result = yield* send("delegated", { dispatchMode: { type: "queue_after_active" } });
    const { messages } = yield* orchestrator.getThreadRecords(threadId, ["messages"]);
    const message = messages.find((candidate) => candidate.id === result.userMessageId)!;
    yield* sink.write({
      events: [
        {
          id: EventId.make("event:agent-refused-delegated"),
          type: "message.updated",
          threadId,
          occurredAt: message.updatedAt,
          payload: {
            ...message,
            delegatedCompletion: {
              parentRunId: first.id,
              generation: 1,
              taskIds: [NodeId.make("node:delegated-task")],
            },
          },
        },
      ],
    });
    for (const run of [notice, result]) {
      expect(yield* statusOf(run.id)).toBe("queued");
      const refused = yield* Effect.flip(start(run.id, `refuse-${run.id}`));
      expect(refused).toBeInstanceOf(Orchestrator.OrchestratorDispatchError);
      expect(yield* statusOf(run.id)).toBe("queued");
    }
  }).pipe(Effect.provide(layerTest)),
);

it.effect("an agent start keeps usage-limit, worktree and archive holds", () =>
  Effect.gen(function* () {
    // Usage limit: the latest turn failed on the provider's limit.
    const limited = yield* pacedIdleThread("agent-limited");
    yield* limited.end("failed");
    yield* limited.sink.write({
      events: [
        {
          id: EventId.make("event:agent-limited-error"),
          type: "turn-item.updated",
          threadId: limited.threadId,
          occurredAt: limited.now,
          payload: {
            id: TurnItemId.make("turn-item:agent-limited-error"),
            type: "error",
            threadId: limited.threadId,
            runId: limited.first.id,
            nodeId: limited.first.rootNodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            status: "failed",
            title: "Usage limit reached",
            startedAt: limited.now,
            completedAt: limited.now,
            updatedAt: limited.now,
            failure: {
              class: "usage_limit",
              message: "Plan limit reached.",
              code: "usageLimitExceeded",
              retryable: null,
              resetAt: DateTime.formatIso(DateTime.add(limited.now, { hours: 1 })),
            },
          },
        },
      ],
    });
    const waiting = yield* limited.send("after-limit");
    yield* Effect.flip(limited.start(waiting.id));
    expect(yield* limited.statusOf(waiting.id)).toBe("queued");

    // Worktree setup failed before the turn started.
    const worktree = yield* pacedIdleThread("agent-worktree");
    yield* worktree.end("failed", {
      startedAt: null,
      workspacePreparation: { type: "worktree", baseRef: "main" },
    });
    const pending = yield* worktree.send("after-worktree");
    yield* Effect.flip(worktree.start(pending.id));
    expect(yield* worktree.statusOf(pending.id)).toBe("queued");

    // Archiving cancels the queue, and an archived thread starts nothing.
    const archived = yield* pacedIdleThread("agent-archived");
    yield* archived.end("completed");
    const parked = yield* archived.send("before-archive");
    yield* archived.orchestrator.dispatch({
      type: "thread.archive",
      commandId: CommandId.make("archive:agent-archived"),
      threadId: archived.threadId,
    });
    yield* Effect.flip(archived.start(parked.id));
    expect(yield* archived.statusOf(parked.id)).not.toBe("starting");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("an agent start keeps a pending compaction prerequisite; Send now drops it", () =>
  Effect.gen(function* () {
    const { orchestrator, threadId, first, send, end, start, statusOf } =
      yield* pacedIdleThread("agent-compaction");
    yield* end("completed");
    // The first run compacted nothing, so its follow-up still waits on a compaction.
    const waiting = yield* send("after-compact", {
      createdBy: "agent",
      creationSource: "mcp",
      dispatchMode: { type: "queue_after_active" },
      afterCompactionMessageId: first.userMessageId,
    });
    expect(waiting.afterCompactionMessageId).toBe(first.userMessageId);
    yield* start(waiting.id);
    const held = (yield* orchestrator.getThreadProjection(threadId)).runs.find(
      (run) => run.id === waiting.id,
    );
    expect(held?.status).toBe("queued");
    expect(held?.afterCompactionMessageId).toBe(first.userMessageId);

    yield* orchestrator.dispatch({
      type: "queued-run.start",
      commandId: CommandId.make("send-now:agent-compaction"),
      threadId,
      runId: waiting.id,
    });
    expect(yield* statusOf(waiting.id)).toBe("starting");
  }).pipe(Effect.provide(layerTest)),
);
