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

import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

// Agents start a queued message through `t3_queue` `start`, the same command as Send now.
const instanceId = ProviderInstanceId.make("codex");
const layerTest = ProviderReplayHarness.layerWithRegistry(
  { name: "queued-run-start" },
  ProviderAdapterRegistry.layerFromAdapters([
    {
      instanceId,
      driver: ProviderDriverKind.make("codex"),
      getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
      planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
      openSession: () => Effect.die("Queued-run tests must not open a provider process"),
    } as ProviderAdapter.ProviderAdapter["Service"],
  ]),
  { runEffectWorker: false },
);

/** A thread whose first turn stays active until `end`; messages sent before then queue. */
const queueingThread = (name: string) =>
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
    // Pauses what is queued as the first turn ends, as Stop does, so nothing starts it on its own.
    const end = (status: "completed" | "failed", extra: object = {}) =>
      Effect.gen(function* () {
        const { runs } = yield* orchestrator.getThreadProjection(threadId);
        yield* sink.write({
          events: [
            {
              id: EventId.make(`event:${name}:first-${status}`),
              type: "run.updated",
              threadId,
              runId: first.id,
              occurredAt: now,
              payload: { ...first, status, startedAt: now, completedAt: now, ...extra },
            },
            ...runs
              .filter((run) => run.status === "queued")
              .map((run) => ({
                id: EventId.make(`event:${name}:hold-${run.id}`),
                type: "run.updated" as const,
                threadId,
                runId: run.id,
                occurredAt: now,
                payload: { ...run, queueHeld: true },
              })),
          ],
        });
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

it.effect("an agent starts an idle thread's queued user message", () =>
  Effect.gen(function* () {
    const { send, end, start, statusOf } = yield* queueingThread("agent-start");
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
    // A notice is never held, so the refused start's queue check delivers it as usual.
    const noticed = yield* queueingThread("agent-refused-notice");
    const notice = yield* noticed.send("notice", {
      createdBy: "agent",
      creationSource: "server",
      dispatchMode: { type: "queue_after_active" },
      notification: {
        source: { kind: "command" },
        outcome: "completed",
        summary: 'Command "build" finished',
      },
    });
    yield* noticed.end("completed");
    expect(yield* noticed.statusOf(notice.id)).toBe("queued");
    const refusedNotice = yield* Effect.flip(noticed.start(notice.id, "refuse-notice"));
    expect(refusedNotice).toBeInstanceOf(Orchestrator.OrchestratorDispatchError);

    const { orchestrator, sink, threadId, first, send, end, start, statusOf } =
      yield* queueingThread("agent-refused");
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
    yield* end("completed");
    expect(yield* statusOf(result.id)).toBe("queued");
    const refused = yield* Effect.flip(start(result.id, "refuse-result"));
    expect(refused).toBeInstanceOf(Orchestrator.OrchestratorDispatchError);
    expect(yield* statusOf(result.id)).toBe("queued");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("an agent start keeps usage-limit, worktree and archive holds", () =>
  Effect.gen(function* () {
    // Usage limit: the latest turn failed on the provider's limit.
    const limited = yield* queueingThread("agent-limited");
    const waiting = yield* limited.send("after-limit");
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
    yield* Effect.flip(limited.start(waiting.id));
    expect(yield* limited.statusOf(waiting.id)).toBe("queued");

    // Worktree setup failed before the turn started.
    const worktree = yield* queueingThread("agent-worktree");
    const pending = yield* worktree.send("after-worktree");
    yield* worktree.end("failed", {
      startedAt: null,
      workspacePreparation: { type: "worktree", baseRef: "main" },
    });
    yield* Effect.flip(worktree.start(pending.id));
    expect(yield* worktree.statusOf(pending.id)).toBe("queued");

    // Archiving cancels the queue, and an archived thread starts nothing.
    const archived = yield* queueingThread("agent-archived");
    const parked = yield* archived.send("before-archive");
    yield* archived.end("completed");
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
      yield* queueingThread("agent-compaction");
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
