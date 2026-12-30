import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  ProjectId,
  ProviderTurnId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { derive } from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";

import { makeScriptedProviderAdapter } from "../../testkit/McpToolkitSupport.ts";
import { makeTurnItem, turnItemUpdatedEvent } from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapterSupport.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import { CODEX_COMPACTION_LOOP_CODE } from "./Adapters/CodexCompactionLoop.fork.ts";
import { summarizedHistory, withSummary } from "./CompactionSummary.fork.ts";
import { compactionLoopContinuationId } from "./CompactionLoopRecovery.fork.ts";
import { EffectOutboxV2 } from "./EffectOutbox.ts";
import { OrchestratorV2 } from "./Orchestrator.ts";
import { selfSelection } from "./PendingSelection.fork.ts";
import { ProjectionStoreV2 } from "./ProjectionStore.ts";
import * as Registry from "./ProviderAdapterRegistry.ts";
import { ProviderSessionManagerV2 } from "./ProviderSessionManager.ts";

const threadId = ThreadId.make("thread:recovery");
const first = { instanceId: ProviderInstanceId.make("codex"), model: "old" };
const next = { instanceId: ProviderInstanceId.make("alternate"), model: "new" };
const claude = { instanceId: ProviderInstanceId.make("claudeAgent"), model: "claude" };
const layer = ProviderReplayHarness.layerWithRegistry(
  { name: "switch-recovery" },
  Registry.layerFromAdapters(
    [first, next, claude].map(({ instanceId, model }) =>
      makeScriptedProviderAdapter({
        instanceId,
        model,
        driver: ProviderDriverKind.make(instanceId === claude.instanceId ? "claudeAgent" : "codex"),
        capabilities:
          instanceId === claude.instanceId ? ClaudeProviderCapabilities : CodexProviderCapabilities,
        cwd: process.cwd(),
        turns: [],
      }),
    ),
  ),
  { runEffectWorker: false },
);

const setup = Effect.gen(function* () {
  const engine = yield* OrchestratorV2;
  const store = yield* ProjectionStoreV2;
  yield* engine.dispatch({
    type: "thread.create",
    commandId: CommandId.make("create"),
    threadId,
    projectId: ProjectId.make("project:recovery"),
    title: "Switch during recovery",
    modelSelection: first,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  });
  const send = (
    text: string,
    compactFirst?: true,
    modelSelection?: typeof first,
    fresh?: "clear" | "side",
  ) =>
    engine.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("send:" + text),
      messageId: MessageId.make(text),
      threadId,
      text,
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      ...(fresh ? { freshContext: true } : {}),
      ...(fresh === "side" ? { scheduledTaskId: ScheduledTaskId.make("side") } : {}),
      ...(compactFirst ? { compactFirst, modelSelection: first } : { modelSelection }),
      createdBy: "user",
      creationSource: "web",
    });
  yield* send("start");
  const read = engine.getThreadProjection(threadId);
  const run = (yield* read).runs[0]!;
  const now = yield* DateTime.now;
  const setStatus = (status: "running" | "failed" | "completed" | "interrupted") =>
    store.apply({
      id: EventId.make("run:" + status),
      type: "run.updated",
      threadId,
      runId: run.id,
      occurredAt: now,
      payload: { ...run, status, startedAt: now, completedAt: status === "running" ? null : now },
    });
  yield* setStatus("running");
  const commandId = CommandId.make("defer");
  const defer = engine
    .dispatch({
      type: "provider.switch",
      threadId,
      commandId,
      modelSelection: next,
    })
    .pipe(Effect.provideService(selfSelection, { threadId, commandId }));
  return { engine, store, now, run, read, setStatus, send, defer };
});

it.effect("detaches a reused Codex session once per deferred switch, including after retry", () =>
  Effect.gen(function* () {
    const { engine, store, now, read, send } = yield* setup;
    const outbox = yield* EffectOutboxV2;
    const sessionId = derive.providerSession({ providerInstanceId: first.instanceId });
    const workerId = "switch-test";
    const detaches: string[] = [];
    for (const [index, modelSelection] of [claude, first, claude].entries()) {
      if (index > 0) yield* send("turn-" + index);
      const run = (yield* read).runs.at(-1)!;
      if (modelSelection === claude) {
        yield* store.apply({
          type: "provider-session.attached",
          id: EventId.make("attach-" + index),
          threadId,
          occurredAt: now,
          payload: {
            id: sessionId,
            driver: ProviderDriverKind.make("codex"),
            providerInstanceId: first.instanceId,
            status: "ready",
            cwd: process.cwd(),
            model: first.model,
            capabilities: CodexProviderCapabilities,
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
        });
      }
      const commandId = CommandId.make("switch-" + index);
      yield* engine
        .dispatch({ type: "provider.switch", threadId, commandId, modelSelection })
        .pipe(Effect.provideService(selfSelection, { threadId, commandId }));
      expect((yield* read).thread.pendingModelSelection).toEqual(modelSelection);
      yield* store.apply({
        type: "run.updated",
        id: EventId.make("finish-" + index),
        threadId,
        runId: run.id,
        occurredAt: now,
        payload: { ...run, status: "completed", startedAt: now, completedAt: now },
      });
      yield* engine.resumeQueuedRuns;
      yield* engine.resumeQueuedRuns;
      expect((yield* read).thread.modelSelection).toEqual(modelSelection);
      // Leave the first settled detach in the outbox when Codex is attached again.
      for (;;) {
        const claimed = yield* outbox.claimNext({ workerId });
        if (Option.isNone(claimed)) break;
        const { id: effectId, request } = claimed.value;
        if (request.type === "provider-session.detach" && request.providerSessionId === sessionId) {
          detaches.push(effectId);
          if (detaches.length === 1) {
            yield* outbox.retry({ workerId, effectId, delayMs: 0, error: "retry" });
            continue;
          }
        }
        expect(yield* outbox.succeed({ workerId, effectId })).toBe(true);
      }
    }
    expect(detaches).toHaveLength(3);
    expect(detaches[0]).toBe(detaches[1]);
    expect(detaches[2]).not.toBe(detaches[0]);
  }).pipe(Effect.provide(layer)),
);

it.effect.each(["decode", "invalid JSON", "write"] as const)(
  "logs a failed pending switch and resumes healthy queued work (%s)",
  (failure) =>
    Effect.gen(function* () {
      const { engine, store, now, read, send, defer, setStatus } = yield* setup;
      const sql = yield* SqlClient.SqlClient;
      const bad = ThreadId.make("thread:broken");
      yield* store.apply({
        type: "thread.created",
        id: EventId.make("create-broken"),
        threadId: bad,
        occurredAt: now,
        payload: { ...(yield* read).thread, id: bad, pendingModelSelection: next },
      });
      if (failure === "write") {
        yield* sql`CREATE TRIGGER reject_switch BEFORE UPDATE ON orchestration_v2_projection_threads
          WHEN OLD.thread_id = 'thread:broken'
          BEGIN SELECT RAISE(ABORT, 'switch failed'); END`;
      } else if (failure === "decode") {
        yield* sql`UPDATE orchestration_v2_projection_threads
          SET payload_json = json_set(payload_json, '$.pendingModelSelection', json('{}'))
          WHERE thread_id = ${bad}`;
      } else {
        yield* sql`UPDATE orchestration_v2_projection_threads SET payload_json = '{' WHERE thread_id = ${bad}`;
      }
      yield* defer;
      yield* send("queued");
      yield* setStatus("completed");
      const warnings: unknown[] = [];
      yield* engine.resumeQueuedRuns.pipe(
        Effect.provide(
          Logger.layer([
            Logger.make(({ logLevel, message }) => {
              if (logLevel === "Warn") warnings.push(message);
            }),
          ]),
        ),
      );
      expect(warnings).toContainEqual([
        expect.any(String),
        expect.objectContaining({ threadId: bad, cause: expect.anything() }),
      ]);
      expect((yield* read).runs.find((r) => r.userMessageId === "queued")).toMatchObject({
        status: "starting",
        modelSelection: next,
      });
      expect(yield* store.getRecoveryThreadIds("pending-selection")).toEqual([bad]);
      if (failure === "write") {
        yield* sql`DROP TRIGGER reject_switch`;
        yield* engine.resumeQueuedRuns;
        expect((yield* store.getThread(bad)).modelSelection).toEqual(next);
      }
    }).pipe(Effect.provide(Layer.merge(layer, SqlitePersistence.layerMemory))),
);

// Drive the worker's final guarded command before the independent run-end reactor takes the lock.
it.effect.each(["pending", "applied", "model only", "stop"] as const)(
  "never spends an old loop verification on a different selection (%s)",
  (order) =>
    Effect.gen(function* () {
      const { engine, store, now, run, read, setStatus, defer } = yield* setup;
      if (order === "model only") {
        const commandId = CommandId.make("model-only");
        const modelSelection = { ...first, model: "replacement" };
        yield* engine
          .dispatch({
            type: "thread.model-selection.set",
            threadId,
            commandId,
            modelSelection,
          })
          .pipe(Effect.provideService(selfSelection, { threadId, commandId }));
        expect((yield* read).thread.modelSelection).toEqual(modelSelection);
      } else {
        yield* defer;
        expect((yield* read).thread.pendingModelSelection).toEqual(next);
      }
      yield* store.apply({
        id: EventId.make("error"),
        type: "turn-item.updated",
        threadId,
        runId: run.id,
        occurredAt: now,
        payload: {
          id: TurnItemId.make("item:loop"),
          type: "error",
          threadId,
          runId: run.id,
          nodeId: run.rootNodeId,
          providerThreadId: run.providerThreadId,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 2,
          status: "failed",
          title: "Loop",
          startedAt: now,
          updatedAt: now,
          completedAt: now,
          failure: {
            class: "provider_error",
            code: CODEX_COMPACTION_LOOP_CODE,
            message: "Loop",
            retryable: false,
          },
        },
      });
      yield* setStatus("failed");
      if (order === "applied") yield* engine.resumeQueuedRuns;
      if (order === "stop")
        yield* engine.dispatch({
          type: "thread.stop",
          threadId,
          commandId: CommandId.make("stop"),
        });
      const messageId = compactionLoopContinuationId(threadId, run.id);
      const outcome = yield* engine.resumeAfterOutage({
        threadId,
        runId: run.id,
        failureCode: CODEX_COMPACTION_LOOP_CODE,
        messageId,
      });
      const { runs } = yield* read;
      expect([
        outcome,
        ...runs.filter((r) => r.userMessageId === messageId).map((r) => r.modelSelection),
      ]).toEqual(["skipped"]);
    }).pipe(Effect.provide(layer)),
);

it.effect.each([false, true])(
  "recovers an unread steer once across a switch unless stopped (stop=%s)",
  (stop) =>
    Effect.gen(function* () {
      const { engine, store, now, run, read, setStatus, send, defer } = yield* setup;
      yield* send("waiting");
      // Persist the provider's pending steer exactly at the restart boundary.
      const { messages, turnItems } = yield* read;
      const messageId = MessageId.make("steer");
      const prompt = turnItems.find((item) => item.type === "user_message");
      if (!prompt || prompt.type !== "user_message") throw new Error("Missing prompt");
      yield* store.apply({
        id: EventId.make("steer-message"),
        type: "message.updated",
        threadId,
        runId: run.id,
        occurredAt: now,
        payload: {
          ...messages.find((m) => m.id === run.userMessageId)!,
          id: messageId,
          text: "steer",
        },
      });
      yield* store.apply({
        id: EventId.make("steer-item"),
        type: "turn-item.updated",
        threadId,
        runId: run.id,
        occurredAt: now,
        payload: {
          ...prompt,
          id: derive.userTurnItem({ messageId }),
          messageId,
          inputIntent: "steer",
          text: "steer",
          status: "pending",
          ordinal: 3,
          completedAt: null,
        },
      });
      yield* defer;
      expect(
        (yield* read).turnItems.some(
          (i) => i.type === "user_message" && i.text === "steer" && i.status === "pending",
        ),
      ).toBe(true);
      if (stop)
        yield* engine.dispatch({
          type: "thread.stop",
          threadId,
          commandId: CommandId.make("stop"),
        });
      if (!stop) {
        yield* store.apply(
          turnItemUpdatedEvent(
            "compact-before-recovery",
            makeTurnItem(threadId, TurnItemId.make("compact-before-recovery"), now, {
              type: "compaction",
              driver: ProviderDriverKind.make("codex"),
              ordinal: 4,
              nodeId: run.rootNodeId,
              runId: run.id,
              providerThreadId: run.providerThreadId,
            }),
          ),
        );
      }
      yield* setStatus(stop ? "interrupted" : "completed");
      yield* engine.recoverUnreadSteers;
      yield* engine.resumeQueuedRuns;
      yield* engine.recoverUnreadSteers;
      yield* engine.resumeQueuedRuns;
      const { runs } = yield* read;
      const steer = runs.filter((r) => r.userMessageId === "steer");
      expect(steer).toHaveLength(stop ? 0 : 1);
      if (!stop) expect(steer[0]?.modelSelection).toEqual(next);
      const waiting = runs.find((r) => r.userMessageId === "waiting");
      if (stop) expect(waiting).toMatchObject({ status: "queued", queueHeld: true });
      else expect(waiting).toMatchObject({ status: "starting", modelSelection: next });
    }).pipe(Effect.provide(layer)),
);

it.effect("keeps a stopped compaction pair held over recovery until a manual resume", () =>
  Effect.gen(function* () {
    const { engine, read, setStatus, send, defer } = yield* setup;
    yield* send("after", true);
    yield* defer;
    yield* engine.dispatch({ type: "thread.stop", threadId, commandId: CommandId.make("stop") });
    yield* setStatus("interrupted");
    yield* engine.resumeQueuedRuns;
    const held = yield* read;
    expect(held.runs.filter((r) => r.status === "queued" && r.queueHeld)).toHaveLength(2);
    expect(held.thread.pendingModelSelection).toEqual(next);
    yield* engine.dispatch({ type: "queue.resume", threadId, commandId: CommandId.make("resume") });
    const resumed = yield* read;
    expect(resumed.runs.find((r) => r.userMessageId === "after:compact")).toMatchObject({
      status: "starting",
      modelSelection: first,
    });
    expect(resumed.runs.find((r) => r.userMessageId === "after")).toMatchObject({
      status: "queued",
      afterCompactionMessageId: "after:compact",
    });
  }).pipe(Effect.provide(layer)),
);

// An earlier prompt lets the pending switch commit before the compact-and-send pair starts.
it.effect.each(["current", "former", "queued", "queued again", "text only"] as const)(
  "keeps a follow-up on its compaction instance when edited (%s)",
  (pick) =>
    Effect.gen(function* () {
      const { engine, store, now, read, setStatus, send, defer } = yield* setup;
      const runningEdit = pick === "current" || pick === "former";
      if (!runningEdit) yield* defer;
      yield* send("ahead");
      if (pick === "queued again") yield* send("second");
      yield* send("after", true);
      if (runningEdit) yield* defer;
      const edit = (selection?: typeof first) =>
        Effect.gen(function* () {
          const after = (yield* read).runs.find((r) => r.userMessageId === "after")!;
          return yield* Effect.result(
            engine.dispatch({
              type: "queued-run.edit",
              threadId,
              runId: after.id,
              commandId: CommandId.make("edit"),
              ...(selection ? { modelSelection: { ...selection, model: "edited" } } : {}),
              text: "edited",
            }),
          );
        });
      if (pick === "queued" || pick === "text only") {
        expect((yield* edit(pick === "queued" ? first : undefined))._tag).toBe("Success");
      }
      yield* setStatus("completed");
      yield* engine.resumeQueuedRuns;
      const ahead = (yield* read).runs.find((r) => r.userMessageId === "ahead")!;
      expect(ahead).toMatchObject({ status: "starting", modelSelection: next });
      if (pick === "queued again") {
        expect((yield* edit(next))._tag).toBe("Success");
        const commandId = CommandId.make("switch-again");
        yield* engine
          .dispatch({ type: "provider.switch", threadId, commandId, modelSelection: first })
          .pipe(Effect.provideService(selfSelection, { threadId, commandId }));
        expect((yield* read).thread.pendingModelSelection).toEqual(first);
      }
      yield* store.apply({
        id: EventId.make("finish-ahead"),
        type: "run.updated",
        threadId,
        runId: ahead.id,
        occurredAt: now,
        payload: { ...ahead, status: "completed", startedAt: now, completedAt: now },
      });
      yield* engine.resumeQueuedRuns;
      if (pick === "queued again") {
        const second = (yield* read).runs.find((r) => r.userMessageId === "second")!;
        expect(second).toMatchObject({ status: "starting", modelSelection: first });
        yield* store.apply({
          id: EventId.make("finish-second"),
          type: "run.updated",
          threadId,
          runId: second.id,
          occurredAt: now,
          payload: { ...second, status: "completed", startedAt: now, completedAt: now },
        });
        yield* engine.resumeQueuedRuns;
      }
      const { runs } = yield* read;
      const compact = runs.find((r) => r.userMessageId === "after:compact")!;
      const after = runs.find((r) => r.userMessageId === "after")!;
      const expected = pick === "queued" ? first : next;
      expect(compact).toMatchObject({ status: "starting", modelSelection: expected });
      expect(after).toMatchObject({
        status: "queued",
        afterCompactionMessageId: compact.userMessageId,
      });
      if (runningEdit) {
        const result = yield* edit(pick === "current" ? next : first);
        expect(result._tag).toBe(pick === "current" ? "Success" : "Failure");
      }
      yield* store.apply(
        turnItemUpdatedEvent(
          "completed-compaction",
          makeTurnItem(threadId, TurnItemId.make("compact"), now, {
            type: "compaction",
            driver: ProviderDriverKind.make("codex"),
            ordinal: 10,
            nodeId: compact.rootNodeId,
            runId: compact.id,
            providerThreadId: compact.providerThreadId,
          }),
        ),
      );
      yield* store.apply({
        id: EventId.make("finish-compact"),
        type: "run.updated",
        threadId,
        runId: compact.id,
        occurredAt: now,
        payload: { ...compact, status: "completed", startedAt: now, completedAt: now },
      });
      yield* engine.resumeQueuedRuns;
      const followUp = (yield* read).runs.find((r) => r.id === after.id)!;
      expect({
        compact: compact.providerInstanceId,
        instance: followUp.providerInstanceId,
        status: followUp.status,
        selection: followUp.modelSelection,
      }).toEqual({
        compact: expected.instanceId,
        instance: expected.instanceId,
        status: "starting",
        selection:
          pick === "former" || pick === "text only" ? next : { ...expected, model: "edited" },
      });
    }).pipe(Effect.provide(layer)),
);

it.effect.each([
  "edit first",
  "edit second",
  "unchanged picker",
  "text only",
  "completed",
] as const)("keeps two follow-ups with their shared queued compaction (%s)", (scenario) =>
  Effect.gen(function* () {
    const { engine, store, now, read, setStatus, send, defer } = yield* setup;
    yield* defer;
    const completed = scenario === "completed";
    if (!completed) yield* send("ahead");
    yield* send("one", true);
    yield* send("two", true);
    const queued = yield* read;
    const dependents = queued.runs.filter((r) => r.afterCompactionMessageId === "one:compact");
    expect(dependents.map((r) => r.userMessageId)).toEqual(["one", "two"]);
    const distinct = scenario === "edit first" || scenario === "edit second" || completed;
    const edited = dependents[scenario === "edit second" || completed ? 1 : 0]!;
    const selection = distinct ? { ...first, model: "edited" } : first;
    yield* engine.dispatch({
      type: "queued-run.edit",
      threadId,
      runId: edited.id,
      commandId: CommandId.make("edit"),
      ...(scenario === "text only" ? {} : { modelSelection: selection }),
      text: "edited",
    });
    const finish = (id: string) =>
      Effect.gen(function* () {
        const run = (yield* read).runs.find((r) => r.userMessageId === id)!;
        expect(run.status).toBe("starting");
        yield* store.apply({
          id: EventId.make("finish-" + id),
          type: "run.updated",
          threadId,
          runId: run.id,
          occurredAt: now,
          payload: { ...run, status: "completed", startedAt: now, completedAt: now },
        });
        yield* engine.resumeQueuedRuns;
        return run;
      });
    yield* setStatus("completed");
    yield* engine.resumeQueuedRuns;
    const switched = yield* read;
    if (!completed) expect((yield* finish("ahead")).modelSelection).toEqual(next);
    const compact = (yield* read).runs.find((r) => r.userMessageId === "one:compact")!;
    const target = distinct ? first : next;
    expect(compact.modelSelection).toEqual(target);
    yield* store.apply(
      turnItemUpdatedEvent(
        "completed-compaction",
        makeTurnItem(threadId, TurnItemId.make("compact"), now, {
          type: "compaction",
          driver: ProviderDriverKind.make("codex"),
          ordinal: 10,
          nodeId: compact.rootNodeId,
          runId: compact.id,
          providerThreadId: compact.providerThreadId,
        }),
      ),
    );
    yield* finish("one:compact");
    if (completed) {
      // The follow-up that kept its prerequisite has priority over the detached sibling.
      const snapshot = yield* read;
      const detached = snapshot.runs.find((r) => r.userMessageId === "one")!;
      expect(detached.afterCompactionMessageId).toBeUndefined();
      expect(snapshot.messages.find((m) => m.id === "one")?.followsThreadSelection).toBe(true);
      expect((yield* finish("two")).modelSelection).toEqual(selection);
      yield* finish("one");
      return;
    }
    const one = yield* finish("one");
    const two = yield* finish("two");
    expect([one.providerInstanceId, two.providerInstanceId]).toEqual([
      target.instanceId,
      target.instanceId,
    ]);
    if (distinct) {
      expect((edited.id === one.id ? one : two).modelSelection).toEqual(selection);
      expect((edited.id === one.id ? two : one).modelSelection).toEqual(first);
    }
    const queuedSelections = ["one:compact", "one", "two"].map((id) => {
      const run = switched.runs.find((r) => r.userMessageId === id)!;
      const message = switched.messages.find((m) => m.id === id)!;
      return message.followsThreadSelection ? switched.thread.modelSelection : run.modelSelection;
    });
    expect(queuedSelections.map((pick) => pick.instanceId)).toEqual([
      target.instanceId,
      target.instanceId,
      target.instanceId,
    ]);
  }).pipe(Effect.provide(layer)),
);

it.effect.each([
  "cross",
  "same",
  "unchanged picker",
  "text only",
  "held",
  "unchanged held",
  "send past hold",
  "steer",
  "send now",
  "unchanged steer",
  "clear",
  "side",
] as const)(
  "keeps compact-and-send together when the model changes before it starts (%s)",
  (scenario) =>
    Effect.gen(function* () {
      const { engine, store, now, read, setStatus, send, defer } = yield* setup;
      const outbox = yield* EffectOutboxV2;
      const c = { ...(scenario === "same" ? next : first), model: "C" };
      const held =
        scenario === "held" || scenario === "unchanged held" || scenario === "send past hold";
      const boundary = scenario === "clear" || scenario === "side" ? scenario : undefined;
      const restart =
        boundary !== undefined ||
        scenario === "steer" ||
        scenario === "send now" ||
        scenario === "unchanged steer";
      const cross =
        scenario === "cross" ||
        (held && scenario !== "unchanged held") ||
        (restart && scenario !== "unchanged steer");
      const distinct = cross || scenario === "same";
      const edited = { ...next, model: "edited" };
      yield* defer;
      yield* send("ahead", undefined, undefined, boundary);
      if (!held && !restart) yield* send("C", undefined, c);
      yield* send("after", true);
      yield* send("sibling", true);
      yield* setStatus("completed");
      yield* engine.resumeQueuedRuns;
      const switched = yield* read;
      expect(switched.thread.modelSelection).toEqual(next);
      expect(switched.messages.find((m) => m.id === "after:compact")?.followsThreadSelection).toBe(
        true,
      );
      const after = switched.runs.find((r) => r.userMessageId === "after")!;
      yield* engine.dispatch({
        type: "queued-run.edit",
        threadId,
        runId: after.id,
        commandId: CommandId.make("edit"),
        ...(scenario === "text only" ? {} : { modelSelection: distinct ? edited : next }),
        text: "edited",
      });
      const delivery = (id: string) =>
        Effect.gen(function* () {
          const snapshot = yield* read;
          const run = snapshot.runs.find((r) => r.userMessageId === id)!;
          const effects = yield* outbox.listByCommandId(
            CommandId.make(
              scenario === "send past hold" && id === "C"
                ? "send:C"
                : "command:system:start-queued:" + run.id,
            ),
          );
          const starts = effects.filter(
            (e) => e.request.type === "provider-turn.start" && e.request.runId === run.id,
          ).length;
          return { run, starts, thread: snapshot.thread.modelSelection };
        });
      const finish = (id: string) =>
        Effect.gen(function* () {
          const { run, starts } = yield* delivery(id);
          expect([run.status, starts]).toEqual(["starting", 1]);
          yield* store.apply({
            id: EventId.make("finish-" + id),
            type: "run.updated",
            threadId,
            runId: run.id,
            occurredAt: now,
            payload: { ...run, status: "completed", startedAt: now, completedAt: now },
          });
          yield* engine.resumeQueuedRuns;
          return run.modelSelection;
        });
      if (restart) {
        const target = switched.runs.find((r) => r.userMessageId === "ahead")!;
        const provider = switched.providerThreads.find((t) => t.id === target.providerThreadId)!;
        yield* (yield* ProviderSessionManagerV2).open({
          threadId,
          providerSessionId: provider.providerSessionId!,
          modelSelection: next,
          runtimePolicy: {
            cwd: process.cwd(),
            runtimeMode: "full-access",
            interactionMode: "default",
          },
        });
        yield* store.apply({
          type: "run.updated",
          id: EventId.make("ahead-running"),
          threadId,
          runId: target.id,
          occurredAt: now,
          payload: { ...target, status: "running", startedAt: now },
        });
        yield* store.apply({
          type: "provider-turn.updated",
          id: EventId.make("ahead-turn"),
          threadId,
          occurredAt: now,
          payload: {
            id: ProviderTurnId.make("ahead-turn"),
            providerThreadId: provider.id,
            nodeId: target.rootNodeId!,
            runAttemptId: target.activeAttemptId!,
            nativeTurnRef: null,
            ordinal: 1,
            status: "running",
            startedAt: now,
            completedAt: null,
          },
        });
        const source = boundary ? switched.runs.find((r) => r.userMessageId === "start")! : target;
        yield* store.apply(
          turnItemUpdatedEvent(
            "interrupted-compaction",
            withSummary(
              makeTurnItem(threadId, TurnItemId.make("interrupted-summary"), now, {
                type: "compaction",
                driver: ProviderDriverKind.make("claudeAgent"),
                ordinal: 8,
                nodeId: source.rootNodeId,
                runId: source.id,
                providerThreadId: source.providerThreadId,
              }),
              "saved before interruption",
            ),
          ),
        );
        if (scenario === "send now") {
          yield* store.apply(
            turnItemUpdatedEvent(
              "uncaptured-compaction",
              makeTurnItem(threadId, TurnItemId.make("newer-summary"), now, {
                type: "compaction",
                driver: ProviderDriverKind.make("claudeAgent"),
                ordinal: 9,
                nodeId: target.rootNodeId,
                runId: target.id,
                providerThreadId: target.providerThreadId,
              }),
            ),
          );
        }
        const commandId = CommandId.make("steer-C");
        const targetRunId = target.id;
        if (scenario === "send now") {
          yield* send("C", undefined, c);
          const queued = (yield* read).runs.find((r) => r.userMessageId === "C")!;
          yield* engine.dispatch({
            type: "queued-message.promote-to-steer",
            commandId,
            threadId,
            queuedRunId: queued.id,
            targetRunId,
            interrupt: true,
          });
        } else {
          yield* engine.dispatch({
            type: "message.dispatch",
            commandId,
            threadId,
            messageId: MessageId.make("C"),
            text: "C",
            attachments: [],
            modelSelection: c,
            dispatchMode: { type: "steer_active", targetRunId },
            createdBy: "user",
            creationSource: "web",
          });
        }
        const effects = yield* outbox.listByCommandId(commandId);
        expect(effects.filter((e) => e.request.type === "provider-turn.restart")).toHaveLength(1);
        if (cross) {
          const history = (yield* read).contextHandoffs.findLast(
            (h) => h.targetRunId === targetRunId,
          )?.history;
          if (boundary) {
            expect(history?.messages.some((m) => m.kind === "compaction")).toBe(false);
            expect(history?.messages.some((m) => m.text.includes("ahead"))).toBe(true);
            if (boundary === "clear")
              expect(history?.messages.some((m) => m.text === "start")).toBe(false);
            return;
          }
          expect(history?.messages[0]?.text).toContain("saved before interruption");
          expect(history?.coverage.includes("newer Claude compaction")).toBe(
            scenario === "send now",
          );
          expect(history?.messages.some((message) => message.text === "C")).toBe(false);
        }
        const restarted = (yield* read).runs.find((r) => r.id === targetRunId)!;
        expect(restarted).toMatchObject({
          status: "starting",
          modelSelection: c,
          userMessageId: "C",
        });
        yield* store.apply({
          type: "run.updated",
          id: EventId.make("restart-finished"),
          threadId,
          runId: targetRunId,
          occurredAt: now,
          payload: { ...restarted, status: "completed", startedAt: now, completedAt: now },
        });
        yield* engine.resumeQueuedRuns;
      } else if (held) {
        yield* engine.dispatch({
          type: "thread.stop",
          threadId,
          commandId: CommandId.make("stop"),
        });
        if (scenario === "send past hold") {
          yield* send("C", undefined, c);
        } else {
          yield* engine.dispatch({
            type: "provider.switch",
            threadId,
            commandId: CommandId.make("pick-c"),
            modelSelection: c,
          });
          yield* engine.dispatch({
            type: "queue.resume",
            threadId,
            commandId: CommandId.make("resume"),
          });
        }
      } else {
        expect(yield* finish("ahead")).toEqual(next);
      }
      if ((!held && !restart) || scenario === "send past hold") {
        expect((yield* delivery("C")).thread).toEqual(c);
        expect(yield* finish("C")).toEqual(c);
      }
      const compact = (yield* delivery("after:compact")).run;
      yield* store.apply(
        turnItemUpdatedEvent(
          "completed-compaction",
          makeTurnItem(threadId, TurnItemId.make("compact"), now, {
            type: "compaction",
            driver: ProviderDriverKind.make("codex"),
            ordinal: 10,
            nodeId: compact.rootNodeId,
            runId: compact.id,
            providerThreadId: compact.providerThreadId,
          }),
        ),
      );
      const selection = yield* finish("after:compact");
      const expected = distinct ? edited : c;
      expect(yield* finish("after")).toEqual(expected);
      expect(selection).toEqual(cross ? next : c);
      if (restart && cross) yield* send("later message");
      expect(yield* finish("sibling")).toEqual(cross ? next : expected);
      expect((yield* delivery("after")).starts).toBe(1);
      if (restart && cross) {
        // A later switch to a fresh receiver still needs the previous attempt's summary.
        yield* finish("later message");
        yield* send("switch again", undefined, claude);
        const snapshot = yield* read;
        const receiver = snapshot.runs.find((r) => r.userMessageId === "switch again")!;
        const history = snapshot.contextHandoffs.findLast(
          (h) => h.targetRunId === receiver.id,
        )?.history;
        expect(history?.messages[0]?.text).toContain("saved before interruption");
        expect(history?.messages.some((m) => m.text === "later message")).toBe(true);
        const sql = yield* SqlClient.SqlClient;
        yield* sql`UPDATE orchestration_v2_projection_turn_items
          SET payload_json = json_set(payload_json, '$.handoffSummary', ${" \t\n "})
          WHERE thread_id = ${threadId} AND turn_item_id = 'interrupted-summary'`;
        const fallback = yield* store.getProviderSwitchHistory(
          threadId,
          snapshot.runs.map((r) => r.id),
          { excludeSideSessions: [] },
        );
        expect(summarizedHistory(fallback, "full_thread_summary")).toBeUndefined();
        expect(
          fallback.some((m) => "type" in m && m.type === "user_message" && m.text === "start"),
        ).toBe(true);
      }
    }).pipe(Effect.provide(Layer.merge(layer, SqlitePersistence.layerMemory))),
);

it.effect.each([false, true])(
  "keeps the schedule’s explicit model across a switch (override=%s)",
  (override) =>
    Effect.gen(function* () {
      const { engine, read, setStatus, defer } = yield* setup;
      yield* defer;
      yield* engine.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("send:later"),
        messageId: MessageId.make("later"),
        threadId,
        text: "later",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        scheduledTaskId: ScheduledTaskId.make("task"),
        ...(override ? { modelSelection: first } : {}),
        createdBy: "user",
        creationSource: "web",
      });
      yield* setStatus("completed");
      yield* engine.resumeQueuedRuns;
      expect((yield* read).runs.find((run) => run.userMessageId === "later")).toMatchObject({
        status: "starting",
        modelSelection: override ? first : next,
      });
    }).pipe(Effect.provide(layer)),
);

it.effect.each([false, true])(
  "resolves the picker when a send beats the run-end switch (distinct=%s)",
  (distinct) =>
    Effect.gen(function* () {
      const { read, setStatus, send, defer } = yield* setup;
      yield* defer;
      yield* setStatus("completed");
      const pick = distinct ? { ...first, model: "another" } : first;
      yield* send("later", undefined, pick);
      const snapshot = yield* read;
      expect(snapshot.thread.pendingModelSelection).toBeUndefined();
      expect(snapshot.runs.find((run) => run.userMessageId === "later")).toMatchObject({
        status: "starting",
        modelSelection: distinct ? pick : next,
      });
    }).pipe(Effect.provide(layer)),
);

it.effect("keeps an unchanged picker following a queued switch during preflight", () =>
  Effect.gen(function* () {
    const { read, setStatus, send, defer, store, now, engine } = yield* setup;
    const c = { ...first, model: "C" };
    yield* defer;
    yield* send("C", undefined, c);
    yield* setStatus("completed");
    yield* send("later", undefined, first);
    const running = (yield* read).runs.find((run) => run.userMessageId === "C")!;
    expect(running).toMatchObject({ status: "starting", modelSelection: c });
    yield* store.apply({
      type: "run.updated",
      id: EventId.make("finish-C"),
      threadId,
      runId: running.id,
      occurredAt: now,
      payload: { ...running, status: "completed", startedAt: now, completedAt: now },
    });
    yield* engine.resumeQueuedRuns;
    expect((yield* read).runs.find((run) => run.userMessageId === "later")).toMatchObject({
      status: "starting",
      modelSelection: c,
    });
  }).pipe(Effect.provide(layer)),
);
