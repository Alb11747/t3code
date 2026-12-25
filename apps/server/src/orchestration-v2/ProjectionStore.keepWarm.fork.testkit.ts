import { assert } from "@effect/vitest";
import {
  EventId,
  MessageId,
  NodeId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  IDLE_COMPACTION_TEXT,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { ProjectionStoreV2, threadShellFromProjection } from "./ProjectionStore.ts";

export const verifyKeepWarmShell = Effect.fn("verifyKeepWarmShell")(function* (
  threadId: ThreadId,
  compact: boolean,
) {
  const store = yield* ProjectionStoreV2;
  const initial = yield* store.getThreadProjection(threadId);
  const first = initial.runs[0]!;
  const completedRun = {
    ...first,
    status: "completed" as const,
    completedAt: initial.updatedAt,
  };
  const at = compact ? DateTime.add(initial.updatedAt, { seconds: 1 }) : initial.updatedAt;
  const run = {
    ...first,
    ...(compact
      ? {
          id: RunId.make("keep-warm:compaction-run"),
          ordinal: first.ordinal + 1,
          userMessageId: MessageId.make("keep-warm:compact-message"),
          rootNodeId: null,
          requestedAt: at,
          startedAt: at,
        }
      : {}),
    status: "running" as const,
    completedAt: null,
  };
  if (compact) {
    yield* store.apply({
      id: EventId.make("keep-warm:completed-run"),
      type: "run.updated",
      threadId,
      occurredAt: completedRun.completedAt,
      payload: completedRun,
    });
  }
  yield* store.apply({
    id: EventId.make("keep-warm:run"),
    type: compact ? "run.created" : "run.updated",
    threadId,
    occurredAt: at,
    payload: run,
  });
  if (compact) {
    yield* store.apply({
      id: EventId.make("keep-warm:compact-message"),
      type: "message.updated",
      threadId,
      occurredAt: at,
      payload: {
        id: run.userMessageId,
        threadId,
        runId: run.id,
        nodeId: run.rootNodeId,
        role: "user",
        text: IDLE_COMPACTION_TEXT,
        createdBy: "agent",
        creationSource: "server",
        attachments: [],
        streaming: false,
        createdAt: at,
        updatedAt: at,
      },
    });
  }
  const notice: Extract<OrchestrationV2TurnItem, { type: "system_notice" }> = {
    ...initial.turnItems[0]!,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    id: TurnItemId.make("keep-warm:notice"),
    runId: run.id,
    type: "system_notice" as const,
    title: "Stalled to keep cache warm",
    status: "running" as const,
    message: "Stalled to keep cache warm",
    keepWarm: {
      ...(compact ? { kind: "pin" as const, protectedReserve: true as const } : {}),
      resetAt: "2026-11-03T16:00:00Z",
      releaseAt: "2026-11-03T15:59:00Z",
    },
  };
  let sequence = 0;
  const update = (payload: typeof notice) =>
    store.apply({
      id: EventId.make(`keep-warm:notice:${sequence++}`),
      type: "turn-item.updated",
      threadId,
      occurredAt: at,
      payload,
    });
  const assertStalled = Effect.fnUntraced(function* (expected: boolean, finished = false) {
    const listed = (yield* store.getShellSnapshot()).threads.find((shell) => shell.id === threadId);
    const direct = threadShellFromProjection(yield* store.getThreadProjection(threadId));
    for (const shell of [yield* store.getThreadShell(threadId), listed, direct]) {
      assert.equal(shell?.keepWarmStalled ?? false, expected);
      assert.deepEqual(shell?.keepWarmHold ?? null, expected ? notice.keepWarm : null);
      assert.equal(shell?.activeRunId, !finished && (expected || !compact) ? run.id : null);
      if (compact) {
        assert.equal(shell?.latestRunId, completedRun.id);
        assert.equal(shell?.status, "completed");
        assert.deepEqual(shell?.latestRunCompletedAt, completedRun.completedAt);
        assert.equal(shell?.activityRunStatus, expected ? "running" : null);
      }
    }
  });
  yield* assertStalled(false);
  yield* update({ ...notice, runId: RunId.make("keep-warm:older-run") });
  yield* assertStalled(false);
  yield* update(notice);
  yield* assertStalled(true);
  yield* update({ ...notice, status: "completed", completedAt: at });
  yield* assertStalled(false);
  yield* update(notice);
  yield* store.apply({
    id: EventId.make("keep-warm:run-completed"),
    type: "run.updated",
    threadId,
    occurredAt: at,
    payload: { ...run, status: "completed", completedAt: at },
  });
  yield* assertStalled(false, true);

  // A native subagent has no run, so its wait shows on the parent, also once the parent is idle.
  const subagentThreadId = ThreadId.make("keep-warm:native-subagent");
  const routerHold = { ...notice.keepWarm!, subagentThreadId };
  const {
    keepWarm: _keepWarm,
    message: _message,
    ...item
  } = { ...notice, id: TurnItemId.make("keep-warm:subagent") };
  for (const held of [true, false]) {
    yield* store.apply({
      id: EventId.make(`keep-warm:subagent:${held}`),
      type: "turn-item.updated",
      threadId,
      occurredAt: at,
      payload: {
        ...item,
        type: "subagent",
        subagentId: NodeId.make("keep-warm:subagent"),
        origin: "provider_native",
        driver: ProviderDriverKind.make("claudeAgent"),
        providerInstanceId: initial.thread.providerInstanceId,
        childThreadId: subagentThreadId,
        prompt: "Review the change.",
        result: null,
        ...(held ? { routerHold } : {}),
      },
    });
    const listed = (yield* store.getShellSnapshot()).threads.find((shell) => shell.id === threadId);
    const direct = threadShellFromProjection(yield* store.getThreadProjection(threadId));
    for (const shell of [yield* store.getThreadShell(threadId), listed, direct]) {
      assert.isNull(shell?.activeRunId);
      assert.deepEqual(shell?.keepWarmHold ?? null, held ? routerHold : null);
    }
    // A stalled-only thread list reads just these threads.
    const indexed = (yield* store.listActiveShellIndex()).find(({ id }) => id === threadId);
    assert.isTrue(indexed?.mayBeLive);
  }
});
