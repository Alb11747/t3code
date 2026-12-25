import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import {
  buildBoundedThreadProjection,
  THREAD_HISTORY_PAGE_POLICY,
  THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
} from "./threadHistoryPaging.ts";

const layerTest = ProjectionStore.layer.pipe(
  Layer.provide(NodeCrypto.layerDigest),
  Layer.provideMerge(SqlitePersistence.layerMemory),
);

const instanceId = ProviderInstanceId.make("claudeAgent");
const modelSelection = { instanceId, model: "claude-opus-5-5" };
const at = (minute: number) => DateTime.makeUnsafe(Date.UTC(2026, 11, 11, 12, minute));
const parentId = ThreadId.make("thread:fork-window:parent");
const forkId = ThreadId.make("thread:fork-window:fork");

const threadCreated = (
  threadId: ThreadId,
  forkedFrom: RunId | null,
): OrchestrationV2DomainEvent => ({
  id: EventId.make(`created:${threadId}`),
  type: "thread.created",
  threadId,
  occurredAt: at(0),
  payload: {
    createdBy: "user",
    creationSource: "web",
    id: threadId,
    projectId: ProjectId.make("project:fork-window"),
    title: threadId,
    providerInstanceId: instanceId,
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: null,
    lineage:
      forkedFrom === null
        ? { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId }
        : { parentThreadId: parentId, relationshipToParent: "fork", rootThreadId: parentId },
    forkedFrom: forkedFrom === null ? null : { type: "run", threadId: parentId, runId: forkedFrom },
    createdAt: at(0),
    updatedAt: at(0),
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  },
});

/** One completed run: a user's turn start followed by `agentRows` assistant rows. */
const userTurn = (
  threadId: ThreadId,
  ordinal: number,
  agentRows: number,
): ReadonlyArray<OrchestrationV2DomainEvent> => {
  const runId = RunId.make(`run:${threadId}:${ordinal}`);
  const nodeId = NodeId.make(`node:${threadId}:${ordinal}`);
  const userMessageId = MessageId.make(`message:${threadId}:${ordinal}:user`);
  const item = (index: number) =>
    ({
      id: TurnItemId.make(`turn-item:${threadId}:${ordinal}:${index}`),
      threadId,
      runId,
      nodeId,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: ordinal * 10_000 + index,
      status: "completed",
      title: null,
      startedAt: at(ordinal),
      completedAt: at(ordinal),
      updatedAt: at(ordinal),
    }) as const;
  return [
    {
      id: EventId.make(`run:${threadId}:${ordinal}`),
      type: "run.updated",
      threadId,
      runId,
      occurredAt: at(ordinal),
      payload: {
        id: runId,
        threadId,
        ordinal,
        providerInstanceId: instanceId,
        modelSelection,
        providerThreadId: null,
        userMessageId,
        rootNodeId: nodeId,
        activeAttemptId: null,
        status: "completed",
        requestedAt: at(ordinal),
        startedAt: at(ordinal),
        completedAt: at(ordinal),
        checkpointId: null,
        contextHandoffId: null,
      },
    },
    {
      id: EventId.make(`item:${threadId}:${ordinal}:user`),
      type: "turn-item.updated",
      threadId,
      runId,
      occurredAt: at(ordinal),
      payload: {
        ...item(0),
        type: "user_message",
        createdBy: "user",
        creationSource: "web",
        messageId: userMessageId,
        inputIntent: "turn_start",
        text: "Start",
        attachments: [],
      },
    },
    ...Array.from({ length: agentRows }, (_, index): OrchestrationV2DomainEvent => ({
      id: EventId.make(`item:${threadId}:${ordinal}:${index + 1}`),
      type: "turn-item.updated",
      threadId,
      runId,
      occurredAt: at(ordinal),
      payload: {
        ...item(index + 1),
        type: "assistant_message",
        messageId: MessageId.make(`message:${threadId}:${ordinal}:${index + 1}`),
        text: `Step ${index + 1}`,
        streaming: false,
      },
    })),
  ];
};

// Dec 11, 2026: the history export found a fork whose bounded snapshot served 153 of its 616
// rows with hasMoreHistory false. The parent's last turn was longer than a whole-turn window, so
// its rows were read with the item row limit, while the fork's own user turn made the page use
// the whole-turn limits and take every row it was given.
it.effect("pages a fork's bounded snapshot into an inherited turn longer than a window", () =>
  Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const parentRows = THREAD_HISTORY_PAGE_POLICY.maxTurnItems + 40;
    const parentTurn = userTurn(parentId, 1, parentRows);
    yield* Effect.forEach(
      [
        threadCreated(parentId, null),
        ...parentTurn,
        threadCreated(forkId, RunId.make(`run:${parentId}:1`)),
        ...userTurn(forkId, 1, 20),
      ],
      (event) => store.apply(event),
      { discard: true },
    );

    const full = yield* store.getThreadSnapshot(forkId);
    // The parent's user turn and its rows, the fork marker, and the fork's own turn.
    assert.equal(full.projection.visibleTurnItems.length, parentRows + 1 + 1 + 21);

    const window = yield* store.getThreadSnapshotWindow(forkId, {
      rowLimit: THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
      userTurnLimit: THREAD_HISTORY_PAGE_POLICY.maxUserTurns,
    });
    const bounded = buildBoundedThreadProjection({
      projection: window.projection,
      snapshotSequence: window.snapshotSequence,
    });
    assert.isTrue(bounded.hasMoreHistory);

    // Paging older history from the snapshot's cursor reaches every visible row once.
    const seen = bounded.projection.visibleTurnItems.map((row) => row.sourceItemId);
    let cursor = bounded.historyCursor;
    for (let pages = 0; cursor !== null; pages += 1) {
      assert.isBelow(pages, 20, "history paging stopped advancing");
      const page = yield* store.getThreadHistoryPage(forkId, cursor);
      seen.unshift(...page.items.map((row) => row.sourceItemId));
      cursor = page.hasMoreHistory ? page.nextCursor : null;
    }
    assert.deepEqual(
      seen,
      full.projection.visibleTurnItems.map((row) => row.sourceItemId),
    );

    // Web and desktop clients open threads with deferred turn work.
    const deferred = yield* store.getThreadSnapshotWindow(forkId, {
      rowLimit: THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
      userTurnLimit: THREAD_HISTORY_PAGE_POLICY.maxUserTurns,
      deferWork: "turn",
    });
    assert.isTrue(
      buildBoundedThreadProjection({
        projection: deferred.projection,
        snapshotSequence: deferred.snapshotSequence,
      }).hasMoreHistory,
    );
  }).pipe(Effect.provide(layerTest)),
);
