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
import {
  IDLE_COMPACTION_TEXT,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2IdleCompaction,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const layerTest = ProjectionStore.layer.pipe(
  Layer.provide(NodeCrypto.layerDigest),
  Layer.provideMerge(SqlitePersistence.layerMemory),
);

const instanceId = ProviderInstanceId.make("claudeAgent");
const driver = ProviderDriverKind.make("claudeAgent");
const modelSelection = { instanceId, model: "claude-opus-5-5" };
const threadId = ThreadId.make("thread:last-compaction");
const at = (minute: number) => DateTime.makeUnsafe(Date.UTC(2026, 11, 10, 12, minute));

const created: OrchestrationV2DomainEvent = {
  id: EventId.make("created"),
  type: "thread.created",
  threadId,
  occurredAt: at(0),
  payload: {
    createdBy: "user",
    creationSource: "web",
    id: threadId,
    projectId: ProjectId.make("project"),
    title: "Coordinator",
    providerInstanceId: instanceId,
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
    forkedFrom: null,
    createdAt: at(0),
    updatedAt: at(0),
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  },
};

/** A completed run whose prompt is `prompt`, with a compaction item that saw `beforeTokens`. */
const compactedRun = (
  name: string,
  minute: number,
  beforeTokens: number | undefined,
  prompt:
    | { readonly kind: "work" }
    | { readonly kind: "compact"; readonly idleCompaction?: OrchestrationV2IdleCompaction },
  status: "completed" | "running" = "completed",
  itemDriver = driver,
): ReadonlyArray<OrchestrationV2DomainEvent> => {
  const runId = RunId.make(`run:${name}`);
  const messageId = MessageId.make(`message:${name}`);
  const nodeId = NodeId.make(`node:${name}`);
  return [
    {
      id: EventId.make(`run:${name}`),
      type: "run.updated",
      threadId,
      runId,
      occurredAt: at(minute),
      payload: {
        id: runId,
        threadId,
        ordinal: minute + 1,
        providerInstanceId: instanceId,
        modelSelection,
        providerThreadId: null,
        userMessageId: messageId,
        rootNodeId: nodeId,
        activeAttemptId: null,
        status: "completed",
        requestedAt: at(minute),
        startedAt: at(minute),
        completedAt: at(minute),
        checkpointId: null,
        contextHandoffId: null,
      },
    },
    {
      id: EventId.make(`message:${name}`),
      type: "message.updated",
      threadId,
      occurredAt: at(minute),
      payload: {
        id: messageId,
        threadId,
        runId,
        nodeId,
        role: "user",
        text: prompt.kind === "work" ? "Coordinate the children" : IDLE_COMPACTION_TEXT,
        attachments: [],
        streaming: false,
        // T3's own compactions come from the server as the agent.
        createdBy: prompt.kind === "work" ? "user" : "agent",
        creationSource: prompt.kind === "work" ? "web" : "server",
        ...(prompt.kind === "compact" && prompt.idleCompaction !== undefined
          ? { idleCompaction: prompt.idleCompaction }
          : {}),
        createdAt: at(minute),
        updatedAt: at(minute),
      },
    },
    {
      id: EventId.make(`compaction:${name}`),
      type: "turn-item.updated",
      threadId,
      occurredAt: at(minute),
      payload: {
        id: TurnItemId.make(`compaction:${name}`),
        threadId,
        runId,
        nodeId,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        type: "compaction",
        driver: itemDriver,
        status,
        title: "Context compacted",
        startedAt: at(minute),
        completedAt: status === "completed" ? at(minute) : null,
        updatedAt: at(minute),
        ...(beforeTokens === undefined ? {} : { beforeTokenCount: beforeTokens }),
      },
    },
  ];
};

it.effect("reads the size of the thread's last compaction, skipping T3's pre-expiry ones", () =>
  Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const apply = (events: ReadonlyArray<OrchestrationV2DomainEvent>) =>
      Effect.forEach(events, (event) => store.apply(event), { discard: true });
    yield* apply([created]);
    assert.isNull(yield* store.getLastCompactionTokens(threadId));

    // An early `/compact` at 75K is too small to set the point, so the fallback applies.
    yield* apply(compactedRun("early", 0, 75_000, { kind: "work" }));
    assert.isNull(yield* store.getLastCompactionTokens(threadId));

    // Claude auto-compacted during ordinary work.
    yield* apply(compactedRun("auto", 1, 140_000, { kind: "work" }));
    assert.equal(yield* store.getLastCompactionTokens(threadId), 140_000);

    // Idle compactions, current and legacy (no marker), would pull the point down to themselves.
    yield* apply(
      compactedRun("idle", 2, 120_000, { kind: "compact", idleCompaction: "beforeCacheExpires" }),
    );
    yield* apply(compactedRun("legacy-idle", 3, 110_000, { kind: "compact" }));
    assert.equal(yield* store.getLastCompactionTokens(threadId), 140_000);

    // A compact-first send (contextPolicy "compact") is the agent's own milestone compaction.
    yield* apply(
      compactedRun("milestone", 4, 150_000, { kind: "compact", idleCompaction: "onReturn" }),
    );
    assert.equal(yield* store.getLastCompactionTokens(threadId), 150_000);

    // Running compactions and ones without a recorded size do not count.
    yield* apply(compactedRun("running", 5, 160_000, { kind: "work" }, "running"));
    yield* apply(compactedRun("unsized", 6, undefined, { kind: "work" }));
    // A compaction by another provider before a switch is not where Claude compacts.
    yield* apply(
      compactedRun(
        "codex",
        7,
        200_000,
        { kind: "work" },
        "completed",
        ProviderDriverKind.make("codex"),
      ),
    );
    assert.equal(yield* store.getLastCompactionTokens(threadId), 150_000);
  }).pipe(Effect.provide(layerTest)),
);
