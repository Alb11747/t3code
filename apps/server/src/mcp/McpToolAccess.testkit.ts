import { ProjectId, RunId, ThreadId, NodeId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ThreadProjection,
  OrchestrationV2ThreadShell,
  OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId, ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { ProviderInteractionMode, RuntimeMode } from "@t3tools/contracts/providerPolicy";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";

const EPOCH = DateTime.makeUnsafe("2026-01-01T00:00:00.000Z");

export const liveThreadShell = (
  id: ThreadId,
  modes: {
    readonly runtimeMode?: RuntimeMode;
    readonly interactionMode?: ProviderInteractionMode;
    readonly activeRunId?: RunId | null;
  } = {},
): OrchestrationV2ThreadShell => {
  const providerInstanceId = ProviderInstanceId.make("codex");
  return {
    id,
    projectId: ProjectId.make("project:mcp-test"),
    title: id,
    providerInstanceId,
    modelSelection: { instanceId: providerInstanceId, model: "gpt-5" },
    runtimeMode: modes.runtimeMode ?? "full-access",
    interactionMode: modes.interactionMode ?? "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
    activeProviderThreadId: null,
    lineage: { rootThreadId: id, parentThreadId: null, relationshipToParent: null },
    forkedFrom: null,
    latestRunId: null,
    activeRunId: modes.activeRunId === undefined ? RunId.make("run:mcp-test") : modes.activeRunId,
    status: "running",
    pendingRuntimeRequest: null,
    latestVisibleMessage: null,
    latestUserMessageAt: null,
    hasActionableProposedPlan: false,
    itemCount: 0,
    visibleItemCount: 0,
    createdAt: EPOCH,
    updatedAt: EPOCH,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  };
};

export const liveThreadsLayer = Layer.effect(
  ThreadManagement.ThreadManagementService,
  Effect.map(ThreadManagement.ThreadManagementService, (real) =>
    ThreadManagement.ThreadManagementService.of({
      ...real,
      getThreadShell: (threadId) => Effect.succeed(liveThreadShell(threadId)),
    }),
  ),
).pipe(
  Layer.provide(McpToolkitSupport.makeMcpTestBaseLayer({ name: "mcp-tool-access-live-threads" })),
);

export const idleThreadProjection = (
  shell: OrchestrationV2ThreadShell,
): OrchestrationV2ThreadProjection => {
  const {
    status: _status,
    activeRunId: _activeRunId,
    latestRunId: _latestRunId,
    pendingRuntimeRequest: _pendingRuntimeRequest,
    latestVisibleMessage: _latestVisibleMessage,
    latestUserMessageAt: _latestUserMessageAt,
    hasActionableProposedPlan: _hasActionableProposedPlan,
    itemCount: _itemCount,
    visibleItemCount: _visibleItemCount,
    lastVisitedAt,
    ...thread
  } = shell;
  return {
    thread: { ...thread, lastVisitedAt: lastVisitedAt ?? null },
    runs: [],
    attempts: [],
    nodes: [],
    subagents: [],
    providerSessions: [],
    providerThreads: [],
    providerTurns: [],
    runtimeRequests: [],
    messages: [],
    plans: [],
    turnItems: [],
    checkpointScopes: [],
    checkpoints: [],
    contextHandoffs: [],
    contextTransfers: [],
    visibleTurnItems: [],
    updatedAt: shell.updatedAt,
  };
};

export const completedDelegatedTask = (parent: OrchestrationV2ThreadShell, requestId: string) => {
  const key = encodeURIComponent(`command:${parent.id}:delegate-task:${requestId}`);
  return {
    id: NodeId.make(`node:delegated-task:${key}`),
    threadId: parent.id,
    runId: null,
    parentNodeId: NodeId.make("node:parent"),
    origin: "app_owned",
    createdBy: "agent",
    driver: ProviderDriverKind.make("codex"),
    providerInstanceId: parent.providerInstanceId,
    providerThreadId: null,
    childThreadId: ThreadId.make(`thread:delegated-task:${key}`),
    nativeTaskRef: null,
    prompt: "Run the task.",
    title: null,
    model: null,
    status: "completed",
    result: requestId,
    completionDelivery: { state: "acknowledged", observedByRunId: null },
    startedAt: null,
    completedAt: parent.updatedAt,
    updatedAt: parent.updatedAt,
  } satisfies OrchestrationV2Subagent;
};
