import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
  OrchestrationV2RuntimeRequest,
  ProjectId,
  RunId,
  RuntimeRequestId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import type { ThreadManagementServiceShape } from "./ThreadManagementService.ts";

type Read = ThreadManagementServiceShape["getProjectThreadRecords"];
type Target = { readonly projectId: ProjectId; readonly threadId: ThreadId };

// A completion can be steered into an unrelated send. Only a completion that started
// the turn (or its restart) gives the delegating parent that turn's questions.
export function isCompletionWake(
  run: OrchestrationV2Run,
  anchorId: RunId,
  runs: ReadonlyMap<RunId, OrchestrationV2Run>,
  messages: ReadonlyMap<RunId | null, ReadonlyArray<OrchestrationV2ConversationMessage>>,
) {
  let current = run;
  while (current.id !== anchorId) {
    const parentId =
      current.restartContinuationOfRunId ??
      messages.get(current.id)?.find((message) => message.id === current.userMessageId)
        ?.delegatedCompletion?.parentRunId;
    const parent = parentId === undefined ? undefined : runs.get(parentId);
    if (parent === undefined || parent.ordinal >= current.ordinal) return false;
    current = parent;
  }
  return true;
}

export const pendingQuestionsByRun = Effect.fn("ThreadManagementService.pendingQuestionsByRun")(
  function* (
    read: Read,
    input: Target,
    runtimeRequests: ReadonlyArray<OrchestrationV2RuntimeRequest>,
  ) {
    const questions = runtimeRequests.filter(
      (request) =>
        request.kind === "user_input" &&
        request.status === "pending" &&
        request.responseCapability.type === "live",
    );
    const firstByRun = new Map<RunId, RuntimeRequestId>();
    if (questions.length === 0) return firstByRun;
    // A request inherits its run from its node. Several runs can share the linked thread.
    const { nodes } = yield* read(input, ["nodes"], {
      nodeIds: questions.map((request) => request.nodeId),
    });
    const runByNode = new Map(nodes.map((node) => [node.id, node.runId]));
    for (const request of questions) {
      const runId = runByNode.get(request.nodeId);
      if (runId != null && !firstByRun.has(runId)) firstByRun.set(runId, request.id);
    }
    return firstByRun;
  },
);

export const pendingRunQuestion = Effect.fn("ThreadManagementService.pendingRunQuestion")(
  function* (read: Read, input: Target, runId: RunId) {
    const { runtimeRequests } = yield* read(input, ["runtimeRequests"], {
      runtimeRequestStatuses: ["pending"],
    });
    const questions = yield* pendingQuestionsByRun(read, input, runtimeRequests);
    return questions.get(runId) ?? null;
  },
);
