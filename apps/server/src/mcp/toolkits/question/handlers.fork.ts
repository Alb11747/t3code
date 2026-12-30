import {
  NodeId,
  RuntimeRequestId,
  type ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as SecureRandom from "effect/crypto/SecureRandom";

import * as EventSink from "../../../orchestration-v2/EventSink.ts";
import { isPendingMessageUserInput } from "../../../orchestration-v2/IdleCompaction.ts";
import * as ProjectionStore from "../../../orchestration-v2/ProjectionStore.ts";
import * as ThreadCommandExecutor from "../../../orchestration-v2/ThreadCommandExecutor.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { dispatchFailure, newCommandId, readCaller, unavailable } from "../../threadAccess.ts";
import { type AskedQuestion, OPEN_CARD_NEXT, QuestionToolkit } from "./tools.fork.ts";

const notActive = () =>
  new OrchestratorMcpFailure({
    code: "parent_not_active",
    message:
      "Asking the user requires a running turn of this thread. Name the question in your reply.",
  });

const sameQuestions = (
  asked: ReadonlyArray<AskedQuestion>,
  open: ReadonlyArray<{ readonly question: string }>,
) =>
  asked.length === open.length &&
  asked.every(({ question }, index) => question === open[index]?.question);

const make = Effect.gen(function* () {
  const threadCommands = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const store = yield* ProjectionStore.ProjectionStoreV2;
  const sink = yield* EventSink.EventSinkV2;
  const ids = yield* IdAllocator.IdAllocatorV2;

  /**
   * Saves the same records as a Codex async question, so answering, dismissing, restarts and
   * notifications need nothing of their own. Runs under the thread's lock: two calls with one
   * question post one card, and a turn that ends meanwhile gets none.
   */
  const ask = Effect.fn("QuestionToolkit.ask")(function* (
    threadId: ThreadId,
    providerInstanceId: ProviderInstanceId,
    asked: ReadonlyArray<AskedQuestion>,
  ) {
    const { runtimeRequests } = yield* store.getThreadRecords(threadId, ["runtimeRequests"], {
      runtimeRequestStatuses: ["pending"],
    });
    const open = runtimeRequests.filter(isPendingMessageUserInput);
    for (const { id } of open) {
      const { item } = yield* store.getRuntimeResponseContext(threadId, id);
      if (item?.type === "user_input_request" && sameQuestions(asked, item.questions)) {
        const others = open.filter((other) => other.id !== id);
        return { requestId: id, openRequestIds: others.map((other) => other.id) };
      }
    }

    const { run, providerThread, providerTurn } = yield* store.getRunningTurnContext(threadId);
    if (
      run === undefined ||
      run.activeAttemptId === null ||
      run.rootNodeId === null ||
      run.providerInstanceId !== providerInstanceId
    )
      return yield* notActive();

    const key = yield* (yield* SecureRandom.SecureRandom).uuidV4();
    const requestId = RuntimeRequestId.make(`runtime-request:ask-question:${key}`);
    const nodeId = NodeId.make(`node:ask-question:${key}`);
    const now = yield* DateTime.now;
    const provider = {
      providerThreadId: providerThread?.id ?? null,
      providerTurnId: providerTurn?.id ?? null,
    };
    const envelope = {
      threadId,
      runId: run.id,
      nodeId,
      providerInstanceId: run.providerInstanceId,
      occurredAt: now,
    };
    const events: ReadonlyArray<Omit<OrchestrationV2DomainEvent, "id">> = [
      {
        ...envelope,
        type: "node.updated",
        payload: {
          ...provider,
          id: nodeId,
          threadId,
          runId: run.id,
          parentNodeId: run.rootNodeId,
          rootNodeId: run.rootNodeId,
          kind: "user_input_request",
          status: "waiting",
          countsForRun: false,
          nativeItemRef: null,
          runtimeRequestId: requestId,
          checkpointScopeId: null,
          startedAt: now,
          completedAt: null,
        },
      },
      {
        ...envelope,
        type: "runtime-request.updated",
        payload: {
          id: requestId,
          nodeId,
          providerTurnId: provider.providerTurnId,
          nativeRequestRef: null,
          kind: "user_input",
          status: "pending",
          responseCapability: { type: "message" },
          createdAt: now,
          resolvedAt: null,
        },
      },
      {
        ...envelope,
        type: "turn-item.updated",
        payload: {
          ...provider,
          id: TurnItemId.make(`turn-item:ask-question:${key}`),
          threadId,
          runId: run.id,
          nodeId,
          nativeItemRef: null,
          parentItemId: null,
          // EventSink allocates the real position.
          ordinal: 0,
          status: "waiting",
          title: null,
          startedAt: now,
          completedAt: null,
          updatedAt: now,
          type: "user_input_request",
          requestId,
          responseMode: "message",
          questions: asked.map(({ question, header, options, multiSelect }, index) => ({
            id: `question-${index + 1}`,
            header: header ?? "Question",
            question,
            options: (options ?? []).map(({ label, description }) => ({
              label,
              description: description ?? label,
            })),
            ...(multiSelect === undefined ? {} : { multiSelect }),
          })),
        },
      },
    ];
    const { committed } = yield* sink.writeIfRunCurrent({
      threadId,
      runId: run.id,
      activeAttemptId: run.activeAttemptId,
      expectedStatus: "running",
      // A stop that settles the run cancels the questions it finds, so none may follow it.
      unlessInterruptRequested: {
        requestId: ids.derive.runSignalTurnItem({ runId: run.id, signal: "interrupt-request" }),
        resultId: ids.derive.runSignalTurnItem({ runId: run.id, signal: "interrupt-result" }),
      },
      events: yield* Effect.forEach(events, (event) =>
        ids.allocate
          .event({ threadId })
          .pipe(Effect.map((id) => ({ ...event, id }) as OrchestrationV2DomainEvent)),
      ),
    });
    if (!committed) return yield* notActive();
    return { requestId, openRequestIds: open.map(({ id }) => id) };
  });

  return {
    t3_ask_user: McpToolAccess.actsAsCaller(({ questions, withdraw }) =>
      Effect.gen(function* () {
        if (questions === undefined && withdraw === undefined)
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "Pass `questions` to ask, or `withdraw` with a requestId.",
          });
        const { thread } = yield* McpInvocationContext.requireThreadScope(
          yield* McpInvocationContext.McpInvocationContext,
          "t3_ask_user",
        );
        if (withdraw !== undefined) {
          const { threads } = yield* readCaller();
          yield* threads
            .dispatch({
              type: "thread.user-input.dismiss",
              commandId: yield* newCommandId(),
              threadId: thread.threadId,
              requestId: withdraw,
            })
            .pipe(Effect.mapError(dispatchFailure));
        }
        if (questions === undefined) return {};
        const { requestId, openRequestIds } = yield* threadCommands
          .withLock(thread.threadId, ask(thread.threadId, thread.providerInstanceId, questions))
          .pipe(
            Effect.mapError((error) =>
              error._tag === "OrchestratorMcpFailure" ? error : unavailable(),
            ),
          );
        return {
          requestId,
          ...(openRequestIds.length === 0 ? {} : { openRequestIds }),
          next: OPEN_CARD_NEXT,
        };
      }),
    ),
  } satisfies McpToolAccess.Handlers<typeof QuestionToolkit.tools>;
});

export const layer = McpToolAccess.toLayer(QuestionToolkit, make);
