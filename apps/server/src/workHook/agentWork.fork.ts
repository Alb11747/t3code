/**
 * Fork: when T3 asks the owner's work hook whether an agent may start work on a model: once before
 * an agent's or a schedule's request creates anything, and again before each such turn starts. A
 * person's own turn is never asked.
 */
import type { AgentWork } from "@t3tools/contracts/agentWork.fork";
import {
  isCompactionCommandMessage,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type OrchestrationV2ServerCommand,
} from "@t3tools/contracts/orchestrationV2";
import { isThreadMoveMessage } from "@t3tools/contracts/orchestratorMcp";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ProjectId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Predicate from "effect/Predicate";

import type { ProjectionStoreV2Shape } from "../orchestration-v2/ProjectionStore.ts";

type Message = OrchestrationV2ConversationMessage;

/** What the calling agent said about the work, from its tool call to the message it creates. */
export const CurrentAgentWork = Context.Reference<AgentWork | undefined>(
  "t3/workHook/CurrentAgentWork",
  { defaultValue: () => undefined },
);

export interface AgentWorkQuestion {
  readonly trigger: "agent" | "schedule" | "resume";
  readonly projectId: ProjectId;
  readonly thread: {
    readonly id: ThreadId | null;
    readonly title: string | null;
    readonly isNew: boolean;
  };
  readonly modelSelection: ModelSelection;
  readonly accountChoice: OrchestrationV2AppThread["accountChoice"];
  readonly messages: ReadonlyArray<Pick<Message, "senderThreadId" | "linkedSender" | "agentWork">>;
  /** The new thread's mode when another model may replace the chosen one, else null. */
  readonly replaceableIn: RuntimeMode | null;
}

/** Without a refusal the work goes ahead, on `modelSelection` when the hook picked another. */
export interface AgentWorkVerdict {
  readonly refusal?: string;
  readonly modelSelection?: ModelSelection;
  /** Why the hook could not decide. */
  readonly problem?: string;
}

export interface AgentWorkHookShape {
  readonly enabled: Effect.Effect<boolean>;
  readonly ask: (question: AgentWorkQuestion) => Effect.Effect<AgentWorkVerdict>;
  /** True once per problem until the hook file changes. */
  readonly firstReport: (problem: string) => boolean;
}

/** Read it while a service is built: a caller's fiber may only have the default, which is off. */
export const AgentWorkHook = Context.Reference<AgentWorkHookShape>("t3/workHook/AgentWorkHook", {
  defaultValue: () => ({
    enabled: Effect.succeed(false),
    ask: () => Effect.succeed({}),
    firstReport: () => false,
  }),
});

/** Why a command was rejected before anything was stored, also from inside a failed launch. */
export const rejectionReasonOf = (error: unknown): string | undefined => {
  const cause =
    Predicate.isTagged(error, "ThreadLaunchError") && "cause" in error ? error.cause : error;
  return Predicate.isTagged(cause, "OrchestratorCommandRejectedError") &&
    "cause" in cause &&
    typeof cause.cause === "string"
    ? cause.cause
    : undefined;
};

/** Schedules keep their creator as author, and T3 writes some messages in the person's name. */
export const isPersonMessage = (
  message: Pick<Message, "createdBy" | "creationSource" | "scheduledTaskId">,
) =>
  message.createdBy === "user" &&
  message.creationSource !== "server" &&
  message.scheduledTaskId === undefined;

type AskedCommand = Extract<
  OrchestrationV2ServerCommand,
  { readonly type: "thread.create" | "delegated_task.request" | "message.dispatch" }
>;

/** Everything else either starts no turn or is asked only when its turn starts. */
const isAskedCommand = (command: OrchestrationV2ServerCommand): command is AskedCommand => {
  switch (command.type) {
    case "delegated_task.request":
      return true;
    case "thread.create":
      return (
        command.initialMessage !== undefined &&
        !isPersonMessage({ ...command.initialMessage, ...command })
      );
    case "message.dispatch":
      return (
        (command.creationSource === "mcp" || command.scheduledTaskId !== undefined) &&
        command.inboxOnly !== true &&
        command.dispatchMode.type !== "steer_active" &&
        // A steer that came too late has been accepted already; its own turn is asked at its start.
        !command.commandId.startsWith("command:steer-follow-up:") &&
        !isCompactionCommandMessage({ ...command, role: "user" }) &&
        // A thread moved here exists already, and its import hides a refusal.
        !isThreadMoveMessage({ ...command, id: command.messageId })
      );
    default:
      return false;
  }
};

type ReadThread<E> = (threadId: ThreadId) => Effect.Effect<OrchestrationV2AppThread, E>;

const describeCommand = Effect.fnUntraced(function* <E>(
  command: AskedCommand,
  readThread: ReadThread<E>,
) {
  const agentWork = yield* CurrentAgentWork;
  if (command.type === "thread.create") {
    return {
      projectId: command.projectId,
      thread: { id: command.threadId, title: command.title, isNew: true },
      modelSelection: command.modelSelection,
      accountChoice: command.accountChoice,
      message: { ...command.initialMessage, agentWork },
      scheduled: command.initialMessage?.scheduledTaskId !== undefined,
      replaceableIn: command.importedNativeThread === undefined ? command.runtimeMode : null,
    };
  }
  if (command.type === "delegated_task.request") {
    return {
      projectId: command.projectId ?? (yield* readThread(command.parentThreadId)).projectId,
      thread: { id: null, title: command.title ?? null, isNew: true },
      modelSelection: command.modelSelection,
      accountChoice: command.accountChoice,
      message: { senderThreadId: command.parentThreadId, agentWork },
      scheduled: false,
      // A fork continues its source's conversation, so it keeps the source's model.
      replaceableIn: command.context === "fork" ? null : command.runtimeMode,
    };
  }
  const thread = yield* readThread(command.threadId);
  return {
    projectId: thread.projectId,
    thread: { id: thread.id, title: thread.title, isNew: false },
    modelSelection: command.modelSelection ?? thread.modelSelection,
    accountChoice: thread.accountChoice,
    message: { ...command, agentWork },
    scheduled: command.scheduledTaskId !== undefined,
    replaceableIn: null,
  };
});

/** Asks about a command before it creates anything; returns it, on another model if so decided. */
export const askBeforeDispatch = Effect.fn("AgentWorkHook.askBeforeDispatch")(function* <E, E2, E3>(
  command: OrchestrationV2ServerCommand,
  hook: AgentWorkHookShape,
  deps: {
    readonly hasReceipt: Effect.Effect<boolean, E>;
    readonly readThread: ReadThread<E2>;
    readonly rejected: (reason: string) => E3;
  },
) {
  if (!isAskedCommand(command) || !(yield* hook.enabled) || (yield* deps.hasReceipt))
    return command;
  const { message, scheduled, ...question } = yield* describeCommand(command, deps.readThread);
  const verdict = yield* hook.ask({
    ...question,
    trigger: scheduled ? "schedule" : "agent",
    messages: [message],
    // A chosen account belongs to the chosen provider.
    replaceableIn: question.accountChoice == null ? question.replaceableIn : null,
  });
  if (verdict.refusal !== undefined) {
    return yield* Effect.fail(deps.rejected(verdict.refusal));
  }
  if (verdict.modelSelection === undefined) return command;
  const { modelSelection } = verdict;
  if (command.type !== "thread.create") return { ...command, modelSelection };
  const { implicitModel: _projectDefault, ...explicit } = command;
  return { ...explicit, modelSelection };
});

/** Keeps what the agent said on the message its command creates, for the check at turn start. */
export const withAgentWork = (
  work: AgentWork | undefined,
  command: OrchestrationV2ServerCommand,
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
): ReadonlyArray<OrchestrationV2DomainEvent> => {
  if (work === undefined) return events;
  const creates = (message: Message) =>
    command.type === "message.dispatch"
      ? message.id === command.messageId
      : (command.type === "thread.create" || command.type === "delegated_task.request") &&
        message.role === "user" &&
        message.creationSource === "mcp";
  return events.map((event) =>
    event.type === "message.updated" && creates(event.payload)
      ? { ...event, payload: { ...event.payload, agentWork: work } }
      : event,
  );
};

/** A finished child's result is one too. */
const isNotice = (message: Message) =>
  message.notification !== undefined || message.delegatedCompletion !== undefined;

/** "Continue where you left off." and the like, which T3 writes to go on with the last run. */
const continuesLastRun = (message: Message) =>
  message.creationSource === "server" &&
  message.createdBy !== "system" &&
  message.scheduledTaskId === undefined &&
  !isNotice(message) &&
  !isCompactionCommandMessage(message);

// Enough runs to pass the queued ones and reach the last one that ran.
const RECENT_RUNS = 50;

/** Asks about a run that is about to start; undefined when it needs no asking. */
export const askBeforeTurn = Effect.fn("AgentWorkHook.askBeforeTurn")(function* (
  hook: AgentWorkHookShape,
  read: ProjectionStoreV2Shape["getThreadRecords"],
  threadId: ThreadId,
  runId: RunId,
) {
  if (!(yield* hook.enabled)) return undefined;
  const { thread, runs } = yield* read(threadId, ["runs"], { runIds: [runId] });
  const run = runs[0];
  if (run?.status !== "starting" || run.startedAt !== null) return undefined;

  // A continuation is the work of the run it goes on with, a person's included.
  let source: OrchestrationV2Run = run;
  let messages = (yield* read(threadId, ["messages"], {
    messageIds: [run.userMessageId, ...(run.queuedReportMessageIds ?? [])],
  })).messages;
  for (;;) {
    if (messages.some(isPersonMessage)) return undefined;
    const { ordinal } = source;
    const linked: RunId | undefined =
      source.restartContinuationOfRunId ?? source.usageLimitContinuationOfRunId;
    if (linked === undefined && !(messages.length > 0 && messages.every(continuesLastRun))) break;
    const earlier = yield* read(
      threadId,
      ["runs"],
      linked === undefined ? { latestRunLimit: RECENT_RUNS } : { runIds: [linked] },
    );
    const previous: OrchestrationV2Run | undefined = earlier.runs
      .filter(
        (candidate) =>
          candidate.ordinal < ordinal && (linked !== undefined || candidate.startedAt !== null),
      )
      .toSorted((left, right) => right.ordinal - left.ordinal)[0];
    // A restart also tells a finished run what it stopped, which is only a notice.
    if (previous === undefined || (linked !== undefined && previous.status === "completed")) break;
    source = previous;
    messages = (yield* read(threadId, ["messages"], {
      messageRunIds: [previous.id],
      messageRoles: ["user"],
    })).messages;
  }

  // A refused notice would count as delivered, and a finished child's result would be lost.
  const asked = messages.filter(
    (message) => !isNotice(message) && !isCompactionCommandMessage(message),
  );
  if (asked.length === 0) return undefined;
  return yield* hook.ask({
    trigger:
      source !== run
        ? "resume"
        : asked.some((message) => message.scheduledTaskId !== undefined)
          ? "schedule"
          : "agent",
    projectId: thread.projectId,
    thread: { id: thread.id, title: thread.title, isNew: run.ordinal === 1 },
    modelSelection: run.modelSelection,
    accountChoice: thread.accountChoice,
    messages: asked,
    replaceableIn: null,
  });
});
