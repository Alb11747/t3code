import { bindOffer } from "./SwitchOffer.fork.ts";
import {
  CommandId,
  RunId,
  RunAttemptId,
  NodeId,
  ThreadId,
  type CheckpointId,
  type MessageId,
  type ProviderTurnId,
} from "@t3tools/contracts/baseSchemas";
import {
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  type ChatAttachment,
} from "@t3tools/contracts/chatAttachment";
import {
  WORKSPACE_MISSING_ERROR_CODE,
  missingWorkspaceMessage,
  findProviderHandoffAtRewindBoundary,
  latestProviderTurnForAttempt,
  idleCompactionOf,
  isCompactionCommandMessage,
  isDelegatedAppThread,
  isDeliveredProviderTurn,
  parseGoalCommand,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ContextHandoff,
  type OrchestrationV2ExecutionNode,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2Run,
  type OrchestrationV2RunAttempt,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2TurnItem,
  type CodexUsageHold,
  type DelegateStartHold,
  TIMED_IDLE_COMPACTION_MESSAGE_PREFIX,
  withMessageSenderNote,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  OrchestrationV2ProviderRef,
} from "@t3tools/contracts/orchestrationV2";
import {
  codexCreditBlockDisabledOf,
  type ServerSettings as ServerSettingsValue,
} from "@t3tools/contracts/settings";
import {
  sameCodexAdmissionContext,
  sameCodexAdmissionRoute,
  type CodexAdmissionContext,
} from "@t3tools/contracts/providerUsageLimits";
import { isTurnEndCompactionMessageId } from "@t3tools/contracts/idleCompactionRun.fork";
import {
  classifyCodexManagedError,
  isCodexRejectedAudioInput,
} from "../provider/CodexManagedErrors.ts";
import * as ClaudeKeepWarm from "../provider/ClaudeKeepWarm.fork.ts";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import { resolveT3McpToolId } from "@t3tools/shared/t3McpToolPresentation";
import { projectComposerContextForProvider } from "@t3tools/shared/composerContextReferences";
import { expandAssistantCitationsForProvider } from "@t3tools/shared/assistantCitations";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import { handoffNotice, takePreparedSummary, withSummary } from "./CompactionSummary.fork.ts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Path from "effect/Path";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Struct from "effect/Struct";
import * as EffectAcpErrors from "effect-acp/errors";

import * as ServerConfig from "../config.ts";
import { CLAUDE_AUTO_COMPACT_RESERVE_TOKENS } from "../claudeModelOptions.ts";
import { withTurnStartLeases, withTurnStartReservation } from "../workspace/workspaceLease.ts";
import { projectFolders } from "../workspace/WorkspaceFolders.ts";
import * as GitWorkflowService from "../git/GitWorkflowService.ts";
import type * as ProjectService from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ProviderAuthService from "../provider/ProviderAuthService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ThreadAccountRouting from "../provider/ThreadAccountRouting.fork.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  makeFindRemovedWorktree,
  makeRestoreMissingWorktree,
  ThreadWorktreeRestore,
} from "../workspace/restoreMissingWorktree.ts";
import type * as TaskFolders from "../workspace/TaskFolders.ts";
import { AgentWorkHook, askBeforeTurn } from "../workHook/agentWork.fork.ts";
import * as DelegateLaunches from "./DelegateLaunches.ts";
import { isRouterDelegateRun } from "./DelegatedRunOwner.fork.ts";
import * as EventSink from "./EventSink.ts";
import {
  scriptedTrial,
  supervisedContext,
  supervisedTrial,
  type StartLease,
} from "./SwitchSupervised.fork.ts";
import { codexHoldStartEffect, type CodexAdmissionDelay } from "./EffectOutbox.ts";
import { messageReference, isBufferedProviderNotification } from "./NotificationMailbox.ts";
import {
  backgroundCompactionApplyReason,
  backgroundCompactionMatches,
  backgroundCompactionTokenCounts,
  providerThreadUsageByRun,
  type PreparedBackgroundCompaction,
} from "./BackgroundCompaction.ts";
import * as BackgroundCompactionService from "./BackgroundCompactionService.ts";
import * as ProviderUsageAnalytics from "../telemetry/ProviderUsageAnalytics.ts";
import * as ThreadUsage from "../usage/ThreadUsageCheck.fork.ts";
import { codexRouteKey } from "../usage/CodexRouteAdmission.fork.ts";
import { codexThreadFunding } from "../usage/codexThreadFunding.fork.ts";
import { codexFundingPolicy, codexUsageAdmission } from "../usage/codexUsageAdmission.fork.ts";
import * as ContextHandoffService from "./ContextHandoffService.ts";
import { canForkBusySourceNatively, isActiveRun } from "./CommandPolicy.ts";
import { contextBoundaryOrdinal, isScheduledFreshRun } from "./contextBoundary.ts";
import {
  DEFAULT_HANDOFF_TOKEN_CAP,
  handoffTokenCapConfig,
  handoffBudgets,
  handoffByteCap,
  handoffWindow,
  attachmentTokenAllowance,
  estimateTextTokens,
  contextUsageForHandoff,
  historicalMessage,
  latestNativeContextUsage,
} from "@t3tools/provider-core/server/handoffBudget";
import {
  deliverContextHandoffs,
  isSlashCommandMessage,
  scheduledResponseContext,
  withInlineContext,
} from "./ContextHandoffDelivery.ts";
import { returnContinuedBatches } from "./ContinuedBatchDelivery.fork.ts";
import { isProviderCommand, outputInstructions } from "./runOutput.ts";
import { canSuggestPrompt } from "@t3tools/provider-core/server/promptSuggestion";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { joinWaitingSteers, restartSteerPrompt } from "./restartSteerPrompt.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { unsentManualContinuationSource } from "@t3tools/shared/orchestrationV2ManualContinuation";
import { CODEX_USAGE_RECHECK_MS } from "@t3tools/shared/usageLimits";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import { claudeStartSettings, parkRefusedClaudeRun } from "./ParkRefusedClaudeRun.fork.ts";
import { refusedBeforePrompt } from "./ProviderPromptRefusal.fork.ts";
import {
  ContextHandoffBackgroundWorkError,
  knownProviderFailureMessage,
  makeProviderFailure,
} from "@t3tools/provider-core/server/failure";
import * as RunExecutionService from "./RunExecutionService.ts";
import * as RuntimePolicy from "./RuntimePolicy.ts";
import * as TurnItemPositionStore from "./TurnItemPositionStore.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import {
  isRestartNoteContinuation,
  pendingRestartCancelledBackgroundWork,
  stoppedRunIdsOnProviderThread,
  pendingStoppedDelegatedTasks,
  pendingStoppedPullRequestWatches,
  previousTurnInterruptedOnFailure,
  SERVER_FAILURE_INTERRUPT_NOTE,
  restartCancelledBackgroundWorkNote,
  stoppedDelegatedTasksNote,
  stoppedPullRequestWatchesNote,
} from "./RestartBackgroundNote.ts";
import { coalesceInboxReports } from "./ReportInboxBatch.fork.ts";
import { isRouterWorkerRun } from "./RouterWorkClass.fork.ts";
import { idleCompactionUsageFilter } from "./IdleCompaction.ts";
import { TurnNotices } from "./turnNotices.fork.ts";
import { batchItemText, batchLeadPrefix } from "./AgentMessageBatch.fork.ts";
import {
  prepareQueuedAgentReportDelivery,
  restoredInboxText,
} from "./QueuedAgentReportDelivery.fork.ts";

const encodeDelegateRoute = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));
const nativeThreadRefsEqual = Schema.toEquivalence(Schema.NullOr(OrchestrationV2ProviderRef));

export class ProviderTurnStartError extends Schema.TaggedError<ProviderTurnStartError>()(
  "ProviderTurnStartError",
  {
    runId: RunId,
    cause: Schema.optional(Schema.Defect()),
    attemptId: Schema.optional(RunAttemptId),
    rootNodeId: Schema.optional(NodeId),
  },
) {}

class WorktreeSetupScriptFailedError extends Schema.TaggedError<WorktreeSetupScriptFailedError>()(
  "WorktreeSetupScriptFailedError",
  { worktreePath: Schema.String, exitCode: Schema.NullOr(Schema.Number) },
) {
  override get message(): string {
    return `Setup script exited with ${this.exitCode ?? "no exit code"} in '${this.worktreePath}'.`;
  }
}

/** Runs that ended without completing: their provider turn may still project as running. */
const NON_COMPLETING_TERMINAL_RUN_STATUSES: ReadonlySet<OrchestrationV2Run["status"]> = new Set([
  "failed",
  "interrupted",
  "cancelled",
  "rolled_back",
]);

function abandonedProviderTurns(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "attempts" | "providerTurns">,
  run: Pick<OrchestrationV2Run, "ordinal">,
  providerThreadId: OrchestrationV2ProviderThread["id"],
) {
  const attemptsByRun = Map.groupBy(projection.attempts, (attempt) => attempt.runId);
  const abandonedRuns = new Map<string | null, OrchestrationV2Run>();
  for (const previous of projection.runs) {
    if (
      previous.ordinal >= run.ordinal ||
      previous.providerThreadId !== providerThreadId ||
      !NON_COMPLETING_TERMINAL_RUN_STATUSES.has(previous.status)
    ) {
      continue;
    }
    if (previous.activeAttemptId !== null) {
      abandonedRuns.set(previous.activeAttemptId, previous);
    }
    for (const attempt of attemptsByRun.get(previous.id) ?? []) {
      abandonedRuns.set(attempt.id, previous);
    }
  }
  return projection.providerTurns.flatMap((turn) => {
    const previous = abandonedRuns.get(turn.runAttemptId);
    return turn.providerThreadId === providerThreadId &&
      turn.status === "running" &&
      previous !== undefined
      ? [{ turn, run: previous }]
      : [];
  });
}

/**
 * A turn sent before Stop can be stored after a later attempt starts. Each started attempt after
 * the newest one with a stored turn may still store one, so it keeps an ordinal of its own.
 */
function nextProviderTurnOrdinal(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "attempts" | "providerTurns">,
  providerThreadId: OrchestrationV2ProviderThread["id"],
  attemptId: OrchestrationV2RunAttempt["id"],
) {
  const turns = projection.providerTurns.filter(
    (turn) => turn.providerThreadId === providerThreadId,
  );
  const storedAttemptIds = new Set(turns.map((turn) => turn.runAttemptId));
  const runOrdinals = new Map(projection.runs.map((run) => [run.id, run.ordinal]));
  const ordinalOf = (attempt: OrchestrationV2RunAttempt) => runOrdinals.get(attempt.runId) ?? 0;
  const started = projection.attempts
    .filter(
      (attempt) =>
        attempt.providerThreadId === providerThreadId &&
        attempt.id !== attemptId &&
        attempt.startedAt !== null,
    )
    .toSorted((a, b) => ordinalOf(a) - ordinalOf(b) || a.attemptOrdinal - b.attemptOrdinal);
  const unstored =
    started.length - 1 - started.findLastIndex((attempt) => storedAttemptIds.has(attempt.id));
  return Math.max(0, ...turns.map((turn) => turn.ordinal)) + 1 + unstored;
}

/**
 * The run whose ready end checkpoint is still the baseline before `run`: the last run, when every
 * run since is a queued message steered into it while it ran, after anything that message did.
 */
export const findBaselineSourceOrdinal = Effect.fn("findBaselineSourceOrdinal")(function* (
  runs: ReadonlyArray<OrchestrationV2Run>,
  run: Pick<OrchestrationV2Run, "ordinal">,
  readPrompt: (messageId: MessageId) => Effect.Effect<OrchestrationV2TurnItem | null>,
  readCheckpoints: (
    id: CheckpointId,
  ) => Effect.Effect<Pick<OrchestrationV2ThreadProjection, "checkpoints">>,
) {
  const owners: Array<RunId | null> = [];
  // Runs come in ordinal order; a missing ordinal is a queued run that started late.
  let index = runs.findLastIndex((candidate) => candidate.ordinal < run.ordinal);
  for (let ordinal = run.ordinal - 1; runs[index]?.ordinal === ordinal; ordinal -= 1, index -= 1) {
    const previous = runs[index]!;
    const prompt =
      previous.status === "cancelled" && previous.checkpointId === null
        ? yield* readPrompt(previous.userMessageId)
        : null;
    if (prompt?.type === "user_message" && prompt.inputIntent === "promoted_queued_to_steer") {
      owners.push(prompt.runId);
      continue;
    }
    const [checkpoint] =
      owners.length > 0 &&
      owners.every((owner) => owner === previous.id) &&
      previous.checkpointId !== null &&
      ["completed", "interrupted", "cancelled"].includes(previous.status)
        ? (yield* readCheckpoints(previous.checkpointId)).checkpoints
        : [];
    return checkpoint?.status === "ready" &&
      checkpoint.runId === previous.id &&
      checkpoint.appRunOrdinal === ordinal
      ? ordinal
      : undefined;
  }
  return undefined;
});

export function previousNativePromptCacheTtl(
  projection: Pick<OrchestrationV2ThreadProjection, "attempts" | "providerTurns">,
  providerThread: Pick<OrchestrationV2ProviderThread, "id" | "nativeThreadRef">,
) {
  const nativeThreadId = providerThread.nativeThreadRef?.nativeId;
  if (nativeThreadId == null) return undefined;
  const nativeAttempts = new Set(
    projection.attempts
      .filter((attempt) => attempt.nativeThreadId === nativeThreadId)
      .map((attempt) => attempt.id),
  );
  return ThreadAccountRouting.latestTokenUsage(
    projection.providerTurns.filter(
      (turn) =>
        turn.tokenUsage?.promptCacheTtlMs !== undefined &&
        turn.runAttemptId !== null &&
        nativeAttempts.has(turn.runAttemptId),
    ),
    providerThread.id,
  )?.promptCacheTtlMs;
}

const CUT_TURN_SETTLED = "cut-turn-settled";
const RETRY_ADMISSION = "retry-admission";

/**
 * The latest cancelled or interrupted turn when no adapter said whether it kept the request. Later
 * runs whose request the provider never got are passed over, since a session carries a stopped
 * request into the next turn and anything they carried was lost with them.
 */
function unsettledStoppedProviderTurn(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "providerTurns">,
  run: Pick<OrchestrationV2Run, "ordinal">,
  providerThread: Pick<OrchestrationV2ProviderThread, "id" | "nativeThreadRef">,
) {
  const previousRuns = projection.runs
    .filter(
      (candidate) =>
        candidate.ordinal < run.ordinal &&
        candidate.providerThreadId === providerThread.id &&
        candidate.startedAt !== null,
    )
    .toSorted((left, right) => right.ordinal - left.ordinal);
  for (const previous of previousRuns) {
    const turn =
      previous.activeAttemptId === null
        ? undefined
        : projection.providerTurns.findLast(
            (candidate) =>
              candidate.runAttemptId === previous.activeAttemptId &&
              candidate.providerThreadId === providerThread.id,
          );
    if (turn === undefined || !isDeliveredProviderTurn(turn)) continue;
    const nativeTurnId = turn.nativeTurnRef?.nativeId;
    if (
      (previous.status !== "cancelled" && previous.status !== "interrupted") ||
      nativeTurnId == null ||
      (turn.status !== "cancelled" && turn.status !== "interrupted") ||
      (turn.nativeThreadRef !== undefined &&
        turn.nativeThreadRef.nativeId !== providerThread.nativeThreadRef?.nativeId)
    )
      return undefined;
    return { run: previous, turn, nativeTurnId };
  }
  return undefined;
}

export const isProviderTurnStartError = Schema.is(ProviderTurnStartError);
const isProviderAdapterOpenSessionError = Schema.is(
  ProviderAdapter.ProviderAdapterOpenSessionError,
);

// The provider may have acted on a request it never answered, so a retry could duplicate it.
const OUTCOME_UNKNOWN_TAGS = ["CodexAppServerUnresponsiveError"] as const;

const outcomeUnknown = (error: unknown): boolean =>
  OUTCOME_UNKNOWN_TAGS.some((tag) => Predicate.isTagged(error, tag)) ||
  (Predicate.hasProperty(error, "cause") && outcomeUnknown(error.cause));

// An ACP agent that restarted under a loaded thread reloads its session when the turn starts, before
// any prompt. A failed reload is a failed resume that surfaced after the run began.
const NATIVE_SESSION_LOAD_METHODS: ReadonlySet<unknown> = new Set([
  "session/load",
  "session/resume",
]);

const isAcpRequestError = Schema.is(EffectAcpErrors.AcpRequestError);

// A lost connection names no method; startTurn fails before the prompt, so the reload never finished.
const ACP_CONNECTION_LOST_TAGS = [
  "AcpTransportError",
  "AcpProcessExitedError",
  "AcpInputStreamEndedError",
] as const;

const nativeSessionLoadFailed = (error: unknown): boolean =>
  (isAcpRequestError(error) && NATIVE_SESSION_LOAD_METHODS.has(error.method)) ||
  ACP_CONNECTION_LOST_TAGS.some((tag) => Predicate.isTagged(error, tag)) ||
  (Predicate.hasProperty(error, "cause") && nativeSessionLoadFailed(error.cause));

/**
 * Whether a non-truncating provider's native session lost the conversation kept before `run`.
 * Rollback resets it: the newest accepted turn was rolled back (works without legacy-missing
 * native ids) or ran under another native id (rollback of runs the provider never accepted).
 */
const nativeSessionMissesKeptTurns = (
  projection: Pick<
    OrchestrationV2ThreadProjection,
    "thread" | "runs" | "attempts" | "providerTurns" | "contextHandoffs"
  >,
  providerThread: OrchestrationV2ProviderThread,
  run: OrchestrationV2Run,
  options?: { readonly allowPendingFreshSession?: boolean },
): boolean => {
  const nativeId = providerThread.nativeThreadRef?.nativeId;
  if (nativeId === undefined && options?.allowPendingFreshSession !== true) return false;
  const acceptedAttemptIds = new Set(
    projection.providerTurns.filter(isDeliveredProviderTurn).map((turn) => turn.runAttemptId),
  );
  const accepted = projection.attempts.filter((attempt) => acceptedAttemptIds.has(attempt.id));
  const runsById = new Map(projection.runs.map((source) => [source.id, source]));
  const ordinalOf = (attempt: OrchestrationV2RunAttempt) =>
    runsById.get(attempt.runId)?.ordinal ?? 0;
  const newest = accepted
    .filter((attempt) => attempt.providerThreadId === providerThread.id)
    .toSorted((a, b) => ordinalOf(a) - ordinalOf(b) || a.attemptOrdinal - b.attemptOrdinal)
    .at(-1);
  if (newest === undefined) return false;
  // Inherited fork history is kept even when every local run was rolled back.
  const keepsHistory =
    projection.thread.forkedFrom?.type === "run" ||
    accepted.some((attempt) => {
      const source = runsById.get(attempt.runId);
      return (
        source !== undefined && source.ordinal < run.ordinal && source.status !== "rolled_back"
      );
    });
  return (
    keepsHistory &&
    (runsById.get(newest.runId)?.status === "rolled_back" ||
      (newest.nativeThreadId !== undefined && newest.nativeThreadId !== nativeId)) &&
    !projection.contextHandoffs.some(
      (handoff) =>
        nativeId !== undefined &&
        handoff.toProviderThreadId === providerThread.id &&
        handoff.delivery?.nativeThreadId === nativeId &&
        handoff.delivery.status !== "pending",
    )
  );
};

/** Missing execution records cannot be repaired by retrying a start. */
export class ProviderTurnStartRunStateMissingError extends Schema.TaggedError<ProviderTurnStartRunStateMissingError>()(
  "ProviderTurnStartRunStateMissingError",
  {
    runId: RunId,
  },
) {}

export const isProviderTurnStartRunStateMissingError = Schema.is(
  ProviderTurnStartRunStateMissingError,
);

const RESUME_PROMPT = "Continue where you left off.";

const START_GAVE_UP_MESSAGE =
  "T3 Code could not start this turn. Send the message again; if it keeps failing, check the server logs.";

const startFailureMessage = (error: Error): string => {
  const nestedCause = "cause" in error ? error.cause : undefined;
  return (
    knownProviderFailureMessage(error) ??
    (nestedCause instanceof Error
      ? nestedCause.message
      : typeof nestedCause === "string"
        ? nestedCause
        : error.message)
  );
};

export interface ProviderTurnStartServiceV2Shape {
  readonly start: (input: {
    readonly threadId: ThreadId;
    readonly runId: RunId;
    readonly attemptId?: OrchestrationV2RunAttempt["id"];
    readonly startLease?: StartLease;
    readonly codexHoldToken?: string;
    readonly codexWakeRevision?: number;
    readonly willRetry?: boolean;
    readonly launchSlot?: DelegateLaunches.LaunchSlot | undefined;
  }) => Effect.Effect<void | CodexAdmissionDelay, ProviderTurnStartError>;
  readonly failStartingRun: (input: {
    readonly threadId: ThreadId;
    readonly runId: RunId;
    readonly attemptId: RunAttemptId;
    readonly rootNodeId: NodeId;
    readonly message?: string;
    /** Owner of a native thread that was never released; the next start releases it again. */
    readonly unreleasedProviderThread?: OrchestrationV2ProviderThread;
  }) => Effect.Effect<void, ProviderTurnStartError | ProviderTurnStartRunStateMissingError>;
}

export class ProviderTurnStartServiceV2 extends Context.Service<
  ProviderTurnStartServiceV2,
  ProviderTurnStartServiceV2Shape
>()("t3/orchestration-v2/ProviderTurnStartService/ProviderTurnStartServiceV2") {}

function hubCodexEvidenceDeadline(now: number, deadline?: string | null) {
  const reported = deadline == null ? NaN : Date.parse(deadline);
  return DateTime.formatIso(
    DateTime.makeUnsafe(
      Math.min(Number.isFinite(reported) ? reported : Infinity, now + CODEX_USAGE_RECHECK_MS),
    ),
  );
}

const CODEX_RECONFIGURED_DETAIL = "Codex was reconfigured during start";
const isProviderAdapterProtocolError = Schema.is(ProviderAdapter.ProviderAdapterProtocolError);

/**
 * Whether an unknown reading leaves a restored Codex quota hold in force. Only positive evidence
 * releases one: a confirmed route or identity change, or settings that no longer have its source.
 * Failed reads, unknown previews and a source missing from a snapshot keep it until its deadline.
 */
export function keepsCodexHold(
  held: CodexAdmissionContext,
  reading: ThreadUsage.UsageVerdict,
  sources: ServerSettingsValue["usageLimitSources"],
): boolean {
  const current = reading.context;
  if (held.route === "hub") {
    const configured = held.sourceId === undefined ? undefined : sources[held.sourceId];
    if (configured === undefined || !configured.enabled) return false;
    if (reading.route === "native") return false;
    if (current === undefined) return true;
    if (current.route !== "hub" || !sameCodexAdmissionRoute(held, current)) return false;
    return (
      held.sourceIdentity === undefined ||
      current.sourceIdentity === undefined ||
      held.sourceIdentity === current.sourceIdentity
    );
  }
  if (reading.route !== undefined && reading.route !== "native") return false;
  if (current === undefined) return true;
  // A hold from T3's former direct-login admission has another generation and is released.
  return sameCodexAdmissionRoute(held, current) && held.generation === current.generation;
}

export const layer: Layer.Layer<
  ProviderTurnStartServiceV2,
  never,
  | BackgroundCompactionService.BackgroundCompactions
  | DelegateLaunches.DelegateLaunches
  | EventSink.EventSinkV2
  | ContextHandoffService.ContextHandoffServiceV2
  | IdAllocator.IdAllocatorV2
  | FileSystem.FileSystem
  | Path.Path
  | ServerConfig.ServerConfig
  | ServerSettings.ServerSettingsService
  | GitWorkflowService.GitWorkflowService
  | ProjectService.ProjectService
  | ProjectStore.ProjectStoreV2
  | ProjectSetupScriptRunner.ProjectSetupScriptRunner
  | ProviderAuthService.ProviderAuthService
  | ProjectionStore.ProjectionStoreV2
  | ProviderSessionManager.ProviderSessionManagerV2
  | RunExecutionService.RunExecutionServiceV2
  | RuntimePolicy.RuntimePolicyV2
  | ThreadCommandExecutor.ThreadCommandExecutor
  | TurnItemPositionStore.TurnItemPositionStoreV2
  | TaskFolders.TaskFolders
  | ThreadWorktreeRestore
> = Layer.effect(
  ProviderTurnStartServiceV2,
  Effect.gen(function* () {
    const launches = yield* DelegateLaunches.DelegateLaunches;
    const workHook = yield* AgentWorkHook;
    const eventSink = yield* EventSink.EventSinkV2;
    const turnAnalytics = yield* ProviderUsageAnalytics.ProviderTurnAnalytics;
    const contextHandoffService = yield* ContextHandoffService.ContextHandoffServiceV2;
    const idAllocator = yield* IdAllocator.IdAllocatorV2;
    const fileSystem = yield* FileSystem.FileSystem;
    const gitWorkflow = yield* GitWorkflowService.GitWorkflowService;
    const path = yield* Path.Path;
    const projects = yield* ProjectStore.ProjectStoreV2;
    const setupScripts = yield* ProjectSetupScriptRunner.ProjectSetupScriptRunner;
    // Optional so the orchestration core keeps running without the provider registry in tests.
    const providerRegistry = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
    const providerAuth = yield* ProviderAuthService.ProviderAuthService;
    const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
    const threadCommands = yield* ThreadCommandExecutor.ThreadCommandExecutor;
    const providerSessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
    const runExecution = yield* RunExecutionService.RunExecutionServiceV2;
    const threadAccountRouting = yield* ThreadAccountRouting.ThreadAccountRouting;
    const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
    const runtimePolicy = yield* RuntimePolicy.RuntimePolicyV2;
    const threadUsage = yield* ThreadUsage.ThreadUsageCheck;
    const { freshCodexPlan = () => Effect.succeed(false) } = threadUsage;
    const turnNotices = yield* TurnNotices;
    const settings = yield* ServerSettings.ServerSettingsService;
    const worktreeRestore = yield* ThreadWorktreeRestore;
    const restoreMissingWorktree = yield* makeRestoreMissingWorktree(
      worktreeRestore.markSetupPending,
    );
    const findRemovedWorktree = yield* makeFindRemovedWorktree();
    const turnItemPositions = yield* TurnItemPositionStore.TurnItemPositionStoreV2;
    const backgroundCompactions = yield* BackgroundCompactionService.BackgroundCompactions;
    const serverSettings = yield* ServerSettings.ServerSettingsService;

    const checkCodexUsage = Effect.fn("ProviderTurnStartService.checkCodexUsage")(
      function* (input: {
        readonly thread: OrchestrationV2ThreadProjection["thread"];
        readonly modelSelection: OrchestrationV2Run["modelSelection"];
        readonly allowCredits?: boolean | undefined;
        readonly nativeSession?: string | undefined;
        readonly worker?: boolean;
        readonly refresh?: boolean | undefined;
        readonly cwd?: string | undefined;
        readonly retry?: boolean | undefined;
        readonly recoverAfter?: number;
        readonly prior?: OrchestrationV2Run["codexUsageHold"];
      }) {
        const preferences = yield* settings.getSettings;
        const { funding, wait } = codexThreadFunding(input.thread);
        const { planUsageOnly, allowCodexCredits } = codexFundingPolicy(preferences, {
          funding,
          creditGrant: input.allowCredits,
        });
        const onlyBlockOffAllowsCredits =
          codexCreditBlockDisabledOf(preferences) &&
          input.allowCredits !== true &&
          funding !== "allow-credits";
        const reading: ThreadUsage.UsageVerdict = preferences.codexPaused
          ? { status: "unknown" }
          : yield* threadUsage.check({
              modelSelection: input.modelSelection,
              ...(input.recoverAfter === undefined ? {} : { recoverAfter: input.recoverAfter }),
              accountChoice: input.thread.accountChoice,
              planUsageOnly,
              allowCodexCredits,
              cwd: input.cwd,
              retry: input.retry,
              nativeSession: input.nativeSession,
              ...(input.worker ? { worker: true } : {}),
              ...(input.thread.routerCoordinator === true ? { coordinator: true } : {}),
              refresh: input.refresh,
            });
        const now = DateTime.toEpochMillis(yield* DateTime.now);
        const prior = input.prior;
        // A run already waiting on quota keeps waiting on a new limited reading (base behavior);
        // only an unknown reading needs the stored evidence, and only until its deadline.
        const wasQuotaHeld = prior?.reason === "usage-limit" || prior?.quotaLimited === true;
        const savedExpiry =
          prior?.evidenceExpiresAt ?? prior?.expectedResetExpiresAt ?? prior?.resetAt;
        const evidenceExpiresAt =
          savedExpiry != null &&
          prior?.admissionContext?.route === "hub" &&
          prior.admissionContext.generation === "unverified"
            ? hubCodexEvidenceDeadline(now, savedExpiry)
            : prior?.evidenceExpiresAt;
        const priorExpiry = evidenceExpiresAt ?? savedExpiry;
        const keepPrior =
          wasQuotaHeld &&
          priorExpiry != null &&
          now < Date.parse(priorExpiry) &&
          reading.status === "unknown" &&
          prior?.admissionContext !== undefined &&
          keepsCodexHold(
            // Turning the credit block off is not evidence that credits can pay for a held run.
            onlyBlockOffAllowsCredits && reading.context
              ? {
                  ...prior.admissionContext,
                  funding: reading.context.funding,
                  grant: reading.context.grant,
                }
              : prior.admissionContext,
            reading,
            preferences.usageLimitSources,
          );
        return {
          planUsageOnly,
          allowCodexCredits,
          codexAdmission:
            reading.config === undefined
              ? undefined
              : { config: reading.config ?? undefined, nativeRoute: reading.nativeRoute === true },
          admittedRoute: reading.config ? codexRouteKey(reading.config) : undefined,
          recovered: reading.recovered,
          admittedContext: reading.context,
          admission: codexUsageAdmission({
            now,
            paused: preferences.codexPaused || (yield* settings.getSettings).codexPaused,
            wait,
            priorQuotaHold: wasQuotaHeld && prior?.expectedResetAt === undefined,
            quota:
              keepPrior && prior?.admissionContext !== undefined
                ? {
                    status: "limited",
                    context: prior.admissionContext,
                    resetAt:
                      prior.expectedResetAt === undefined
                        ? (prior.resetAt ?? null)
                        : (prior.reportedResetAt ?? null),
                    ...(evidenceExpiresAt !== undefined ? { evidenceExpiresAt } : {}),
                    ...(prior.expectedResetAt !== undefined &&
                    prior.expectedResetExpiresAt !== undefined
                      ? {
                          expectation: {
                            at: prior.expectedResetAt,
                            expiresAt: prior.expectedResetExpiresAt,
                          },
                        }
                      : {}),
                  }
                : reading,
          }),
        };
      },
    );

    // Build draining callbacks outside startup scope so they cannot retain full thread history.
    const makeRunControls = (input: {
      readonly threadId: ThreadId;
      readonly runId: RunId;
      readonly attemptId: OrchestrationV2RunAttempt["id"];
      readonly providerThreadId: OrchestrationV2ProviderThread["id"];
      readonly runOrdinal: number;
      readonly worktreePath: string | null;
      readonly inheritedBackgroundTurnItems: ReturnType<
        typeof RunExecutionService.selectInheritedBackgroundTurnItems
      >;
    }) => {
      const isCurrentAttemptIn = (statuses: ReadonlyArray<OrchestrationV2Run["status"]>) =>
        projectionStore
          .getRun(input.threadId, input.runId)
          .pipe(
            Effect.map(
              (run) => run?.activeAttemptId === input.attemptId && statuses.includes(run.status),
            ),
          );
      const isCurrentAttemptInStatus = (expectedStatus: OrchestrationV2Run["status"]) =>
        isCurrentAttemptIn([expectedStatus]);
      return {
        isCurrentAttemptInStatus,
        loadInheritedBackgroundTurnItems: () =>
          projectionStore
            .getInheritedBackgroundTurnItems({
              threadId: input.threadId,
              currentProviderThreadId: input.providerThreadId,
              currentRunOrdinal: input.runOrdinal,
            })
            .pipe(Effect.catchCause(() => Effect.succeed(input.inheritedBackgroundTurnItems))),
        loadPendingBackgroundTasks: (
          fallback: OrchestrationV2ProviderThread["pendingBackgroundTasks"],
        ) =>
          projectionStore
            // Without the filter this also reads the provider thread of every subagent the thread ever had.
            .getThreadRecords(input.threadId, ["providerThreads"], {
              providerThreadIds: [input.providerThreadId],
            })
            .pipe(
              Effect.map(
                ({ providerThreads }) =>
                  providerThreads.find((stored) => stored.id === input.providerThreadId)
                    ?.pendingBackgroundTasks,
              ),
              Effect.catchCause((cause) =>
                Effect.logWarning("Failed to read stored background tasks before a turn start.", {
                  threadId: input.threadId,
                  cause,
                }).pipe(Effect.as(fallback)),
              ),
            ),
        readLatestProviderTurnOrdinal: (turn: {
          readonly threadId: ThreadId;
          readonly providerThreadId: OrchestrationV2ProviderThread["id"];
        }) =>
          projectionStore
            .getThreadRecords(turn.threadId, ["providerTurns"], {
              providerTurnThreadIds: [turn.providerThreadId],
              latestProviderTurnOnly: true,
            })
            .pipe(
              Effect.map((records) => records.providerTurns[0]?.ordinal ?? 0),
              Effect.catchCause((cause) =>
                Effect.logWarning("Failed to read stored provider turn ordinals.", {
                  threadId: turn.threadId,
                  cause,
                }).pipe(Effect.as(0)),
              ),
            ),
        shouldStartProviderTurn: () => isCurrentAttemptInStatus("running"),
        shouldFinalizeRun: () => isCurrentAttemptIn(["starting", "running"]),
        hasUnpairedRunInterruptRequest: () =>
          projectionStore
            .hasUnpairedRunInterruptRequest(
              input.threadId,
              idAllocator.derive.runSignalTurnItem({
                runId: input.runId,
                signal: "interrupt-request",
              }),
              idAllocator.derive.runSignalTurnItem({
                runId: input.runId,
                signal: "interrupt-result",
              }),
            )
            .pipe(Effect.catchCause(() => Effect.succeed(false))),
        hasWorkspaceMoved: () =>
          projectionStore.getThread(input.threadId).pipe(
            Effect.map((current) => current.worktreePath !== input.worktreePath),
            Effect.catchCause(() => Effect.succeed(false)),
          ),
        loadWorktreeHandoffTool: Effect.fn("ProviderTurnStartService.loadWorktreeHandoffTool")(
          function* (providerTurnId: ProviderTurnId) {
            const { thread, turnItems } = yield* projectionStore.getThreadRecords(
              input.threadId,
              ["turnItems"],
              {
                turnItemRunId: input.runId,
                turnItemTypes: ["dynamic_tool"],
                turnItemStatuses: ["pending", "running", "waiting", "interrupted", "cancelled"],
              },
            );
            if (thread.worktreePath === null) return;
            const item = turnItems.findLast(
              (candidate) =>
                candidate.type === "dynamic_tool" &&
                candidate.providerThreadId === input.providerThreadId &&
                (candidate.providerTurnId === null ||
                  candidate.providerTurnId === providerTurnId) &&
                candidate.toolNonExecutionKind !== "declined" &&
                resolveT3McpToolId(candidate.toolName) === "t3_worktree_handoff" &&
                (!Predicate.hasProperty(candidate.input, "branch") ||
                  candidate.input.branch === thread.branch),
            );
            if (item === undefined) return;
            const node =
              item.nodeId === null
                ? undefined
                : (yield* projectionStore.getThreadRecords(input.threadId, ["nodes"], {
                    nodeIds: [item.nodeId],
                  })).nodes.find((candidate) => candidate.kind === "tool_call");
            return { item, node };
          },
          Effect.catch((cause) =>
            Effect.logWarning("Failed to load the worktree handoff tool.", {
              runId: input.runId,
              cause,
            }).pipe(Effect.as(undefined)),
          ),
        ),
        loadUnsettledWork: (threadId: ThreadId, nodeIds: ReadonlyArray<NodeId>) =>
          projectionStore
            .getThreadRecords(threadId, ["subagents", "nodes", "turnItems"], {
              nodeIds,
              subagentIds: nodeIds,
              turnItemStatuses: ["pending", "running", "waiting"],
            })
            .pipe(
              Effect.catchTags({
                ProjectionStoreThreadNotFoundError: () =>
                  Effect.succeed({ subagents: [], nodes: [], turnItems: [] }),
              }),
            ),
        loadRunInterruptReason: () =>
          projectionStore
            .getThreadRecords(input.threadId, ["turnItems"], {
              turnItemTypes: ["run_interrupt_request"],
              turnItemStatuses: ["completed"],
              turnItemRunIds: [input.runId],
            })
            .pipe(
              Effect.map(({ turnItems }) => {
                const request = turnItems.find((item) => item.type === "run_interrupt_request");
                return request?.type === "run_interrupt_request" ? request.message : undefined;
              }),
              Effect.catchCause(() => Effect.undefined),
            ),
      };
    };

    const makeDeliverySession = (
      session: ProviderAdapter.ProviderAdapterSessionRuntime,
      startWithHandoffs: (
        input: Parameters<ProviderAdapter.ProviderAdapterSessionRuntime["startTurn"]>[0],
        compact?: boolean,
      ) => ReturnType<ProviderAdapter.ProviderAdapterSessionRuntime["startTurn"]>,
    ) => {
      let deliver: typeof startWithHandoffs | undefined = startWithHandoffs;
      const start = (
        input: Parameters<ProviderAdapter.ProviderAdapterSessionRuntime["startTurn"]>[0],
        compact = false,
      ) =>
        Effect.suspend(() => {
          if (deliver !== undefined) return deliver(input, compact);
          return compact && session.compactThread !== undefined
            ? session.compactThread(input)
            : session.startTurn(input);
        }).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              deliver = undefined;
            }),
          ),
        );
      return {
        ...session,
        startTurn: (input: Parameters<typeof session.startTurn>[0]) => start(input),
        // Pending context can prompt a resume, so even a session without native resume takes one.
        resumeTurn: (input: ProviderAdapter.ProviderAdapterResumeTurnInput) =>
          session.resumeTurn === undefined && deliver === undefined
            ? Effect.fail(
                new ProviderAdapter.ProviderAdapterTurnStartError({
                  driver: session.driver,
                  threadId: input.threadId,
                  providerThreadId: input.providerThread.id,
                  runId: input.runId,
                  cause: new ProviderAdapter.ProviderResumeUnsupportedError({
                    driver: session.driver,
                    providerThreadId: input.providerThread.id,
                  }),
                }),
              )
            : start(ProviderAdapter.resumeTurnInput(input)),
        ...(session.compactThread === undefined
          ? {}
          : {
              compactThread: (input: Parameters<typeof session.startTurn>[0]) => start(input, true),
            }),
      };
    };

    const writeBeforeStart = Effect.fn("orchestrationV2.providerTurnStart.writeBeforeStart")(
      function* (input: {
        readonly run: OrchestrationV2Run;
        readonly rootNode: OrchestrationV2ExecutionNode;
        readonly attempt: OrchestrationV2RunAttempt;
        readonly turnItems: ReadonlyArray<OrchestrationV2TurnItem>;
        readonly signal: string;
        /** "starting" writes only the item and updates, leaving the run to start. */
        readonly status: "completed" | "failed" | "cancelled" | "starting";
        readonly now: DateTime.Utc;
        readonly startedAt?: DateTime.Utc;
        readonly providerInstanceId: OrchestrationV2Run["providerInstanceId"];
        readonly itemProviderThreadId: OrchestrationV2ProviderThread["id"] | null;
        readonly item?:
          | Pick<Extract<OrchestrationV2TurnItem, { type: "error" }>, "type" | "title" | "failure">
          | Pick<
              Extract<OrchestrationV2TurnItem, { type: "compaction" }>,
              "type" | "title" | "driver" | "summary" | "beforeTokenCount" | "afterTokenCount"
            >
          | Pick<
              Extract<OrchestrationV2TurnItem, { type: "command_execution" }>,
              "type" | "title" | "input" | "output" | "exitCode"
            >
          | Pick<
              Extract<OrchestrationV2TurnItem, { type: "system_notice" }>,
              "type" | "title" | "message" | "level"
            >;
        readonly providerThreadUpdate?: OrchestrationV2ProviderThread;
        readonly expectedCodexHoldToken?: string | null;
        /** Checked right before the write; false leaves the run as it is. */
        readonly beforeWrite?: Effect.Effect<boolean>;
        readonly additionalEvents?: ReadonlyArray<OrchestrationV2DomainEvent>;
      }) {
        const { run, rootNode, attempt, turnItems, now, status } = input;
        const runId = run.id;
        const expectedCodexHoldToken =
          input.expectedCodexHoldToken === undefined
            ? run.codexUsageHold?.token
            : input.expectedCodexHoldToken;
        const started = input.startedAt === undefined ? {} : { startedAt: input.startedAt };
        const item: OrchestrationV2TurnItem | undefined =
          input.item === undefined
            ? undefined
            : {
                id: idAllocator.derive.runSignalTurnItem({ runId, signal: input.signal }),
                threadId: run.threadId,
                runId,
                nodeId: rootNode.id,
                providerThreadId: input.itemProviderThreadId,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal:
                  Math.max(
                    0,
                    ...turnItems.filter((item) => item.runId === runId).map((item) => item.ordinal),
                  ) + 1,
                status: status === "starting" ? "completed" : status,
                startedAt: now,
                completedAt: now,
                updatedAt: now,
                ...input.item,
              };
        const eventPayloads = [
          ...(item === undefined ? [] : [{ type: "turn-item.updated" as const, payload: item }]),
          ...(status === "starting"
            ? []
            : ([
                {
                  type: "run.updated",
                  payload: {
                    ...run,
                    ...(run.codexUsageHold == null ? {} : { codexUsageHold: null }),
                    status,
                    ...started,
                    completedAt: now,
                  },
                },
                {
                  type: "run-attempt.updated",
                  payload: { ...attempt, status, ...started, completedAt: now },
                },
                {
                  type: "node.updated",
                  payload: { ...rootNode, status, ...started, completedAt: now },
                },
              ] as const)),
          ...(input.providerThreadUpdate === undefined
            ? []
            : [
                {
                  type: "provider-thread.updated" as const,
                  payload: input.providerThreadUpdate,
                },
              ]),
        ] as const;
        const events = yield* Effect.forEach(eventPayloads, (event) =>
          Effect.gen(function* () {
            return {
              ...event,
              id: yield* idAllocator.allocate.event({ threadId: run.threadId }),
              threadId: run.threadId,
              runId,
              nodeId: rootNode.id,
              providerInstanceId: input.providerInstanceId,
              occurredAt: now,
            } satisfies OrchestrationV2DomainEvent;
          }),
        );
        if (input.beforeWrite !== undefined && !(yield* input.beforeWrite))
          return "unused" as const;
        const written = yield* eventSink.writeIfRunCurrent({
          threadId: run.threadId,
          runId,
          activeAttemptId: attempt.id,
          expectedStatus: "starting",
          ...(expectedCodexHoldToken === undefined
            ? {}
            : { expectedCodexHoldToken, expectedCodexCreditGrant: run.allowCodexCredits === true }),
          events: [...events, ...(input.additionalEvents ?? [])],
        });
        // A steering restart that cannot start still ends a run whose earlier turns counted.
        if (!written.committed) return "stopped" as const;
        if (status === "starting") return "switched" as const;
        yield* launches.finish(attempt.id, false);
        yield* turnAnalytics.runSettled({
          runId,
          status,
          completedAt: now,
          childrenRunning: false,
        });
        return "settled" as const;
      },
    );
    // Fork name for the same write.
    const settleRunBeforeStart = writeBeforeStart;

    // An old worker can outlive a restart or a change in admission owner. Check
    // before joining the launch queue as well as after waiting for a permit.
    type StartOwner = Parameters<ProviderTurnStartServiceV2Shape["start"]>[0];
    const ownsStart = (input: StartOwner, run: OrchestrationV2Run) =>
      run.status === "starting" &&
      (input.attemptId === undefined || input.attemptId === run.activeAttemptId) &&
      input.codexHoldToken === run.codexUsageHold?.token;

    /** The same write for a caller that has not read the run; nothing once the run moved on. */
    const writeToStartingRun = Effect.fn("ProviderTurnStartService.writeToStartingRun")(function* (
      input: StartOwner,
      write: Pick<Parameters<typeof writeBeforeStart>[0], "signal" | "status" | "item">,
    ) {
      const { threadId, runId } = input;
      const projection = yield* projectionStore.getTurnStartContext(threadId, runId);
      const run = projection.runs.find((candidate) => candidate.id === runId);
      if (!run || !ownsStart(input, run)) return;
      const rootNode = projection.nodes.find((candidate) => candidate.id === run.rootNodeId);
      const attempt = projection.attempts.find((candidate) => candidate.id === run.activeAttemptId);
      if (rootNode === undefined || attempt === undefined) {
        return yield* new ProviderTurnStartRunStateMissingError({ runId });
      }
      yield* writeBeforeStart({
        ...write,
        expectedCodexHoldToken: input.codexHoldToken ?? null,
        run,
        rootNode,
        attempt,
        turnItems: projection.turnItems,
        now: yield* DateTime.now,
        providerInstanceId: run.providerInstanceId,
        itemProviderThreadId: run.providerThreadId,
      });
    });

    /** Asks the owner's work hook about an agent's turn; true when it refused and the run ended. */
    const refusedByWorkHook = Effect.fn("ProviderTurnStartService.refusedByWorkHook")(function* (
      input: StartOwner,
    ) {
      const { threadId, runId } = input;
      const verdict = yield* askBeforeTurn(
        workHook,
        projectionStore.getThreadRecords,
        threadId,
        runId,
      );
      if (verdict?.refusal !== undefined) {
        yield* writeToStartingRun(input, {
          signal: "work-hook-refused",
          status: "failed",
          item: {
            type: "error",
            title: "Refused by the work hook",
            // Any other class holds the messages queued behind this run or resumes it by itself.
            failure: makeProviderFailure({
              class: "validation_error",
              code: "work_hook_refused",
              message: verdict.refusal,
            }),
          },
        });
        return true;
      }
      if (verdict?.problem !== undefined && workHook.firstReport(verdict.problem)) {
        yield* writeToStartingRun(input, {
          signal: "work-hook-problem",
          status: "starting",
          item: {
            type: "system_notice",
            title: "Work hook did not run",
            message: verdict.problem,
            level: "warning",
          },
        });
      }
      return false;
    });

    /** Joined steers stay queued until the provider takes the prompt, so a failed start loses none. */
    const settleJoinedSteers = Effect.fn("ProviderTurnStartService.settleJoinedSteers")(function* (
      run: OrchestrationV2Run,
      steers: Effect.Success<ReturnType<typeof joinWaitingSteers>>["steers"],
    ) {
      const { threadId, providerInstanceId } = run;
      const { runs, attempts, nodes, messages } = yield* projectionStore.getThreadRecords(
        threadId,
        ["runs", "attempts", "nodes", "messages"],
        {
          runStatuses: ["queued"],
          attemptIds: steers.flatMap(({ queued }) => queued.activeAttemptId ?? []),
          nodeIds: steers.flatMap(({ queued }) => queued.rootNodeId ?? []),
          messageIds: steers.map(({ message }) => message.id),
        },
      );
      const now = yield* DateTime.now;
      const settled = { status: "cancelled" as const, completedAt: now };
      const events: Array<OrchestrationV2DomainEvent> = [];
      for (const steer of steers) {
        const queued = runs.find(
          (candidate) =>
            candidate.id === steer.queued.id && candidate.steerWhenReadyRunId === run.id,
        );
        const attempt = attempts.find((candidate) => candidate.id === queued?.activeAttemptId);
        const node = nodes.find((candidate) => candidate.id === queued?.rootNodeId);
        // One edited while the prompt was in flight stays queued and is steered in as edited.
        const message = messages.find(
          (candidate) =>
            candidate.id === steer.message.id &&
            DateTime.Equivalence(candidate.updatedAt, steer.message.updatedAt),
        );
        if (!queued || !attempt || !node || !message) continue;
        const delivered = {
          ...Struct.omit(message, ["followsThreadSelection"]),
          runId: run.id,
          nodeId: run.rootNodeId,
          updatedAt: now,
        };
        const item: OrchestrationV2TurnItem = {
          ...Struct.omit(delivered, ["role", "streaming", "createdAt"]),
          id: idAllocator.derive.userTurnItem({ messageId: message.id }),
          providerThreadId: run.providerThreadId,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          // The write places it after the run's other items.
          ordinal: 0,
          status: "completed",
          title: null,
          startedAt: now,
          completedAt: now,
          type: "user_message",
          messageId: message.id,
          inputIntent: "promoted_queued_to_steer",
        };
        const cancelled = {
          ...Struct.omit(queued, ["steerWhenReadyRunId"]),
          ...settled,
          ...(queued.delegatedTaskId === undefined ? {} : { joinedRunId: run.id }),
          queuePosition: null,
        };
        for (const update of [
          { type: "run.updated", runId: queued.id, payload: cancelled },
          { type: "run-attempt.updated", runId: queued.id, payload: { ...attempt, ...settled } },
          { type: "node.updated", runId: queued.id, payload: { ...node, ...settled } },
          { type: "message.updated", runId: run.id, payload: delivered },
          { type: "turn-item.updated", runId: run.id, payload: item },
        ] as const)
          events.push({
            ...update,
            id: yield* idAllocator.allocate.event({ threadId }),
            threadId,
            providerInstanceId,
            occurredAt: now,
          });
      }
      if (events.length > 0) yield* eventSink.write({ events });
    });

    /**
     * Moves the provider thread onto a compaction prepared while it worked. A compaction run then
     * ends without a provider turn; any other run starts again on the compacted session.
     */
    const applyPreparedCompaction = Effect.fn(
      "orchestrationV2.providerTurnStart.applyPreparedCompaction",
    )(function* (input: {
      readonly compaction: PreparedBackgroundCompaction;
      readonly applyPreparedCompaction: NonNullable<
        ProviderAdapter.ProviderAdapterSessionRuntime["applyPreparedCompaction"]
      >;
      readonly discard: ProviderAdapter.ProviderAdapterSessionRuntime["discardPreparedCompaction"];
      readonly sessionThreshold: number | undefined;
      readonly message: "compaction" | "other_slash" | "normal";
      readonly run: OrchestrationV2Run;
      readonly rootNode: OrchestrationV2ExecutionNode;
      readonly attempt: OrchestrationV2RunAttempt;
      readonly providerThread: OrchestrationV2ProviderThread;
      readonly projection: Pick<
        OrchestrationV2ThreadProjection,
        "runs" | "attempts" | "providerTurns" | "turnItems" | "contextHandoffs"
      >;
      readonly driver: OrchestrationV2ProviderThread["driver"];
    }) {
      const { compaction, run, rootNode, attempt, providerThread } = input;
      const logContext = {
        threadId: run.threadId,
        runId: run.id,
        providerThreadId: providerThread.id,
      };
      const enabled = serverSettings.getSettings.pipe(
        Effect.map((settings) => settings.backgroundCompactionEnabled),
        Effect.orElseSucceed(() => false),
      );
      // A delivery still pending on the source is settled by a turn on the source; moving now
      // would leave it there and send its history again. Kept for a later turn.
      const sourceNativeId = providerThread.nativeThreadRef?.nativeId;
      if (
        input.projection.contextHandoffs.some(
          (handoff) =>
            handoff.toProviderThreadId === providerThread.id &&
            handoff.delivery?.status === "pending" &&
            handoff.delivery.nativeThreadId === sourceNativeId,
        )
      ) {
        return "unused" as const;
      }
      const matches =
        backgroundCompactionMatches(compaction, { providerThread, run }) && (yield* enabled);
      // The turn-start projection holds only this run's items; earlier compactions bound growth.
      const compactions = matches
        ? yield* projectionStore
            .getThreadRecords(run.threadId, ["turnItems"], {
              turnItemTypes: ["compaction"],
              turnItemStatuses: ["completed"],
            })
            .pipe(
              Effect.map((records) => records.turnItems),
              Effect.orElseSucceed(() => input.projection.turnItems),
            )
        : [];
      const usageByRun = matches
        ? providerThreadUsageByRun(
            { ...input.projection, turnItems: compactions },
            providerThread.id,
            run.ordinal,
          )
        : [];
      const reason = matches
        ? backgroundCompactionApplyReason({
            compaction,
            message: input.message,
            usageByRun,
            sessionThreshold: input.sessionThreshold,
          })
        : null;
      // Kept for a later turn only while it still fits the session and nothing asked to compact.
      if (reason === null && matches && input.message !== "compaction") return "unused" as const;
      // Keep the copy visible to invalidation until the write. The taker owns all cleanup.
      let committed = false;
      const applyTaken = Effect.gen(function* () {
        if (reason === null || reason === "does_not_fit") return "unused" as const;
        const applied = yield* input
          .applyPreparedCompaction({
            providerThread,
            prepared: compaction.prepared,
            modelSelection: compaction.modelSelection,
          })
          .pipe(
            Effect.catchCauseIf(
              (cause) => !Cause.hasInterruptsOnly(cause),
              (cause) =>
                Effect.logWarning("background compaction could not be applied", {
                  ...logContext,
                  cause,
                }).pipe(Effect.as(null)),
            ),
          );
        if (applied?.nativeThreadRef?.nativeId == null) return "unused" as const;
        const now = yield* DateTime.now;
        // Usage measured before the switch counts what the compaction removed.
        const { provider, text, partial } = takePreparedSummary(applied);
        const switched: OrchestrationV2ProviderThread = {
          ...provider,
          contextUsage: null,
          updatedAt: now,
        };
        const item = withSummary(
          {
            type: "compaction" as const,
            title: "Context compacted",
            driver: input.driver,
            ...backgroundCompactionTokenCounts(compaction, usageByRun.at(-1)),
          },
          text,
          0,
          partial ? undefined : compaction.sourceRunId,
        );
        const signal = "background-compaction";
        // The copy holds everything the source session did, so history delivered to the source
        // stays delivered; otherwise a missed run's retry would be sent into the copy again.
        const copyNativeThreadId = applied.nativeThreadRef.nativeId;
        const carriedHandoffs = yield* Effect.forEach(
          input.projection.contextHandoffs.filter(
            (handoff) =>
              handoff.toProviderThreadId === providerThread.id &&
              handoff.delivery !== undefined &&
              handoff.delivery.status !== "pending" &&
              handoff.delivery.nativeThreadId === sourceNativeId,
          ),
          (handoff) =>
            Effect.gen(function* () {
              return {
                id: yield* idAllocator.allocate.event({ threadId: run.threadId }),
                type: "context-handoff.updated" as const,
                threadId: run.threadId,
                runId: run.id,
                providerInstanceId: run.providerInstanceId,
                occurredAt: now,
                payload: {
                  ...handoff,
                  delivery: { ...handoff.delivery!, nativeThreadId: copyNativeThreadId },
                  updatedAt: now,
                },
              } satisfies OrchestrationV2DomainEvent;
            }),
        );
        const command = reason === "compaction_command";
        return yield* writeBeforeStart({
          run,
          rootNode,
          attempt,
          turnItems: input.projection.turnItems,
          signal,
          status: command ? "completed" : "starting",
          now,
          startedAt: now,
          providerInstanceId: run.providerInstanceId,
          itemProviderThreadId: providerThread.id,
          item,
          providerThreadUpdate: command ? { ...switched, status: "idle" } : switched,
          beforeWrite: enabled.pipe(
            Effect.flatMap((on) =>
              on ? backgroundCompactions.release(compaction) : Effect.succeed(false),
            ),
          ),
          additionalEvents: carriedHandoffs,
        }).pipe(
          Effect.tap((outcome) =>
            Effect.sync(() => {
              committed = outcome === "switched" || outcome === "settled";
            }),
          ),
          Effect.uninterruptible,
          Effect.tap((outcome) =>
            Effect.logInfo("background compaction apply", { ...logContext, reason, outcome }),
          ),
        );
      });
      return yield* Effect.acquireUseRelease(
        backgroundCompactions.take(compaction),
        (taken) => (taken ? applyTaken : Effect.succeed("unused" as const)),
        (taken) =>
          !taken || committed
            ? Effect.void
            : backgroundCompactions
                .release(compaction)
                .pipe(Effect.andThen(input.discard?.(compaction.prepared) ?? Effect.void)),
      );
    });

    const start = Effect.fn("orchestrationV2.providerTurnStart.start")(function* (
      input: {
        readonly threadId: ThreadId;
        readonly runId: RunId;
        readonly attemptId?: OrchestrationV2RunAttempt["id"];
        readonly startLease?: StartLease;
        readonly codexHoldToken?: string;
        readonly codexWakeRevision?: number;
        readonly willRetry?: boolean;
      },
      captureStartingRun: (run: OrchestrationV2Run) => void,
      admissionValid: Effect.Effect<boolean> | undefined,
      sharedPaths: ReadonlySet<string> | undefined,
    ) {
      const { runId, threadId } = input;
      const revision = threadCommands.claudeWaits.revision;
      let projection = yield* projectionStore.getTurnStartContext(input.threadId, runId);
      const run = projection.runs.find((candidate) => candidate.id === runId);
      if (run === undefined) {
        return yield* new ProviderTurnStartError({ runId, cause: `Run ${runId} was not found.` });
      }
      if (projection.thread.deletedAt != null || !ownsStart(input, run)) return;
      const resolvePolicy = runtimePolicy
        .resolve({ thread: projection.thread, modelSelection: run.modelSelection })
        .pipe(Effect.result);
      // A project can gain folders while queued. Check the actual grants before any startup
      // writes and use that same policy so a removed folder stays revoked.
      const sharedPolicy = sharedPaths ? yield* resolvePolicy : undefined;
      if (sharedPaths && sharedPolicy?._tag === "Success") {
        const { cwd, workspace } = sharedPolicy.success;
        const policyPaths = workspace?.folders.map((folder) => folder.path) ?? [];
        if (cwd !== null) policyPaths.push(cwd);
        if (policyPaths.some((folder) => !sharedPaths.has(folder))) {
          return { retryCheckout: { thread: projection.thread, policyPaths } };
        }
      }
      captureStartingRun(run);
      // Fork: computed per turn, so retries and continuations keep the quota router's marks.
      // A coordinator thread sends neither Delegate nor Worker (see RouterWorkClass.fork.ts).
      const routerCoordinator = projection.thread.routerCoordinator === true;
      const routerDelegate = yield* isRouterDelegateRun(projectionStore, projection.thread, run);
      const routerWorker = yield* isRouterWorkerRun(
        (messageIds) =>
          projectionStore
            .getThreadRecords(projection.thread.id, ["messages"], { messageIds })
            .pipe(Effect.map((records) => records.messages)),
        projection.thread,
        projection.runs,
        run,
        routerDelegate,
      );
      const rootNode = projection.nodes.find((candidate) => candidate.id === run.rootNodeId);
      const attempt = projection.attempts.find((candidate) => candidate.id === run.activeAttemptId);
      const providerThread = projection.providerThreads.find(
        (candidate) => candidate.id === run.providerThreadId,
      );
      if (
        run.userMessageId.startsWith(TIMED_IDLE_COMPACTION_MESSAGE_PREFIX) &&
        rootNode !== undefined &&
        attempt !== undefined
      ) {
        // The older server could stop after promoting this synthetic run but before it started.
        yield* settleRunBeforeStart({
          run,
          rootNode,
          attempt,
          turnItems: projection.turnItems,
          signal: "retired-codex-idle-compaction",
          status: "cancelled",
          now: yield* DateTime.now,
          providerInstanceId: run.providerInstanceId,
          itemProviderThreadId: null,
        });
        return;
      }
      const message = projection.messages.find((candidate) => candidate.id === run.userMessageId);
      const checkpointScope = projection.checkpointScopes.find(
        (candidate) => candidate.id === rootNode?.checkpointScopeId,
      );
      // Older versions also stored subagent replies as history handoffs. Their
      // queued completion messages carry the results without a history budget.
      const subagentResultTransfers = new Set(
        projection.contextTransfers
          .filter((transfer) => transfer.type === "subagent_result")
          .map((transfer) => transfer.id),
      );
      const forkTransferIds = new Set(
        projection.contextTransfers
          .filter(
            (transfer) => transfer.type === "fork" && transfer.targetThreadId === input.threadId,
          )
          .map((transfer) => transfer.id),
      );
      const contextBoundary = contextBoundaryOrdinal(projection);
      // Rewinding a fork to its start can swap in an empty native session, losing the turn that
      // carried the source thread's history. Delivery skips a session that already holds it, and
      // a later fresh-context run starts without it.
      const isForkHistoryOfRewoundRun = (handoff: OrchestrationV2ContextHandoff) =>
        run.freshContext !== true &&
        handoff.transferId != null &&
        forkTransferIds.has(handoff.transferId) &&
        projection.runs.some(
          (source) =>
            source.id === handoff.targetRunId &&
            source.status === "rolled_back" &&
            source.ordinal >= contextBoundary,
        );
      const deliveredAttemptIds = new Set(
        projection.providerTurns.filter(isDeliveredProviderTurn).map((turn) => turn.runAttemptId),
      );
      const slashCommandMessageIds = new Set(
        projection.messages.filter(isSlashCommandMessage).map((candidate) => candidate.id),
      );
      let deliveredRuns: ReadonlySet<RunId> | undefined;
      const deliveredRunIds = () =>
        (deliveredRuns ??= new Set(
          projection.attempts
            .filter((attempt) => deliveredAttemptIds.has(attempt.id))
            .map((attempt) => attempt.runId),
        ));
      const keptAcceptedRunsAfter = (ordinal: number) => {
        return projection.runs.filter(
          (source) =>
            source.providerThreadId === run.providerThreadId &&
            source.ordinal > ordinal &&
            source.ordinal < run.ordinal &&
            source.status !== "rolled_back" &&
            (source.status === "completed" || deliveredRunIds().has(source.id)),
        );
      };
      // A retry delta carries later refused prompts. An accepted prompt and its reply need the full recovery history.
      const firstDestination = providerThread?.firstRunOrdinal;
      const firstHandoff =
        run.freshContext !== true &&
        firstDestination != null &&
        firstDestination > Math.max(1, contextBoundary) &&
        providerThread !== undefined &&
        projection.contextHandoffs.length > 0
          ? findProviderHandoffAtRewindBoundary(
              providerThread,
              projection.runs.find((source) => source.ordinal === firstDestination - 1),
              projection.contextHandoffs,
            )
          : undefined;
      const isRewoundBoundaryHandoff =
        firstHandoff !== undefined &&
        (firstHandoff.delivery === undefined || firstHandoff.delivery.status === "pending") &&
        projection.runs.some(
          (source) => source.id === firstHandoff.targetRunId && source.status === "rolled_back",
        );
      const keptAcceptedAfterFirstHandoff = isRewoundBoundaryHandoff
        ? keptAcceptedRunsAfter(firstHandoff.coveredRunOrdinals.to)
        : [];
      const rewoundHandoff =
        isRewoundBoundaryHandoff && keptAcceptedAfterFirstHandoff.length === 0
          ? firstHandoff
          : undefined;
      // Slash commands defer inline delivery, so keep the rewound handoff pending until a prompt consumes it.
      const deferredRewoundHandoff =
        isRewoundBoundaryHandoff &&
        firstHandoff.delivery === undefined &&
        keptAcceptedAfterFirstHandoff.every((source) =>
          slashCommandMessageIds.has(source.userMessageId),
        )
          ? firstHandoff
          : undefined;
      const isPendingForRun = (handoff: OrchestrationV2ContextHandoff, anyProviderThread = false) =>
        handoff.status === "ready" &&
        (handoff.targetRunId === run.id ||
          handoff === rewoundHandoff ||
          handoff === deferredRewoundHandoff ||
          isForkHistoryOfRewoundRun(handoff) ||
          ((anyProviderThread || handoff.toProviderThreadId === run.providerThreadId) &&
            projection.runs.some(
              (source) =>
                source.id === handoff.targetRunId &&
                // A settled delivery retires history of this thread: the session that took it
                // holds it, and a fresh session starts from a full summary of the thread. That
                // summary lacks another thread's history (a fork source, a merge-back).
                (((source.status === "failed" ||
                  source.status === "interrupted" ||
                  source.status === "cancelled") &&
                  !(
                    (handoff.delivery?.status === "injected" ||
                      handoff.delivery?.status === "inline") &&
                    handoff.fromProviderThreadIds.length > 0 &&
                    handoff.fromProviderThreadIds.every((id) =>
                      projection.providerThreads.some((candidate) => candidate.id === id),
                    )
                  )) ||
                  (source.status === "completed" &&
                    handoff.delivery === undefined &&
                    // Slash command turns defer history to the next turn.
                    slashCommandMessageIds.has(source.userMessageId))),
            )));
      const isSideChatHandoff = (handoff: OrchestrationV2ContextHandoff) =>
        projection.thread.lineage.sideChat === true &&
        ContextHandoffService.isSideChatContextHandoff(handoff);
      const handoffs = projection.contextHandoffs.filter(
        (handoff) =>
          attempt?.recovery === undefined &&
          !isSideChatHandoff(handoff) &&
          (handoff.transferId == null || !subagentResultTransfers.has(handoff.transferId)) &&
          isPendingForRun(handoff),
      );
      // Carried forward until a provider turn accepts them, and re-sent when a fresh native
      // session rebuilds full history (provider switch, resume recovery, or rewind). A fresh
      // session starts without them, and an unscheduled fresh run retires them. A schedule's fresh
      // run is a side conversation, so the thread's next turn still gets them.
      const activeSideChatHandoffs = projection.contextHandoffs.filter(
        (handoff) => isSideChatHandoff(handoff) && handoff.status === "ready",
      );
      const carriedSideChatHandoffs = activeSideChatHandoffs.filter(
        (handoff) =>
          attempt?.recovery === undefined &&
          handoff.delivery === undefined &&
          isPendingForRun(handoff, true),
      );
      const sideChatHandoff = run.freshContext === true ? undefined : carriedSideChatHandoffs[0];
      const nativeForkTransfer = projection.contextTransfers.find(
        (transfer) =>
          attempt?.recovery === undefined &&
          transfer.type === "fork" &&
          transfer.targetThreadId === input.threadId &&
          transfer.targetRunId === run.id &&
          transfer.status === "pending" &&
          transfer.resolution === null,
      );
      if (
        rootNode === undefined ||
        attempt === undefined ||
        providerThread === undefined ||
        providerThread.providerSessionId === null ||
        message === undefined ||
        checkpointScope === undefined
      ) {
        return yield* new ProviderTurnStartError({
          runId,
          cause: `Run ${runId} is missing its execution projection state.`,
        });
      }
      if (
        activeSideChatHandoffs.length > 0 &&
        run.freshContext === true &&
        !isScheduledFreshRun(run, projection.turnItems)
      ) {
        const updatedAt = yield* DateTime.now;
        const retired = yield* eventSink.writeIfRunCurrent({
          threadId: run.threadId,
          runId,
          activeAttemptId: attempt.id,
          expectedStatus: "starting",
          events: yield* Effect.forEach(activeSideChatHandoffs, (handoff) =>
            Effect.map(idAllocator.allocate.event({ threadId: projection.thread.id }), (id) => ({
              id,
              type: "context-handoff.updated" as const,
              threadId: projection.thread.id,
              runId: run.id,
              providerInstanceId: run.providerInstanceId,
              occurredAt: updatedAt,
              payload: { ...handoff, status: "superseded" as const, updatedAt },
            })),
          ),
        });
        if (!retired.committed) return;
      }
      const manualResume =
        run.manualContinuationOfRunId !== undefined && attempt.reason !== "steering_restart";
      const resumeSource =
        manualResume || run.usageLimitContinuationOfRunId !== undefined
          ? unsentManualContinuationSource(run, projection)
          : undefined;
      const unsentResumeMessage =
        resumeSource !== undefined
          ? projection.messages.find((source) => source.id === resumeSource.userMessageId)
          : undefined;
      const providerMessage = unsentResumeMessage ?? message;
      const batchRun = unsentResumeMessage === undefined ? run : resumeSource;
      let batchText: string | undefined;
      let batchTextBeforeReports: string | undefined;
      let batchTextBeforePrompt: string | undefined;
      let batchTextThroughPrompt: string | undefined;
      if (batchRun?.queuedReportMessageIds !== undefined && attempt.recovery === undefined) {
        const reports: OrchestrationV2ConversationMessage[] = [];
        for (const id of batchRun.queuedReportMessageIds) {
          const report = projection.messages.find((message) => message.id === id);
          if (report === undefined)
            return yield* new ProviderTurnStartError({
              runId,
              cause: `Queued report ${id} was not found.`,
            });
          // Older terminal records could still name a member returned to its original run.
          if (report.runId === batchRun.id) reports.push(report);
        }
        const passiveIds = new Set(
          projection.runs.flatMap((original) =>
            original.inboxOnly === true ? [original.userMessageId] : [],
          ),
        );
        const requestedOrdinals = new Map(
          projection.runs.map((original) => [original.userMessageId, original.ordinal]),
        );
        const ordered = [providerMessage, ...reports].toSorted((a, b) => {
          const before = requestedOrdinals.get(a.id);
          const after = requestedOrdinals.get(b.id);
          return before === undefined || after === undefined ? 0 : before - after;
        });
        const delivery = coalesceInboxReports(ordered, providerMessage.id, passiveIds);
        const parts = delivery.map((report) =>
          delivery.length > 1 ? batchItemText(report) : withMessageSenderNote(report, report.text),
        );
        const leadIndex = delivery.findIndex(({ id }) => id === providerMessage.id);
        if (
          providerMessage.notification === undefined &&
          providerMessage.delegatedCompletion === undefined
        ) {
          if (leadIndex > 0) batchTextBeforePrompt = parts.slice(0, leadIndex).join("\n\n");
          if (leadIndex < parts.length - 1)
            batchTextThroughPrompt = parts.slice(0, leadIndex + 1).join("\n\n");
        } else {
          const firstReport = delivery.findIndex(
            (report) => report.notification?.source.kind === "reporting_thread",
          );
          if (firstReport !== -1) batchTextBeforeReports = parts.slice(0, firstReport).join("\n\n");
        }
        batchText = parts.join("\n\n");
      }
      const settleStartFailure = Effect.fn("ProviderTurnStartService.settleStartFailure")(
        function* (failed: {
          readonly signal: string;
          readonly title: string;
          readonly error: Error;
          readonly message?: string;
          readonly code?: string;
        }) {
          yield* writeBeforeStart({
            run,
            rootNode,
            attempt,
            turnItems: projection.turnItems,
            signal: failed.signal,
            status: "failed",
            now: yield* DateTime.now,
            providerInstanceId: run.providerInstanceId,
            itemProviderThreadId: providerThread.id,
            item: {
              type: "error",
              title: failed.title,
              failure: makeProviderFailure({
                cause: failed.error,
                message: failed.message ?? startFailureMessage(failed.error),
                class: "provider_error",
                code: failed.code,
              }),
            },
          });
        },
      );
      if (
        attempt.recovery === undefined &&
        expandAssistantCitationsForProvider(batchText ?? providerMessage.text).length >
          PROVIDER_SEND_TURN_MAX_INPUT_CHARS
      ) {
        yield* writeBeforeStart({
          run,
          rootNode,
          attempt,
          turnItems: projection.turnItems,
          signal: "expanded-input-too-long",
          status: "failed",
          now: yield* DateTime.now,
          providerInstanceId: run.providerInstanceId,
          itemProviderThreadId: providerThread.id,
          item: {
            type: "error",
            title: "Message is too long",
            failure: makeProviderFailure({
              class: "validation_error",
              message: `Message exceeds ${PROVIDER_SEND_TURN_MAX_INPUT_CHARS.toLocaleString("en-US")} characters after expanding quotes. Shorten it and try again.`,
            }),
          },
        });
        return;
      }
      if (
        attempt.recovery === undefined &&
        providerMessage.attachments.length === 0 &&
        providerMessage.text.trimStart().startsWith("/")
      ) {
        const isEmptyCompaction =
          providerMessage.text.trim().toLowerCase() === "/compact" && !projection.hasConversation;
        // Preparation may select a new provider; account commands still target the last native session.
        const nativeThreads = new Map(
          projection.providerThreads
            .filter(
              (candidate) => candidate.ownerNodeId === null && candidate.nativeThreadRef !== null,
            )
            .map((candidate) => [candidate.id, candidate]),
        );
        const previousNativeRun = projection.runs.reduce<OrchestrationV2Run | undefined>(
          (previous, candidate) =>
            candidate.ordinal < run.ordinal &&
            candidate.providerThreadId !== null &&
            nativeThreads.has(candidate.providerThreadId) &&
            (previous === undefined || candidate.ordinal > previous.ordinal)
              ? candidate
              : previous,
          undefined,
        );
        const nativeThread = nativeThreads.get(
          previousNativeRun?.providerThreadId ??
            projection.thread.activeProviderThreadId ??
            providerThread.id,
        );
        const authInstanceId = nativeThread?.providerInstanceId ?? run.providerInstanceId;
        const authResult = isEmptyCompaction
          ? null
          : yield* Effect.result(
              providerAuth.tryHandlePromptCommand({
                instanceId: authInstanceId,
                text: projectComposerContextForProvider({
                  text: providerMessage.text,
                  records: providerMessage.context?.records ?? [],
                }),
                hasAttachments: false,
                // A scheduled delivery keeps its task author's createdBy.
                sentByPerson:
                  providerMessage.createdBy === "user" &&
                  providerMessage.scheduledTaskId === undefined,
              }),
            );
        if (isEmptyCompaction || authResult?._tag === "Failure" || authResult?.success) {
          const now = yield* DateTime.now;
          const failure = isEmptyCompaction
            ? makeProviderFailure({
                class: "validation_error",
                message: "Start a conversation before compacting this thread.",
              })
            : authResult?._tag === "Failure"
              ? makeProviderFailure({
                  class: "permission_error",
                  message: authResult.failure.detail,
                })
              : undefined;
          const status = failure === undefined ? "completed" : "failed";
          yield* writeBeforeStart({
            run,
            rootNode,
            attempt,
            turnItems: projection.turnItems,
            signal: isEmptyCompaction ? "empty-compaction" : "provider-sign-out",
            status,
            now,
            startedAt: now,
            providerInstanceId: authInstanceId,
            itemProviderThreadId: nativeThread?.id ?? providerThread.id,
            item:
              failure !== undefined
                ? {
                    type: "error",
                    title: isEmptyCompaction
                      ? "Cannot compact an empty thread"
                      : "Provider sign-out failed",
                    failure,
                  }
                : {
                    type: "command_execution",
                    title: "Provider signed out",
                    input: providerMessage.text.trim(),
                    output: "Provider signed out",
                    exitCode: 0,
                  },
            providerThreadUpdate: {
              ...providerThread,
              status:
                providerThread.status === "error"
                  ? "error"
                  : providerThread.nativeThreadRef === null
                    ? "not_loaded"
                    : "idle",
              updatedAt: now,
            },
          });
          return;
        }
      }
      // Compacting only rewrites the conversation. A worktree removed after its work landed stays
      // removed; the next message recreates it. Automatic compactions restore it as before, so
      // a finished thread never gets this error without anyone asking to compact.
      if (
        isCompactionCommandMessage(providerMessage) &&
        idleCompactionOf(providerMessage) === undefined &&
        Option.isSome(yield* findRemovedWorktree(projection.thread))
      ) {
        const now = yield* DateTime.now;
        yield* writeBeforeStart({
          run,
          rootNode,
          attempt,
          turnItems: projection.turnItems,
          signal: "removed-worktree-compaction",
          status: "failed",
          now,
          startedAt: now,
          providerInstanceId: run.providerInstanceId,
          itemProviderThreadId: providerThread.id,
          item: {
            type: "error",
            title: "Cannot compact without the thread's worktree",
            failure: makeProviderFailure({
              class: "validation_error",
              message:
                "This thread's worktree was removed. Send a message to recreate it before compacting.",
            }),
          },
          providerThreadUpdate: {
            ...providerThread,
            status:
              providerThread.status === "error"
                ? "error"
                : providerThread.nativeThreadRef === null
                  ? "not_loaded"
                  : "idle",
            updatedAt: now,
          },
        });
        return;
      }
      const recreateResult = yield* Effect.result(restoreMissingWorktree(projection.thread));
      if (recreateResult._tag === "Failure") {
        if (input.willRetry === true) return yield* recreateResult.failure;
        const { worktreePath } = projection.thread;
        // Git can refuse the checkout, e.g. while the branch is checked out in the project folder.
        // A folder still missing gets the same recovery as one the provider finds missing.
        const stillMissing =
          worktreePath !== null &&
          !(yield* fileSystem.exists(worktreePath).pipe(Effect.orElseSucceed(() => true)));
        yield* settleStartFailure({
          signal: "worktree-recreate-failure",
          title: "Couldn't recreate thread workspace",
          error: recreateResult.failure,
          ...(stillMissing
            ? { code: WORKSPACE_MISSING_ERROR_CODE, message: missingWorkspaceMessage(worktreePath) }
            : { message: recreateResult.failure.message }),
        });
        return;
      }
      if (recreateResult.success !== undefined)
        yield* worktreeRestore.markSetupPending(recreateResult.success.worktreePath);
      const recreated =
        recreateResult.success ?? (yield* worktreeRestore.pendingSetup(projection.thread));
      if (recreated !== undefined) {
        const { project, worktreePath } = recreated;
        // Opening the setup terminal takes its own workspace lease.
        return {
          worktreeSetup: Effect.gen(function* () {
            const setupResult = yield* Effect.result(
              worktreeRestore.runSetupOnce(
                worktreePath,
                Effect.gen(function* () {
                  const setup = yield* setupScripts.runForThread({
                    threadId: projection.thread.id,
                    projectId: project.id,
                    projectCwd: project.workspaceRoot,
                    worktreePath,
                    project,
                    observeCompletion: {},
                  });
                  if (setup.status === "started" && setup.completion) {
                    if (setup.async) {
                      // A composer may have scanned the worktree before the script linked its skills.
                      yield* setup.completion.pipe(
                        Effect.andThen(() =>
                          Option.isSome(providerRegistry)
                            ? providerRegistry.value.rescanWorkspace(worktreePath)
                            : Effect.void,
                        ),
                        Effect.forkDetach,
                      );
                    } else {
                      const { exitCode } = yield* setup.completion;
                      if (Option.isSome(providerRegistry)) {
                        yield* providerRegistry.value.rescanWorkspace(worktreePath);
                      }
                      if (exitCode !== 0)
                        return yield* new WorktreeSetupScriptFailedError({
                          worktreePath,
                          exitCode,
                        });
                    }
                  }
                  yield* worktreeRestore.setupDone(worktreePath);
                }),
                { recreated: recreateResult.success !== undefined },
              ),
            );
            if (setupResult._tag === "Failure") {
              yield* settleStartFailure({
                signal: "worktree-setup-failure",
                title: "Couldn't set up restored workspace",
                error: setupResult.failure,
                message: setupResult.failure.message,
              });
              return false;
            }
            return true;
          }),
        };
      }
      const inheritedBackgroundResult = yield* Effect.result(
        projectionStore.getInheritedBackgroundTurnItems({
          threadId: projection.thread.id,
          currentProviderThreadId: providerThread.id,
          currentRunOrdinal: run.ordinal,
        }),
      );
      if (inheritedBackgroundResult._tag === "Failure") {
        if (input.willRetry === true) return yield* inheritedBackgroundResult.failure;
        yield* settleStartFailure({
          signal: "runtime-recovery-read-failure",
          title: "Couldn't read thread state",
          error: inheritedBackgroundResult.failure,
        });
        return;
      }
      const inheritedBackgroundTurnItems = inheritedBackgroundResult.success;
      const providerSessionId = providerThread.providerSessionId;
      const runControls = makeRunControls({
        threadId: projection.thread.id,
        runId: run.id,
        attemptId: attempt.id,
        providerThreadId: providerThread.id,
        runOrdinal: run.ordinal,
        worktreePath: projection.thread.worktreePath,
        inheritedBackgroundTurnItems,
      });
      const { isCurrentAttemptInStatus } = runControls;

      const resolvedPolicy = sharedPolicy ?? (yield* resolvePolicy);
      if (resolvedPolicy._tag === "Failure") {
        const error = resolvedPolicy.failure;
        if (error._tag !== "RuntimePolicyAboveCeilingError") return yield* error;
        yield* settleStartFailure({
          signal: "runtime-mode-above-ceiling",
          title: "Thread mode is above the policy limit",
          error,
          message: error.message,
        });
        return;
      }
      let resolvedRuntimePolicy = {
        ...resolvedPolicy.success,
        // Fork: the quota router's marks for this run; see RouterWorkClass.fork.ts.
        ...(providerThread.driver === "claudeAgent" && routerDelegate
          ? { routerDelegate: true }
          : {}),
        ...(providerThread.driver === "claudeAgent" && routerWorker ? { routerWorker: true } : {}),
        ...(providerThread.driver === "claudeAgent" && routerCoordinator
          ? { routerCoordinator: true }
          : {}),
      };
      // The route a refusal before acceptance holds against, so a restored hold can match it.
      let admittedCodexContext: CodexAdmissionContext | undefined;
      // T3's own compaction never waits for quota or fails on it. Cancelled before it starts, it
      // leaves the turn before it as the latest, and the queue goes on.
      const skipTurnEndCompaction = Effect.fnUntraced(function* () {
        yield* settleRunBeforeStart({
          run,
          rootNode,
          attempt,
          turnItems: projection.turnItems,
          signal: "turn-end-compaction-skipped",
          status: "cancelled",
          now: yield* DateTime.now,
          providerInstanceId: run.providerInstanceId,
          itemProviderThreadId: null,
        });
      });
      const turnEndCompaction = isTurnEndCompactionMessageId(run.userMessageId);
      // The route Codex admission checked, compared once with the session the start actually gets.
      let admittedCodexRoute: string | undefined;
      if (providerThread.driver === "codex") {
        const prior = run.codexUsageHold;
        const now = yield* DateTime.now;
        const {
          planUsageOnly,
          allowCodexCredits,
          codexAdmission,
          admittedRoute,
          admittedContext,
          admission,
        } = yield* checkCodexUsage({
          thread: projection.thread,
          modelSelection: run.modelSelection,
          allowCredits: run.allowCodexCredits,
          nativeSession: providerThread.nativeThreadRef?.nativeId ?? undefined,
          worker: routerWorker,
          cwd: resolvedRuntimePolicy.cwd ?? undefined,
          refresh: true,
          prior,
        });
        resolvedRuntimePolicy = {
          ...resolvedRuntimePolicy,
          planUsageOnly,
          allowCodexCredits,
          ...(admittedRoute === "hub" && routerDelegate ? { routerDelegate: true } : {}),
          ...(admittedRoute === "hub" && routerWorker ? { routerWorker: true } : {}),
          ...(codexAdmission === undefined ? {} : { codexAdmission }),
        };
        admittedCodexContext = admittedContext;
        admittedCodexRoute = admittedRoute;
        if (turnEndCompaction && admission.kind !== "allow") return yield* skipTurnEndCompaction();
        if (admission.kind === "hold") {
          const codexWakeRevision = input.codexWakeRevision ?? 0;
          const delay: CodexAdmissionDelay = {
            _tag: "CodexAdmissionDelay",
            availableAt: DateTime.makeUnsafe(admission.nextCheckAt),
            codexWakeRevision,
          };
          if (
            prior?.reason === admission.hold.reason &&
            prior.resetAt === admission.hold.resetAt &&
            prior.expectedResetAt === admission.hold.expectedResetAt &&
            prior.expectedResetExpiresAt === admission.hold.expectedResetExpiresAt &&
            prior.reportedResetAt === admission.hold.reportedResetAt &&
            prior.evidenceExpiresAt === admission.hold.evidenceExpiresAt &&
            prior.quotaLimited === admission.hold.quotaLimited &&
            (prior.admissionContext && admission.hold.admissionContext
              ? sameCodexAdmissionContext(prior.admissionContext, admission.hold.admissionContext)
              : prior.admissionContext === admission.hold.admissionContext)
          )
            return delay;
          const id = yield* idAllocator.allocate.event({ threadId });
          const hold = { ...admission.hold, token: prior?.token ?? id };
          const held = yield* eventSink.writeIfRunCurrent({
            threadId,
            runId,
            activeAttemptId: attempt.id,
            expectedStatus: "starting",
            expectedCodexHoldToken: prior?.token ?? null,
            expectedCodexCreditGrant: run.allowCodexCredits === true,
            events: [
              {
                type: "run.updated",
                id,
                threadId,
                runId,
                occurredAt: now,
                payload: { ...run, codexUsageHold: hold },
              },
            ],
            effects:
              prior == null
                ? [
                    codexHoldStartEffect({
                      threadId,
                      runId,
                      attemptId: attempt.id,
                      token: hold.token,
                      nextCheckAt: admission.nextCheckAt,
                      codexWakeRevision,
                    }),
                  ]
                : [],
          });
          return prior == null
            ? undefined
            : held.committed
              ? delay
              : { ...delay, availableAt: now };
        } else if (admission.kind === "limit") {
          const settled = yield* settleRunBeforeStart({
            run: { ...run, codexUsageHold: null },
            rootNode,
            attempt,
            turnItems: projection.turnItems,
            signal: "plan-usage-exhausted",
            status: "failed",
            expectedCodexHoldToken: prior?.token ?? null,
            now,
            providerInstanceId: run.providerInstanceId,
            itemProviderThreadId: providerThread.id,
            item: {
              type: "error",
              title: "Usage limit reached",
              failure: makeProviderFailure({
                class: "usage_limit",
                message: "Usage limit reached.",
                ...(admission.resetAt === null ? {} : { resetAt: admission.resetAt }),
              }),
            },
          });
          if (settled === "stopped" && prior != null) {
            return {
              _tag: "CodexAdmissionDelay" as const,
              availableAt: now,
              codexWakeRevision: input.codexWakeRevision ?? 0,
            };
          }
          return;
        }
      } else if (projection.thread.planUsageOnly) {
        const reading = yield* threadUsage.check({
          modelSelection: run.modelSelection,
          accountChoice: projection.thread.accountChoice,
          planUsageOnly: true,
          nativeSession: providerThread.nativeThreadRef?.nativeId ?? undefined,
          worker: routerWorker,
          ...(routerCoordinator ? { coordinator: true } : {}),
        });
        if (reading.status === "limited") {
          if (turnEndCompaction) return yield* skipTurnEndCompaction();
          yield* settleRunBeforeStart({
            run,
            rootNode,
            attempt,
            turnItems: projection.turnItems,
            signal: "plan-usage-exhausted",
            status: "failed",
            now: yield* DateTime.now,
            providerInstanceId: run.providerInstanceId,
            itemProviderThreadId: providerThread.id,
            item: {
              type: "error",
              title: "Usage limit reached",
              failure: makeProviderFailure({
                class: "usage_limit",
                message: "Usage limit reached.",
                ...(reading.resetAt === null ? {} : { resetAt: reading.resetAt }),
              }),
            },
          });
          return;
        }
      }
      if (!(yield* isCurrentAttemptInStatus("starting"))) return;
      const existingSessionProjection = projection.providerSessions.find(
        (candidate) => candidate.id === providerSessionId,
      );
      // A run that ended without completing can leave its provider turn projected as
      // running when the agent ignored Stop or an interrupt timed out. Every attempt
      // of such a run owns a possible abandoned turn, including attempts a steering
      // restart superseded, and the session cannot be reused until those turns stop.
      const abandonedTurns = abandonedProviderTurns(projection, run, providerThread.id);
      const abandonedTurn = abandonedTurns.at(-1)?.turn;
      let providerTurns = projection.providerTurns;
      if (abandonedTurn !== undefined) {
        const liveSession = yield* providerSessions.get(providerSessionId);
        if (Option.isSome(liveSession)) {
          // The run already ended without stopping its provider — a failed start, an
          // ignored Stop, or an interrupt that never confirmed. Recover that exact
          // turn before reusing its native conversation.
          const recovered = yield* Effect.result(
            liveSession.value.interruptTurn({
              providerThread,
              providerTurnId: abandonedTurn.id,
              requestRuntimeRestart: true,
            }),
          );
          if (recovered._tag === "Failure") {
            if (input.willRetry === true) return yield* recovered.failure;
            yield* settleStartFailure({
              signal: "provider-turn-recovery-failure",
              title: "Provider turn recovery failed",
              error: recovered.failure,
            });
            return;
          }
        }
        const completedAt = yield* DateTime.now;
        const repairEvents = yield* Effect.forEach(abandonedTurns, ({ turn, run: abandonedRun }) =>
          Effect.gen(function* () {
            return {
              id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
              type: "provider-turn.updated" as const,
              threadId: projection.thread.id,
              runId: abandonedRun.id,
              nodeId: turn.nodeId,
              providerInstanceId: abandonedRun.providerInstanceId,
              occurredAt: completedAt,
              payload: { ...turn, status: "interrupted" as const, completedAt },
            };
          }),
        );
        const repaired = yield* eventSink.writeIfRunCurrent({
          threadId: projection.thread.id,
          runId: run.id,
          activeAttemptId: attempt.id,
          expectedStatus: "starting",
          events: repairEvents,
        });
        if (!repaired.committed) return;
        const repairedTurns = new Map(
          repairEvents.map((event) => [event.payload.id, event.payload]),
        );
        providerTurns = providerTurns.map((turn) => repairedTurns.get(turn.id) ?? turn);
      }
      if (admissionValid && !(yield* admissionValid)) return RETRY_ADMISSION;
      const sourceOrdinalWithinScope = yield* findBaselineSourceOrdinal(
        projection.runs,
        run,
        (messageId) =>
          projectionStore
            .getTurnItem({ threadId, itemId: idAllocator.derive.userTurnItem({ messageId }) })
            .pipe(Effect.orElseSucceed(() => null)),
        (checkpointId) =>
          projectionStore
            .getThreadRecords(threadId, ["checkpoints"], { checkpointIds: [checkpointId] })
            .pipe(Effect.orElseSucceed(() => ({ checkpoints: [] }))),
      );
      // A restarted run may already have edited the checkout. Even if its initial capture
      // timed out, keep the previous checkpoint as the fallback instead of snapshotting those edits.
      const baseline =
        run.startedAt !== null
          ? Effect.void
          : yield* runExecution.forkBaseline({
              appThread: projection.thread,
              run,
              checkpointScope,
              sourceOrdinalWithinScope,
            });
      const brokenNativeThread = providerThread.status === "error";
      const initialNativeThreadId = brokenNativeThread
        ? undefined
        : providerThread.nativeThreadRef?.nativeId;
      const fullTurnRecords = yield* Effect.cached(
        projection.omittedCompletedRuns
          ? projectionStore.getThreadRecords(threadId, ["runs", "attempts", "providerTurns"])
          : Effect.succeed({
              runs: projection.runs,
              attempts: projection.attempts,
              providerTurns: projection.providerTurns,
            }),
      );
      const deliveredHere = (turn: OrchestrationV2ThreadProjection["providerTurns"][number]) =>
        turn.providerThreadId === providerThread.id && isDeliveredProviderTurn(turn);
      const hasDeliveredTurn = projection.providerTurns.some(deliveredHere);
      const importedProviderThreadId =
        initialNativeThreadId == null
          ? undefined
          : idAllocator.derive.providerThread({
              driver: providerThread.driver,
              providerInstanceId: providerThread.providerInstanceId,
              nativeThreadId: initialNativeThreadId,
            });
      // An imported session whose history was never copied and that ran no turn here: T3 holds
      // nothing to carry into a fresh session, so a reply there would start an unrelated conversation.
      const requireExistingSession =
        importedProviderThreadId !== undefined &&
        providerThread.forkedFrom === null &&
        (providerThread.id === importedProviderThreadId ||
          providerThread.id ===
            IdAllocator.deriveReimportedProviderThread(
              importedProviderThreadId,
              projection.thread.id,
            )) &&
        projection.thread.historyOrigin !== "v1_import" &&
        !hasDeliveredTurn &&
        // The start window holds only some completed runs, so it can leave out an older delivered turn.
        !(yield* fullTurnRecords).providerTurns.some(deliveredHere);
      // Opened without the broken native id, a session that was not live starts fresh.
      const opensFreshSession =
        brokenNativeThread &&
        providerThread.nativeThreadRef !== null &&
        !(yield* providerSessions.isLive(providerSessionId));
      const startupScope = yield* Effect.scope;
      const openSession = () =>
        providerSessions.open({
          threadId: projection.thread.id,
          initialTurnAllowsPromptSuggestions: canSuggestPrompt({
            appThread: projection.thread,
            message,
            resume: manualResume,
            restartContinuationOfRunId: run.restartContinuationOfRunId,
          }),
          providerSessionId,
          modelSelection: run.modelSelection,
          runtimePolicy: resolvedRuntimePolicy,
          startupScope,
          expectedDriver: providerThread.nativeThreadRef?.driver ?? providerThread.driver,
          ...(existingSessionProjection === undefined
            ? {}
            : { resumeFromSession: existingSessionProjection }),
          ...(initialNativeThreadId == null ? {} : { initialNativeThreadId }),
          ...(requireExistingSession ? { requireExistingSession } : {}),
          ...(providerThread.nativeMetadata?.itemIdentityVersion === undefined
            ? {}
            : {
                initialProviderItemIdentityVersion:
                  providerThread.nativeMetadata.itemIdentityVersion,
              }),
        });
      const sessionResult = yield* Effect.result(openSession());
      if (sessionResult._tag === "Failure") {
        const failure = sessionResult.failure;
        const requiresSignIn =
          "cause" in failure &&
          isProviderAdapterOpenSessionError(failure.cause) &&
          failure.cause.requiresSignIn === true;
        const workspaceMissing = failure._tag === "ProviderWorkspaceMissingError";
        if (input.willRetry === true && !requiresSignIn && !workspaceMissing) return yield* failure;
        yield* settleStartFailure({
          signal: "provider-session-open-failure",
          title: "Provider session failed to open",
          error: failure,
          ...(workspaceMissing
            ? { code: WORKSPACE_MISSING_ERROR_CODE, message: failure.message }
            : {}),
        });
        return;
      }
      let session = sessionResult.success;
      if (!(yield* isCurrentAttemptInStatus("starting"))) return;
      if (admittedCodexRoute !== undefined) {
        const admitted = admittedCodexRoute;
        // The session reports what its own runtime will use; a cached runtime may predate a
        // reconfiguration, and plan-only funding is applied per thread from the admitted config.
        const readRoute = (runtime: typeof session) =>
          runtime.codexRoute?.({ cwd: resolvedRuntimePolicy.cwd }) ?? Effect.undefined;
        const matches = (reported: Effect.Success<ReturnType<typeof readRoute>>) =>
          reported?.route === admitted;
        let reported = yield* readRoute(session);
        // An unreadable route is not a mismatch; reread once so a busy shared runtime, which
        // cannot be retired and reopened, doesn't fail the start over one transient read.
        if (reported === undefined) reported = yield* readRoute(session);
        if (!matches(reported)) {
          const stale = session;
          // Refreshing the idle timer replaces the entry and makes releaseUnlessBusy retry its own check.
          const liveRuntime = providerSessions
            .get(providerSessionId, { touchActivity: false })
            .pipe(Effect.orElseSucceed(() => Option.none()));
          yield* providerSessions
            .releaseUnlessBusy({
              providerSessionId,
              ownProviderThreadIds: [providerThread.id],
              throughRunOrdinal: run.ordinal,
              reason: "runtime_error",
              detail: CODEX_RECONFIGURED_DETAIL,
              // Decided with the removal: keep a runtime another start already replaced, or one
              // whose other threads still run turns or background work. Starts and holds that
              // sent nothing yet open the fresh runtime on their own.
              keepIf: Effect.gen(function* () {
                const live = yield* liveRuntime;
                if (Option.isNone(live) || live.value !== stale) return true;
                const others = yield* providerSessions.otherWorkingThreads({
                  providerSessionId,
                  threadId: projection.thread.id,
                  excludeStarting: true,
                });
                return others.length > 0;
              }),
            })
            .pipe(Effect.ignore);
          // Released here or already gone or replaced: either way the next open is fresh.
          const live = yield* liveRuntime;
          const reopened =
            Option.isNone(live) || live.value !== stale
              ? yield* Effect.result(openSession())
              : undefined;
          if (reopened?._tag === "Success") session = reopened.success;
          if (!(yield* isCurrentAttemptInStatus("starting"))) return;
          if (reopened?._tag !== "Success" || !matches(yield* readRoute(session))) {
            const error = new ProviderAdapter.ProviderAdapterProtocolError({
              driver: session.driver,
              detail: CODEX_RECONFIGURED_DETAIL,
            });
            if (input.willRetry === true) return yield* error;
            yield* settleStartFailure({
              signal: "codex-route-mismatch",
              title: "Codex was reconfigured during start",
              error,
              message:
                "Codex settings changed while this turn was starting. Retry to start it with the current settings.",
            });
            return;
          }
        }
      }
      // A compaction carries no inline history, so with a full summary still pending the native
      // session holds none of the conversation: compacting it would summarize nothing.
      if (
        session.injectHistory === undefined &&
        providerMessage.attachments.length === 0 &&
        providerMessage.text.trim().toLowerCase() === "/compact" &&
        (handoffs.some(
          (handoff) =>
            handoff.strategy === "full_thread_summary" &&
            (providerThread.nativeThreadRef === null ||
              handoff.delivery?.nativeThreadId !== providerThread.nativeThreadRef.nativeId ||
              handoff.delivery.status === "pending"),
        ) ||
          (providerThread.nativeThreadRef === null &&
            !session.providerSession.capabilities.checkpointing.providerCanRollbackConversation &&
            nativeSessionMissesKeptTurns(projection, providerThread, run, {
              allowPendingFreshSession: true,
            })))
      ) {
        const now = yield* DateTime.now;
        yield* writeBeforeStart({
          run,
          rootNode,
          attempt,
          turnItems: projection.turnItems,
          signal: "empty-compaction",
          status: "failed",
          now,
          startedAt: now,
          providerInstanceId: run.providerInstanceId,
          itemProviderThreadId: providerThread.id,
          item: {
            type: "compaction",
            title: "Nothing to compact yet",
            driver: session.driver,
            summary:
              "This thread's earlier conversation reaches the agent with your next message. Send a message before compacting.",
          },
          providerThreadUpdate: {
            ...providerThread,
            status:
              providerThread.status === "error"
                ? "error"
                : providerThread.nativeThreadRef === null
                  ? "not_loaded"
                  : "idle",
            updatedAt: now,
          },
        });
        return;
      }
      const cutTurn = unsettledStoppedProviderTurn(
        { runs: projection.runs, providerTurns },
        run,
        providerThread,
      );
      // A cut turn the provider did not keep may itself have carried an earlier stopped request,
      // which is lost with it, so keep asking back to a turn the provider kept.
      const droppedCutTurns: Array<NonNullable<typeof cutTurn>> = [];
      for (
        let candidate = cutTurn;
        candidate !== undefined &&
        session.nativeTurnKept !== undefined &&
        !(yield* (
          session
            .nativeTurnKept({ providerThread, nativeTurnId: candidate.nativeTurnId })
            // As when the turn ends: an unknown answer resends the request rather than losing it.
            .pipe(Effect.orElseSucceed(() => false))
        ));
        candidate = unsettledStoppedProviderTurn(
          { runs: projection.runs, providerTurns },
          candidate.run,
          providerThread,
        )
      ) {
        droppedCutTurns.push(candidate);
      }
      const earliestCutTurn = droppedCutTurns.at(-1);
      if (earliestCutTurn !== undefined) {
        // Settle them as a Stop would: mark each request dropped and take back their inline
        // context, so this turn resends all of it. Starting again reads the settled state.
        const occurredAt = yield* DateTime.now;
        const allocateEventId = () =>
          idAllocator.allocate.event({ threadId: projection.thread.id });
        // Its attempt starts before it delivers anything, so later inline deliveries are its own,
        // including handoffs carried from an earlier run that they still target.
        const cutStartedAt =
          projection.attempts.find(
            (candidate) => candidate.id === earliestCutTurn.run.activeAttemptId,
          )?.startedAt ?? earliestCutTurn.run.startedAt;
        const settled = yield* eventSink.writeIfRunCurrent({
          threadId: projection.thread.id,
          runId: run.id,
          activeAttemptId: attempt.id,
          expectedStatus: "starting",
          events: [
            ...(yield* Effect.forEach(droppedCutTurns, (dropped) =>
              Effect.map(allocateEventId(), (id) => ({
                id,
                type: "provider-turn.updated" as const,
                threadId: projection.thread.id,
                runId: dropped.run.id,
                nodeId: dropped.turn.nodeId,
                providerInstanceId: dropped.run.providerInstanceId,
                occurredAt,
                payload: { ...dropped.turn, promptDropped: true as const },
              })),
            )),
            ...(yield* Effect.forEach(
              projection.contextHandoffs.filter(
                (handoff) =>
                  handoff.delivery?.status === "inline" &&
                  handoff.delivery.nativeThreadId === providerThread.nativeThreadRef?.nativeId &&
                  (droppedCutTurns.some((dropped) => handoff.targetRunId === dropped.run.id) ||
                    (cutStartedAt !== null &&
                      DateTime.isGreaterThanOrEqualTo(handoff.updatedAt, cutStartedAt))),
              ),
              ({ delivery: _delivery, ...handoff }) => {
                const owner =
                  droppedCutTurns.find((dropped) => handoff.targetRunId === dropped.run.id) ??
                  earliestCutTurn;
                return Effect.map(allocateEventId(), (id) => ({
                  id,
                  type: "context-handoff.updated" as const,
                  threadId: projection.thread.id,
                  runId: owner.run.id,
                  providerInstanceId: owner.run.providerInstanceId,
                  occurredAt,
                  payload: { ...handoff, updatedAt: occurredAt },
                }));
              },
            )),
          ],
        });
        if (!settled.committed) return;
        // The restarted start captures the same baseline; never let the two write at once.
        yield* baseline;
        return CUT_TURN_SETTLED;
      }
      const preparedCompaction =
        session.applyPreparedCompaction === undefined ||
        cutTurn !== undefined ||
        abandonedTurn !== undefined ||
        nativeForkTransfer !== undefined ||
        handoffs.length > 0 ||
        sideChatHandoff !== undefined ||
        manualResume ||
        run.freshContext === true ||
        run.restartContinuationOfRunId !== undefined ||
        attempt.reason === "steering_restart" ||
        providerThread.status === "error" ||
        projection.runs.some(
          (other) =>
            other.id !== run.id &&
            other.providerThreadId === providerThread.id &&
            isActiveRun(other),
        )
          ? undefined
          : yield* backgroundCompactions.ready(providerThread.id);
      if (preparedCompaction !== undefined) {
        const applied = yield* applyPreparedCompaction({
          compaction: preparedCompaction,
          applyPreparedCompaction: session.applyPreparedCompaction!,
          discard: session.discardPreparedCompaction,
          sessionThreshold: yield* (
            session.compactionThreshold?.(preparedCompaction.sourceNativeThreadId) ??
            Effect.undefined
          ),
          message: isCompactionCommandMessage(providerMessage)
            ? "compaction"
            : isSlashCommandMessage(providerMessage)
              ? "other_slash"
              : "normal",
          run,
          rootNode,
          attempt,
          providerThread,
          projection: { ...projection, ...(yield* fullTurnRecords) },
          driver: session.driver,
        });
        if (applied === "settled" || applied === "stopped") return;
        if (applied === "switched") {
          yield* baseline;
          return CUT_TURN_SETTLED;
        }
      }
      const loadFromProvider = Effect.fn("ProviderTurnStartService.loadFromProvider")(function* (
        load: Effect.Effect<OrchestrationV2ProviderThread, ProviderAdapter.ProviderAdapterError>,
      ) {
        const loaded = yield* Effect.result(load);
        if (loaded._tag === "Success") return loaded.success;
        if (input.willRetry === true && !outcomeUnknown(loaded.failure)) {
          return yield* loaded.failure;
        }
        yield* settleStartFailure({
          signal: "provider-thread-load-failure",
          title: "Provider turn failed to start",
          error: loaded.failure,
        });
        return undefined;
      });
      let effectiveHandoffs = handoffs;
      const restoredInboxRunIds: RunId[] = [];
      let resumeFellBack = false;
      const slashCommand = isSlashCommandMessage(providerMessage);
      const goalDriver =
        session.driver === "codex" ||
        session.driver === "claudeAgent" ||
        session.providerSession.capabilities.turns.supportsNativeGoals === true;
      const goalCommand =
        attempt.recovery === undefined && goalDriver && parseGoalCommand(providerMessage) !== null;
      const followUp = resumeSource ?? run;
      const opensThread =
        followUp.ordinal === 1 &&
        !projection.attempts.some(
          (candidate) => candidate.runId === followUp.id && candidate.reason === "steering_restart",
        );
      // Batch members and passive FYIs may lack individually retrievable turn items.
      const ownText = batchText !== undefined || attempt.recovery !== undefined;
      const historyReference = ownText
        ? undefined
        : messageReference(providerMessage, session, opensThread);
      // Keep the item ID in the handoff so the next turn knows the retry delivered it.
      const historyWithPromptReference = (
        items: ReadonlyArray<ProjectionStore.ProviderSwitchHistoryItem>,
      ) =>
        historyReference === undefined
          ? items
          : items.map((item) =>
              "type" in item &&
              item.type === "user_message" &&
              item.messageId === providerMessage.id
                ? { ...item, text: historyReference }
                : item,
            );
      const restartPrompt = yield* restartSteerPrompt({
        attempt,
        attempts: projection.attempts,
        providerMessage,
        opensThread,
        ownText,
        manualResume,
        session,
      }).pipe(Effect.provideService(ProjectionStore.ProjectionStoreV2, projectionStore));
      // Fork: a batched or recovery turn sends its own text, so it carries no restart steers.
      const { attachedTexts, carriedSteerMessageIds } = restartPrompt;
      const promptText =
        attempt.recovery === "drop_thinking"
          ? "Continue from where you stopped."
          : batchText !== undefined
            ? projectComposerContextForProvider({
                text: batchText,
                records: providerMessage.context?.records ?? [],
              })
            : restartPrompt.promptText;
      const promptAttachments =
        attempt.recovery === undefined
          ? ownText
            ? providerMessage.attachments
            : restartPrompt.promptAttachments
          : [];
      // Part of the user text, so every way a turn starts carries it, after the user's own words.
      const userText =
        run.outputSchema === undefined || goalCommand || isProviderCommand(providerMessage)
          ? promptText
          : `${promptText}\n\n${outputInstructions(run.outputSchema)}`;
      // A scheduled side session can leave the last visible answer outside the conversation we resume.
      // An undelivered send stays in the retry handoff until a prompt reaches the provider.
      const earlierRuns = projection.runs.filter((source) => source.ordinal < followUp.ordinal);
      let firstSend = followUp;
      let previous = earlierRuns.pop();
      while (
        previous !== undefined &&
        previous.ordinal === firstSend.ordinal - 1 &&
        previous.status === "failed" &&
        !previous.freshContext &&
        previous.providerThreadId === providerThread.id &&
        !deliveredRunIds().has(previous.id)
      ) {
        firstSend = previous;
        previous = earlierRuns.pop();
      }
      const eligibleReply = (reply: typeof message) =>
        reply.createdBy === "user" &&
        reply.scheduledTaskId === undefined &&
        reply.notification === undefined &&
        !reply.context?.records.some((record) => record.kind === "response") &&
        !isSlashCommandMessage(reply);
      let scheduledContext = "";
      // An answered question continued a scheduled session, whose reply the conversation never saw.
      const continuedScheduledSession = (continued: typeof run) => {
        const session = projection.providerThreads.find(
          (candidate) => candidate.id === continued.providerThreadId,
        );
        const first = projection.runs.find(
          (candidate) => candidate.ordinal === session?.firstRunOrdinal,
        );
        return first !== undefined && isScheduledFreshRun(first, projection.turnItems);
      };
      let previousIsScheduled = false;
      if (
        previous !== undefined &&
        previous.ordinal === firstSend.ordinal - 1 &&
        previous.status === "completed" &&
        previous.providerThreadId !== providerThread.id &&
        // An answer continuing the session that asked replies to its question, not to this report.
        providerMessage.askingProviderThreadId !== providerThread.id &&
        previous.completedAt !== null &&
        DateTime.isGreaterThanOrEqualTo(firstSend.requestedAt, previous.completedAt) &&
        !run.freshContext &&
        !followUp.freshContext &&
        (!manualResume ||
          (unsentResumeMessage !== undefined && !deliveredRunIds().has(followUp.id))) &&
        attempt.reason !== "steering_restart" &&
        eligibleReply(providerMessage) &&
        (previous.freshContext === true ||
          (previousIsScheduled = continuedScheduledSession(previous)))
      ) {
        // Let read failures stop the turn. Sending a bare confirmation could approve an older offer.
        const { turnItems } = yield* projectionStore.getThreadRecords(threadId, ["turnItems"], {
          turnItemRunIds: [previous.id],
          turnItemTypes: ["user_message", "assistant_message", "user_input_request"],
        });
        const original =
          firstSend === followUp
            ? providerMessage
            : yield* projectionStore.getRunMessage(threadId, firstSend.id);
        if (
          original &&
          eligibleReply(original) &&
          (previousIsScheduled || isScheduledFreshRun(previous, turnItems))
        ) {
          const answer = turnItems.findLast(
            (item) =>
              item.type === "assistant_message" &&
              item.providerThreadId === previous.providerThreadId,
          );
          // Fork: beside another run's report, the answer to a question could pass for its approval.
          const repliesToReport =
            !providerMessage.id.startsWith("async-answer:") ||
            turnItems.some(
              (item) =>
                item.type === "user_input_request" &&
                providerMessage.id === `async-answer:${item.requestId}`,
            );
          // Fork: a person can chat in a session a schedule started. When that chat moves, its
          // handoff has the response already, and calling it a scheduled run would be wrong.
          // A merge back numbers the fork's runs, so the run number alone proves nothing.
          const previousThreadId = previous.providerThreadId;
          const isHandedOver =
            previousIsScheduled &&
            previousThreadId !== null &&
            handoffs.some(
              (handoff) =>
                handoff.fromProviderThreadIds.includes(previousThreadId) &&
                handoff.coveredRunOrdinals.from <= previous.ordinal &&
                handoff.coveredRunOrdinals.to >= previous.ordinal,
            );
          if (
            repliesToReport &&
            !isHandedOver &&
            answer?.type === "assistant_message" &&
            answer.status === "completed" &&
            !answer.streaming &&
            answer.phase !== "commentary" &&
            answer.phase !== "partial_answer"
          ) {
            scheduledContext = scheduledResponseContext(answer.text);
          }
        }
      }
      // The provider turn marks cancellation work delivered; restart continuations use their own text or resume natively.
      const noteContinuation = isRestartNoteContinuation(
        run,
        projection.runs,
        projection.providerTurns,
        projection.attempts,
      );
      let compactionMessageIdSet: ReadonlySet<string> | undefined;
      const compactionMessageIds = () =>
        (compactionMessageIdSet ??= new Set(
          projection.messages.filter(isSlashCommandMessage).map((candidate) => candidate.id),
        ));
      const restartCancelledWork = pendingRestartCancelledBackgroundWork({
        runs: projection.runs,
        providerTurns: projection.providerTurns,
        compactionMessageIds,
        run,
        attempts: projection.attempts,
      });
      // The turn start context omits settled tasks, so read them only after a Stop disposed some.
      // A failed read fails the start: a turn that ran without the note would count as telling it.
      const stoppedRunIds = stoppedRunIdsOnProviderThread(projection.runs, run.providerThreadId);
      const interruptedTasks =
        stoppedRunIds.length === 0 || compactionMessageIds().has(run.userMessageId)
          ? []
          : (yield* projectionStore.getThreadRecords(projection.thread.id, ["subagents"], {
              subagentRunIds: stoppedRunIds,
              subagentStatuses: ["interrupted"],
            })).subagents;
      const pendingTasks = (
        records: Pick<OrchestrationV2ThreadProjection, "runs" | "attempts" | "providerTurns">,
      ) =>
        pendingStoppedDelegatedTasks({
          ...records,
          providerThreadId: run.providerThreadId,
          compactionMessageIds: compactionMessageIds(),
          subagents: interruptedTasks,
        });
      // A held queue can complete last even though an earlier completion was requested later.
      const candidates = interruptedTasks.length === 0 ? [] : pendingTasks(projection);
      const stoppedTasks =
        candidates.length > 0 && projection.omittedCompletedRuns
          ? pendingTasks(yield* fullTurnRecords)
          : candidates;
      const stoppedPullRequestWatches = compactionMessageIds().has(run.userMessageId)
        ? []
        : pendingStoppedPullRequestWatches({
            providerThreadId: run.providerThreadId,
            runs: projection.runs,
            providerTurns: projection.providerTurns,
            attempts: projection.attempts,
            pullRequests: projection.thread.pullRequests,
            compactionMessageIds: compactionMessageIds(),
          });
      const turnContext = [
        !compactionMessageIds().has(run.userMessageId) &&
        previousTurnInterruptedOnFailure({ run, runs: projection.runs, providerTurns })
          ? SERVER_FAILURE_INTERRUPT_NOTE
          : "",
        restartCancelledWork.length === 0
          ? ""
          : restartCancelledBackgroundWorkNote(restartCancelledWork),
        stoppedTasks.length === 0 ? "" : stoppedDelegatedTasksNote(stoppedTasks),
        stoppedPullRequestWatches.length === 0
          ? ""
          : stoppedPullRequestWatchesNote(stoppedPullRequestWatches),
        projection.earlierChatInAnotherSession &&
        eligibleReply(providerMessage) &&
        !providerMessage.id.startsWith("async-answer:") &&
        !manualResume &&
        handoffs.length === 0 &&
        continuedScheduledSession(run)
          ? "Earlier messages from the user are in another session of this thread. Read them with t3_thread_read."
          : "",
        scheduledContext,
      ]
        .filter((part) => part !== "")
        .join("\n\n");
      const tokenCap = yield* handoffTokenCapConfig.pipe(
        Effect.orElseSucceed(() => DEFAULT_HANDOFF_TOKEN_CAP),
      );
      const handoffContextForThread = (loadedProviderThread: OrchestrationV2ProviderThread) => {
        const measuredContext = latestNativeContextUsage(projection, providerThread);
        const previousSelection =
          measuredContext?.modelSelection ??
          projection.runs.findLast(
            (source) =>
              source.ordinal < run.ordinal &&
              source.startedAt !== null &&
              source.providerThreadId === providerThread.id,
          )?.modelSelection;
        const sameSelection =
          previousSelection === undefined ||
          modelSelectionsEqual(previousSelection, run.modelSelection);
        const sameNativeThread =
          loadedProviderThread.nativeThreadRef?.nativeId ===
          providerThread.nativeThreadRef?.nativeId;
        const threadUsage = loadedProviderThread.contextUsage ?? providerThread.contextUsage;
        const previousUsage = measuredContext
          ? { ...threadUsage, ...measuredContext.usage }
          : threadUsage;
        const reuseTelemetry =
          sameSelection ||
          (previousSelection !== undefined &&
            session.canReuseContextUsage?.(previousSelection, run.modelSelection) === true);
        const knownModelWindow = session.getModelContextWindow?.(
          run.modelSelection,
          resolvedRuntimePolicy.cwd,
        );
        const handoffUsage = contextUsageForHandoff({
          sameNativeThread,
          sameSelection,
          reuseTelemetry,
          previousUsage,
          knownModelWindow,
        });
        const settledHandoffs = projection.contextHandoffs.filter(
          (handoff) =>
            handoff.toProviderThreadId === providerThread.id &&
            handoff.delivery?.nativeThreadId === loadedProviderThread.nativeThreadRef?.nativeId &&
            handoff.delivery?.status !== "pending",
        );
        const deliveredItemIds = new Set(
          settledHandoffs.flatMap((handoff) => handoff.delivery?.itemIds ?? []),
        );
        const coveredItemIds = new Set([
          ...deliveredItemIds,
          ...settledHandoffs.flatMap((handoff) => [
            ...(handoff.history?.omittedItemIds ?? []),
            ...(handoff.delivery?.omittedItemIds ?? []),
          ]),
        ]);
        const coveredRuns = settledHandoffs.flatMap(
          (handoff) => handoff.history?.omittedRuns ?? [],
        );
        const isCovered = (item: Pick<OrchestrationV2TurnItem, "id" | "runId" | "ordinal">) =>
          coveredItemIds.has(item.id) ||
          coveredRuns.some((run) => run.runId === item.runId && item.ordinal <= run.throughOrdinal);
        const droppedAttemptIds = new Set(
          projection.providerTurns
            .filter((turn) => !isDeliveredProviderTurn(turn))
            .map((turn) => turn.runAttemptId),
        );
        const acceptedAttempts = projection.attempts.filter(
          (source) =>
            source.providerThreadId === providerThread.id && deliveredAttemptIds.has(source.id),
        );
        // Without telemetry a handoff's budget includes every accepted native input.
        const nativeContextEstimate = Effect.gen(function* () {
          if (!sameNativeThread) return 0;
          const records = yield* fullTurnRecords;
          const delivered = new Set(
            records.providerTurns.filter(isDeliveredProviderTurn).map((turn) => turn.runAttemptId),
          );
          const accepted = records.attempts.filter(
            (source) => source.providerThreadId === providerThread.id && delivered.has(source.id),
          );
          const nativeInputRunIds = new Set(
            accepted
              .filter(
                (source) =>
                  source.nativeThreadId !== undefined &&
                  source.nativeThreadId === loadedProviderThread.nativeThreadRef?.nativeId,
              )
              .map((source) => source.runId),
          );
          const legacyInputRunIds = new Set(
            accepted
              .filter((source) => source.nativeThreadId === undefined)
              .map((source) => source.runId),
          );
          const legacyRecoveredRunIds = new Set(
            records.runs
              .filter(
                (source) =>
                  source.providerThreadId === providerThread.id &&
                  settledHandoffs.some(
                    (handoff) =>
                      handoff.strategy === "full_thread_summary" &&
                      handoff.fromProviderThreadIds.includes(providerThread.id) &&
                      source.ordinal >= handoff.coveredRunOrdinals.from &&
                      source.ordinal <= handoff.coveredRunOrdinals.to,
                  ),
              )
              .map((source) => source.id),
          );
          const rolledBackRunIds = new Set(
            records.runs
              .filter((source) => source.status === "rolled_back")
              .map((source) => source.id),
          );
          return yield* projectionStore.sumTurnStartHistory(
            input.threadId,
            (item) => {
              const acceptedNatively =
                item.providerThreadId === providerThread.id &&
                item.runId !== null &&
                (nativeInputRunIds.has(item.runId) ||
                  (legacyInputRunIds.has(item.runId) &&
                    !isCovered(item) &&
                    !legacyRecoveredRunIds.has(item.runId) &&
                    !rolledBackRunIds.has(item.runId)));
              if (item.runId === run.id || (!acceptedNatively && !deliveredItemIds.has(item.id)))
                return 0;
              const historical = historicalMessage(item);
              const nativeAttachments =
                item.type === "user_message" && acceptedNatively
                  ? attachmentTokenAllowance(item.attachments)
                  : 0;
              return (
                (historical === null ? 0 : estimateTextTokens(historical.text)) + nativeAttachments
              );
            },
            handoffWindow({ providerThread: budgetProviderThread, modelContextWindow }),
          );
        });
        const modelContextWindow =
          knownModelWindow ??
          (handoffUsage !== null || reuseTelemetry ? previousUsage?.maxTokens : undefined);
        const budgetProviderThread = {
          ...loadedProviderThread,
          contextUsage: handoffUsage,
        };
        const missedRuns = projection.runs.filter(
          (source) =>
            source.ordinal < run.ordinal &&
            source.providerThreadId === providerThread.id &&
            (source.status === "failed" ||
              source.status === "interrupted" ||
              (source.status === "cancelled" && droppedAttemptIds.has(source.activeAttemptId))) &&
            !deliveredAttemptIds.has(source.activeAttemptId),
        );
        const missedRunIds = new Set(missedRuns.map((source) => source.id));
        const budgetFor = Effect.fn("ProviderTurnStartService.handoffBudget")(function* (
          retryAttachments?: ReadonlyArray<ChatAttachment>,
        ) {
          const attachments = promptAttachments;
          const parts = [turnContext, userText, ...attachedTexts.map(({ text }) => text)];
          const request = {
            tokenCap,
            modelContextWindow,
            userText: parts.filter(Boolean).join("\n\n"),
            attachments:
              retryAttachments === undefined
                ? attachments
                : [
                    ...attachments,
                    ...retryAttachments.filter(
                      (missed) => !attachments.some((current) => current.id === missed.id),
                    ),
                  ],
            providerThread: budgetProviderThread,
            nativeContextEstimate:
              budgetProviderThread.contextUsage?.usedTokens === undefined
                ? yield* nativeContextEstimate
                : 0,
            ...(retryAttachments === undefined
              ? {}
              : { retryPromptReserve: CLAUDE_AUTO_COMPACT_RESERVE_TOKENS }),
          };
          if (restoredInboxRunIds.length > 0) {
            const restoredText = yield* restoredInboxText(
              projectionStore,
              run.threadId,
              restoredInboxRunIds,
              batchLeadPrefix(restartPrompt.firstPart),
            );
            const withInbox = handoffBudgets({
              ...request,
              userText: [...parts, ...restoredText].filter(Boolean).join("\n\n"),
            });
            // Leave the batch queued if it would crowd history out of the replacement.
            if (withInbox.history === handoffByteCap(tokenCap)) return withInbox;
            restoredInboxRunIds.length = 0;
          }
          return handoffBudgets(request);
        });
        return {
          sameNativeThread,
          handoffUsage,
          deliveredItemIds,
          isCovered,
          acceptedAttempts,
          missedRuns,
          missedRunIds,
          budget: budgetFor(),
          budgetFor,
        };
      };
      const prepareRetryHandoff = Effect.fn("ProviderTurnStartService.prepareRetryHandoff")(
        function* (context: ReturnType<typeof handoffContextForThread>) {
          const { missedRunIds, isCovered, missedRuns, acceptedAttempts } = context;
          const missedHistory =
            missedRunIds.size === 0
              ? []
              : (yield* projectionStore.getProviderSwitchHistory(input.threadId, [
                  ...missedRunIds,
                ])).flatMap((item) => ("skipped" in item ? [] : [item]));
          const missedItems = missedHistory.filter(
            (item) => !isCovered(item) && ("unread" in item || historicalMessage(item) !== null),
          );
          // The resume fallback summary already covers every earlier run in order. A
          // retry copy after it would rank older missed requests as the newest history.
          // A reused rewound handoff ends at the failed predecessor, so later runs still need it.
          const handoffs =
            missedItems.length === 0 || (resumeFellBack && rewoundHandoff === undefined)
              ? []
              : [
                  yield* contextHandoffService.prepareProviderHandoff({
                    threadId: projection.thread.id,
                    targetRunId: run.id,
                    transferId: null,
                    fromProviderThreadIds: [providerThread.id],
                    toProviderThreadId: providerThread.id,
                    fromProviderInstanceId: run.providerInstanceId,
                    toProviderInstanceId: run.providerInstanceId,
                    coveredRunOrdinals: {
                      from: missedRuns[0]!.ordinal,
                      to: missedRuns.at(-1)!.ordinal,
                    },
                    strategy: "delta_since_target_last_seen",
                    items: historyWithPromptReference(missedItems),
                    runs: projection.runs,
                    createdAt: yield* DateTime.now,
                  }),
                ];
          // History delivery (inline or injected) is text only, so missed images ride on prompts
          // until a later run's is accepted. Slash command starts carry none. A missed run's
          // own accepted attempt predates its unsent steering input, so it does not count.
          const runsById = new Map(projection.runs.map((source) => [source.id, source]));
          const messagesById = new Map(projection.messages.map((message) => [message.id, message]));
          let lastPromptOrdinal = 0;
          for (const attempt of acceptedAttempts) {
            if (missedRunIds.has(attempt.runId)) continue;
            const source = runsById.get(attempt.runId);
            if (source === undefined) continue;
            const message = messagesById.get(source.userMessageId);
            if (message !== undefined && isSlashCommandMessage(message)) continue;
            lastPromptOrdinal = Math.max(lastPromptOrdinal, source.ordinal);
          }
          const attachments = missedHistory.flatMap((item) =>
            "type" in item &&
            item.type === "user_message" &&
            item.runId !== null &&
            (runsById.get(item.runId)?.ordinal ?? 0) > lastPromptOrdinal
              ? item.attachments
              : [],
          );
          return { handoffs, attachments };
        },
      );
      const handoffRuns = yield* Effect.cached(
        projection.omittedCompletedRuns
          ? projectionStore
              .getThreadRecords(threadId, ["runs"])
              .pipe(Effect.map((records) => records.runs))
          : Effect.succeed(projection.runs),
      );
      // History and the separately delivered parent digest share one destination. Recovery
      // can identify a scheduled session whose first run fell outside the start projection.
      let scheduledDestination =
        providerMessage.askingProviderThreadId === providerThread.id ||
        (activeSideChatHandoffs.length > 0 && continuedScheduledSession(run));
      const prepareRecoveryHandoff = Effect.fn("ProviderTurnStartService.prepareRecoveryHandoff")(
        function* () {
          const runs = yield* handoffRuns;
          const { turnItems: prompts } = yield* projectionStore.getThreadRecords(
            input.threadId,
            ["turnItems"],
            { turnItemTypes: ["user_message"] },
          );
          const boundary = contextBoundaryOrdinal({ runs, turnItems: prompts });
          const sideRuns = new Set(
            runs
              .filter((source) => isScheduledFreshRun(source, prompts))
              .map((source) => source.id),
          );
          scheduledDestination ||= runs.some(
            (source) =>
              source.ordinal === providerThread.firstRunOrdinal && sideRuns.has(source.id),
          );
          const includePrefix = !scheduledDestination && boundary === 0;
          const from = Math.max(
            1,
            boundary,
            scheduledDestination ? (providerThread.firstRunOrdinal ?? 1) : 1,
          );
          // One kept-run predicate feeds both the stored range and the item filter below, so
          // coverage cannot claim a run the filter excludes. Seeding at `from` preserves
          // `to >= from` when no kept run exists.
          const isIncludedRun = (source: OrchestrationV2Run) =>
            source.ordinal >= from &&
            (!scheduledDestination || source.providerThreadId === providerThread.id) &&
            source.ordinal < run.ordinal &&
            source.status !== "rolled_back";
          const includedRunIds = new Set<OrchestrationV2Run["id"]>();
          let to = from;
          for (const source of runs) {
            if (!isIncludedRun(source)) continue;
            includedRunIds.add(source.id);
            to = Math.max(to, source.ordinal);
          }
          const items = [
            ...(includePrefix
              ? yield* ContextHandoffService.readInheritedHandoffItems(
                  projectionStore,
                  projection.thread,
                )
              : []),
            ...historyWithPromptReference(
              (yield* projectionStore.getProviderSwitchHistory(
                input.threadId,
                [...includedRunIds, ...(includePrefix ? [null] : [])],
                scheduledDestination
                  ? undefined
                  : {
                      excludeSideSessions: prompts.flatMap((item) =>
                        item.runId && sideRuns.has(item.runId) && item.providerThreadId
                          ? [item.providerThreadId]
                          : [],
                      ),
                    },
              )).flatMap((item) => ("skipped" in item ? [] : [item])),
            ),
          ];
          // Rolling back every earlier run (editing the only message) leaves nothing to carry
          // over: the fresh session needs no summary, and an empty one shows as a handoff.
          if (items.length === 0) return undefined;
          const transferId = yield* idAllocator.allocate.contextTransfer({
            sourceThreadId: projection.thread.id,
            targetThreadId: projection.thread.id,
            type: "provider_resume_fallback",
          });
          const createdAt = yield* DateTime.now;
          const handoff = yield* contextHandoffService.prepareProviderHandoff({
            threadId: projection.thread.id,
            targetRunId: run.id,
            transferId,
            fromProviderThreadIds: [providerThread.id],
            toProviderThreadId: providerThread.id,
            fromProviderInstanceId: providerThread.providerInstanceId,
            toProviderInstanceId: run.providerInstanceId,
            coveredRunOrdinals: { from, to },
            strategy: "full_thread_summary",
            runs,
            items,
            createdAt,
          });
          return { handoff, transferId, createdAt };
        },
      );
      const recoveryHandoff = yield* Effect.cached(prepareRecoveryHandoff());
      const withRecoveryHandoff = (handoff: OrchestrationV2ContextHandoff | undefined) => {
        if (handoff === undefined || handoff === rewoundHandoff) return effectiveHandoffs;
        // Delivery ranks later handoffs as newer history. Pending handoffs from
        // earlier runs predate this summary; handoffs for this run (provider-switch
        // delta, merge-back) are newer and must stay last.
        return [
          ...effectiveHandoffs.filter((candidate) => candidate.targetRunId !== run.id),
          handoff,
          ...effectiveHandoffs.filter((candidate) => candidate.targetRunId === run.id),
        ];
      };
      let resumedRetryHandoff: Effect.Success<ReturnType<typeof prepareRetryHandoff>> | undefined;
      let resumedHandoffContext: ReturnType<typeof handoffContextForThread> | undefined;
      let portableForkFallback: OrchestrationV2ContextHandoff | undefined;
      let recoveryTurnItem: OrchestrationV2TurnItem | undefined;
      // The summary handoff, its transfer and the item showing it, for a turn moved to a fresh session.
      const recoveryRecords = Effect.fn("ProviderTurnStartService.recoveryRecords")(function* () {
        if (rewoundHandoff !== undefined)
          return { handoff: rewoundHandoff, turnItem: undefined, events: [] };
        const recovery = yield* recoveryHandoff;
        if (recovery === undefined) return { handoff: undefined, turnItem: undefined, events: [] };
        const { handoff, transferId, createdAt } = recovery;
        const previousRun = projection.runs.findLast(
          (candidate) =>
            candidate.providerThreadId === providerThread.id &&
            candidate.ordinal < run.ordinal &&
            candidate.startedAt !== null,
        );
        // Stable per run so a retried start reuses the reserved run-start position.
        const handoffTurnItemId = idAllocator.derive.runSignalTurnItem({
          runId,
          signal: "resume-fallback-handoff",
        });
        const handoffTurnItem: OrchestrationV2TurnItem = {
          id: handoffTurnItemId,
          threadId: projection.thread.id,
          runId,
          nodeId: rootNode.id,
          providerThreadId: providerThread.id,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          // The summary is delivered ahead of this run's own handoffs and message.
          ordinal: yield* turnItemPositions.allocate({
            threadId: projection.thread.id,
            turnItemId: handoffTurnItemId,
            runId,
            runOrdinal: run.ordinal,
            placement: "run_start",
          }),
          status: "completed",
          title: "Recovered context",
          startedAt: createdAt,
          completedAt: createdAt,
          updatedAt: createdAt,
          type: "handoff",
          contextHandoffId: handoff.id,
          fromProviderThreadIds: handoff.fromProviderThreadIds,
          toProviderThreadId: handoff.toProviderThreadId,
          fromProviderInstanceIds: [providerThread.providerInstanceId],
          toProviderInstanceId: run.providerInstanceId,
          fromModelSelections: previousRun === undefined ? [] : [previousRun.modelSelection],
          toModel: run.modelSelection.model,
          strategy: handoff.strategy,
          summary: handoff.summaryText,
        };
        const events: Array<OrchestrationV2DomainEvent> = [
          {
            id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
            type: "context-handoff.updated",
            threadId: projection.thread.id,
            runId: run.id,
            providerInstanceId: run.providerInstanceId,
            occurredAt: createdAt,
            payload: handoff,
          },
          {
            id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
            type: "context-transfer.updated",
            threadId: projection.thread.id,
            runId: run.id,
            providerInstanceId: run.providerInstanceId,
            occurredAt: createdAt,
            payload: {
              id: transferId,
              type: "provider_handoff",
              sourceThreadId: projection.thread.id,
              targetThreadId: projection.thread.id,
              sourcePoint: { threadId: projection.thread.id },
              basePoint: null,
              sourceProviderInstanceId: providerThread.providerInstanceId,
              targetProviderInstanceId: run.providerInstanceId,
              targetRunId: run.id,
              status: "resolved_portable",
              resolution: { strategy: "portable_context", contextHandoffId: handoff.id },
              createdBy: "system",
              error: null,
              createdAt,
              updatedAt: createdAt,
              consumedAt: null,
            },
          },
        ];
        // Fork: the summary leaves out the FYIs that the cut turn's session had received.
        if (run.restartContinuationOfRunId !== undefined) {
          for (const lead of yield* returnContinuedBatches(
            projectionStore,
            projection.thread.id,
            run.restartContinuationOfRunId,
            "fresh-session",
          )) {
            if (session.driver === "codex") {
              for (const member of lead.queuedBatchMembers ?? [])
                restoredInboxRunIds.push(member.runId);
            }
            events.push({
              id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
              type: "run.updated",
              threadId: projection.thread.id,
              runId: lead.id,
              providerInstanceId: lead.providerInstanceId,
              occurredAt: createdAt,
              payload: lead,
            });
          }
        }
        return { handoff, turnItem: handoffTurnItem, events };
      });
      // A fresh session would orphan background work still running on the native thread.
      const hasPendingWork = (thread: OrchestrationV2ProviderThread) =>
        session.hasPendingBackgroundWorkForThread?.(thread, { includeSubagents: true }) ??
        session.hasPendingBackgroundWork ??
        Effect.succeed(false);
      const loadProviderThread = Effect.gen(function* () {
        if (attempt.recovery === "drop_thinking") {
          resumedRetryHandoff = { handoffs: [], attachments: [] };
          return yield* loadFromProvider(
            session.resumeThread({
              providerThread,
              threadId: projection.thread.id,
              modelSelection: run.modelSelection,
              runtimePolicy: resolvedRuntimePolicy,
            }),
          );
        }
        if (nativeForkTransfer !== undefined) {
          const sourceRunId = nativeForkTransfer.sourcePoint.runId;
          const sourceProjection = yield* projectionStore.getThreadRecords(
            nativeForkTransfer.sourceThreadId,
            ["runs", "providerThreads", "attempts", "providerTurns"],
            sourceRunId === undefined
              ? { runIds: [], providerThreadIds: [], attemptIds: [], providerTurnIds: [] }
              : { forkSource: { point: { type: "run", runId: sourceRunId }, withLaterWork: true } },
          );
          const sourceRun = sourceProjection.runs.find((candidate) => candidate.id === sourceRunId);
          const sourceProviderThread = sourceProjection.providerThreads.find(
            (candidate) => candidate.id === sourceRun?.providerThreadId,
          );
          const sourceAttempt = sourceProjection.attempts.find(
            (candidate) => candidate.id === sourceRun?.activeAttemptId,
          );
          const sourceProviderTurn =
            latestProviderTurnForAttempt(sourceProjection.providerTurns, sourceAttempt?.id) ??
            sourceProjection.providerTurns.find(
              (candidate) => candidate.id === sourceAttempt?.providerTurnId,
            );
          if (sourceRun === undefined || sourceProviderThread === undefined) {
            return yield* new ProviderTurnStartError({
              runId,
              cause: `Native fork transfer ${nativeForkTransfer.id} has no source provider execution.`,
            });
          }
          // The source may have started a turn after dispatch planned this fork.
          const sourceBusy = sourceProjection.runs.some(
            (candidate) => candidate.ordinal > sourceRun.ordinal && isActiveRun(candidate),
          );
          let nativeForkFailure: string | undefined;
          // A subagent started as a fork asked for the parent's real conversation; a portable
          // summary in its place would be silent, so its start fails instead.
          const nativeOnly = projection.thread.lineage.relationshipToParent === "subagent";
          if (
            nativeOnly &&
            !nativeThreadRefsEqual(
              nativeForkTransfer.sourcePoint.providerThreadRef ?? null,
              sourceProviderThread.nativeThreadRef,
            )
          ) {
            yield* settleRunBeforeStart({
              run,
              rootNode,
              attempt,
              turnItems: projection.turnItems,
              signal: "native-fork-source-changed",
              status: "failed",
              now: yield* DateTime.now,
              providerInstanceId: run.providerInstanceId,
              itemProviderThreadId: providerThread.id,
              item: {
                type: "error",
                title: "Fork source changed",
                failure: makeProviderFailure({
                  message:
                    "The parent's native session changed after the fork was created. Start a new fork with a fresh request ID.",
                }),
              },
            });
            return undefined;
          }
          const canForkNatively =
            (sourceRun.status === "completed" || sourceRun.status === "waiting") &&
            (!sourceBusy ||
              canForkBusySourceNatively(
                session.providerSession.capabilities,
                sourceProviderTurn?.nativeTurnRef != null,
              ));
          if (!canForkNatively && nativeOnly) {
            return yield* new ProviderTurnStartError({
              runId,
              cause: `The parent thread's conversation could not be forked natively (its turn is ${sourceRun.status}${sourceBusy ? " and it is busy" : ""}). Start the task fresh instead.`,
            });
          }
          if (canForkNatively) {
            const sourceMessage = (yield* projectionStore.getThreadRecords(
              nativeForkTransfer.sourceThreadId,
              ["messages"],
              { messageIds: [sourceRun.userMessageId] },
            )).messages.find((message) => message.id === sourceRun.userMessageId);
            const forked = yield* Effect.result(
              session.forkThread({
                agentInitiated: projection.thread.createdBy === "agent",
                sourceProviderThread,
                sourceRunHasAssistantMessage: projectionStore
                  .getThreadRecords(nativeForkTransfer.sourceThreadId, ["messages"], {
                    messageRunIds: [sourceRun.id],
                    messageRoles: ["assistant"],
                    recentMessageLimit: 1,
                  })
                  .pipe(
                    Effect.map(({ messages }) => messages.length > 0),
                    Effect.orElseSucceed(() => true),
                  ),
                sourceProviderTurns: sourceProjection.providerTurns,
                targetThreadId: projection.thread.id,
                modelSelection: run.modelSelection,
                runtimePolicy: resolvedRuntimePolicy,
                ...(sourceProviderTurn === undefined
                  ? {}
                  : { providerTurnId: sourceProviderTurn.id }),
                ...(sourceMessage === undefined ? {} : { message: sourceMessage }),
              }),
            );
            if (forked._tag === "Success") return forked.success;
            if (input.willRetry === true || nativeOnly) return yield* forked.failure;
            if (!(yield* isCurrentAttemptInStatus("starting"))) return undefined;
            // Retries are spent (e.g. the source's native session is gone): start fresh with portable history.
            yield* Effect.logWarning("Starting a native fork in a fresh native session", {
              driver: session.driver,
              providerThreadId: providerThread.id,
              sourceProviderThreadId: sourceProviderThread.id,
              runId,
              errorTag: forked.failure._tag,
            });
            nativeForkFailure = makeProviderFailure({
              cause: forked.failure,
              message: startFailureMessage(forked.failure),
              class: "provider_error",
            }).message;
          }
          const nativeForkFailed = nativeForkFailure !== undefined;
          const history = yield* ContextHandoffService.readForkHistoryItems(
            projectionStore,
            sourceRun,
            projection.thread,
          );
          const createdAt = yield* DateTime.now;
          const handoff = yield* contextHandoffService.prepareProviderHandoff({
            threadId: projection.thread.id,
            targetRunId: run.id,
            transferId: nativeForkTransfer.id,
            fromProviderThreadIds: [sourceProviderThread.id],
            toProviderThreadId: providerThread.id,
            fromProviderInstanceId: sourceRun.providerInstanceId,
            toProviderInstanceId: run.providerInstanceId,
            coveredRunOrdinals: ContextHandoffService.visibleDeltaRunOrdinals(
              history,
              history.items,
            ),
            strategy: "full_thread_summary",
            items: history.items,
            runs: history.runs,
            createdAt,
          });
          const loaded = yield* loadFromProvider(
            session.ensureThread({
              threadId: projection.thread.id,
              title: projection.thread.title,
              modelSelection: run.modelSelection,
              runtimePolicy: resolvedRuntimePolicy,
              providerSessionId,
              existingProviderThread: nativeForkFailed
                ? { ...providerThread, nativeThreadRef: null, forkedFrom: null }
                : { ...providerThread, forkedFrom: null },
              // The failed fork may have left the adapter's session half-switched.
              ...(nativeForkFailed ? { forceNewNativeThread: true } : {}),
            }),
          );
          if (loaded === undefined) return undefined;
          portableForkFallback = handoff;
          effectiveHandoffs = [handoff, ...effectiveHandoffs];
          yield* eventSink.write({
            events: [
              {
                id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
                type: "context-handoff.updated",
                threadId: projection.thread.id,
                runId: run.id,
                providerInstanceId: run.providerInstanceId,
                occurredAt: createdAt,
                payload: handoff,
              },
              {
                id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
                type: "context-transfer.updated",
                threadId: projection.thread.id,
                runId: run.id,
                providerInstanceId: run.providerInstanceId,
                occurredAt: createdAt,
                payload: {
                  ...nativeForkTransfer,
                  targetProviderInstanceId: run.providerInstanceId,
                  status: "resolved_portable",
                  resolution: { strategy: "portable_context", contextHandoffId: handoff.id },
                  error: null,
                  updatedAt: createdAt,
                },
              },
              ...(nativeForkFailure === undefined
                ? []
                : [
                    {
                      id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
                      type: "turn-item.updated" as const,
                      threadId: projection.thread.id,
                      runId: run.id,
                      providerInstanceId: run.providerInstanceId,
                      occurredAt: createdAt,
                      payload: {
                        id: idAllocator.derive.runSignalTurnItem({
                          runId,
                          signal: "native-fork-fallback",
                        }),
                        threadId: projection.thread.id,
                        runId,
                        nodeId: rootNode.id,
                        providerThreadId: providerThread.id,
                        providerTurnId: null,
                        nativeItemRef: null,
                        parentItemId: null,
                        ordinal:
                          Math.max(
                            0,
                            ...projection.turnItems
                              .filter((item) => item.runId === runId)
                              .map((item) => item.ordinal),
                          ) + 1,
                        status: "completed" as const,
                        title: "Native fork failed",
                        startedAt: createdAt,
                        completedAt: createdAt,
                        updatedAt: createdAt,
                        type: "system_notice" as const,
                        message: `Could not fork the source conversation natively (${nativeForkFailure}). Started a fresh session with its history.`,
                      },
                    },
                  ]),
            ],
          });
          return loaded;
        }
        if (providerThread.nativeThreadRef === null) {
          // Pass the stored provider row for adoption; adapter-minted duplicates make activeProviderThreadId flap.
          const loaded = yield* loadFromProvider(
            session.ensureThread({
              threadId: projection.thread.id,
              title: projection.thread.title,
              modelSelection: run.modelSelection,
              runtimePolicy: resolvedRuntimePolicy,
              providerSessionId,
              existingProviderThread: providerThread,
            }),
          );
          if (loaded === undefined) return undefined;
          // Non-truncating providers clear nativeThreadRef on rollback; replay kept turns into the fresh session.
          const nativeSessionLacksKeptTurns =
            rewoundHandoff === undefined &&
            !session.providerSession.capabilities.checkpointing.providerCanRollbackConversation &&
            nativeSessionMissesKeptTurns(projection, loaded, run);
          if (nativeSessionLacksKeptTurns) {
            const {
              handoff,
              turnItem: handoffTurnItem,
              events: recoveryEventList,
            } = yield* recoveryRecords();
            const recoveryWrite = yield* eventSink.writeIfRunCurrent({
              threadId: projection.thread.id,
              runId: run.id,
              activeAttemptId: attempt.id,
              expectedStatus: "starting",
              events: recoveryEventList,
            });
            if (!recoveryWrite.committed) return undefined;
            effectiveHandoffs = withRecoveryHandoff(handoff);
            resumeFellBack = true;
            recoveryTurnItem = handoffTurnItem;
          }
          return loaded;
        }
        const uncertainDelivery = projection.contextHandoffs.some(
          (handoff) =>
            handoff.toProviderThreadId === providerThread.id &&
            handoff.delivery?.nativeThreadId === providerThread.nativeThreadRef?.nativeId &&
            handoff.delivery?.status === "pending",
        );
        const readRejectedHistory = Effect.gen(function* () {
          if (session.driver !== "codex") return false;
          const previous = projection.runs.findLast(
            (source) =>
              source.providerThreadId === providerThread.id &&
              source.ordinal < run.ordinal &&
              source.activeAttemptId !== null &&
              deliveredAttemptIds.has(source.activeAttemptId),
          );
          if (
            previous === undefined ||
            (previous.status !== "failed" &&
              previous.status !== "interrupted" &&
              previous.status !== "cancelled")
          )
            return false;
          const previousAttempt = projection.attempts.find(
            (source) => source.id === previous.activeAttemptId,
          );
          if (previousAttempt === undefined) return false;
          if (previousAttempt.nativeThreadId !== undefined) {
            if (previousAttempt.nativeThreadId !== providerThread.nativeThreadRef?.nativeId)
              return false;
          } else if (
            projection.contextHandoffs.some(
              (handoff) =>
                handoff.toProviderThreadId === providerThread.id &&
                handoff.strategy === "full_thread_summary" &&
                handoff.delivery?.nativeThreadId === providerThread.nativeThreadRef?.nativeId &&
                handoff.coveredRunOrdinals.to >= previous.ordinal,
            )
          )
            return false;
          // The native resume RPC can succeed while persisted input still rejects every turn.
          return (yield* projectionStore.getNodeErrorItems(
            input.threadId,
            previous.id,
            previous.rootNodeId,
          )).some(
            (item) =>
              item.failure.code === "invalid_encrypted_content" ||
              classifyCodexManagedError(item.failure.message)?.code ===
                "invalid_encrypted_content" ||
              isCodexRejectedAudioInput(item.failure),
          );
        });
        const rejectedHistory = yield* readRejectedHistory;
        const failForPendingWork = loadFromProvider(
          Effect.fail(
            new ProviderAdapter.ProviderAdapterTurnStartError({
              driver: session.driver,
              threadId: projection.thread.id,
              providerThreadId: providerThread.id,
              runId,
              cause: new ContextHandoffBackgroundWorkError(),
            }),
          ),
        );
        if (rejectedHistory && (yield* hasPendingWork(providerThread))) {
          return yield* failForPendingWork;
        }
        // A provider that cannot truncate rolls back into a fresh native session holding none of the kept turns.
        const nativeSessionLacksKeptTurns =
          rewoundHandoff === undefined &&
          !session.providerSession.capabilities.checkpointing.providerCanRollbackConversation &&
          nativeSessionMissesKeptTurns(projection, providerThread, run);
        // Dispatch prepares no import handoff for a session import: its history is in the native session.
        const importedNativeSession =
          projection.thread.historyOrigin === "v1_import" &&
          !hasDeliveredTurn &&
          !projection.contextHandoffs.some(
            (handoff) =>
              handoff.toProviderThreadId === providerThread.id &&
              handoff.strategy === "manual_context",
          );
        // The rollback already opened that fresh session; until something reaches it, it can take the recovery handoff.
        const nativeSessionUnprompted =
          nativeSessionLacksKeptTurns &&
          !projection.attempts.some(
            (source) => source.nativeThreadId === providerThread.nativeThreadRef?.nativeId,
          ) &&
          !projection.contextHandoffs.some(
            (handoff) =>
              handoff.delivery?.nativeThreadId === providerThread.nativeThreadRef?.nativeId,
          );
        // The failed start that this run retries can leave the thread loaded, and then no load
        // tells the provider which run its restart load is for.
        if (
          run.restartContinuationOfRunId !== undefined &&
          session.retryRestartLoad !== undefined
        ) {
          yield* session.retryRestartLoad({
            providerThread,
            runId: run.restartContinuationOfRunId,
            retryRunId: run.id,
          });
        }
        const resumed = yield* Effect.result(
          uncertainDelivery ||
            (nativeSessionLacksKeptTurns && !nativeSessionUnprompted) ||
            rejectedHistory
            ? Effect.fail(
                new ProviderAdapter.ProviderAdapterTurnStartError({
                  driver: session.driver,
                  threadId: projection.thread.id,
                  providerThreadId: providerThread.id,
                  runId,
                  cause: uncertainDelivery
                    ? "Uncertain native history injection"
                    : nativeSessionLacksKeptTurns
                      ? "Native session holds none of the kept conversation"
                      : "Rejected native history",
                }),
              )
            : session.resumeThread({
                providerThread,
                threadId: projection.thread.id,
                modelSelection: run.modelSelection,
                runtimePolicy: resolvedRuntimePolicy,
                importedNativeSession,
                ...(run.restartContinuationOfRunId === undefined
                  ? {}
                  : { restartContinuationRunId: run.id }),
              }),
        );
        if (resumed._tag === "Success" && nativeSessionLacksKeptTurns) {
          const {
            handoff,
            turnItem: handoffTurnItem,
            events: recoveryEventList,
          } = yield* recoveryRecords();
          const recoveryWrite = yield* eventSink.writeIfRunCurrent({
            threadId: projection.thread.id,
            runId: run.id,
            activeAttemptId: attempt.id,
            expectedStatus: "starting",
            events: recoveryEventList,
          });
          if (!recoveryWrite.committed) return undefined;
          effectiveHandoffs = withRecoveryHandoff(handoff);
          resumeFellBack = true;
          recoveryTurnItem = handoffTurnItem;
          return resumed.success;
        }
        if (resumed._tag === "Success") {
          const context = handoffContextForThread(resumed.success);
          resumedRetryHandoff = yield* prepareRetryHandoff(context);
          const claudeRetryOnly =
            session.driver === "claudeAgent" &&
            context.sameNativeThread &&
            handoffs.length === 0 &&
            sideChatHandoff === undefined &&
            resumedRetryHandoff.handoffs.length > 0;
          context.budget = yield* Effect.cached(
            claudeRetryOnly ? context.budgetFor(resumedRetryHandoff.attachments) : context.budget,
          );
          resumedHandoffContext = context;
          const fits = yield* deliverContextHandoffs({
            handoffs: [...handoffs, ...resumedRetryHandoff.handoffs],
            providerThread: { ...resumed.success, id: providerThread.id },
            budget: context.budget,
            deferInline: slashCommand,
            alreadyDeliveredItemIds: context.deliveredItemIds,
            persist: () => Effect.void,
          }).pipe(
            Effect.as(true),
            Effect.catchTags({ ContextHandoffBudgetError: () => Effect.succeed(false) }),
          );
          if (fits) return resumed.success;
          const freshThread = { ...resumed.success, nativeThreadRef: null };
          const freshContext = handoffContextForThread(freshThread);
          const handoff = rewoundHandoff ?? (yield* recoveryHandoff)?.handoff;
          const fitsFresh = yield* deliverContextHandoffs({
            handoffs: withRecoveryHandoff(handoff),
            providerThread: freshThread,
            budget: freshContext.budget,
            alreadyDeliveredItemIds: freshContext.deliveredItemIds,
            persist: () => Effect.void,
          }).pipe(
            Effect.as(true),
            Effect.catchTags({ ContextHandoffBudgetError: () => Effect.succeed(false) }),
          );
          if (!fitsFresh) return resumed.success;
          if (yield* hasPendingWork(resumed.success)) return yield* failForPendingWork;
        }
        resumedHandoffContext = undefined;
        resumedRetryHandoff = undefined;
        if (!(yield* isCurrentAttemptInStatus("starting"))) return undefined;
        // Another client is still writing to the native thread, the provider may have resumed it
        // without answering, or it is an import with nothing to carry over. A fresh session would
        // split the conversation.
        if (
          resumed._tag === "Failure" &&
          (resumed.failure._tag === "ProviderAdapterThreadInUseError" ||
            requireExistingSession ||
            outcomeUnknown(resumed.failure))
        ) {
          return yield* loadFromProvider(Effect.fail(resumed.failure));
        }

        yield* Effect.logWarning("Recovering provider context in a fresh native session", {
          driver: session.driver,
          providerThreadId: providerThread.id,
          runId,
          reason: uncertainDelivery
            ? "uncertain_history_delivery"
            : nativeSessionLacksKeptTurns
              ? "native_session_lacks_kept_turns"
              : rejectedHistory
                ? "rejected_native_history"
                : resumed._tag === "Success"
                  ? "handoff_budget_exhausted"
                  : "resume_failed",
          errorTag: resumed._tag === "Failure" ? resumed.failure._tag : "ContextHandoffBudgetError",
        });
        // Until a replacement starts, a retry must not resume or prompt the abandoned native
        // session, even when opening the replacement fails (an initialize timeout).
        if (providerThread.status !== "error") {
          const abandonedAt = yield* DateTime.now;
          const abandoned = yield* eventSink.writeIfRunCurrent({
            threadId: projection.thread.id,
            runId: run.id,
            activeAttemptId: attempt.id,
            expectedStatus: "starting",
            events: [
              {
                id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
                type: "provider-thread.updated",
                threadId: projection.thread.id,
                driver: session.driver,
                providerInstanceId: providerThread.providerInstanceId,
                occurredAt: abandonedAt,
                payload: { ...providerThread, status: "error", updatedAt: abandonedAt },
              },
            ],
          });
          if (!abandoned.committed) return undefined;
        }
        yield* providerSessions.forgetLoadedProviderThread({
          providerSessionId: session.providerSessionId,
          threadId: projection.thread.id,
          providerThread,
          modelSelection: run.modelSelection,
          runtimePolicy: resolvedRuntimePolicy,
        });
        const replacement = yield* loadFromProvider(
          session.ensureThread({
            threadId: projection.thread.id,
            title: projection.thread.title,
            modelSelection: run.modelSelection,
            runtimePolicy: resolvedRuntimePolicy,
            providerSessionId,
            // Clear the native ref to force a fresh session while preserving row identity.
            existingProviderThread: { ...providerThread, nativeThreadRef: null },
            // A fresh session that never loaded the broken history needs no replacement.
            ...(opensFreshSession && resumed._tag === "Failure"
              ? {}
              : { forceNewNativeThread: true }),
          }),
        );
        if (replacement === undefined) return undefined;
        if (
          replacement.nativeThreadRef?.nativeId != null &&
          replacement.nativeThreadRef.driver === providerThread.nativeThreadRef?.driver &&
          replacement.nativeThreadRef.nativeId === providerThread.nativeThreadRef.nativeId
        ) {
          // Never retried. Forget the load first, or the next turn would skip resume and start on
          // the reused session without this error or the recovery handoff.
          yield* providerSessions.forgetLoadedProviderThread({
            providerSessionId: session.providerSessionId,
            threadId: projection.thread.id,
            providerThread: replacement,
            modelSelection: run.modelSelection,
            runtimePolicy: resolvedRuntimePolicy,
          });
          yield* settleStartFailure({
            signal: "provider-thread-load-failure",
            title: "Provider turn failed to start",
            error: new ProviderAdapter.ProviderAdapterProtocolError({
              driver: session.driver,
              detail:
                "the provider returned its existing session when asked for a fresh one, so the conversation context could not be moved to a new session",
            }),
          });
          return undefined;
        }
        const {
          handoff,
          turnItem: handoffTurnItem,
          events: recoveryEventList,
        } = yield* recoveryRecords();
        const replacementWrite = yield* eventSink.writeIfRunCurrent({
          threadId: projection.thread.id,
          runId: run.id,
          activeAttemptId: attempt.id,
          expectedStatus: "starting",
          events: recoveryEventList,
        });
        if (!replacementWrite.committed) return undefined;
        effectiveHandoffs = withRecoveryHandoff(handoff);
        resumeFellBack = true;
        recoveryTurnItem = handoffTurnItem;
        return replacement;
      });
      const loadedProviderThread = yield* loadProviderThread;
      if (loadedProviderThread === undefined) return;
      if (!(yield* isCurrentAttemptInStatus("starting"))) {
        return;
      }
      const now = yield* DateTime.now;
      const handoffContext = resumedHandoffContext ?? handoffContextForThread(loadedProviderThread);
      const { sameNativeThread, handoffUsage, deliveredItemIds, acceptedAttempts, budget } =
        handoffContext;
      const retryHandoff = resumedRetryHandoff ?? (yield* prepareRetryHandoff(handoffContext));
      // A provider switch hands history over as text only, so files from a request another
      // provider thread never answered (e.g. a voice note that hit a usage limit) ride on this
      // prompt.
      const deliveryRuns = effectiveHandoffs.length === 0 ? [] : yield* handoffRuns;
      const unansweredRunIds = new Set(
        effectiveHandoffs.flatMap((handoff) => {
          if (
            handoff.threadId !== projection.thread.id ||
            handoff.toProviderThreadId !== providerThread.id
          )
            return [];
          // Merge-back ranges number another thread's runs, so only this thread's provider
          // threads count. The destination's own answers still end what is owed.
          const covered = deliveryRuns.filter(
            (source) =>
              source.ordinal >= handoff.coveredRunOrdinals.from &&
              source.ordinal <= handoff.coveredRunOrdinals.to &&
              source.ordinal < run.ordinal &&
              source.providerThreadId !== null &&
              (source.providerThreadId === providerThread.id ||
                handoff.fromProviderThreadIds.includes(source.providerThreadId)),
          );
          const lastAnswered = Math.max(
            0,
            ...covered
              .filter(
                (source) =>
                  source.status === "completed" &&
                  !slashCommandMessageIds.has(source.userMessageId),
              )
              .map((source) => source.ordinal),
          );
          return covered
            .filter(
              (source) =>
                source.providerThreadId !== providerThread.id &&
                (source.status === "failed" || source.status === "interrupted") &&
                source.ordinal > lastAnswered,
            )
            .map((source) => source.id);
        }),
      );
      const handedOffAttachments =
        unansweredRunIds.size === 0
          ? []
          : (yield* projectionStore.getTurnStartHistory(input.threadId, [...unansweredRunIds]))
              .filter(
                (item) =>
                  item.type === "user_message" &&
                  item.runId !== null &&
                  unansweredRunIds.has(item.runId),
              )
              .flatMap((item) => (item.type === "user_message" ? item.attachments : []));
      const pendingAttachments = (retry: typeof retryHandoff) =>
        [...retry.attachments, ...handedOffAttachments].filter(
          (attachment, index, all) =>
            all.findIndex((other) => other.id === attachment.id) === index,
        );
      const sideChatHandoffForThread = (targetThread: OrchestrationV2ProviderThread) => {
        if (run.freshContext === true || scheduledDestination) return undefined;
        if (sideChatHandoff !== undefined) return sideChatHandoff;
        if (contextBoundary > 0) return undefined;
        const hasFullSummary = effectiveHandoffs.some(
          (handoff) => handoff.strategy === "full_thread_summary",
        );
        // Native IDs are only unique within one provider thread.
        const deliveredToTarget = (handoff: OrchestrationV2ContextHandoff) =>
          handoff.toProviderThreadId === targetThread.id &&
          handoff.delivery !== undefined &&
          handoff.delivery.nativeThreadId === targetThread.nativeThreadRef?.nativeId;
        return activeSideChatHandoffs.find(
          (handoff) =>
            (hasFullSummary || isForkHistoryOfRewoundRun(handoff)) && !deliveredToTarget(handoff),
        );
      };
      const trial = manualResume ? yield* supervisedTrial : undefined;
      const paired =
        trial?.threadId === threadId &&
        trial.target === run.id &&
        trial.receiver === scriptedTrial(session)
          ? trial.receiver.transport
          : undefined;
      const carriesPendingContext =
        (trial !== undefined &&
          trial.threadId === threadId &&
          trial.target === run.id &&
          trial.receiver === scriptedTrial(session)) ||
        effectiveHandoffs.length > 0 ||
        retryHandoff.handoffs.length > 0 ||
        pendingAttachments(retryHandoff).length > 0 ||
        sideChatHandoffForThread(loadedProviderThread) !== undefined ||
        turnContext !== "" ||
        noteContinuation;
      // Pending context turns the resume into a prompted turn, which needs no native resume.
      if (
        manualResume &&
        unsentResumeMessage === undefined &&
        session.resumeTurn === undefined &&
        !carriesPendingContext
      ) {
        yield* settleStartFailure({
          signal: "resume-unsupported",
          title: "Native resume is unavailable",
          error: new ProviderAdapter.ProviderResumeUnsupportedError({
            driver: session.driver,
            providerThreadId: providerThread.id,
          }),
        });
        return;
      }
      const { rollbackKeptBackgroundWork: _superseded, ...currentProviderThread } =
        loadedProviderThread;
      const runningProviderThread: OrchestrationV2ProviderThread = {
        ...currentProviderThread,
        contextUsage: handoffUsage,
        id: providerThread.id,
        driver: session.driver,
        providerInstanceId: run.providerInstanceId,
        providerSessionId,
        appThreadId: projection.thread.id,
        ownerNodeId: providerThread.ownerNodeId,
        firstRunOrdinal: providerThread.firstRunOrdinal ?? run.ordinal,
        lastRunOrdinal: run.ordinal,
        handoffIds:
          portableForkFallback === undefined
            ? providerThread.handoffIds
            : [...providerThread.handoffIds, portableForkFallback.id],
        forkedFrom: portableForkFallback === undefined ? providerThread.forkedFrom : null,
        status: "active",
        createdAt: providerThread.createdAt,
        updatedAt: now,
      };
      const prepareAccountPin = (
        appThread: OrchestrationV2AppThread,
        target: OrchestrationV2ProviderThread,
        stallOnly?: true,
      ) =>
        threadAccountRouting.prepareTurn({
          appThread,
          providerThread: target,
          ...(stallOnly ? { stallOnly } : {}),
          loadLegacyAccountMove: Effect.suspend(() =>
            ThreadAccountRouting.readLegacyAccountMove(
              appThread,
              target,
              projection.attempts,
              eventSink.readByCommandId,
            ),
          ),
          loadCompactions: projectionStore
            .getThreadRecords(appThread.id, ["turnItems"], { turnItemTypes: ["compaction"] })
            .pipe(Effect.map((records) => records.turnItems)),
        });
      const dropMismatchedThinking = yield* prepareAccountPin(
        projection.thread,
        runningProviderThread,
      ).pipe(
        Effect.catchTags({
          RouterStallPinError: (error) =>
            settleStartFailure({
              signal: "router-stall-pin-failed",
              title: "Could not pin the waiting account",
              error,
              message: error.message,
              code: error._tag,
            }).pipe(Effect.as(null)),
        }),
      );
      if (dropMismatchedThinking === null) return;
      const runningRun: OrchestrationV2Run = {
        ...run,
        ...(rewoundHandoff === undefined ? {} : { contextHandoffId: rewoundHandoff.id }),
        status: "running",
        startedAt: run.startedAt ?? now,
      };
      const runningAttempt: OrchestrationV2RunAttempt = {
        ...attempt,
        ...(runningProviderThread.nativeThreadRef?.nativeId == null
          ? {}
          : { nativeThreadId: runningProviderThread.nativeThreadRef.nativeId }),
        status: "running",
        startedAt: now,
        startedModes: {
          runtimeMode: projection.thread.runtimeMode,
          interactionMode: projection.thread.interactionMode,
        },
      };
      const runningRootNode: OrchestrationV2ExecutionNode = {
        ...rootNode,
        status: "running",
        startedAt: now,
      };
      const events: Array<OrchestrationV2DomainEvent> = [
        {
          id: yield* idAllocator.allocate.event({
            threadId: projection.thread.id,
            providerSessionId,
          }),
          type: "provider-session.updated",
          threadId: projection.thread.id,
          driver: session.driver,
          providerInstanceId: run.providerInstanceId,
          occurredAt: now,
          payload: session.providerSession,
        },
        {
          id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
          type: "provider-thread.updated",
          threadId: projection.thread.id,
          driver: session.driver,
          providerInstanceId: run.providerInstanceId,
          occurredAt: now,
          payload: runningProviderThread,
        },
        ...(nativeForkTransfer === undefined ||
        portableForkFallback !== undefined ||
        runningProviderThread.nativeThreadRef === null
          ? []
          : [
              {
                id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
                type: "context-transfer.updated" as const,
                threadId: projection.thread.id,
                runId: run.id,
                driver: session.driver,
                providerInstanceId: run.providerInstanceId,
                occurredAt: now,
                payload: {
                  ...nativeForkTransfer,
                  targetProviderInstanceId: run.providerInstanceId,
                  targetRunId: run.id,
                  status: "consumed" as const,
                  resolution: {
                    strategy: "native_fork" as const,
                    providerThreadRef: runningProviderThread.nativeThreadRef,
                  },
                  error: null,
                  updatedAt: now,
                  consumedAt: now,
                },
              },
            ]),
        // Shown only once the replacement session commits with the running transition.
        ...(recoveryTurnItem === undefined
          ? []
          : [
              {
                id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
                type: "turn-item.updated" as const,
                threadId: projection.thread.id,
                runId: run.id,
                providerInstanceId: run.providerInstanceId,
                occurredAt: now,
                payload: recoveryTurnItem,
              },
            ]),
        {
          id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
          type: "run.updated",
          threadId: projection.thread.id,
          runId: run.id,
          nodeId: rootNode.id,
          providerInstanceId: run.providerInstanceId,
          occurredAt: now,
          payload: runningRun,
        },
        {
          id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
          type: "run-attempt.updated",
          threadId: projection.thread.id,
          runId: run.id,
          nodeId: rootNode.id,
          providerInstanceId: run.providerInstanceId,
          occurredAt: now,
          payload: runningAttempt,
        },
        {
          id: yield* idAllocator.allocate.event({ threadId: projection.thread.id }),
          type: "node.updated",
          threadId: projection.thread.id,
          runId: run.id,
          nodeId: rootNode.id,
          providerInstanceId: run.providerInstanceId,
          occurredAt: now,
          payload: runningRootNode,
        },
      ];
      if (rewoundHandoff !== undefined) {
        const prior = yield* projectionStore.getTurnItem({
          threadId,
          itemId: idAllocator.derive.runSignalTurnItem({
            runId: rewoundHandoff.targetRunId,
            signal: `context-handoff:${rewoundHandoff.id}`,
          }),
        });
        if (prior?.type === "handoff") {
          const prompt = projection.turnItems.find(
            (item) => item.type === "user_message" && item.messageId === message.id,
          );
          const items: OrchestrationV2TurnItem[] = [
            {
              ...prior,
              runId,
              nodeId: rootNode.id,
              providerThreadId: providerThread.id,
              toProviderThreadId: providerThread.id,
              toModel: run.modelSelection.model,
              ordinal: yield* turnItemPositions.allocate({
                threadId,
                turnItemId: prior.id,
                runId,
                runOrdinal: run.ordinal,
                placement: "run_start",
              }),
              updatedAt: now,
            },
          ];
          if (prompt?.type === "user_message" && prompt.modelSwitch !== undefined) {
            const { modelSwitch: _shownByHandoff, ...userItem } = prompt;
            items.push(userItem);
          }
          for (const item of items) {
            events.push({
              id: yield* idAllocator.allocate.event({ threadId }),
              type: "turn-item.updated",
              threadId,
              runId,
              occurredAt: now,
              providerInstanceId: run.providerInstanceId,
              payload: item,
            });
          }
        }
      }
      const accountMoveCompaction = ThreadAccountRouting.isAccountMoveCompaction(message.id);
      const idleCompaction = message.idleCompaction === "beforeCacheExpires";
      const warmOnlyCompaction = idleCompaction || accountMoveCompaction;
      let promptCacheExpiresAt: DateTime.Utc | undefined;
      if (warmOnlyCompaction) {
        // Account moves keep the reading checked by the move. Idle compaction rechecks
        // the scheduler's usage query just before starting, including late cache evidence.
        const usage = accountMoveCompaction
          ? ThreadAccountRouting.latestTokenUsage(projection.providerTurns, providerThread.id)
          : yield* projectionStore
              .getThreadRecords(
                projection.thread.id,
                ["providerTurns"],
                idleCompactionUsageFilter(providerThread.id),
              )
              .pipe(
                Effect.map(({ providerTurns }) => providerTurns[0]?.tokenUsage),
                Effect.catch((cause) =>
                  Effect.logWarning("Could not reread idle compaction cache evidence", {
                    cause,
                  }).pipe(Effect.as(undefined)),
                ),
              );
        if (usage?.promptCacheExpiresAt !== undefined) {
          promptCacheExpiresAt = Option.getOrUndefined(DateTime.make(usage.promptCacheExpiresAt));
        }
      }
      const runningWrite = yield* eventSink.writeIfRunCurrent({
        threadId: projection.thread.id,
        runId: run.id,
        activeAttemptId: attempt.id,
        expectedStatus: "starting",
        ...(run.codexUsageHold == null
          ? {}
          : {
              expectedCodexHoldToken: run.codexUsageHold.token,
              expectedCodexCreditGrant: run.allowCodexCredits === true,
            }),
        loadedFromBackgroundTasks: providerThread.pendingBackgroundTasks ?? [],
        events,
      });
      if (!runningWrite.committed) {
        return run.codexUsageHold == null
          ? undefined
          : {
              _tag: "CodexAdmissionDelay" as const,
              availableAt: now,
              codexWakeRevision: input.codexWakeRevision ?? 0,
            };
      }
      const carryRelease = (
        from: string | null | undefined,
        target: OrchestrationV2ProviderThread,
      ) => {
        const to = target.nativeThreadRef?.nativeId;
        return target.driver !== "claudeAgent" || !from || !to || from === to
          ? Effect.void
          : (keepWarm.carryRelease?.({ threadId: projection.thread.id, from, to }) ?? Effect.void);
      };
      yield* carryRelease(
        ClaudeKeepWarm.previousClaudeSession(projection, attempt.id),
        runningProviderThread,
      );
      // The write merged in what an older run stored since this run read the thread.
      const [pendingBackgroundTasks] = runningWrite.storedEvents.flatMap(({ event }) =>
        event.type === "provider-thread.updated" ? [event.payload.pendingBackgroundTasks] : [],
      );
      // Delegated (app_owned) children run their own runs; getTurnStartContext selects only routable provider-native routes.
      const { routableSubagents } = projection;
      const persistHandoff = Effect.fn("ProviderTurnStartService.persist")(function* (
        handoff: OrchestrationV2ContextHandoff,
        firstWrite = false,
        notice?: string,
      ) {
        const updatedAt = yield* DateTime.now;
        const { history: _history, ...record } = handoff;
        yield* eventSink.write({
          events: [
            {
              id: yield* idAllocator.allocate.event({
                threadId: projection.thread.id,
              }),
              type: "context-handoff.updated",
              threadId: projection.thread.id,
              runId: run.id,
              providerInstanceId: run.providerInstanceId,
              occurredAt: updatedAt,
              payload: firstWrite
                ? { ...handoff, updatedAt }
                : { ...record, summaryText: "", bodyOmitted: true, updatedAt },
            },
            ...(notice === undefined
              ? []
              : [
                  handoffNotice(
                    yield* idAllocator.allocate.event({ threadId }),
                    run,
                    projection.turnItems,
                    updatedAt,
                    notice,
                  ),
                ]),
          ],
        });
      });
      let inlineDeliveredHandoffs: ReadonlyArray<OrchestrationV2ContextHandoff> = [];
      let promptDroppedOnTerminal = false;
      const inlineDeliveryLock = yield* Semaphore.make(1);
      // A turn recovered in a fresh native session delivers to that session instead.
      let deliveryTarget = {
        providerThread: runningProviderThread,
        budget,
        deliveredItemIds,
        retryHandoff,
      };
      const startWithHandoffs = Effect.fn("ProviderTurnStartService.startWithHandoffs")(
        function* (turnInput: Parameters<typeof session.startTurn>[0], compact = false) {
          const { providerThread: targetThread, retryHandoff } = deliveryTarget;
          // A synthetic manual continuation replaces only its ordinary history.
          // Keep the draft out of message text, native injection and durable receipts.
          const refused = () =>
            new ProviderAdapter.ProviderAdapterTurnStartError({
              driver: session.driver,
              threadId,
              providerThreadId: targetThread.id,
              runId,
              refusedBeforePrompt: true,
            });
          const prepareAdaptive = Effect.fn("ProviderTurnStartService.prepareAdaptive")(
            function* () {
              if (!trial || trial.threadId !== threadId || trial.target !== run.id) return;
              if (
                scriptedTrial(session) !== trial.receiver ||
                trial.attempt !== attempt.id ||
                turnInput.runtimePolicy.allowCodexCredits ||
                (session.driver === "codex" && turnInput.runtimePolicy.planUsageOnly !== true) ||
                trial.source !== run.manualContinuationOfRunId ||
                trial.instance !== session.instanceId ||
                turnInput.runId !== run.id ||
                turnInput.attemptId !== attempt.id ||
                turnInput.threadId !== threadId ||
                targetThread.appThreadId !== threadId ||
                !turnInput.resume ||
                compact ||
                slashCommand ||
                (session.injectHistory && !paired) ||
                (paired &&
                  (turnInput.recovery ||
                    turnInput.restartContinuationOfRunId ||
                    turnInput.idleCompaction ||
                    turnInput.message.attachments.length ||
                    turnInput.message.attachedTexts?.length ||
                    turnInput.appContext?.length ||
                    pendingAttachments(retryHandoff).length ||
                    turnContext ||
                    noteContinuation ||
                    turnInput.runtimePolicy.interactionMode !== "default" ||
                    turnInput.runtimePolicy.runtimeMode !== "approval-required")) ||
                sideChatHandoffForThread(targetThread) ||
                retryHandoff.handoffs.length ||
                (yield* runControls.hasUnpairedRunInterruptRequest())
              )
                return yield* refused();
              const limits = yield* deliveryTarget.budget;
              const reserved =
                Buffer.byteLength(RESUME_PROMPT) +
                (turnInput.appContext ?? []).reduce(
                  (sum, entry) => sum + Buffer.byteLength(entry.text),
                  0,
                );
              const prepared = yield* supervisedContext(
                trial,
                eventSink,
                projectionStore,
                input.startLease,
                limits.history - reserved,
                turnInput.runtimePolicy.runtimeMode,
                runControls.hasUnpairedRunInterruptRequest(),
                turnInput,
              ).pipe(Effect.mapError(refused));
              if (!prepared) return yield* refused();
              return prepared;
            },
          );
          const adaptive = yield* prepareAdaptive();
          const retryHandoffIds = new Set(retryHandoff.handoffs.map((handoff) => handoff.id));
          // Delivery is what first stores a retry handoff; every other one is already stored.
          const unstoredHandoffIds = new Set(retryHandoffIds);
          const delivery = yield* deliverContextHandoffs({
            handoffs: adaptive ? [] : [...effectiveHandoffs, ...retryHandoff.handoffs],
            forkTransferIds,
            deferInline: compact || slashCommand,
            providerThread: targetThread,
            runId: run.id,
            budget: deliveryTarget.budget,
            alreadyDeliveredItemIds: deliveryTarget.deliveredItemIds,
            ...(session.injectHistory === undefined
              ? {}
              : {
                  inject: (history: ProviderAdapter.ProviderAdapterHistoricalContext) =>
                    session.injectHistory!({
                      providerThread: targetThread,
                      ...history,
                    }),
                }),
            persist: (handoff, notice) =>
              persistHandoff(handoff, unstoredHandoffIds.has(handoff.id), notice).pipe(
                Effect.tap(() => Effect.sync(() => unstoredHandoffIds.delete(handoff.id))),
              ),
          });
          if (!(yield* isCurrentAttemptInStatus("running"))) return;
          const start = compact ? session.compactThread! : session.startTurn;
          const activeSideChatHandoff = sideChatHandoffForThread(targetThread);
          const pendingSideChatHandoff =
            activeSideChatHandoff === undefined
              ? undefined
              : {
                  ...Struct.omit(activeSideChatHandoff, ["delivery"]),
                  targetRunId: run.id,
                  toProviderThreadId: targetThread.id,
                };
          // A handoff an earlier session took goes back to pending until this session takes it.
          const redeliveredSideChatHandoff =
            activeSideChatHandoff?.delivery === undefined ? undefined : pendingSideChatHandoff;
          const deferSideChatContext =
            activeSideChatHandoff !== undefined && (compact || slashCommand);
          // Like history, the side chat context waits for a turn that sends a prompt.
          const sideChatContext =
            activeSideChatHandoff === undefined || deferSideChatContext
              ? ""
              : activeSideChatHandoff.summaryText;
          // Record inline handoffs before startTurn so an immediate dropped terminal can restore them.
          inlineDeliveredHandoffs = [
            ...delivery.inlineHandoffs.map((handoff) =>
              retryHandoffIds.has(handoff.id)
                ? { ...handoff, status: "superseded" as const }
                : handoff,
            ),
            ...(pendingSideChatHandoff === undefined ? [] : [pendingSideChatHandoff]),
          ];
          const context = [delivery.context, sideChatContext, turnContext]
            .filter((part) => part !== "")
            .join("\n\n");
          const { restartContinuationOfRunId: _resumedRunId, ...promptedInput } = turnInput;
          const startInput = noteContinuation ? promptedInput : turnInput;
          const { resume: _resume, ...contextInput } = startInput;
          const { message: resumeMessage, resume: _resumeIntent, ...resumeInput } = startInput;
          const missedAttachments =
            compact || slashCommand
              ? []
              : pendingAttachments(retryHandoff).filter(
                  (missed) =>
                    !turnInput.message.attachments.some((current) => current.id === missed.id),
                );
          // Like pending history, pending images need a prompt; native resume carries none.
          const prompted = adaptive !== undefined || context !== "" || missedAttachments.length > 0;
          // A resume that must be prompted still needs a request, or the agent has nothing to do.
          // A resume has no text of its own; any other start may have steers joined to it.
          const ownText = turnInput.resume ? userText : turnInput.message.text;
          const requestText =
            turnInput.resume && prompted && ownText === "" ? RESUME_PROMPT : ownText;
          const text = slashCommand ? ownText : withInlineContext(context, requestText);
          const inlineContextLength = text.length - ownText.length;
          const { literalTextFrom, literalTextBefore } = turnInput.message;
          const preparePrompt = turnInput.preparePrompt;
          let offerRecorded = false;
          const onPromptOffer = Effect.suspend(() => {
            // An adapter can send the same prompt again, also after its delivery was recorded.
            if (offerRecorded) return Effect.void;
            return inlineDeliveryLock.withPermits(1)(
              Effect.suspend(() => (promptDroppedOnTerminal ? Effect.void : delivery.offered)).pipe(
                Effect.tap(() =>
                  Effect.sync(() => {
                    offerRecorded = true;
                  }),
                ),
                // Sent without this mark, a lost acceptance would send the history twice.
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterTurnStartError({
                      driver: session.driver,
                      threadId: projection.thread.id,
                      providerThreadId: targetThread.id,
                      runId: run.id,
                      cause,
                      refusedBeforePrompt: true,
                    }),
                ),
              ),
            );
          });
          const operation =
            turnInput.resume && !prompted
              ? (session.resumeTurn?.({ ...resumeInput, messageId: resumeMessage.messageId }) ??
                Effect.fail(
                  new ProviderAdapter.ProviderResumeUnsupportedError({
                    driver: session.driver,
                    providerThreadId: providerThread.id,
                  }),
                ))
              : start({
                  ...(prompted ? contextInput : startInput),
                  ...(preparePrompt === undefined || context === "" || slashCommand
                    ? {}
                    : {
                        preparePrompt: () =>
                          preparePrompt().pipe(
                            Effect.map((prepared) =>
                              prepared?.leadText !== undefined
                                ? {
                                    ...prepared,
                                    leadText: withInlineContext(context, prepared.leadText),
                                  }
                                : prepared !== undefined &&
                                    restartPrompt.firstPart.createdBy === "user"
                                  ? // "User message:" already names the user after the context.
                                    { ...prepared, leadPrefix: "" }
                                  : prepared,
                            ),
                          ),
                      }),
                  message: {
                    ...turnInput.message,
                    text,
                    ...(literalTextFrom === undefined || literalTextFrom === 0
                      ? {}
                      : { literalTextFrom: literalTextFrom + inlineContextLength }),
                    ...(literalTextBefore === undefined
                      ? {}
                      : { literalTextBefore: literalTextBefore + inlineContextLength }),
                    ...(missedAttachments.length === 0
                      ? {}
                      : { attachments: [...missedAttachments, ...turnInput.message.attachments] }),
                  },
                  ...(inlineContextLength === 0 ? {} : { inlineContextLength }),
                  ...(adaptive && paired
                    ? bindOffer(turnInput, paired, RESUME_PROMPT, adaptive.claim, adaptive.text)
                    : adaptive
                      ? {
                          appContext: [
                            ...(turnInput.appContext ?? []),
                            { key: "synthetic-switch", text: Redacted.value(adaptive.text) },
                          ],
                          onPromptOffer: Effect.gen(function* () {
                            yield* turnInput.onPromptOffer ?? Effect.void;
                            if (
                              (yield* runControls.hasUnpairedRunInterruptRequest()) ||
                              !(yield* adaptive.offer)
                            )
                              return yield* refused();
                          }),
                        }
                      : delivery.inlineHandoffs.length === 0
                        ? {}
                        : { onPromptOffer }),
                });
          yield* operation.pipe(
            // Clear pending handoff markers for refused prompts so the next turn retains the native session.
            Effect.tapError((error) =>
              refusedBeforePrompt(error) || nativeSessionLoadFailed(error)
                ? Effect.all(
                    [
                      delivery.unsent,
                      ...(redeliveredSideChatHandoff === undefined
                        ? []
                        : [persistHandoff(redeliveredSideChatHandoff)]),
                    ],
                    { discard: true },
                  ).pipe(
                    Effect.catchCause(() =>
                      Effect.logWarning("Failed to restore unsent context handoffs", {
                        runId: run.id,
                      }),
                    ),
                  )
                : Effect.void,
            ),
          );
          // Serialize acceptance writes against dropped-terminal restoration so neither overwrites the other.
          yield* inlineDeliveryLock.withPermits(1)(
            Effect.gen(function* () {
              if (promptDroppedOnTerminal) return;
              // After provider acceptance, failed delivery bookkeeping must not stop live ingestion.
              const nativeThreadId = targetThread.nativeThreadRef?.nativeId;
              yield* Effect.forEach(
                [
                  delivery.delivered,
                  ...(deferSideChatContext && redeliveredSideChatHandoff !== undefined
                    ? [persistHandoff(redeliveredSideChatHandoff)]
                    : sideChatContext === "" ||
                        activeSideChatHandoff === undefined ||
                        nativeThreadId == null
                      ? []
                      : [
                          persistHandoff({
                            ...activeSideChatHandoff,
                            toProviderThreadId: targetThread.id,
                            delivery: {
                              nativeThreadId,
                              status: "inline" as const,
                              runId: run.id,
                              itemIds: [],
                            },
                          }),
                        ]),
                ],
                (record) =>
                  record.pipe(
                    Effect.catchCause(() =>
                      Effect.logWarning("Failed to record accepted context handoff delivery", {
                        runId: run.id,
                        deliveryStatus: "pending",
                      }),
                    ),
                  ),
                { discard: true },
              );
            }),
          );
        },
        Effect.mapError((cause) =>
          cause._tag === "ProviderAdapterTurnStartError"
            ? cause
            : new ProviderAdapter.ProviderAdapterTurnStartError({
                driver: session.driver,
                threadId: projection.thread.id,
                providerThreadId: providerThread.id,
                runId: run.id,
                cause,
              }),
        ),
      );
      // The start, not the resume, found the native session gone (resume was skipped for a loaded
      // thread), and nothing was prompted. Recover as a failed resume does, within this run.
      const recoverLostNativeSession = Effect.fn(
        "ProviderTurnStartService.recoverLostNativeSession",
      )(
        function* (
          turnInput: ProviderAdapter.ProviderAdapterTurnInput,
          error: ProviderAdapter.ProviderAdapterError,
        ) {
          if (
            paired ||
            resumeFellBack ||
            requireExistingSession ||
            !nativeSessionLoadFailed(error) ||
            outcomeUnknown(error) ||
            !(yield* isCurrentAttemptInStatus("running")) ||
            (yield* hasPendingWork(runningProviderThread))
          )
            return undefined;
          yield* Effect.logWarning("Recovering provider context in a fresh native session", {
            driver: session.driver,
            providerThreadId: providerThread.id,
            runId,
            reason: "native_session_lost_on_start",
            errorTag: error._tag,
          });
          const replacement = yield* session.ensureThread({
            threadId: projection.thread.id,
            title: projection.thread.title,
            modelSelection: run.modelSelection,
            runtimePolicy: resolvedRuntimePolicy,
            providerSessionId,
            existingProviderThread: { ...providerThread, nativeThreadRef: null },
            forceNewNativeThread: true,
          });
          if (
            replacement.nativeThreadRef?.nativeId == null ||
            replacement.nativeThreadRef.nativeId === runningProviderThread.nativeThreadRef?.nativeId
          )
            return undefined;
          const freshContext = handoffContextForThread(replacement);
          const { nativeMetadata: _lostMetadata, ...running } = turnInput.providerThread;
          const recoveredThread: OrchestrationV2ProviderThread = {
            ...running,
            ...(replacement.nativeMetadata === undefined
              ? {}
              : { nativeMetadata: replacement.nativeMetadata }),
            nativeThreadRef: replacement.nativeThreadRef,
            nativeConversationHeadRef: replacement.nativeConversationHeadRef,
            contextUsage: freshContext.handoffUsage,
            updatedAt: yield* DateTime.now,
          };
          // A replacement has a new native session and cannot inherit the original stall pin.
          if (recoveredThread.driver === "claudeAgent") {
            const { thread } = yield* projectionStore.getThreadRecords(projection.thread.id, []);
            yield* prepareAccountPin(thread, recoveredThread, true);
          }
          const { handoff, turnItem, events: recoveryEventList } = yield* recoveryRecords();
          const recoveryWrite = yield* eventSink.writeIfRunCurrent({
            threadId: projection.thread.id,
            runId: run.id,
            activeAttemptId: attempt.id,
            expectedStatus: "running",
            events: [
              ...recoveryEventList,
              ...(yield* Effect.forEach(
                [
                  ...(turnItem === undefined
                    ? []
                    : [{ type: "turn-item.updated" as const, payload: turnItem }]),
                  { type: "provider-thread.updated" as const, payload: recoveredThread },
                  {
                    type: "run-attempt.updated" as const,
                    payload: {
                      ...runningAttempt,
                      nativeThreadId: replacement.nativeThreadRef.nativeId,
                    },
                  },
                ],
                (event) =>
                  Effect.map(
                    idAllocator.allocate.event({ threadId: projection.thread.id }),
                    (id): OrchestrationV2DomainEvent => ({
                      id,
                      threadId: projection.thread.id,
                      runId: run.id,
                      nodeId: rootNode.id,
                      driver: session.driver,
                      providerInstanceId: run.providerInstanceId,
                      occurredAt: recoveredThread.updatedAt,
                      ...event,
                    }),
                  ),
              )),
            ],
          });
          if (!recoveryWrite.committed) return undefined;
          yield* carryRelease(runningProviderThread.nativeThreadRef?.nativeId, recoveredThread);
          resumeFellBack = true;
          effectiveHandoffs = withRecoveryHandoff(handoff);
          deliveryTarget = {
            providerThread: recoveredThread,
            budget: freshContext.budget,
            deliveredItemIds: freshContext.deliveredItemIds,
            retryHandoff: yield* prepareRetryHandoff(freshContext),
          };
          const {
            previousPromptCacheTtlMs: _lostTtl,
            threadIdleBeforeMessageMs: _idleBeforeMessage,
            prepareTurnNotices: _prepareTurnNotices,
            ...freshTurnInput
          } = turnInput;
          yield* startWithHandoffs({ ...freshTurnInput, providerThread: recoveredThread });
          return recoveredThread;
        },
        Effect.mapError((cause) =>
          cause._tag === "ProviderAdapterTurnStartError"
            ? cause
            : new ProviderAdapter.ProviderAdapterTurnStartError({
                driver: session.driver,
                threadId: projection.thread.id,
                providerThreadId: providerThread.id,
                runId: run.id,
                cause,
                ...(ThreadAccountRouting.isRouterStallPinError(cause)
                  ? { refusedBeforePrompt: true }
                  : {}),
              }),
        ),
      );
      const deliverySession = carriesPendingContext
        ? makeDeliverySession(session, startWithHandoffs)
        : session;
      // Use the message's arrival time, so time in a queue cannot count as idle time.
      const threadIdleBeforeMessageMs =
        (deliverySession.driver !== "codex" && deliverySession.driver !== "claudeAgent") ||
        manualResume ||
        attempt.recovery !== undefined ||
        run.usageLimitContinuationOfRunId !== undefined ||
        run.restartContinuationOfRunId !== undefined ||
        slashCommand ||
        warmOnlyCompaction ||
        isBufferedProviderNotification(message)
          ? undefined
          : projection.runs.reduce<number | null>((shortest, previous) => {
              if (
                previous.id === run.id ||
                previous.startedAt === null ||
                DateTime.isGreaterThan(previous.startedAt, message.createdAt)
              )
                return shortest;
              const gap =
                previous.completedAt === null
                  ? 0
                  : Math.max(
                      0,
                      DateTime.toEpochMillis(message.createdAt) -
                        DateTime.toEpochMillis(previous.completedAt),
                    );
              return shortest === null ? gap : Math.min(shortest, gap);
            }, null);
      let submissionHeld = false;
      let submissionDelay: CodexAdmissionDelay | undefined;
      const lostTurn = () =>
        new ProviderAdapter.ProviderAdapterProtocolError({
          driver: deliverySession.driver,
          detail: "This Codex run no longer owns the turn.",
        });
      const loadRunning = projectionStore.getRun(threadId, runId).pipe(
        Effect.filterOrFail((current) => current !== undefined, lostTurn),
        Effect.filterOrFail(
          (current) => current.status === "running" && current.activeAttemptId === attempt.id,
          lostTurn,
        ),
      );
      // Moves a running start back to `starting` with a hold, before Codex received the prompt.
      const parkCodexRun = Effect.fnUntraced(function* (
        holdFields: Omit<CodexUsageHold, "token">,
        nextCheckAt: string,
      ) {
        const { codexSubmissionAttemptId: _submission, ...parkedRun } = yield* loadRunning;
        const id = yield* idAllocator.allocate.event({ threadId });
        const heldAt = yield* DateTime.now;
        const token = run.codexUsageHold?.token ?? id;
        const hold = { ...holdFields, token };
        const codexWakeRevision = input.codexWakeRevision ?? 0;
        const committed = yield* eventSink.writeIfRunCurrent({
          threadId,
          runId,
          activeAttemptId: attempt.id,
          expectedStatus: "running",
          events: [
            {
              id,
              type: "run.updated",
              threadId,
              runId,
              occurredAt: heldAt,
              payload: {
                ...parkedRun,
                status: "starting",
                startedAt: run.startedAt,
                codexUsageHold: hold,
              },
            },
            {
              id: yield* idAllocator.allocate.event({ threadId }),
              type: "run-attempt.updated",
              threadId,
              runId,
              occurredAt: heldAt,
              payload: attempt,
            },
            {
              id: yield* idAllocator.allocate.event({ threadId }),
              type: "node.updated",
              threadId,
              runId,
              occurredAt: heldAt,
              payload: rootNode,
            },
          ],
          effects:
            run.codexUsageHold == null
              ? [
                  codexHoldStartEffect({
                    threadId,
                    runId,
                    attemptId: attempt.id,
                    token,
                    nextCheckAt,
                    codexWakeRevision,
                  }),
                ]
              : [],
        });
        submissionHeld = committed.committed;
        if (submissionHeld && run.codexUsageHold != null) {
          submissionDelay = {
            _tag: "CodexAdmissionDelay",
            availableAt: DateTime.makeUnsafe(nextCheckAt),
            codexWakeRevision,
          };
        }
      });
      const beforeCodexSubmission = Effect.fnUntraced(
        function* () {
          const paused = (yield* settings.getSettings).codexPaused;
          if (!paused && run.codexUsageHold == null) return;
          const current = yield* loadRunning;
          if (
            !paused &&
            (current.codexSubmissionAttemptId !== attempt.id || current.codexUsageHold != null)
          ) {
            // From this point a lost reply is ambiguous. Recovery may replay only a start that still owns its hold.
            const submitted = yield* eventSink.writeIfRunCurrent({
              threadId,
              runId,
              activeAttemptId: attempt.id,
              expectedStatus: "running",
              expectedCodexHoldToken: run.codexUsageHold!.token,
              events: [
                {
                  id: yield* idAllocator.allocate.event({ threadId }),
                  type: "run.updated",
                  threadId,
                  runId,
                  occurredAt: yield* DateTime.now,
                  payload: {
                    ...current,
                    codexUsageHold: null,
                    codexSubmissionAttemptId: attempt.id,
                  },
                },
              ],
            });
            if (!submitted.committed) return yield* lostTurn();
          }
          // The marker write may have yielded to a pause. Read again before handing off to the RPC.
          if (!paused && !(yield* settings.getSettings).codexPaused) return;
          yield* parkCodexRun({ reason: "paused", resetAt: null }, "9999-12-31T00:00:00.000Z");
          return yield* new ProviderAdapter.ProviderAdapterProtocolError({
            driver: deliverySession.driver,
            detail: "Codex is paused.",
            reason: "codex_submission_held",
          });
        },
        Effect.mapError((cause) =>
          // Keep the held reason on top, where refusal checks look first.
          isProviderAdapterProtocolError(cause)
            ? cause
            : new ProviderAdapter.ProviderAdapterProtocolError({
                driver: deliverySession.driver,
                detail: cause.message,
                cause,
              }),
        ),
      );
      const parkCodexSubmission = Effect.fnUntraced(
        function* (rejection: { readonly resetAt: string | null }) {
          yield* loadRunning;
          const preferences = yield* settings.getSettings;
          const thread = (yield* projectionStore.getThreadRecords(threadId, [])).thread;
          const now = DateTime.toEpochMillis(yield* DateTime.now);
          const admission = codexUsageAdmission({
            now,
            paused: preferences.codexPaused,
            wait: codexThreadFunding(thread).wait,
            priorQuotaHold:
              run.codexUsageHold?.expectedResetAt === undefined &&
              (run.codexUsageHold?.reason === "usage-limit" ||
                run.codexUsageHold?.quotaLimited === true),
            quota: {
              status: "limited",
              resetAt: rejection.resetAt,
              ...(admittedCodexContext === undefined
                ? {}
                : {
                    context: admittedCodexContext,
                    // The refusal is the evidence: it lasts to its reset, or one recheck.
                    evidenceExpiresAt:
                      admittedCodexContext.route === "hub"
                        ? hubCodexEvidenceDeadline(now, rejection.resetAt)
                        : (rejection.resetAt ??
                          DateTime.formatIso(DateTime.makeUnsafe(now + CODEX_USAGE_RECHECK_MS))),
                  }),
            },
          });
          if (admission.kind !== "hold") return;
          yield* parkCodexRun(admission.hold, admission.nextCheckAt);
          return yield* new ProviderAdapter.ProviderAdapterProtocolError({
            driver: deliverySession.driver,
            detail: "Codex refused the turn with a usage limit before accepting it.",
            reason: "codex_submission_held",
          });
        },
        Effect.mapError((cause) =>
          // Keep the held reason on top, where refusal checks look first.
          isProviderAdapterProtocolError(cause)
            ? cause
            : new ProviderAdapter.ProviderAdapterProtocolError({
                driver: deliverySession.driver,
                detail: cause.message,
                cause,
              }),
        ),
      );
      const sizedHandoff =
        session.driver === "codex" &&
        (effectiveHandoffs.length > 0 || retryHandoff.handoffs.length > 0);
      const includeQueuedReports =
        runningRun.batchQueuedReports === true && deliverySession === session;
      const prepareProviderInput =
        !slashCommand &&
        !isBufferedProviderNotification(message) &&
        attempt.recovery === undefined &&
        unsentResumeMessage === undefined;
      const previousPromptCacheTtlMs =
        deliverySession.driver === "claudeAgent" && sameNativeThread
          ? previousNativePromptCacheTtl(projection, loadedProviderThread)
          : undefined;
      // Read last, so a steer edited or cancelled during startup is not sent as it was.
      const alone = {
        steers: [],
        promptText: userText,
        attachments: promptAttachments,
        attachedTexts,
      };
      const prompt =
        attempt.reason === "initial" &&
        !manualResume &&
        !ownText &&
        // Handoff sizing is already final. Send late Codex steers on the running turn instead.
        !sizedHandoff &&
        unsentResumeMessage === undefined &&
        run.outputSchema === undefined &&
        run.restartContinuationOfRunId === undefined
          ? yield* joinWaitingSteers({
              ...alone,
              run,
              attemptId: attempt.id,
              providerMessage,
              session: deliverySession,
            }).pipe(
              Effect.provideService(ProjectionStore.ProjectionStoreV2, projectionStore),
              // The run is already running; left queued, they are steered in once its turn starts.
              Effect.orElseSucceed(() => alone),
            )
          : alone;
      const parkClaudeRefusal = () => {
        // Only an ordinary prompt can be replayed. A recovery or fork may have consumed
        // one-time state, including a resume fallback decided inside startTurn.
        if (
          !prepareProviderInput ||
          manualResume ||
          warmOnlyCompaction ||
          resumeFellBack ||
          recoveryTurnItem ||
          nativeForkTransfer ||
          rewoundHandoff ||
          cutTurn ||
          abandonedTurn ||
          attempt.reason !== "initial" ||
          attempt.providerTurnId ||
          run.restartContinuationOfRunId ||
          run.usageLimitContinuationOfRunId ||
          run.boundaryOffer ||
          run.steerWhenReadyRunId ||
          run.deliveryIntent === "steer" ||
          message.creationSource === "provider"
        )
          return Effect.succeed(false);
        return threadCommands
          .withLock(
            threadId,
            parkRefusedClaudeRun(
              projectionStore,
              eventSink,
              idAllocator,
              run,
              attempt,
              rootNode,
              { ...runningProviderThread, pendingBackgroundTasks },
              projection.runs,
              () =>
                threadCommands.claudeWaits.parked.set(threadId, {
                  runId,
                  sessionId: providerSessionId,
                  settings: claudeStartSettings(projection.thread),
                  revision,
                }),
            ),
          )
          .pipe(
            Effect.catchCause((cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.interrupt
                : Effect.logError("Could not queue refused Claude message", { runId, cause }).pipe(
                    Effect.as(false),
                  ),
            ),
          );
      };
      const launch = runExecution.startRootRun({
        commandId: CommandId.make(`command:effect:provider-turn.start:${run.id}`),
        appThread: projection.thread,
        providerSessionId,
        session: deliverySession,
        run: { ...runningRun, ...(run.codexUsageHold == null ? {} : { codexUsageHold: null }) },
        rootNode: runningRootNode,
        checkpointScope,
        providerThread: { ...runningProviderThread, pendingBackgroundTasks },
        attempt: runningAttempt,
        attemptId: attempt.id,
        baseline: providerSessions.holdForTurnStart(
          {
            providerSessionId,
            providerThreadId: runningProviderThread.id,
            runOrdinal: runningRun.ordinal,
          },
          baseline,
        ),
        recoverLostNativeSession,
        loadInheritedBackgroundTurnItems: runControls.loadInheritedBackgroundTurnItems,
        ...(!pendingBackgroundTasks?.length
          ? {}
          : {
              loadPendingBackgroundTasks: () =>
                runControls.loadPendingBackgroundTasks(pendingBackgroundTasks),
            }),
        relatedThreadIds: routableSubagents.flatMap((subagent) =>
          subagent.childThreadId === null ? [] : [subagent.childThreadId],
        ),
        relatedProviderThreadIds: routableSubagents.flatMap((subagent) =>
          subagent.providerThreadId === null ? [] : [subagent.providerThreadId],
        ),
        providerTurnOrdinal: nextProviderTurnOrdinal(projection, providerThread.id, attempt.id),
        resume: manualResume && unsentResumeMessage === undefined,
        nativeThreadHasTurns:
          acceptedAttempts.some(
            (source) =>
              source.nativeThreadId !== undefined &&
              source.nativeThreadId === loadedProviderThread.nativeThreadRef?.nativeId,
          ) ||
          (acceptedAttempts.length > 0 &&
            sameNativeThread &&
            !acceptedAttempts.some((source) => source.nativeThreadId !== undefined)),
        ...(previousPromptCacheTtlMs === undefined ? {} : { previousPromptCacheTtlMs }),
        ...(promptCacheExpiresAt === undefined ? {} : { promptCacheExpiresAt }),
        ...(threadIdleBeforeMessageMs === undefined
          ? {}
          : {
              threadIdleBeforeMessageMs,
              prepareTurnNotices: (context: ProviderAdapter.ProviderTurnNoticeInput) =>
                turnNotices.prepare(
                  {
                    threadId,
                    providerThreadId: runningProviderThread.id,
                    nativeThreadId: runningProviderThread.nativeThreadRef?.nativeId ?? undefined,
                  },
                  context,
                  projection.thread.needsAttention,
                  message.createdBy === "user" &&
                    message.scheduledTaskId === undefined &&
                    message.notification === undefined &&
                    message.delegatedCompletion === undefined,
                ),
            }),
        ...(warmOnlyCompaction ? { idleCompaction: true } : {}),
        ...(dropMismatchedThinking ? { dropMismatchedThinking } : {}),
        readLatestProviderTurnOrdinal: runControls.readLatestProviderTurnOrdinal,
        shouldStartProviderTurn: runControls.shouldStartProviderTurn,
        ...(deliverySession.driver === "claudeAgent" ? { parkClaudeRefusal } : {}),
        ...(deliverySession.driver === "codex"
          ? {
              beforeCodexSubmission,
              parkCodexSubmission,
              isCodexSubmissionHeld: () => submissionHeld,
            }
          : {}),
        ...(deliverySession.driver === "codex"
          ? {
              recheckCodexUsage: Effect.fnUntraced(
                function* (modelSelection: OrchestrationV2Run["modelSelection"]) {
                  const current = yield* projectionStore.getThreadRecords(threadId, []);
                  const { admission, planUsageOnly, allowCodexCredits, codexAdmission } =
                    yield* checkCodexUsage({
                      thread: current.thread,
                      modelSelection,
                      allowCredits: runningRun.allowCodexCredits,
                      refresh: true,
                      cwd: resolvedRuntimePolicy.cwd ?? undefined,
                      retry: true,
                      worker: routerWorker,
                      nativeSession: runningProviderThread.nativeThreadRef?.nativeId ?? undefined,
                    });
                  switch (admission.kind) {
                    case "allow":
                      return {
                        kind: "allow",
                        planUsageOnly,
                        allowCodexCredits,
                        codexAdmission,
                      } as const;
                    case "hold":
                      return {
                        kind: "hold",
                        nextCheckAt: admission.nextCheckAt,
                        reason: admission.hold.reason,
                      } as const;
                    case "limit":
                      return admission;
                  }
                },
                Effect.catch((cause) =>
                  Effect.logWarning("Could not recheck Codex admission", cause).pipe(
                    Effect.as({
                      kind: "allow",
                      planUsageOnly: resolvedRuntimePolicy.planUsageOnly === true,
                      allowCodexCredits: resolvedRuntimePolicy.allowCodexCredits === true,
                      // Never a live re-read: the retry launches without config, failing only where
                      // a failed read would.
                      codexAdmission: { config: undefined, nativeRoute: false },
                    } as const),
                  ),
                ),
              ),
            }
          : {}),
        ...(prepareProviderInput
          ? {
              prepareProviderInput: () =>
                threadCommands.withLock(
                  run.threadId,
                  Effect.gen(function* () {
                    if (
                      !(yield* runControls.shouldStartProviderTurn()) ||
                      (yield* runControls.hasUnpairedRunInterruptRequest())
                    )
                      return false as const;
                    const current = yield* projectionStore.getRun(run.threadId, run.id);
                    if (current === undefined) return false as const;
                    // A trial never takes an inbox item before its single-use claim.
                    if (paired) return true as const;
                    const prepared = yield* prepareQueuedAgentReportDelivery({
                      sizedHandoff:
                        sizedHandoff ||
                        (session.driver === "codex" &&
                          resumeFellBack &&
                          effectiveHandoffs.length > 0),
                      restoredInboxRunIds,
                      store: projectionStore,
                      sink: eventSink,
                      ids: idAllocator,
                      run: current,
                      message,
                      providerText: prompt.promptText,
                      leadPrefix:
                        batchText === undefined ? batchLeadPrefix(restartPrompt.firstPart) : "",
                      // Joined steers stay queued until acceptance. Do not also claim them as reports.
                      includeQueuedReports: includeQueuedReports && prompt.steers.length === 0,
                    });
                    return prepared === undefined ? (true as const) : (prepared ?? false);
                  }),
                ),
            }
          : {}),
        shouldFinalizeRun: runControls.shouldFinalizeRun,
        hasUnpairedRunInterruptRequest: runControls.hasUnpairedRunInterruptRequest,
        loadRunInterruptReason: runControls.loadRunInterruptReason,
        hasWorkspaceMoved: runControls.hasWorkspaceMoved,
        loadWorktreeHandoffTool: runControls.loadWorktreeHandoffTool,
        loadDroppedInlineHandoffs: () =>
          inlineDeliveryLock.withPermits(1)(
            Effect.sync(() => {
              promptDroppedOnTerminal = true;
              return inlineDeliveredHandoffs;
            }),
          ),
        loadUnsettledWork: runControls.loadUnsettledWork,
        ...(prompt.steers.length === 0
          ? {}
          : { onPromptAccepted: settleJoinedSteers(run, prompt.steers) }),
        message: {
          messageId: message.id,
          text: prompt.promptText,
          ...(batchTextBeforePrompt === undefined
            ? {}
            : {
                literalTextBefore:
                  projectComposerContextForProvider({
                    text: batchTextBeforePrompt,
                    records: [],
                  }).length + 2,
              }),
          ...(providerMessage.notification?.source.kind === "reporting_thread"
            ? { literalTextFrom: 0 }
            : (batchTextThroughPrompt ?? batchTextBeforeReports) === undefined
              ? {}
              : {
                  literalTextFrom: projectComposerContextForProvider({
                    text: batchTextThroughPrompt ?? batchTextBeforeReports ?? "",
                    records: providerMessage.context?.records ?? [],
                  }).length,
                }),
          attachments: prompt.attachments,
          ...(prompt.attachedTexts.length === 0 ? {} : { attachedTexts: prompt.attachedTexts }),
          ...(carriedSteerMessageIds.length === 0 ? {} : { carriedSteerMessageIds }),
          createdBy: message.createdBy,
          creationSource: message.creationSource,
          ...(message.scheduledTaskId === undefined
            ? {}
            : { scheduledTaskId: message.scheduledTaskId }),
          ...(message.senderThreadId === undefined
            ? {}
            : { senderThreadId: message.senderThreadId }),
        },
        modelSelection: run.modelSelection,
        runtimePolicy: resolvedRuntimePolicy,
      });
      return launch.pipe(
        Effect.map(() => submissionDelay),
        Effect.ensuring(
          Effect.sync(() => {
            // Provider startup and its one native-session retry are done. Event consumers
            // can outlive the turn and only need the handoffs that were actually offered.
            projection = { ...projection, contextHandoffs: [] };
          }),
        ),
      );
    });

    const sharedCheckoutRoots = Effect.fn("ProviderTurnStartService.sharedCheckoutRoots")(
      function* (project: ProjectStore.ProjectRow, policyPaths: ReadonlyArray<string>) {
        const folders = yield* projectFolders(project).pipe(
          Effect.provideService(FileSystem.FileSystem, fileSystem),
          Effect.provideService(Path.Path, path),
        );
        const paths = new Set([
          project.workspaceRoot,
          ...folders.map((folder) => folder.path),
          ...policyPaths,
        ]);
        const roots = yield* Effect.forEach(
          paths,
          (folder) => {
            const cwd = path.resolve(folder);
            return gitWorkflow.repositoryRoot(cwd).pipe(
              Effect.orElseSucceed(() => null),
              Effect.map((root) => root ?? cwd),
            );
          },
          { concurrency: 8 },
        );
        return { paths, roots };
      },
    );

    /** Fork: only a display write, so a failure never delays or fails the start it describes. */
    const reportStartHold = (run: OrchestrationV2Run, hold: DelegateStartHold | null) =>
      threadCommands
        .withLock(
          run.threadId,
          Effect.gen(function* () {
            // The run waited outside the lock, so another command may have changed it.
            const current = yield* projectionStore.getRun(run.threadId, run.id);
            const attemptId = run.activeAttemptId;
            if (
              current?.status !== "starting" ||
              attemptId === null ||
              current.activeAttemptId !== attemptId
            )
              return;
            yield* eventSink.writeIfRunCurrent({
              threadId: run.threadId,
              runId: run.id,
              activeAttemptId: attemptId,
              expectedStatus: "starting",
              expectedCodexHoldToken: run.codexUsageHold?.token ?? null,
              events: [
                {
                  type: "run.updated",
                  id: yield* idAllocator.allocate.event({ threadId: run.threadId }),
                  threadId: run.threadId,
                  runId: run.id,
                  occurredAt: yield* DateTime.now,
                  payload: {
                    ...current,
                    startHeld: hold === null ? null : { attemptId, ...hold },
                  },
                },
              ],
            });
          }),
        )
        .pipe(
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.interrupt
              : Effect.logWarning("Could not record why a start waits", { runId: run.id }, cause),
          ),
        );

    const startWithWorkspaceLease: ProviderTurnStartServiceV2Shape["start"] = Effect.fn(
      "ProviderTurnStartService.start",
    )(
      function* (input) {
        let startingRun: OrchestrationV2Run | undefined;
        const captureStartingRun = (run: OrchestrationV2Run) => {
          startingRun = run;
        };
        return yield* Effect.gen(function* () {
          // Before the launch queue and the checkout lease, so a slow hook holds up nobody else.
          if (yield* refusedByWorkHook(input)) return;
          // Storage cleanup removes worktrees under the same lease. Only startup
          // holds it; the provider turn runs after it is released.
          let { thread } = yield* projectionStore.getThreadRecords(input.threadId, []);
          let admission;
          let owner = input;
          if (input.launchSlot && isDelegatedAppThread(thread)) {
            const { runs, messages } = yield* projectionStore.getThreadRecords(
              input.threadId,
              ["runs", "messages"],
              {
                runIds: [input.runId],
                messageRunIds: [input.runId],
                messageRoles: ["user"],
              },
            );
            const run = runs[0];
            if (run && !ownsStart(input, run)) return;
            if (
              run &&
              run.activeAttemptId !== null &&
              messages.some(
                (message) => message.id === run.userMessageId && message.createdBy === "agent",
              )
            ) {
              // Ordinary starts may carry only a run ID. A permit acquired for
              // this attempt cannot start its replacement after a restart.
              owner = { ...input, attemptId: run.activeAttemptId };
              admission = yield* launches.acquire(
                run.providerInstanceId,
                thread.delegatedFrom?.threadId ?? thread.lineage.parentThreadId ?? thread.id,
                run.activeAttemptId,
                input.launchSlot,
                run.modelSelection.model,
                thread.worktreePath === null ? undefined : path.resolve(thread.worktreePath),
                (after, full) =>
                  Effect.gen(function* () {
                    if (!full && !(yield* freshCodexPlan(run.providerInstanceId))) return;
                    const projection = yield* projectionStore.getTurnStartContext(
                      input.threadId,
                      input.runId,
                    );
                    const current = projection.runs.find((r) => r.id === run.id);
                    if (
                      !current ||
                      current.status !== "starting" ||
                      current.activeAttemptId !== run.activeAttemptId
                    )
                      return;
                    const provider = projection.providerThreads.find(
                      (t) => t.id === current.providerThreadId,
                    );
                    if (provider?.driver !== "codex") return;
                    const policy = yield* runtimePolicy.resolve({
                      thread: projection.thread,
                      modelSelection: current.modelSelection,
                    });
                    const unmarked = { ...projection.thread, routerCoordinator: false };
                    const delegate = yield* isRouterDelegateRun(projectionStore, unmarked, current);
                    const worker =
                      !projection.thread.routerCoordinator &&
                      (yield* isRouterWorkerRun(
                        (messageIds) =>
                          projectionStore
                            .getThreadRecords(input.threadId, ["messages"], { messageIds })
                            .pipe(Effect.map((records) => records.messages)),
                        unmarked,
                        projection.runs,
                        current,
                        delegate,
                      ));
                    const checked = yield* checkCodexUsage({
                      thread: projection.thread,
                      modelSelection: current.modelSelection,
                      allowCredits: current.allowCodexCredits,
                      nativeSession: provider.nativeThreadRef?.nativeId ?? undefined,
                      worker,
                      cwd: policy.cwd ?? undefined,
                      refresh: true,
                      prior: current.codexUsageHold,
                      recoverAfter: after,
                    });
                    if (checked.admission.kind !== "allow" || !checked.recovered) return;
                    return yield* encodeDelegateRoute([
                      checked.admittedContext,
                      checked.recovered,
                      worker,
                      projection.thread.routerCoordinator,
                    ]);
                  }).pipe(Effect.orElseSucceed(() => undefined)),
                {
                  // Read raw: a Codex hold hides this value from readers but leaves it to clear.
                  ...(run.startHeld?.attemptId === run.activeAttemptId
                    ? { stored: run.startHeld }
                    : {}),
                  report: (hold) => reportStartHold(run, hold),
                },
              );
            }
          }
          const admissionValid = admission?.valid;
          let policyPaths: ReadonlyArray<string> = [];
          const withLease = Effect.gen(function* () {
            const project =
              thread.worktreePath === null
                ? yield* projects
                    .get(thread.projectId, { includeDeleted: true })
                    .pipe(Effect.map(Option.getOrUndefined))
                : undefined;
            const cwd = thread.worktreePath ?? project?.workspaceRoot;
            const shared = project ? yield* sharedCheckoutRoots(project, policyPaths) : undefined;
            // Settling a turn a restart cut off, or moving to a compacted session, changes what a
            // start reads, so it starts again; each can happen once.
            const startAttempt = start(owner, captureStartingRun, admissionValid, shared?.paths);
            const startSettled = startAttempt.pipe(
              Effect.filterOrElse(
                (started) => started !== CUT_TURN_SETTLED,
                () => startAttempt,
              ),
              Effect.filterOrElse(
                (started) => started !== CUT_TURN_SETTLED,
                () => startAttempt,
              ),
              Effect.map((started) => (started === CUT_TURN_SETTLED ? undefined : started)),
            );
            if (cwd === undefined) return yield* startSettled;
            const resolvedCwd = path.resolve(cwd);
            return yield* withTurnStartReservation(
              fileSystem,
              path,
              resolvedCwd,
              withTurnStartLeases(shared?.roots ?? [resolvedCwd], startSettled),
            );
          });
          // Keep the checkout's queue position across setup, without holding the git lease.
          let providerTurn = yield* withLease;
          while (
            providerTurn === RETRY_ADMISSION ||
            (providerTurn && ("retryCheckout" in providerTurn || "worktreeSetup" in providerTurn))
          ) {
            if (providerTurn === RETRY_ADMISSION) {
              if (!admission) return;
              yield* admission.retry;
            } else if (providerTurn.retryCheckout !== undefined) {
              thread = providerTurn.retryCheckout.thread;
              // A policy override can name a cwd outside the project. Lease it on retry, but
              // resolve grants again under the new leases in case a folder was removed.
              policyPaths = providerTurn.retryCheckout.policyPaths;
            } else if (!(yield* providerTurn.worktreeSetup)) return;
            providerTurn = yield* withLease;
          }
          // Fork: a held Codex start returns its delay for the outbox to wake it.
          if (providerTurn !== undefined && "availableAt" in providerTurn) return providerTurn;
          if (providerTurn !== undefined) {
            // Run execution owns finalization after the running write. A later
            // failure must not settle a replacement attempt committed by steering.
            return yield* providerTurn.pipe(
              Effect.catchCauseIf(
                (cause) => !Cause.hasInterruptsOnly(cause),
                (cause) =>
                  Effect.logWarning(
                    "Run execution failed after starting",
                    { runId: input.runId },
                    cause,
                  ),
              ),
            );
          }
        }).pipe(
          Effect.scoped,
          Effect.catchCauseIf(
            (cause) => !Cause.hasInterruptsOnly(cause),
            (cause) =>
              Effect.fail(
                new ProviderTurnStartError({
                  runId: input.runId,
                  cause: Cause.squash(cause),
                  ...(startingRun?.activeAttemptId == null || startingRun.rootNodeId == null
                    ? {}
                    : {
                        attemptId: startingRun.activeAttemptId,
                        rootNodeId: startingRun.rootNodeId,
                      }),
                }),
              ),
          ),
        );
      },
      (effect, input) =>
        effect.pipe(
          Effect.mapError((cause) =>
            isProviderTurnStartError(cause)
              ? cause
              : new ProviderTurnStartError({ runId: input.runId, cause }),
          ),
        ),
    );
    return ProviderTurnStartServiceV2.of({
      start: startWithWorkspaceLease,
      failStartingRun: Effect.fn("ProviderTurnStartService.failStartingRun")(
        function* ({ threadId, runId, attemptId, rootNodeId, message, unreleasedProviderThread }) {
          const projection = yield* projectionStore.getTurnStartContext(threadId, runId);
          const run = projection.runs.find((candidate) => candidate.id === runId);
          if (
            run === undefined ||
            run.status !== "starting" ||
            run.activeAttemptId !== attemptId ||
            run.rootNodeId !== rootNodeId
          )
            return;
          const rootNode = projection.nodes.find((candidate) => candidate.id === run.rootNodeId);
          const attempt = projection.attempts.find(
            (candidate) => candidate.id === run.activeAttemptId,
          );
          if (rootNode === undefined || attempt === undefined) {
            return yield* new ProviderTurnStartRunStateMissingError({ runId });
          }
          const now = yield* DateTime.now;
          const providerThread =
            unreleasedProviderThread === undefined
              ? undefined
              : projection.providerThreads.find(
                  (candidate) => candidate.id === unreleasedProviderThread.id,
                );
          yield* writeBeforeStart({
            run,
            rootNode,
            attempt,
            turnItems: projection.turnItems,
            signal: "provider-turn-start-failure",
            status: "failed",
            now,
            ...(unreleasedProviderThread === undefined || providerThread === undefined
              ? {}
              : {
                  providerThreadUpdate: {
                    ...providerThread,
                    providerInstanceId: unreleasedProviderThread.providerInstanceId,
                    providerSessionId: unreleasedProviderThread.providerSessionId,
                    updatedAt: now,
                  },
                }),
            providerInstanceId: run.providerInstanceId,
            itemProviderThreadId: run.providerThreadId,
            item: {
              type: "error",
              title: "Turn failed to start",
              failure: makeProviderFailure({ message: message ?? START_GAVE_UP_MESSAGE }),
            },
          });
        },
        (effect, { runId }) =>
          effect.pipe(
            Effect.mapError((cause) =>
              isProviderTurnStartRunStateMissingError(cause)
                ? cause
                : new ProviderTurnStartError({ runId, cause }),
            ),
          ),
      ),
    });
  }),
);
