import { graphemePrefix } from "@t3tools/shared/graphemes";

import {
  CommandId,
  MessageId,
  NodeId,
  TurnItemId,
  ThreadId,
  type RunId,
  type ProjectId,
} from "@t3tools/contracts/baseSchemas";
import type { ProviderOptionDescriptor, ProviderOptionSelection } from "@t3tools/contracts/model";
import type { ModelSelection, McpModelSelection } from "@t3tools/contracts/modelSelection";
import {
  isMovedThreadId,
  sideChatContextThreadId,
  idleCompactionOf,
  isOrchestrationV2WorkActive,
  latestProviderTurnForAttempt,
  liveQuestionRequestIds,
  type OrchestrationV2ForceStopThreadResult,
  type OrchestrationV2Run,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadShell,
  type OrchestrationV2ThreadLaunchWorkspaceStrategy,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import {
  ORCHESTRATOR_MCP_RUNNING_TASK_NEXT,
  OrchestratorMcpFailure,
  orchestratorMcpThreadMovedTo,
  orchestratorMcpThreadReadOnly,
  type OrchestratorMcpCapabilitiesInput,
  type OrchestratorMcpCapabilitiesResult,
  type OrchestratorMcpModelOption,
  type OrchestratorMcpCreateThreadsInput,
  type OrchestratorMcpCreateThreadsResult,
  type OrchestratorMcpCreatedThread,
  type OrchestratorMcpDelegateTaskInput,
  type OrchestratorMcpDelegateTaskResult,
  type OrchestratorMcpDeleteScheduledTaskInput,
  type OrchestratorMcpRequestSecretInput,
  type OrchestratorMcpRequestSecretResult,
  type OrchestratorMcpDeleteScheduledTaskResult,
  type OrchestratorMcpListScheduledTasksResult,
  type OrchestratorMcpScheduledTask,
  type OrchestratorMcpScheduleTaskInput,
  type OrchestratorMcpScheduleTaskResult,
  type OrchestratorMcpTarget,
  type OrchestratorMcpTaskCancelInput,
  type OrchestratorMcpTaskCancelResult,
  type OrchestratorMcpUpdateScheduledTaskInput,
  type OrchestratorMcpListScheduledTasksInput,
  type OrchestratorMcpThreadDetail,
  type OrchestratorMcpThreadForceStopInput,
  type OrchestratorMcpThreadInterruptInput,
  type OrchestratorMcpThreadInterruptResult,
  type OrchestratorMcpThreadListInput,
  type OrchestratorMcpThreadListItem,
  type OrchestratorMcpThreadListResult,
  type OrchestratorMcpThreadListRow,
  type OrchestratorMcpThreadReadInput,
  type OrchestratorMcpThreadReadItem,
  type OrchestratorMcpThreadReadPage,
  type OrchestratorMcpThreadReadResult,
  type OrchestratorMcpThreadRun,
  type OrchestratorMcpThreadSendInput,
  type OrchestratorMcpThreadSendResult,
  type OrchestratorMcpThreadTimelineItem,
  type OrchestratorMcpThreadWaitInput,
  type OrchestratorMcpThreadWaitResult,
  type OrchestratorMcpRunStartOutcome,
  type OrchestratorMcpThreadDelegateInput,
  type OrchestratorMcpThreadDelegateResult,
  type OrchestratorMcpThreadPathMatch,
} from "@t3tools/contracts/orchestratorMcp";
import { ProviderDriverKind, type ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  type ProviderInteractionMode,
  type RuntimeMode,
  ProviderRequestKind,
} from "@t3tools/contracts/providerPolicy";
import {
  type ScheduledTask,
  type ScheduledTaskUpsertInput,
  scheduledTaskEffectiveSendMode,
  scheduledTaskThreadMode,
} from "@t3tools/contracts/scheduledTask";
import { SECRET_REQUEST_UNSAVED_NOTE } from "@t3tools/contracts/secretRequest";
import {
  isProviderAvailable,
  type ServerProvider,
  type ServerProviderModel,
} from "@t3tools/contracts/server";
import {
  resolveProjectProviderInstanceEnabled,
  type ServerSettings as ServerSettingsValues,
} from "@t3tools/contracts/settings";
import { claudeWaitOf } from "@t3tools/contracts/claudeKeepWarm.fork";
import { canonicalJsonDigest } from "@t3tools/contracts/canonicalDigest";
import {
  threadAccountChoiceFor,
  threadAccountChoiceStalls,
  threadAccountMoveSent,
} from "@t3tools/contracts/threadAccount.fork";
import { isUnfinishedIdleCompactionRun } from "@t3tools/contracts/idleCompactionRun.fork";
import { expandAssistantCitationsForProvider } from "@t3tools/shared/assistantCitations";
import {
  getProviderOptionCurrentValue,
  selectableProviderOptionChoices,
  withLegacyUltracodeEffort,
} from "@t3tools/shared/model";
import { foldSearchText } from "@t3tools/shared/path";
import {
  backgroundWorkHoldsCompletion,
  awaitedBackgroundWorkHolds,
  taskBackgroundWork,
} from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import { runRanAfter } from "@t3tools/shared/orchestrationV2ThreadError";
import { replaceHiddenModel } from "@t3tools/shared/listedModels";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import { resolveModelFavoriteSlug } from "@t3tools/shared/serverSettings";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import { threadPullRequestUpdatedAtMs } from "@t3tools/shared/threadPullRequests";
import { fileChangeOperation } from "@t3tools/shared/toolActivity";
import { isModelFamilyAlias, resolveFamilyAlias } from "@t3tools/shared/latestModel";
import {
  normalizeThreadPullRequestKey,
  visibleThreadPullRequests,
} from "../sourceControl/threadPullRequests.ts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Semaphore from "effect/Semaphore";

import * as ServerConfig from "../config.ts";
import * as ContextHandoffService from "../orchestration-v2/ContextHandoffService.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import {
  SUBAGENT_RESULT_TURN_ITEM_TYPES,
  subagentResultForRun,
  subagentStopNotice,
  delegatedTaskProgress,
  delegatedTaskReportRuns,
  monitorUpdateRunIds,
} from "@t3tools/provider-core/server/subagentProjection";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import {
  DispatchModeLimit,
  type DispatchModeRefusal,
  canDeliverReportTo,
  isSubagentParentMessage,
} from "../orchestration-v2/DispatchModeLimit.ts";
import type {
  ProjectionRecordField,
  ProjectionRecordFilter,
} from "../orchestration-v2/ProjectionStore.ts";
import {
  delegatedTaskAwaitsWork,
  delegatedTaskResultRun,
  delegatedTaskRuns,
  runOutcome,
  cancelledBeforeStart,
} from "../orchestration-v2/RestartBackgroundNote.ts";
import { finishedReportToNoticeMessageId } from "../orchestration-v2/ReportToNotices.fork.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { placeholderThreadTitle } from "../orchestration-v2/placeholderThreadTitle.ts";
import { firstLineTitle } from "./firstLineTitle.ts";
import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import { isSnoozed } from "../orchestration-v2/ThreadSettlementService.ts";
import { userFacingDispatchErrorMessage } from "../orchestration-v2/UserFacingErrors.ts";
import { unreadFyiCountField } from "../orchestration-v2/FyiInbox.fork.ts";
import { ATTACHED_FYI_TITLE } from "../orchestration-v2/FyiTimeline.fork.ts";
import {
  followUpOwnedRuns,
  promotionReceipt,
} from "../orchestration-v2/FollowUpRunOwnership.fork.ts";
import { canonicalAbsolutePath } from "../orchestration-v2/threadPathUse.fork.ts";
import { activeStartHold, startHoldNotice } from "../orchestration-v2/StartHold.fork.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ThreadAccountRouting from "../provider/ThreadAccountRouting.fork.ts";
import {
  ClaudeKeepWarm,
  routerHoldFollowsTurn,
  routerHoldOutcome,
} from "../provider/ClaudeKeepWarm.fork.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  callerThread,
  clientModeCeiling,
  type McpInvocationScope,
  type McpThreadInvocationScope,
  requireThreadScope,
  threadLinkFor,
} from "./McpInvocationContext.ts";
import * as SpawnGroup from "./spawnGroup.ts";
import { ambiguousMessage, findNearMiss, nearMissHint } from "./shortIds.fork.ts";
import * as Metrics from "../observability/Metrics.ts";
import * as HistoryReads from "../diagnostics/HistoryReads.ts";
import {
  interactionModeRank,
  refuseAgentModePick,
  resolveInteractionMode,
  resolveRuntimeMode,
  runtimeModeRank,
  taskPrompt,
  withoutAgentModePicks,
} from "./delegatedTaskModes.ts";
import { effortHint, sendOptionProblem } from "./dispatchOptions.fork.ts";
import {
  assertSendableThread,
  DEFAULT_WAIT_TIMEOUT_MS,
  MAX_WAIT_TIMEOUT_MS,
  assertTargetWithinLimits,
  isLiveCallerShell,
  launchCommandId,
  readableDelegatedTaskId,
  targetRequired,
  threadNotFound,
  validateThreadWaitTimeoutMs,
} from "./threadAccess.ts";
import { cancelRunKey, cancelRunReceipt, unboundRun } from "./taskRunCancel.fork.ts";
import * as FamilyAliases from "./modelFamilyAliases.fork.ts";
import {
  delegatedTaskAddresses,
  exactDelegatedNodeId,
  findScheduledTask,
  prefixlessDelegatedThreadId,
  readThreadAddressLink,
  scheduledTaskNearMiss,
  trailingIdMatches,
} from "./mcpAddresses.fork.ts";
import {
  queuedReceiptOutcome,
  observeRunStart,
  observeRunReceipt,
  runReceiptStatus,
  startupOutcomeInEnvironment,
  holdActionInEnvironment,
  withDelegateStartOutcome,
  isTerminalTaskStatus,
} from "./RunStartOutcome.fork.ts";
import { followStartAccount, withStartAccount } from "./StartAccount.fork.ts";
import { summarizeRunUsage } from "./runUsage.fork.ts";
import { launchOwnerInspector, reportOnChoiceOf, resolveReportTo } from "./reportTo.fork.ts";
import { assertNotLinked } from "./linkOrigin.ts";
import { WITHHELD, withoutWebhookUrlToken } from "../scheduledTasks/webhookUrlToken.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as PeerForwarding from "../peer/PeerForwarding.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import * as ThreadAccountService from "../usage/ThreadAccountService.fork.ts";
import { codexUsageFields } from "../usage/codexThreadFunding.fork.ts";
import { checkCodexFunding, refuseBoundTaskFunding } from "./codexFundingAccess.fork.ts";
import { CurrentAgentWork } from "../workHook/agentWork.fork.ts";

const DEFAULT_SECRET_REQUEST_TIMEOUT_MS = 10 * 60 * 1_000;
const MAX_SECRET_REQUEST_TIMEOUT_MS = 60 * 60 * 1_000;
const TASK_WAKE_EVENTS = [
  { thread: "parent", eventType: "subagent.updated" },
  { thread: "child", eventType: "run.updated" },
  { thread: "child", eventType: "subagent.updated" },
  { thread: "child", eventType: "provider-thread.updated" },
  { thread: "child", eventType: "runtime-request.updated" },
] as const;
const SECRET_REQUEST_POLL_INTERVAL_MS = 500;
const SECRET_REQUEST_STEER_DELIVERY_WAIT_MS = 500;
const MAX_LISTED_TASKS = 10;
const DEFAULT_THREAD_LIST_LIMIT = 10;
const DEFAULT_THREAD_READ_LIMIT = 10;
const DEFAULT_THREAD_RUN_LIMIT = 1;
const DEFAULT_THREAD_ITEM_MAX_CHARS = 500;
const THREAD_READ_TRUNCATED_NOTE =
  "Some items are cut off (`textTruncated`). For the rest, raise `maxCharsPerItem`, or read again with that `itemId` and `textOffset=nextTextOffset`.";
const THREAD_PULL_REQUEST_PREVIEW_LIMIT = 5;
// Claude Code saves MCP results over ~25k tokens to a file instead of showing them. Bytes, not
// chars: CJK text runs near one token per char, which a char budget lets through at 30k tokens.
const THREAD_RESULT_MAX_BYTES = 30_000;

function promptTitle(prompt: string): string {
  return graphemePrefix(firstLineTitle(prompt) ?? "", 80);
}

interface ResolvedTarget {
  readonly modelSelection: ModelSelection;
  readonly supportedRuntimeModes: ReadonlyArray<RuntimeMode> | undefined;
}

export interface OrchestratorMcpServiceShape {
  readonly capabilities: (
    scope: McpInvocationScope,
    input?: OrchestratorMcpCapabilitiesInput,
  ) => Effect.Effect<OrchestratorMcpCapabilitiesResult, OrchestratorMcpFailure>;
  readonly delegateTask: (
    scope: McpInvocationScope,
    input: OrchestratorMcpDelegateTaskInput,
  ) => Effect.Effect<OrchestratorMcpDelegateTaskResult, OrchestratorMcpFailure>;
  /** Fork: starts a task under a named parent thread for a caller outside any thread. */
  readonly delegateForThread: (
    scope: McpInvocationScope,
    input: OrchestratorMcpThreadDelegateInput,
  ) => Effect.Effect<OrchestratorMcpThreadDelegateResult, OrchestratorMcpFailure>;
  readonly taskStatus: (
    scope: McpInvocationScope,
    taskId: NodeId,
  ) => Effect.Effect<OrchestratorMcpDelegateTaskResult, OrchestratorMcpFailure>;
  readonly cancelTask: (
    scope: McpInvocationScope,
    input: OrchestratorMcpTaskCancelInput,
  ) => Effect.Effect<OrchestratorMcpTaskCancelResult, OrchestratorMcpFailure>;
  readonly createThreads: (
    scope: McpInvocationScope,
    input: OrchestratorMcpCreateThreadsInput,
  ) => Effect.Effect<OrchestratorMcpCreateThreadsResult, OrchestratorMcpFailure>;
  readonly scheduleTask: (
    scope: McpInvocationScope,
    input: OrchestratorMcpScheduleTaskInput,
  ) => Effect.Effect<OrchestratorMcpScheduleTaskResult, OrchestratorMcpFailure>;
  readonly listScheduledTasks: (
    scope: McpInvocationScope,
    input: OrchestratorMcpListScheduledTasksInput,
  ) => Effect.Effect<OrchestratorMcpListScheduledTasksResult, OrchestratorMcpFailure>;
  readonly updateScheduledTask: (
    scope: McpInvocationScope,
    input: OrchestratorMcpUpdateScheduledTaskInput,
  ) => Effect.Effect<OrchestratorMcpScheduleTaskResult, OrchestratorMcpFailure>;
  readonly deleteScheduledTask: (
    scope: McpInvocationScope,
    input: OrchestratorMcpDeleteScheduledTaskInput,
  ) => Effect.Effect<OrchestratorMcpDeleteScheduledTaskResult, OrchestratorMcpFailure>;
  /** Only status reaches the agent, never this value. */
  readonly requestSecret: (
    scope: McpInvocationScope,
    input: OrchestratorMcpRequestSecretInput,
  ) => Effect.Effect<OrchestratorMcpRequestSecretResult, OrchestratorMcpFailure>;
  readonly listThreads: (
    scope: McpInvocationScope,
    input: OrchestratorMcpThreadListInput,
  ) => Effect.Effect<OrchestratorMcpThreadListResult, OrchestratorMcpFailure>;
  readonly readThread: (
    scope: McpInvocationScope,
    input: OrchestratorMcpThreadReadInput,
  ) => Effect.Effect<OrchestratorMcpThreadReadPage, OrchestratorMcpFailure>;
  readonly sendToThread: (
    scope: McpInvocationScope,
    input: OrchestratorMcpThreadSendInput & { readonly alias?: string },
  ) => Effect.Effect<OrchestratorMcpThreadSendResult, OrchestratorMcpFailure>;
  readonly waitForThread: (
    scope: McpInvocationScope,
    input: OrchestratorMcpThreadWaitInput,
  ) => Effect.Effect<OrchestratorMcpThreadWaitResult, OrchestratorMcpFailure>;
  readonly interruptThread: (
    scope: McpInvocationScope,
    input: OrchestratorMcpThreadInterruptInput & { readonly exactRun?: true },
  ) => Effect.Effect<OrchestratorMcpThreadInterruptResult, OrchestratorMcpFailure>;
  readonly forceStopThread: (
    scope: McpInvocationScope,
    input: OrchestratorMcpThreadForceStopInput,
  ) => Effect.Effect<OrchestrationV2ForceStopThreadResult, OrchestratorMcpFailure>;
}

export class OrchestratorMcpService extends Context.Service<
  OrchestratorMcpService,
  OrchestratorMcpServiceShape
>()("t3/mcp/OrchestratorMcpService") {}

export const isThreadManagementError = Schema.is(ThreadManagementService.ThreadManagementError);

function failure(code: OrchestratorMcpFailure["code"], message: string): OrchestratorMcpFailure {
  return new OrchestratorMcpFailure({ code, message });
}

/** Background work as the optional result field carries it: absent when there is none. */
function backgroundWorkField(tasks: Parameters<typeof taskBackgroundWork>[0]): {
  readonly backgroundWork?: ReturnType<typeof taskBackgroundWork>;
} {
  const backgroundWork = taskBackgroundWork(tasks);
  return backgroundWork.length === 0 ? {} : { backgroundWork };
}

export function threadManagementFailure(error: unknown): OrchestratorMcpFailure {
  if (!isThreadManagementError(error)) return failure("orchestration_error", errorMessage(error));
  switch (error._tag) {
    case "ThreadManagementThreadNotFoundError":
      return failure("thread_not_found", error.message);
    case "ThreadManagementRunNotFoundError":
      return failure("run_not_found", error.message);
    case "ThreadManagementThreadArchivedError":
    case "ThreadManagementContextPolicyError":
    case "ThreadManagementWorktreeRestoreError":
      return failure("thread_not_sendable", error.message);
    case "ThreadManagementNoSteerableRunError":
      return failure(
        "thread_not_sendable",
        `${error.message} Send with mode: "auto" to start a new turn there.`,
      );
    case "ThreadManagementRunOutputRejectedError":
      return failure("invalid_request", error.message);
    case "ThreadManagementThreadNotInterruptibleError":
      return failure("thread_not_interruptible", error.message);
    case "ThreadManagementProjectionLoadError":
    case "ThreadManagementProjectThreadsListError":
    case "ThreadManagementDurableRunProjectionError":
      return failure("orchestration_error", error.message);
    case "ThreadManagementProviderInstanceDisabledError":
      return failure("invalid_request", error.message);
  }
}

// Without a reason, a Stop reads as the user's (see RUN_STOPPED_BY_USER_REASON).
function agentStopReason(reason: string | undefined): string {
  return reason === undefined ? "Stopped by an agent" : `Stopped by an agent: ${reason}`;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function scheduledTaskSummary(task: ScheduledTask, mayRun: boolean): OrchestratorMcpScheduledTask {
  return {
    scheduledTaskId: task.id,
    title: task.title,
    prompt: task.prompt,
    enabled: task.enabled,
    projectId: task.projectId,
    boundThreadId: task.threadId,
    freshSession: scheduledTaskThreadMode(task) === "fresh_session",
    // A fresh-session or new-thread task always queues; the stored mode returns with `continue`.
    sendMode: scheduledTaskEffectiveSendMode(task),
    schedule: task.schedule,
    nextRunAt: task.nextRunAt,
    lastRunStatus:
      task.lastRunStatus === "succeeded" && (task.lastRunQueued || task.lastRunInProgress)
        ? "running"
        : task.lastRunStatus,
    ...(task.lastRunQueued ? { lastRunQueued: true } : {}),
    ...(task.webhook?.url == null || !mayRun || task.blockedByPolicy !== undefined
      ? {}
      : { webhookUrl: task.webhook.url }),
    ...(task.webhook === undefined
      ? {}
      : { webhookSignature: task.webhook.hasSecret ? "set" : "none" }),
    ...(task.blockedByPolicy === undefined ? {} : { blockedByPolicy: task.blockedByPolicy }),
    ...(task.followLatestModel ? { followLatestModel: true } : {}),
    ...(task.planUsageOnly ? { planUsageOnly: true } : {}),
    ...codexUsageFields(task),
    ...(task.reportTo === undefined
      ? {}
      : { reportTo: task.reportTo.threadId, reportOn: reportOnChoiceOf(task.reportTo) }),
    modelSelection: task.modelSelection,
    ...(task.script === undefined
      ? {}
      : {
          script: {
            lastCheck:
              task.script.lastCheck === null
                ? null
                : {
                    at: task.script.lastCheck.at,
                    outcome: task.script.lastCheck.outcome,
                    message: task.script.lastCheck.message,
                  },
          },
        }),
  };
}

// Fork: a check script runs commands as the server, as the editor's terminal scope guards.
const scriptNeedsFullAccess = (
  script: string | null | undefined,
  limits: { readonly runtimeMode: string; readonly interactionMode: string },
) =>
  script === undefined ||
  (limits.runtimeMode === "full-access" && limits.interactionMode === "default")
    ? Effect.void
    : Effect.fail(
        new OrchestratorMcpFailure({
          code: "capability_denied",
          message: "Setting or removing a check script needs a full-access/default calling thread.",
        }),
      );

/**
 * Large catalogs (OpenCode, Cursor, Pi) can list hundreds of models, so agents
 * get a short list by default and search for the rest. These providers have
 * small official catalogs, so all their current models are listed.
 */
const FULL_CATALOG_DRIVERS: ReadonlySet<string> = new Set(["codex", "claudeAgent", "muse"]);
const LISTED_MODEL_LIMIT = 8;

type ModelPreferences =
  | { readonly hiddenModels: ReadonlyArray<string>; readonly modelOrder: ReadonlyArray<string> }
  | undefined;

/** The models the user has not hidden, in their chosen order. */
function visibleModels(provider: ServerProvider, preferences: ModelPreferences) {
  const order = preferences?.modelOrder ?? [];
  const rank = new Map(order.map((slug, index) => [slug, index]));
  const rankOf = (model: ServerProviderModel) => rank.get(model.slug) ?? order.length;
  return provider.models
    .filter((model) => model.isCustom || !preferences?.hiddenModels?.includes(model.slug))
    .toSorted((a, b) => rankOf(a) - rankOf(b));
}

/**
 * Lists visible models, keeping pinned models and limiting large catalogs by default.
 * Whole provider words select the provider; partial words filter models when any match.
 */
function listCapabilityModels(input: {
  readonly provider: ServerProvider;
  readonly preferences: ModelPreferences;
  readonly isPinned: (model: ServerProviderModel) => boolean;
  readonly isInherited: (model: ServerProviderModel) => boolean;
  readonly searchTerms: ReadonlyArray<string>;
}) {
  const visible = visibleModels(input.provider, input.preferences)
    // Fork: a retired ID a CLI Proxy hub answers with another model is not a model of its own.
    .filter((model) => model.servedBy === undefined || input.isInherited(model));
  const { instanceId, driver, displayName } = input.provider;
  const providerText = foldSearchText(`${instanceId} ${driver} ${displayName ?? ""}`);
  // Whole ids like "codex-work" and their parts both name the provider.
  const providerWords = new Set([
    ...providerText.split(/\s+/),
    ...providerText.split(/[^\p{L}\p{N}\p{M}]+/u),
  ]);
  const modelText = (model: ServerProviderModel) =>
    foldSearchText(`${model.slug} ${model.name} ${model.subProvider ?? ""}`);
  // Part of a provider word ("agent" in "claudeAgent") names the provider unless a model matches it.
  const modelTerms = input.searchTerms.filter(
    (term) =>
      !providerWords.has(term) &&
      (!providerText.includes(term) || visible.some((model) => modelText(model).includes(term))),
  );
  if (modelTerms.length > 0) {
    const matches = visible.filter((model) => {
      const text = modelText(model);
      return modelTerms.every((term) => text.includes(term));
    });
    const listed = matches.slice(0, LISTED_MODEL_LIMIT);
    return { listed, omitted: matches.length - listed.length };
  }
  const current = visible.filter((model) => !model.isLegacy);
  const shown = new Set(
    FULL_CATALOG_DRIVERS.has(input.provider.driver)
      ? current
      : current.slice(0, LISTED_MODEL_LIMIT),
  );
  const listed = visible.filter((model) => input.isPinned(model) || shown.has(model));
  return { listed, omitted: visible.length - listed.length };
}

/** Names advertised slugs to retry with: same last `/` segment first, else a short list. */
function advertisedModelsHint(models: ReadonlyArray<ServerProviderModel>, requested: string) {
  if (models.length === 0) return "The provider lists no models.";
  const lastSegment = (slug: string) => slug.slice(slug.lastIndexOf("/") + 1).toLowerCase();
  const wanted = lastSegment(requested);
  const close = models.filter((model) => lastSegment(model.slug) === wanted);
  if (close.length > 0) {
    return `Did you mean ${close
      .slice(0, LISTED_MODEL_LIMIT)
      .map((model) => model.slug)
      .join(", ")}?`;
  }
  const listed = models
    .toSorted((a, b) => Number(a.isLegacy ?? false) - Number(b.isLegacy ?? false))
    .slice(0, LISTED_MODEL_LIMIT);
  const omitted = models.length - listed.length;
  return `Advertised models: ${listed.map((model) => model.slug).join(", ")}${
    omitted > 0 ? ` and ${omitted} more; orchestrator_capabilities with search finds them` : ""
  }.`;
}

/** Option ids and allowed values are all a delegating agent needs; labels are UI copy. */
function capabilityModelOption(descriptor: ProviderOptionDescriptor): OrchestratorMcpModelOption {
  const defaultValue = getProviderOptionCurrentValue(descriptor);
  return {
    id: descriptor.id,
    values:
      descriptor.type === "boolean"
        ? [false, true]
        : selectableProviderOptionChoices(descriptor).map((choice) => choice.id),
    ...(defaultValue === undefined ? {} : { default: defaultValue }),
  };
}

const ACP_DRIVER_KIND = ProviderDriverKind.make("acpRegistry");

const advertisedModel = (provider: ServerProvider, model: string) =>
  provider.models.find((candidate) => candidate.slug === model) ??
  provider.models.find((candidate) =>
    candidate.aliases?.some((alias) => alias.toLowerCase() === model.toLowerCase()),
  );

/** Antigravity 1.3 IDs append the thinking level (`gemini-3.8-flash-high`); the agent still accepts them. */
function antigravitySuffixedModel(provider: ServerProvider, model: string) {
  if (
    provider.driver !== "antigravity" ||
    isModelFamilyAlias(model) ||
    advertisedModel(provider, model)
  )
    return;
  const separator = model.lastIndexOf("-");
  if (separator === -1) return;
  const family = model.slice(0, separator);
  const value = model.slice(separator + 1);
  const thinking = provider.models
    .find((candidate) => candidate.slug === family)
    ?.capabilities?.optionDescriptors?.find(
      (descriptor) => descriptor.type === "select" && descriptor.role === "reasoning",
    );
  if (thinking?.type === "select" && thinking.options.some((choice) => choice.id === value)) {
    return { model: family, thinking: { id: thinking.id, value } };
  }
}

export const modelOptionDescriptors = (
  provider: ServerProvider | undefined,
  model: string,
  options?: ReadonlyArray<ProviderOptionSelection>,
) =>
  provider === undefined
    ? undefined
    : (advertisedModel(provider, model) ?? modelCatalogSwitchedByOptions(provider, model, options))
        ?.capabilities?.optionDescriptors;

/** A folder's own provider config can add models that only its workspace snapshot lists. */
export const withWorkspaceModels = (
  providers: ReadonlyArray<ServerProvider>,
  cwd: string | undefined,
): ReadonlyArray<ServerProvider> =>
  cwd === undefined
    ? providers
    : providers.map((provider) => {
        const models = provider.workspaceSnapshots?.find(
          (snapshot) => snapshot.cwd === cwd,
        )?.models;
        return models === undefined ? provider : { ...provider, models };
      });

const withV = (version: string) => (version.startsWith("v") ? version : `v${version}`);

/**
 * On the generic ACP driver an unlisted model can belong to the catalog another picked option
 * switches to (an agent's provider choice). Returns the listed model whose descriptors offer that
 * switch; the ACP session checks the model against the catalog the agent advertises after applying
 * it. Other drivers hand an unknown slug straight to their CLI, so they keep the up-front refusal.
 */
const modelCatalogSwitchedByOptions = (
  provider: ServerProvider,
  model: string,
  options: ReadonlyArray<ProviderOptionSelection> | undefined,
) => {
  if (
    provider.driver !== ACP_DRIVER_KIND ||
    options === undefined ||
    advertisedModel(provider, model) !== undefined
  ) {
    return undefined;
  }
  return provider.models.find((candidate) =>
    options.some((selection) => {
      const descriptor = candidate.capabilities?.optionDescriptors?.find(
        (entry) => entry.id === selection.id,
      );
      return (
        descriptor?.type === "select" &&
        descriptor.role === undefined &&
        descriptor.currentValue !== selection.value &&
        descriptor.options.some((choice) => choice.id === selection.value)
      );
    }),
  );
};

// Fork: lets a delegating agent name only a model that one other provider offers.
const offersModel = (provider: ServerProvider, model: string) =>
  advertisedModel(provider, model) !== undefined ||
  antigravitySuffixedModel(provider, model) !== undefined ||
  provider.updateRequiredModels?.some((candidate) => candidate.slug === model) === true;

/** A provider that lists no models accepts literal slugs. */
const requireAdvertisedModel = Effect.fn("mcp.requireAdvertisedModel")(function* (
  provider: ServerProvider,
  model: string,
  options?: ReadonlyArray<ProviderOptionSelection>,
) {
  const resolved = isModelFamilyAlias(model)
    ? resolveFamilyAlias(model, provider.models)
    : provider.models.length === 0 ||
        advertisedModel(provider, model) !== undefined ||
        modelCatalogSwitchedByOptions(provider, model, options) !== undefined
      ? model
      : null;
  if (resolved !== null) return resolved;
  const updateRequired = provider.updateRequiredModels?.find(
    (candidate) => candidate.slug === model,
  );
  const detectedVersion = provider.installedVersion ?? provider.version;
  return yield* failure(
    "model_unavailable",
    updateRequired === undefined
      ? `Model ${model} is not advertised by provider ${provider.instanceId}. ${advertisedModelsHint(provider.models, model)}`
      : `Model ${model} needs provider ${provider.instanceId} at ${withV(updateRequired.minVersion)} or newer, but the detected CLI is ${detectedVersion === null ? "an unknown version" : withV(detectedVersion)}. Ask the user to update it or point the provider's binary path at a newer install.`,
  );
});

function providerConstraints(
  provider: ServerProvider | undefined,
  supportsOrchestrationV2: boolean,
): ReadonlyArray<string> {
  const constraints: Array<string> = [];
  if (!supportsOrchestrationV2) {
    constraints.push("No V2 provider adapter is registered.");
  }
  if (provider === undefined) return constraints;
  if (!isProviderAvailable(provider)) {
    constraints.push(provider.unavailableReason ?? "Provider driver is unavailable.");
  }
  if (!provider.enabled) {
    constraints.push("Provider instance is disabled.");
    // Disabled snapshots contain placeholders for installation, health, and auth.
    return constraints;
  }
  if (!provider.installed) constraints.push("Provider executable is not installed.");
  if (provider.status === "error" || provider.status === "disabled") {
    constraints.push(provider.message ?? `Provider status is ${provider.status}.`);
  }
  if (provider.auth.status === "unauthenticated") {
    constraints.push("Provider is not authenticated.");
  }
  return constraints;
}

const resolveFamilyProvider = Effect.fn("mcp.resolveFamilyProvider")(function* (
  model: string,
  providers: ReadonlyArray<ServerProvider>,
  preferredInstanceId: ProviderInstanceId | undefined,
  isEnabledForProject: (instanceId: ProviderInstanceId) => Effect.Effect<boolean>,
  adapters?: ReadonlySet<ProviderInstanceId>,
) {
  for (const candidate of FamilyAliases.familyProviderCandidates(
    model,
    providers,
    preferredInstanceId,
  )) {
    if (
      providerConstraints(candidate, adapters?.has(candidate.instanceId) ?? true).length === 0 &&
      (yield* isEnabledForProject(candidate.instanceId))
    ) {
      return candidate.instanceId;
    }
  }
  return yield* FamilyAliases.noUsableFamilyProvider(model);
});

export const resolveAdvertisedModelSelection = FamilyAliases.makeResolveAdvertisedModelSelection(
  withWorkspaceModels,
  requireAdvertisedModel,
  resolveFamilyProvider,
);

/** Older persisted selections or providers without descriptors can still hold options a model does not declare. */
function knownOptions(
  options: ReadonlyArray<ProviderOptionSelection> | undefined,
  descriptors: ReadonlyArray<ProviderOptionDescriptor> | undefined,
): ReadonlyArray<ProviderOptionSelection> | undefined {
  if (options === undefined || descriptors === undefined) return options;
  return options.filter((option) => descriptors.some((descriptor) => descriptor.id === option.id));
}

const selectsModel = (selection: ModelSelection, provider: ServerProvider, model: string) =>
  selection.instanceId === provider.instanceId &&
  (advertisedModel(provider, selection.model)?.slug ?? selection.model) ===
    (advertisedModel(provider, model)?.slug ?? model);

/**
 * The options the user saved with their default or fallback model, when a delegated task runs that
 * model. An agent's own mode is left out: a saved one must not widen what the task may do.
 */
export function savedModelOptions(
  settings: Pick<ServerSettingsValues, "defaultModelSelection" | "fallbackModelSelection">,
  provider: ServerProvider,
  model: string,
): ReadonlyArray<ProviderOptionSelection> | undefined {
  const saved = [settings.defaultModelSelection, settings.fallbackModelSelection].find(
    (selection) => selection !== null && selectsModel(selection, provider, model),
  );
  const descriptors = advertisedModel(provider, model)?.capabilities?.optionDescriptors;
  return withoutAgentModePicks(
    knownOptions(withLegacyUltracodeEffort(descriptors, saved?.options), descriptors),
    descriptors ?? [],
  );
}

/** Skip checks without descriptors; reject duplicate IDs because consumers disagree on precedence. */
function invalidOptionSelections(
  selections: ReadonlyArray<ProviderOptionSelection>,
  descriptors: ReadonlyArray<ProviderOptionDescriptor> | undefined,
): ReadonlyArray<string> {
  const problems: Array<string> = [];
  const seen = new Set<string>();
  for (const selection of selections) {
    if (seen.has(selection.id)) {
      problems.push(`Option ${selection.id} was specified more than once.`);
      continue;
    }
    seen.add(selection.id);
    if (descriptors === undefined) continue;
    const descriptor = descriptors.find((candidate) => candidate.id === selection.id);
    if (descriptor === undefined) {
      const known = descriptors.map((candidate) => candidate.id).join(", ");
      problems.push(
        `Unknown option ${selection.id}; supported options: ${known || "none"}.${effortHint(selection.id, descriptors)}`,
      );
      continue;
    }
    if (descriptor.type === "boolean" && typeof selection.value !== "boolean") {
      problems.push(`Option ${selection.id} expects a boolean value.`);
      continue;
    }
    if (
      descriptor.type === "select" &&
      !descriptor.options.some((choice) => choice.id === selection.value)
    ) {
      const choices = selectableProviderOptionChoices(descriptor)
        .map((choice) => choice.id)
        .join(", ");
      problems.push(`Option ${selection.id} must be one of: ${choices}.`);
    }
  }
  return problems;
}

/** Validate and normalize requested options against the model's advertised option descriptors. */
export const validateModelOptions = (
  provider: ServerProvider,
  model: string,
  options: ReadonlyArray<ProviderOptionSelection> | undefined,
  descriptorModel: ServerProviderModel | undefined = advertisedModel(provider, model),
): Effect.Effect<ReadonlyArray<ProviderOptionSelection> | undefined, OrchestratorMcpFailure> => {
  const descriptors =
    descriptorModel?.capabilities?.optionDescriptors ??
    modelOptionDescriptors(provider, model, options);
  const codexEffortAlias =
    provider.driver === "codex" &&
    descriptors?.some((descriptor) => descriptor.id === "reasoningEffort") === true &&
    !descriptors.some((descriptor) => descriptor.id === "effort");
  const normalized = withLegacyUltracodeEffort(
    descriptors,
    codexEffortAlias
      ? options?.map((option) =>
          option.id === "effort" ? { ...option, id: "reasoningEffort" } : option,
        )
      : options,
  );
  if (normalized === undefined) return Effect.undefined;
  const invalid = invalidOptionSelections(normalized, descriptors);
  return invalid.length > 0
    ? Effect.fail(
        failure(
          "invalid_request",
          `Model ${model} on provider ${provider.instanceId} rejected options: ${invalid.join(" ")}`,
        ),
      )
    : Effect.succeed(normalized);
};

function taskStatusForRun(
  run: Pick<OrchestrationV2Run, "status" | "restartCancelledBackgroundWork"> | undefined,
): OrchestratorMcpDelegateTaskResult["status"] {
  switch (run === undefined ? undefined : runOutcome(run)) {
    case "queued":
      return "queued";
    case "starting":
      return "starting";
    case "waiting":
      return "waiting";
    case "completed":
      return "completed";
    case "failed":
      return "failed";
    case "cancelled":
    case "rolled_back":
      return "cancelled";
    case "interrupted":
      return "interrupted";
    case "preparing":
    case "running":
    case undefined:
      return "running";
  }
}

function workingTaskStatus(runStatus: OrchestrationV2Run["status"]) {
  return runStatus === "queued" || runStatus === "starting" ? runStatus : "running";
}

function delegatedTaskRun(
  childProjection: Pick<OrchestrationV2ThreadProjection, "runs" | "contextTransfers">,
  task: OrchestrationV2Subagent,
): OrchestrationV2Run | undefined {
  const taskRun = childProjection.runs.find((run) => run.delegatedTaskId === task.id);
  if (taskRun !== undefined) return taskRun;
  const spawnTransfer = childProjection.contextTransfers.find(
    (transfer) =>
      transfer.type === "subagent_spawn" &&
      transfer.sourceThreadId === task.threadId &&
      transfer.targetThreadId === task.childThreadId,
  );
  if (spawnTransfer === undefined) {
    return childProjection.runs[0];
  }
  return spawnTransfer.targetRunId === null
    ? undefined
    : childProjection.runs.find((run) => run.id === spawnTransfer.targetRunId);
}

function delegatedTaskWork(
  child: Pick<
    OrchestrationV2ThreadProjection,
    "runs" | "messages" | "contextTransfers" | "subagents" | "providerThreads"
  >,
  task: OrchestrationV2Subagent,
) {
  const childRun = delegatedTaskRun(child, task);
  const progress = delegatedTaskProgress(child, {
    unsettled: task.result === null && task.cancelledRunId === undefined,
  });
  const followupRuns =
    childRun?.delegatedTaskId === task.id ? delegatedTaskRuns(child, task.id) : undefined;
  const taskResultRun =
    followupRuns === undefined
      ? delegatedTaskProgress({
          ...child,
          runs: child.runs.filter((run) => run.delegatedTaskId === undefined),
        }).resultRun
      : delegatedTaskResultRun(
          followupRuns,
          task.cancelledRunId === undefined ? child.messages : [],
        );
  return { childRun, progress, followupRuns, taskResultRun };
}

function hasPendingChildRuns(
  childProjection: Pick<OrchestrationV2ThreadProjection, "runs">,
  delegatedRun: OrchestrationV2Run | undefined,
): boolean {
  return childProjection.runs.some(
    (run) =>
      !ThreadManagementService.isTerminalRunStatus(run.status) &&
      !(run.status === "queued" && run.queueHeld === true) &&
      (delegatedRun === undefined || run.ordinal > delegatedRun.ordinal),
  );
}

function endsTaskWait(result: OrchestratorMcpDelegateTaskResult): boolean {
  return (
    result.codexUsageHold !== undefined ||
    result.hasPendingQuestion ||
    result.pendingApproval !== null ||
    isTerminalTaskStatus(result.status)
  );
}

function codexHoldNext(
  hold: NonNullable<OrchestratorMcpDelegateTaskResult["codexUsageHold"]>,
  now: DateTime.Utc,
) {
  if (hold.reason === "paused")
    return "Held while Codex is paused. The task starts when Codex resumes.";
  if (hold.resetAt === null) return "Held until Codex quota resets. The reset time is unknown.";
  const ms = Date.parse(hold.resetAt) - DateTime.toEpochMillis(now);
  const when = ms <= 0 ? "has passed" : `is in about ${Math.ceil(ms / 60_000)} minutes`;
  return `Held until Codex quota returns. The reported reset at ${hold.resetAt} ${when}.`;
}

const isApprovalRequestKind = Schema.is(ProviderRequestKind);

function pendingTaskApproval(
  child: Pick<OrchestrationV2ThreadProjection, "nodes" | "runtimeRequests">,
  taskRuns: ReadonlyArray<OrchestrationV2Run>,
) {
  const taskRunIds = new Set(
    taskRuns
      .filter((run) => !ThreadManagementService.isTerminalRunStatus(run.status))
      .map((run) => run.id),
  );
  let approval: OrchestratorMcpDelegateTaskResult["pendingApproval"] = null;
  let oldestCreatedAt = Infinity;
  for (const request of child.runtimeRequests) {
    if (
      request.status !== "pending" ||
      request.responseCapability.type !== "live" ||
      !isApprovalRequestKind(request.kind)
    ) {
      continue;
    }
    const runId = child.nodes.find((node) => node.id === request.nodeId)?.runId;
    if (runId === undefined || runId === null || !taskRunIds.has(runId)) continue;
    const createdAt = DateTime.toEpochMillis(request.createdAt);
    if (createdAt < oldestCreatedAt) {
      oldestCreatedAt = createdAt;
      approval = { requestId: request.id, kind: request.kind, runId };
    }
  }
  return approval;
}

/** Every task `directAppOwnedChildTasks` can return, so callers load only those. */
function directChildTaskIds(
  target: Pick<OrchestrationV2ThreadProjection, "thread" | "runs">,
  returnedRunIds: ReadonlySet<RunId | null>,
): ReadonlyArray<NodeId> {
  const ids = new Set<NodeId>();
  if (target.thread.forkedFrom?.type === "node") ids.add(target.thread.forkedFrom.nodeId);
  for (const run of target.runs) {
    if (returnedRunIds.has(run.id) && run.delegatedTaskId !== undefined) {
      ids.add(run.delegatedTaskId);
    }
  }
  return [...ids];
}

function directAppOwnedChildTasks(
  parent: Pick<OrchestrationV2ThreadProjection, "thread" | "subagents">,
  target: Pick<OrchestrationV2ThreadProjection, "thread" | "runs">,
  returnedRunIds: ReadonlySet<RunId | null>,
): ReadonlyArray<OrchestrationV2Subagent> {
  if (
    target.thread.lineage.parentThreadId !== parent.thread.id ||
    target.thread.lineage.relationshipToParent !== "subagent"
  ) {
    return [];
  }
  const original = parent.subagents.find(
    (task) =>
      task.origin === "app_owned" &&
      task.threadId === parent.thread.id &&
      task.id ===
        (target.thread.forkedFrom?.type === "node" ? target.thread.forkedFrom.nodeId : undefined) &&
      task.childThreadId === target.thread.id,
  );
  const taskIds = new Set(
    target.runs
      .filter((run) => returnedRunIds.has(run.id))
      .map((run) => run.delegatedTaskId ?? original?.id),
  );
  return parent.subagents.filter(
    (task) =>
      taskIds.has(task.id) &&
      task.origin === "app_owned" &&
      task.childThreadId === target.thread.id,
  );
}

// Attribute older, untagged wakes consistently for status and read acknowledgments.
function attributedRuns({
  runs,
  messages,
}: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">) {
  if (!runs.some((run) => run.delegatedTaskId !== undefined)) return runs;
  const { owned } = followUpOwnedRuns(runs, messages);
  return runs.map((run) => {
    const delegatedTaskId = owned.get(run.id);
    return delegatedTaskId === undefined ? run : { ...run, delegatedTaskId };
  });
}

// The child's transfers include the results it sent, so the parent's transfers are never read.
function taskResultTransfer(
  parentThreadId: ThreadId,
  child: Pick<OrchestrationV2ThreadProjection, "runs" | "contextTransfers">,
  task: OrchestrationV2Subagent,
) {
  const originalRun = delegatedTaskRun(child, task);
  const resultRunIds = new Set(
    child.runs
      .filter(
        (run) =>
          run.delegatedTaskId === task.id ||
          (originalRun?.delegatedTaskId === undefined && run.delegatedTaskId === undefined),
      )
      .map((run) => run.id),
  );
  if (originalRun !== undefined) resultRunIds.add(originalRun.id);
  return child.contextTransfers.find(
    (transfer) =>
      transfer.type === "subagent_result" &&
      transfer.sourceThreadId === task.childThreadId &&
      transfer.targetThreadId === parentThreadId &&
      ((transfer.sourcePoint.runId !== undefined && resultRunIds.has(transfer.sourcePoint.runId)) ||
        (transfer.sourcePoint.runId === undefined && originalRun?.delegatedTaskId === undefined)),
  );
}

/** The run holding a task's result text. A message that joined another turn has none of its own. */
function taskResultSourceRun(
  child: Pick<OrchestrationV2ThreadProjection, "runs" | "contextTransfers">,
  task: OrchestrationV2Subagent,
  transfer: OrchestrationV2ThreadProjection["contextTransfers"][number] | undefined,
) {
  const run =
    transfer?.sourcePoint.runId === undefined
      ? delegatedTaskRun(child, task)
      : child.runs.find((candidate) => candidate.id === transfer.sourcePoint.runId);
  if (run?.joinedRunId === undefined) return run;
  // The turn's task can run again after this one settled, with an answer the parent was not sent.
  return delegatedTaskResultRun(
    delegatedTaskRuns({ runs: child.runs, messages: [] }, task.id).filter(
      (own) =>
        transfer === undefined ||
        (own.completedAt !== null &&
          DateTime.isLessThanOrEqualTo(own.completedAt, transfer.createdAt)),
    ),
    [],
  );
}

/** The runs a page shows, and the joined messages whose turn it shows. */
function shownTaskRunIds(
  runs: ReadonlyArray<OrchestrationV2Run>,
  returnedRunIds: ReadonlySet<RunId | null>,
): ReadonlySet<RunId | null> {
  const joined = runs.filter((run) => run.joinedRunId !== undefined);
  if (joined.length === 0) return returnedRunIds;
  const taskOf = new Map(runs.map((run) => [run.id, run.delegatedTaskId]));
  const shown = new Set([...returnedRunIds].flatMap((id) => (id && taskOf.get(id)) ?? []));
  return new Set([
    ...returnedRunIds,
    ...joined.flatMap((run) => {
      const task = taskOf.get(run.joinedRunId!);
      return task !== undefined && shown.has(task) ? [run.id] : [];
    }),
  ]);
}

function pageIncludesTerminalTaskResult(input: {
  readonly parentThreadId: ThreadId;
  readonly items: ReadonlyArray<OrchestratorMcpThreadTimelineItem>;
  readonly task: OrchestrationV2Subagent;
  readonly target: Pick<
    OrchestrationV2ThreadProjection,
    "thread" | "runs" | "contextTransfers" | "messages" | "turnItems" | "providerTurns"
  >;
}): boolean {
  const transfer = taskResultTransfer(input.parentThreadId, input.target, input.task);
  if (transfer === undefined) return false;
  const run = taskResultSourceRun(input.target, input.task, transfer);
  if (run === undefined || !isTerminalTaskStatus(taskStatusForRun(run))) return false;

  const result = subagentResultForRun(input.target, run);
  if (result.messageId === null && result.turnItemId === null) return false;

  // The result ends with the stop reason, so the page shows it only when it has both.
  const notice = subagentStopNotice(input.target, run);
  return (
    pageIncludesRunResult(input.items, input.target.thread.id, result) &&
    (notice === undefined ||
      input.items.some(
        (item) =>
          item.sourceThreadId === input.target.thread.id &&
          item.itemId === notice.id &&
          item.text !== null &&
          !item.textTruncated,
      ))
  );
}

function pageIncludesRunResult(
  items: ReadonlyArray<OrchestratorMcpThreadTimelineItem>,
  threadId: ThreadId,
  result: ReturnType<typeof subagentResultForRun>,
): boolean {
  return items.some(
    (item) =>
      item.sourceThreadId === threadId &&
      item.text !== null &&
      !item.textTruncated &&
      ((result.turnItemId !== null && item.itemId === result.turnItemId) ||
        (result.messageId !== null &&
          item.type === "assistant_message" &&
          item.messageId === result.messageId)),
  );
}

function latestTerminalResultRun(
  projection: Pick<OrchestrationV2ThreadProjection, "messages" | "runs">,
  delegatedRun: OrchestrationV2Run | undefined,
  awaitingContinuationRun: OrchestrationV2Run | undefined,
): OrchestrationV2Run | undefined {
  const monitorRunIds = monitorUpdateRunIds(projection.messages, projection.runs);
  // A restart-cut run, and each cut run before it in the chain, has no outcome while a
  // continuation is pending, live, or ran to a result.
  const runsById = new Map(projection.runs.map((run) => [run.id, run]));
  const supersededRunIds = new Set<RunId>();
  const supersede = (runId: RunId | undefined) => {
    let id = runId;
    while (id !== undefined && !supersededRunIds.has(id)) {
      supersededRunIds.add(id);
      id = runsById.get(id)?.restartContinuationOfRunId;
    }
  };
  supersede(awaitingContinuationRun?.id);
  for (const run of projection.runs) {
    if (
      !ThreadManagementService.isTerminalRunStatus(run.status) ||
      (run.status !== "rolled_back" && run.startedAt !== null)
    )
      supersede(run.restartContinuationOfRunId);
  }
  return projection.runs
    .filter(
      (run) =>
        ThreadManagementService.isTerminalRunStatus(run.status) &&
        !monitorRunIds.has(run.id) &&
        !supersededRunIds.has(run.id) &&
        run.status !== "rolled_back" &&
        // Fork: a delegated child's stopped or failed idle compaction is not its outcome.
        !isUnfinishedIdleCompactionRun(run) &&
        (run.id === delegatedRun?.id || run.startedAt !== null),
    )
    .reduce<OrchestrationV2Run | undefined>(
      (latest, run) => (latest === undefined || runRanAfter(run, latest) ? run : latest),
      undefined,
    );
}

function canExposeTaskRunResult(run: OrchestrationV2Run | undefined): run is OrchestrationV2Run {
  return (
    run !== undefined && run.status !== "rolled_back" && isTerminalTaskStatus(taskStatusForRun(run))
  );
}

function stablePart(value: string): string {
  return encodeURIComponent(value);
}

export const threadSendOperation = (alias?: string) =>
  alias === undefined ? "thread-send" : `thread-send:${alias}`;

export function stableCommandId(input: {
  readonly scope: McpInvocationScope;
  readonly requestKey: string;
  readonly operation: string;
  readonly index?: number;
}): CommandId {
  return CommandId.make(
    [
      "command",
      "mcp",
      stablePart(input.scope.requestNamespace),
      stablePart(input.operation),
      stablePart(input.requestKey),
      ...(input.index === undefined ? [] : [String(input.index)]),
    ].join(":"),
  );
}

function stableThreadId(input: {
  readonly scope: McpInvocationScope;
  readonly requestKey: string;
  readonly index: number;
}): ThreadId {
  return ThreadId.make(
    [
      "thread",
      "mcp",
      stablePart(input.scope.requestNamespace),
      stablePart(input.requestKey),
      String(input.index),
    ].join(":"),
  );
}

function stableMessageId(input: {
  readonly scope: McpInvocationScope;
  readonly requestKey: string;
  readonly index: number;
}): MessageId {
  return MessageId.make(
    [
      "message",
      "mcp",
      stablePart(input.scope.requestNamespace),
      stablePart(input.requestKey),
      String(input.index),
    ].join(":"),
  );
}

function stableOperationMessageId(input: {
  readonly scope: McpInvocationScope;
  readonly requestKey: string;
  readonly operation: string;
}): MessageId {
  return MessageId.make(
    [
      "message",
      "mcp",
      stablePart(input.scope.requestNamespace),
      stablePart(input.operation),
      stablePart(input.requestKey),
    ].join(":"),
  );
}

function threadTitle(input: {
  readonly parentTitle: string;
  readonly prompt: string | undefined;
  readonly title: string | undefined;
  readonly index: number;
}): string {
  const detail =
    firstLineTitle(input.title) ||
    input.prompt
      ?.trim()
      .split(/[\r\n\u2028\u2029]/, 1)[0]
      ?.trim();
  if (!detail) return placeholderThreadTitle(input.parentTitle, input.index);
  return detail.length <= 80 ? detail : `${graphemePrefix(detail, 77)}...`;
}

function threadSettlement(
  thread: Pick<OrchestrationV2ThreadShell, "settledOverride" | "settledAt">,
): Pick<OrchestratorMcpThreadListItem, "settled" | "settledAt"> {
  const settled = thread.settledOverride === "settled";
  return {
    settled,
    settledAt: settled && thread.settledAt !== null ? DateTime.formatIso(thread.settledAt) : null,
  };
}

function threadSnooze(
  thread: Parameters<typeof isSnoozed>[0],
  nowMs: number,
): Pick<OrchestratorMcpThreadListItem, "snoozed" | "snoozedUntil"> {
  const snoozed = isSnoozed(thread, nowMs);
  return {
    snoozed,
    snoozedUntil:
      snoozed && thread.snoozedUntil != null ? DateTime.formatIso(thread.snoozedUntil) : null,
  };
}

// Fork: the router wait behind the UI's Stalled or Held status, so agents can tell it from a hung
// turn. The kind and reason are the router's (router rule stall-or-hold).
function threadStall(
  shell: Pick<OrchestrationV2ThreadShell, "keepWarmHold" | "startHeld">,
): Pick<OrchestratorMcpThreadListItem, "stalled" | "held" | "startHeld"> {
  const hold = shell.keepWarmHold;
  // T3 holds a start before the router ever sees it, so only one of the two can apply.
  if (!hold) return shell.startHeld === undefined ? {} : { startHeld: shell.startHeld };
  const wait = claudeWaitOf(hold);
  const shared = {
    ...(hold.reason === undefined ? {} : { reason: hold.reason }),
    ...(wait.reason === null ? {} : { routerReason: wait.reason }),
    ...(hold.protectedReserve ? { protectedReserve: true as const } : {}),
    ...(hold.usageHoldOverride ? { usageHoldOverride: true as const } : {}),
    ...(hold.usedPercent === undefined ? {} : { usedPercent: hold.usedPercent }),
    ...(hold.limitPercent === undefined ? {} : { limitPercent: hold.limitPercent }),
    ...(hold.subagentThreadId === undefined ? {} : { subagentThreadId: hold.subagentThreadId }),
    releaseAt: hold.releaseAt,
  };
  if (wait.kind === "held") {
    const held = {
      ...shared,
      ...(hold.cache === undefined ? {} : { cache: hold.cache }),
      ...(hold.cacheExpiresAt === undefined ? {} : { cacheExpiresAt: hold.cacheExpiresAt }),
      ...(hold.waitingForAccount ? { waitingForAccount: true as const } : {}),
      ...(hold.account === undefined ? {} : { account: hold.account }),
      resetAt: hold.resetUnknown ? null : hold.resetAt,
    };
    return { held };
  }
  return {
    stalled: {
      kind: "keep_warm",
      ...shared,
      ...(hold.resetUnknown ? { resetUnknown: true as const } : {}),
      resetAt: hold.resetAt,
    },
  };
}

// Fork: a choice made for another provider instance no longer applies.
function accountOf(
  thread: OrchestrationV2ThreadProjection["thread"],
  described: { readonly name: string; readonly pinned?: false } | undefined,
  nowMs: number,
) {
  const choice = threadAccountChoiceFor(thread.accountChoice, thread.modelSelection.instanceId);
  return choice
    ? {
        account: {
          account: described?.name ?? choice.account,
          waitWhenOut: threadAccountChoiceStalls(choice, nowMs),
          ...(described?.pinned === false ? { pinned: false as const } : {}),
        },
      }
    : {};
}

// Providers report whole shell commands here; uncut, one row can outgrow THREAD_RESULT_MAX_BYTES.
function backgroundTaskDescription(description: string): string {
  if (description.length <= DEFAULT_THREAD_ITEM_MAX_CHARS) return description;
  return `${graphemePrefix(description, DEFAULT_THREAD_ITEM_MAX_CHARS - 3).trimEnd()}...`;
}

// Provider-internal links (parentTaskId, providerInstanceId) stay out of agent results.
function threadBackgroundWork(
  thread: Pick<OrchestrationV2ThreadShell, "blockedOnThreadWait" | "pendingBackgroundTasks">,
): Required<Pick<OrchestratorMcpThreadListItem, "blockedOnThreadWait" | "pendingBackgroundTasks">> {
  return {
    blockedOnThreadWait: thread.blockedOnThreadWait === true,
    pendingBackgroundTasks: (thread.pendingBackgroundTasks ?? []).map((task) => ({
      taskId: task.taskId,
      ...(task.runId === undefined ? {} : { runId: task.runId }),
      kind: task.kind,
      ...(task.description === undefined
        ? {}
        : { description: backgroundTaskDescription(task.description) }),
      ...(task.awaited === undefined ? {} : { awaited: task.awaited }),
      ...(task.kind === "subagent" && task.childThreadId !== undefined
        ? { childThreadId: task.childThreadId }
        : {}),
    })),
  };
}

function threadPullRequests(
  links: OrchestrationV2ThreadShell["pullRequests"],
  includeLinks = true,
): Pick<
  OrchestratorMcpThreadListItem,
  "pullRequests" | "pullRequestCount" | "openPullRequestCount"
> {
  const visible = visibleThreadPullRequests(links ?? []);
  if (!includeLinks) return { pullRequestCount: visible.length };
  const open = visible.filter(
    (link) => link.snapshot?.state !== "merged" && link.snapshot?.state !== "closed",
  );
  return {
    pullRequests: open
      .toSorted(
        (left, right) =>
          Number(right.watch !== undefined) - Number(left.watch !== undefined) ||
          threadPullRequestUpdatedAtMs(right) - threadPullRequestUpdatedAtMs(left),
      )
      .slice(0, THREAD_PULL_REQUEST_PREVIEW_LIMIT)
      .map((link) => ({
        host: normalizeThreadPullRequestKey(link).host,
        repository: link.repository,
        number: link.number,
        url: link.url,
        source: link.source,
        state: link.snapshot?.state ?? null,
        watching: link.watch !== undefined,
        watchStartedAt: link.watch?.startedAt ?? null,
      })),
    pullRequestCount: visible.length,
    openPullRequestCount: open.length,
  };
}

// Awaited background work keeps a thread live after its turn ends, as auto-settle and the sidebar treat it.
function threadStatus(shell: OrchestrationV2ThreadShell): OrchestratorMcpThreadListItem["status"] {
  if (shell.activityRunStatus != null) return shell.activityRunStatus;
  if (shell.status === "failed") return shell.status;
  return backgroundWorkHoldsCompletion(shell.pendingBackgroundTasks ?? [])
    ? "waiting"
    : shell.status;
}

const LIVE_LISTED_THREAD_STATUSES: ReadonlySet<OrchestratorMcpThreadListItem["status"]> = new Set([
  "queued",
  "preparing",
  "starting",
  "running",
  "waiting",
]);

// Fork: a thread's reportTo owner, with its title and link when known.
function threadReportTo(
  scope: McpInvocationScope,
  reportTo: OrchestrationV2ThreadShell["reportTo"],
  titles: Readonly<Record<string, string>>,
  inactive?: string,
): Pick<OrchestratorMcpThreadListItem, "reportTo"> {
  if (!reportTo) return {};
  const { environmentId } = reportTo;
  const title = environmentId === undefined ? titles[reportTo.threadId] : undefined;
  return {
    reportTo: {
      threadId: reportTo.threadId,
      ...(environmentId !== undefined
        ? { environmentId, link: threadLinkFor({ ...scope, environmentId }, reportTo.threadId) }
        : title === undefined
          ? {}
          : { title, link: threadLinkFor(scope, reportTo.threadId, title) }),
      reportOn: reportOnChoiceOf(reportTo),
      ...(inactive === undefined ? {} : { inactive }),
    },
  };
}

function threadAgentInbox(shell: OrchestrationV2ThreadShell, nowMs: number) {
  return shell.agentInbox === undefined
    ? {}
    : {
        agentInbox: {
          ...shell.agentInbox,
          oldestAgeMs: Math.max(0, nowMs - Date.parse(shell.agentInbox.oldestAt)),
        },
      };
}

function listItemFromShell(
  scope: McpInvocationScope,
  shell: OrchestrationV2ThreadShell,
  nowMs: number,
  ownerTitles: Readonly<Record<string, string>> = {},
): OrchestratorMcpThreadListItem {
  return {
    threadId: shell.id,
    projectId: shell.projectId,
    title: shell.title,
    link: threadLinkFor(scope, shell.id, shell.title),
    createdBy: shell.createdBy,
    creationSource: shell.creationSource,
    status: threadStatus(shell),
    latestRunId: shell.latestRunId,
    providerInstanceId: shell.modelSelection.instanceId,
    model: shell.modelSelection.model,
    runtimeMode: shell.runtimeMode,
    interactionMode: shell.interactionMode,
    linkedPullRequest: shell.linkedPullRequest ?? null,
    ...threadPullRequests(shell.pullRequests),
    ...threadSettlement(shell),
    ...threadSnooze(shell, nowMs),
    ...threadStall(shell),
    ...threadReportTo(scope, shell.reportTo, ownerTitles),
    ...threadAgentInbox(shell, nowMs),
    pinned: shell.pinnedAt != null,
    ...(scope.threadGroups === true && shell.group ? { group: shell.group } : {}),
    ...threadBackgroundWork(shell),
    waitingForInput: shell.pendingRuntimeRequest !== null,
    parentThreadId: shell.lineage.parentThreadId,
    relationshipToParent: shell.lineage.relationshipToParent,
    ...orchestratorMcpThreadReadOnly(shell),
    ...orchestratorMcpThreadMovedTo(shell),
    ...(shell.delegatedFrom == null ? {} : { delegatedFrom: shell.delegatedFrom }),
    ...(shell.archivedAt == null ? {} : { archivedAt: DateTime.formatIso(shell.archivedAt) }),
    itemCount: shell.visibleItemCount,
    createdAt: DateTime.formatIso(shell.createdAt),
    updatedAt: DateTime.formatIso(shell.updatedAt),
  };
}

const withoutUnset = <T extends object>(fields: T) =>
  Object.fromEntries(
    Object.entries(fields).filter(
      ([, value]) => Boolean(value) && !(Array.isArray(value) && value.length === 0),
    ),
  ) as Partial<T>;

/**
 * A listed thread for the caller. Only a thread's agent gets the short row: the CLI and linked
 * environments can run an older version, whose schema needs every field.
 */
export function threadListRowFor(
  scope: Pick<McpInvocationScope, "thread">,
  listedProjectId: ProjectId | null,
  item: OrchestratorMcpThreadListRow,
): OrchestratorMcpThreadListRow {
  if (scope.thread === undefined) return item;
  const {
    projectId,
    latestRunId: _latestRunId,
    interactionMode,
    linkedPullRequest,
    pullRequests,
    pullRequestCount,
    openPullRequestCount,
    settled: _settled,
    snoozed: _snoozed,
    pinned,
    blockedOnThreadWait,
    pendingBackgroundTasks,
    waitingForInput,
    parentThreadId,
    relationshipToParent,
    ...row
  } = item;
  return {
    ...row,
    ...(projectId === listedProjectId ? {} : { projectId }),
    ...(interactionMode === "default" ? {} : { interactionMode }),
    ...withoutUnset({
      linkedPullRequest,
      pullRequests,
      pullRequestCount,
      openPullRequestCount,
      pinned,
      blockedOnThreadWait,
      pendingBackgroundTasks,
      waitingForInput,
      parentThreadId,
      relationshipToParent,
    }),
  };
}

function agentReadItem(
  threadId: ThreadId,
  {
    visibility,
    sourceThreadId,
    messageId,
    createdBy,
    creationSource,
    status,
    title,
    text,
    textTruncated,
    ...item
  }: OrchestratorMcpThreadReadItem,
): OrchestratorMcpThreadReadItem {
  return {
    ...item,
    ...(visibility === "local" ? {} : { visibility }),
    ...(sourceThreadId === threadId ? {} : { sourceThreadId }),
    ...(status === "completed" ? {} : { status }),
    // The command fields hold this text without its "$ " and separating newline.
    ...(item.commandInput || item.commandOutput ? {} : { text }),
    ...withoutUnset({ messageId, createdBy, creationSource, title, textTruncated }),
  };
}

/**
 * A thread read for the caller. As for {@link threadListRowFor}, only a thread's agent gets the
 * short one. A forward read that reaches the end keeps the thread's details: agents catch up on a
 * running thread that way.
 */
export function threadReadPageFor(
  scope: Pick<McpInvocationScope, "thread">,
  input: Pick<OrchestratorMcpThreadReadInput, "itemId" | "afterPosition" | "beforePosition">,
  read: OrchestratorMcpThreadReadPage,
): OrchestratorMcpThreadReadPage {
  if (scope.thread === undefined) return read;
  const { threadId, title, link, itemCount = 0 } = read.thread;
  const laterPage =
    input.itemId !== undefined ||
    (input.beforePosition === undefined
      ? (input.afterPosition ?? -1) >= 0 && read.hasMore
      : input.beforePosition < itemCount);
  return {
    ...read,
    thread: laterPage ? { threadId, title, ...(link === undefined ? {} : { link }) } : read.thread,
    items: read.items.map((item) => agentReadItem(threadId, item)),
  };
}

function detailActiveRunId(
  shell: OrchestrationV2ThreadShell,
  projection: Pick<OrchestrationV2ThreadProjection, "runs">,
): RunId | null {
  if (shell.activeRunId !== null) return shell.activeRunId;
  if (shell.activityRunStatus !== "waiting") return null;
  if (shell.status === "waiting") return shell.latestRunId;
  return (
    projection.runs
      .filter((run) => run.status === "waiting")
      .toSorted((left, right) => right.ordinal - left.ordinal)[0]?.id ?? null
  );
}

function threadDetailPullRequests(
  links: OrchestrationV2ThreadShell["pullRequests"],
  firstPage: boolean,
): Pick<OrchestratorMcpThreadDetail, "pullRequests" | "pullRequestCount" | "openPullRequestCount"> {
  const summary = threadPullRequests(links, firstPage);
  if ((summary.pullRequestCount ?? 0) === 0) return {};
  if (!firstPage || (summary.openPullRequestCount ?? 0) === 0) {
    return { pullRequestCount: summary.pullRequestCount };
  }
  return summary;
}

function threadDetail(
  scope: McpInvocationScope,
  projection: Pick<
    OrchestrationV2ThreadProjection,
    "thread" | "runs" | "runtimeRequests" | "providerTurns"
  >,
  runCount: number,
  itemCount: number,
  shell: OrchestrationV2ThreadShell,
  nowMs: number,
  firstPage: boolean,
  account: { readonly name: string; readonly pinned?: false } | undefined,
  report: {
    readonly ownerTitles: Readonly<Record<string, string>>;
    readonly reporting: ReadonlyArray<{ readonly id: ThreadId; readonly title: string }>;
    readonly promptHelpers: ReadonlyArray<{ readonly id: ThreadId; readonly title: string }>;
    readonly reportToInactive?: string;
  } = { ownerTitles: {}, reporting: [], promptHelpers: [] },
): OrchestratorMcpThreadDetail {
  const pendingQuestionRequestIds = liveQuestionRequestIds(projection);
  const backgroundWork = threadBackgroundWork(shell);
  const pendingBackgroundTasks = backgroundWork.pendingBackgroundTasks ?? [];
  return {
    threadId: projection.thread.id,
    projectId: projection.thread.projectId,
    title: projection.thread.title,
    link: threadLinkFor(scope, projection.thread.id, projection.thread.title),
    createdBy: projection.thread.createdBy,
    creationSource: projection.thread.creationSource,
    status: threadStatus(shell),
    latestRunId: shell.latestRunId,
    ...(shell.lastErrorClass == null ? {} : { lastErrorClass: shell.lastErrorClass }),
    ...(shell.usageLimitResetAt == null ? {} : { usageLimitResetAt: shell.usageLimitResetAt }),
    activeRunId: detailActiveRunId(shell, projection),
    providerInstanceId: projection.thread.modelSelection.instanceId,
    model: projection.thread.modelSelection.model,
    runtimeMode: projection.thread.runtimeMode,
    interactionMode: projection.thread.interactionMode,
    linkedPullRequest: projection.thread.linkedPullRequest ?? null,
    ...threadDetailPullRequests(projection.thread.pullRequests, firstPage),
    titleRegeneration:
      projection.thread.titleRegeneration === undefined ||
      projection.thread.titleRegeneration === null
        ? null
        : {
            requestId: projection.thread.titleRegeneration.requestId,
            startedAt: DateTime.formatIso(projection.thread.titleRegeneration.startedAt),
          },
    ...(projection.thread.lastTitleRegeneration == null
      ? {}
      : {
          lastTitleRegeneration: {
            ...projection.thread.lastTitleRegeneration,
            completedAt: DateTime.formatIso(projection.thread.lastTitleRegeneration.completedAt),
          },
        }),
    branch: projection.thread.branch,
    worktreePath: projection.thread.worktreePath,
    parentThreadId: projection.thread.lineage.parentThreadId,
    relationshipToParent: projection.thread.lineage.relationshipToParent,
    ...orchestratorMcpThreadReadOnly(projection.thread),
    ...orchestratorMcpThreadMovedTo(projection.thread),
    ...(projection.thread.delegatedFrom == null
      ? {}
      : { delegatedFrom: projection.thread.delegatedFrom }),
    runCount,
    itemCount,
    pendingRequestCount: projection.runtimeRequests.filter(
      (request) => request.status === "pending",
    ).length,
    ...(pendingQuestionRequestIds.length === 0 ? {} : { pendingQuestionRequestIds }),
    archived: projection.thread.archivedAt !== null,
    ...threadSettlement(projection.thread),
    ...threadSnooze(shell, nowMs),
    stalled: null,
    ...threadStall(shell),
    ...threadReportTo(scope, shell.reportTo, report.ownerTitles, report.reportToInactive),
    ...threadAgentInbox(shell, nowMs),
    ...(projection.thread.foldChildren === false ? { foldChildren: false as const } : {}),
    ...(projection.thread.lead === true ? { lead: true as const } : {}),
    ...(report.reporting.length === 0
      ? {}
      : {
          reportingThreads: report.reporting.map((thread) => ({
            threadId: thread.id,
            title: thread.title,
            link: threadLinkFor(scope, thread.id, thread.title),
          })),
        }),
    ...(report.promptHelpers.length === 0
      ? {}
      : {
          promptHelpers: report.promptHelpers.map((thread) => ({
            threadId: thread.id,
            title: thread.title,
            link: threadLinkFor(scope, thread.id, thread.title),
          })),
        }),
    ...accountOf(projection.thread, account, nowMs),
    ...(shell.pinnedAt != null ? { pinned: true } : {}),
    ...(scope.threadGroups === true && shell.group ? { group: shell.group } : {}),
    ...(backgroundWork.blockedOnThreadWait ? { blockedOnThreadWait: true } : {}),
    ...(pendingBackgroundTasks.length === 0 ? {} : { pendingBackgroundTasks }),
    createdAt: DateTime.formatIso(projection.thread.createdAt),
    updatedAt: DateTime.formatIso(projection.thread.updatedAt),
  };
}

function runExecutedModel(
  projection: Pick<OrchestrationV2ThreadProjection, "providerTurns">,
  run: Pick<OrchestrationV2Run, "activeAttemptId"> | undefined,
): string | null {
  return run === undefined
    ? null
    : (latestProviderTurnForAttempt(projection.providerTurns, run.activeAttemptId)?.model ?? null);
}

function threadRun(
  projection: Pick<OrchestrationV2ThreadProjection, "providerTurns">,
  run: OrchestrationV2Run,
): OrchestratorMcpThreadRun {
  const executedModel = runExecutedModel(projection, run);
  const startHeld = activeStartHold(run);
  return {
    runId: run.id,
    ordinal: run.ordinal,
    status: run.status === "starting" && run.codexUsageHold != null ? "waiting" : run.status,
    ...(run.status !== "starting" || run.codexUsageHold == null
      ? {}
      : { codexUsageHold: run.codexUsageHold }),
    ...(startHeld === undefined ? {} : { startHeld }),
    providerInstanceId: run.modelSelection.instanceId,
    model: run.modelSelection.model,
    ...(executedModel === null ? {} : { executedModel }),
    requestedAt: DateTime.formatIso(run.requestedAt),
    startedAt: run.startedAt === null ? null : DateTime.formatIso(run.startedAt),
    completedAt: run.completedAt === null ? null : DateTime.formatIso(run.completedAt),
  };
}

function jsonText(value: unknown): string {
  try {
    return JSON.stringify(value);
  } catch {
    return String(value);
  }
}

// Thread reads show a webhook's signing secret as withheld.

const asRecord = (value: unknown) =>
  typeof value === "object" && value !== null ? (value as Readonly<Record<string, unknown>>) : null;

function withoutWebhookSigningSecret(toolInput: unknown): unknown {
  const input = asRecord(toolInput);
  const schedule = asRecord(input?.schedule);
  const signature = asRecord(schedule?.signature);
  if (typeof signature?.secret !== "string") return toolInput;
  return { ...input, schedule: { ...schedule, signature: { ...signature, secret: WITHHELD } } };
}

const COMMAND_PREFIX = "$ ";

function turnItemText(item: OrchestrationV2TurnItem): string | null {
  switch (item.type) {
    case "notification":
      return [item.summary, item.detail].filter((part) => part !== undefined).join("\n");
    case "user_message":
      return expandAssistantCitationsForProvider(item.text);
    case "assistant_message":
    case "reasoning":
      return item.text;
    case "proposed_plan":
      return item.markdown;
    case "todo_list":
      return [item.explanation, ...item.steps.map((step) => `[${step.status}] ${step.text}`)]
        .filter((line): line is string => line !== undefined)
        .join("\n");
    case "user_input_request": {
      if (item.questionAnswer === undefined) return jsonText(item.questions);
      const attachmentsByQuestionId = Object.fromEntries(
        Object.entries(item.questionAnswer.attachmentsByQuestionId).flatMap(
          ([questionId, attachments]) =>
            attachments === undefined || attachments.length === 0
              ? []
              : [
                  [
                    questionId,
                    attachments.map(({ type, id, name, mimeType, sizeBytes }) => ({
                      type,
                      id,
                      name,
                      mimeType,
                      sizeBytes,
                    })),
                  ],
                ],
        ),
      );
      return jsonText({
        answers: item.questionAnswer.answers,
        ...(Object.keys(attachmentsByQuestionId).length === 0 ? {} : { attachmentsByQuestionId }),
        questions: item.questions,
      });
    }
    case "file_change":
      return [
        item.fileName,
        item.additions === undefined && item.deletions === undefined
          ? undefined
          : `+${item.additions ?? 0} -${item.deletions ?? 0}`,
        item.diffStr ?? item.newStr,
      ]
        .filter((line): line is string => line !== undefined)
        .join("\n");
    case "command_execution":
      return [COMMAND_PREFIX + item.input, item.output]
        .filter((line): line is string => line !== undefined)
        .join("\n");
    case "file_search":
      return jsonText({ pattern: item.pattern, results: item.results });
    case "web_search":
      return jsonText({ patterns: item.patterns, results: item.results });
    case "approval_request":
      return [item.prompt ?? item.requestKind, item.reason]
        .filter((line): line is string => line !== undefined)
        .join("\n");
    case "checkpoint":
      return jsonText(item.files);
    case "run_interrupt_request":
    case "run_interrupt_result":
    case "system_notice":
      return item.message;
    case "error":
      return item.failure.message;
    case "compaction":
      return item.summary ?? null;
    case "handoff":
      return item.summary ?? `${item.strategy} handoff to ${item.toProviderInstanceId}`;
    case "fork":
      return `Forked to thread ${item.targetThreadId}.`;
    case "thread_created":
      return `Created thread ${item.targetThreadId} with ${item.targetProviderInstanceId} (${item.targetModel}).`;
    case "secret_request":
      return `Asked the user for ${item.label}: ${item.secretStatus}.`;
    case "feedback_request":
      return `Asked the user to approve a ${item.preview.kind} report about ${item.preview.subject} for the T3 team: ${item.feedbackStatus}.`;
    case "handoff_request":
      return `Asked the user to move this thread${item.label === undefined ? "" : ` to ${item.label}`}: ${
        item.failure === undefined
          ? `${item.handoffStatus}.`
          : `${item.handoffStatus}, but the move failed: ${item.failure}`
      }`;
    case "link_request":
      return item.linkStatus === "linked"
        ? `Linked ${item.linkedLabel ?? item.url ?? "an environment"} (${item.linkedAccess}).`
        : `Asked the user to link ${item.url ?? "an environment"}: ${item.linkStatus}.`;
    case "subagent":
      return item.result ?? item.progress ?? item.prompt;
    case "dynamic_tool":
      return jsonText({
        toolName: item.toolName,
        input: withoutWebhookSigningSecret(item.input),
        output: item.output,
        outputExpired: item.outputExpired,
      });
  }
}

/** A cut inside a surrogate pair would leave half an emoji on each page. */
function textPageEnd(text: string | null, offset: number, maxChars: number): number {
  const end = offset + maxChars;
  if (text === null || end >= text.length) return end;
  const last = text.charCodeAt(end - 1);
  if (last < 0xd800 || last > 0xdbff) return end;
  return end - 1 > offset ? end - 1 : end + 1;
}

function textPageStart(text: string | null, offset: number): number {
  if (text === null || offset <= 0 || offset >= text.length) return offset;
  const code = text.charCodeAt(offset);
  const prev = text.charCodeAt(offset - 1);
  return code >= 0xdc00 && code <= 0xdfff && prev >= 0xd800 && prev <= 0xdbff ? offset - 1 : offset;
}

function commandPage(
  item: Extract<OrchestrationV2TurnItem, { type: "command_execution" }>,
  text: string,
  offset: number,
  end: number,
) {
  // The legacy cursor counts "$ " and the separating newline, after redaction.
  const inputEnd = COMMAND_PREFIX.length + withoutWebhookUrlToken(item.input).length;
  return {
    commandInput: text.slice(Math.max(offset, COMMAND_PREFIX.length), Math.min(end, inputEnd)),
    ...(item.output !== undefined && end > inputEnd
      ? { commandOutput: text.slice(Math.max(offset, inputEnd + 1), end) }
      : {}),
  };
}

function timelineItem(input: {
  readonly row: OrchestrationV2ThreadProjection["visibleTurnItems"][number];
  readonly maxChars: number;
  readonly textOffset?: number;
  readonly pastedTextSources: string;
  readonly messagesByThreadId: ReadonlyMap<ThreadId, OrchestrationV2ThreadProjection["messages"]>;
}): OrchestratorMcpThreadTimelineItem {
  const { item } = input.row;
  const itemText = turnItemText(item);
  const text =
    itemText === null ? null : withoutWebhookUrlToken(itemText + input.pastedTextSources);
  const offset = textPageStart(text, input.textOffset ?? 0);
  const end = textPageEnd(text, offset, input.maxChars);
  const textTruncated = text !== null && text.length > end;
  const operation =
    input.row.item.type === "file_change" ? fileChangeOperation(input.row.item) : undefined;
  const messageId =
    input.row.item.type === "user_message" || input.row.item.type === "assistant_message"
      ? input.row.item.messageId
      : null;
  const message =
    messageId === null
      ? undefined
      : input.messagesByThreadId
          .get(input.row.sourceThreadId)
          ?.find((candidate) => candidate.id === messageId);
  // Fork: names the run whose prompt carried the FYI; a linked sender's thread stays unnamed.
  const fyi =
    item.type === "notification" && item.source.kind === "agent_fyi" && item.status === "completed"
      ? item.source
      : undefined;
  const senderThreadId =
    message?.senderThreadId ?? (fyi?.environmentId === undefined ? fyi?.threadId : undefined);
  const activity = input.row.item;
  const description =
    offset === 0 && activity.type === "command_execution" && activity.description !== undefined
      ? withoutWebhookUrlToken(activity.description)
      : undefined;
  const descriptionEnd = textPageEnd(description ?? null, 0, input.maxChars);
  return {
    position: input.row.position,
    visibility: input.row.visibility,
    sourceThreadId: input.row.sourceThreadId,
    itemId: input.row.sourceItemId,
    ...(input.row.item.type === "subagent" ? { subagentId: input.row.item.subagentId } : {}),
    runId: input.row.item.runId,
    messageId,
    createdBy:
      message === undefined ? null : idleCompactionOf(message) ? "system" : message.createdBy,
    creationSource: message?.creationSource ?? null,
    ...(senderThreadId === undefined ? {} : { senderThreadId }),
    type: input.row.item.type,
    ...(operation === undefined ? {} : { fileOperation: operation }),
    status: input.row.item.status,
    title: input.row.item.title ?? (fyi === undefined ? null : ATTACHED_FYI_TITLE),
    ...(description === undefined
      ? {}
      : { commandDescription: description.slice(0, descriptionEnd) }),
    ...(description !== undefined && description.length > descriptionEnd
      ? { commandDescriptionTruncated: true }
      : {}),
    text: text === null ? null : text.slice(offset, end),
    ...(item.type === "command_execution" && text !== null
      ? commandPage(item, text, offset, end)
      : {}),
    textTruncated,
    ...(textTruncated ? { nextTextOffset: end } : {}),
    updatedAt: DateTime.formatIso(input.row.item.updatedAt),
  };
}

const jsonBytes = (value: unknown) => Buffer.byteLength(JSON.stringify(value), "utf8");

/** The longest prefix length in [low, high] that `fits`, or `low - 1`. */
function longestFitting(low: number, high: number, fits: (length: number) => boolean): number {
  let best = low - 1;
  while (low <= high) {
    const mid = Math.floor((low + high) / 2);
    if (fits(mid)) {
      best = mid;
      low = mid + 1;
    } else {
      high = mid - 1;
    }
  }
  return best;
}

/** The item with its text cut, and an oversized title too, until its JSON fits `maxBytes`. */
function timelineItemWithin(
  input: Parameters<typeof timelineItem>[0],
  maxBytes: number,
  itemBytes: (item: OrchestratorMcpThreadTimelineItem) => number,
): OrchestratorMcpThreadTimelineItem {
  const longestText = (title: string | null) => {
    const withText = (maxChars: number) => ({ ...timelineItem({ ...input, maxChars }), title });
    const chars = longestFitting(2, input.maxChars - 1, (n) => itemBytes(withText(n)) <= maxBytes);
    return withText(Math.max(chars, 1));
  };
  const item = longestText(timelineItem(input).title);
  const title = item.title;
  if (title === null || itemBytes(item) <= maxBytes) return item;
  // Half the budget for the title keeps `textOffset` pages of the text useful.
  const cutTitle = (chars: number) =>
    title.slice(0, chars === 0 ? 0 : textPageEnd(title, 0, chars));
  const titleChars = longestFitting(
    1,
    title.length - 1,
    (n) => itemBytes({ ...item, title: cutTitle(n) }) <= maxBytes / 2,
  );
  return longestText(cutTitle(Math.max(titleChars, 0)));
}

/**
 * The items, read from the end the caller pages toward, whose result fits
 * THREAD_RESULT_MAX_BYTES as `pageFor` returns it; `start` is the first kept index. Never empty
 * for a non-empty page.
 */
function timelineItemsWithinBudget(
  envelope: Omit<OrchestratorMcpThreadReadResult, "items">,
  inputs: ReadonlyArray<Parameters<typeof timelineItem>[0]>,
  newestFirst: boolean,
  pageFor: (read: OrchestratorMcpThreadReadResult) => OrchestratorMcpThreadReadPage,
): { readonly items: Array<OrchestratorMcpThreadTimelineItem>; readonly start: number } {
  // An oversized envelope (say, a huge thread title) must not starve items to one char per read.
  const emptyBytes = jsonBytes(pageFor({ ...envelope, items: [] }));
  const budget = Math.max(THREAD_RESULT_MAX_BYTES - emptyBytes, THREAD_RESULT_MAX_BYTES / 2);
  const itemBytes = (item: OrchestratorMcpThreadTimelineItem) =>
    jsonBytes(pageFor({ ...envelope, items: [item] }).items[0]);
  const items: Array<OrchestratorMcpThreadTimelineItem> = [];
  let bytes = 0;
  for (const input of newestFirst ? inputs.toReversed() : inputs) {
    const item = timelineItem(input);
    bytes += itemBytes(item) + (items.length === 0 ? 0 : 1);
    if (bytes <= budget) {
      items.push(item);
      continue;
    }
    if (items.length === 0) items.push(timelineItemWithin(input, budget, itemBytes));
    break;
  }
  return newestFirst
    ? { items: items.toReversed(), start: inputs.length - items.length }
    : { items, start: 0 };
}

/**
 * How many leading rows of a thread list page fit THREAD_RESULT_MAX_BYTES. Never zero for a
 * non-empty page, so paging always moves on.
 */
function threadListRowsWithinBudget(
  envelope: Omit<OrchestratorMcpThreadListResult, "threads" | "nextCursor">,
  rows: ReadonlyArray<OrchestratorMcpThreadListRow>,
): number {
  // The page ends with `null` or a cursor below `total`: count the wider of the two.
  let bytes = Math.max(
    jsonBytes({ ...envelope, threads: [], nextCursor: null }),
    jsonBytes({ ...envelope, threads: [], nextCursor: envelope.total }),
  );
  let count = 0;
  for (const row of rows) {
    bytes += jsonBytes(row) + (count === 0 ? 0 : 1);
    if (count > 0 && bytes > THREAD_RESULT_MAX_BYTES) break;
    count += 1;
  }
  return count;
}

const make = Effect.gen(function* () {
  const { attachmentsDir } = yield* ServerConfig.ServerConfig;
  const observe = yield* HistoryReads.HistoryReads;
  const random = yield* SecureRandom.SecureRandom;
  const digest = yield* Digest.Digest;
  const threadManagement = yield* ThreadManagementService.ThreadManagementService;
  const forwarding = Option.getOrUndefined(
    yield* Effect.serviceOption(PeerForwarding.PeerForwarding),
  );
  const dropReadReportToNotices = (ownerThreadId: ThreadId, messageIds: ReadonlySet<MessageId>) =>
    threadManagement.getThreadRecords(ownerThreadId, ["runs"], { runStatuses: ["queued"] }).pipe(
      Effect.flatMap(({ runs }) =>
        Effect.forEach(
          runs.filter((run) => messageIds.has(run.userMessageId)),
          (run) =>
            threadManagement.dispatch({
              type: "queued-run.cancel",
              commandId: CommandId.make(`server:report-to-read:${run.id}`),
              threadId: ownerThreadId,
              runId: run.id,
            }),
          { discard: true },
        ),
      ),
      Effect.catchCause((cause) =>
        Effect.logWarning("dropping read reportTo notices failed", { ownerThreadId, cause }),
      ),
    );
  // Fork: titles of the threads these shells report to. Best effort: a read failure leaves ids only.
  const reportToOwnerTitles = (
    shells: ReadonlyArray<Pick<OrchestrationV2ThreadShell, "reportTo">>,
  ): Effect.Effect<Readonly<Record<string, string>>> => {
    const ids = [
      ...new Set(
        shells.flatMap(({ reportTo }) =>
          reportTo != null && reportTo.environmentId === undefined ? [reportTo.threadId] : [],
        ),
      ),
    ];
    return ids.length === 0
      ? Effect.succeed({})
      : threadManagement.getThreadTitles(ids).pipe(Effect.orElseSucceed(() => ({})));
  };
  // Show that the binding is inactive even before the first report fails.
  const reportToInactiveReason = (
    shell: OrchestrationV2ThreadShell,
  ): Effect.Effect<{ readonly reportToInactive?: string }> => {
    const reportTo = shell.reportTo;
    if (!reportTo || reportTo.on === "never" || reportTo.environmentId !== undefined)
      return Effect.succeed({});
    return threadManagement.getThreadShell(reportTo.threadId).pipe(
      Effect.map((owner) =>
        owner == null || owner.deletedAt !== null
          ? { reportToInactive: "The owner thread was deleted." }
          : owner.archivedAt !== null
            ? { reportToInactive: "The owner thread is archived." }
            : shell.archivedAt !== null
              ? { reportToInactive: "This thread is archived." }
              : canDeliverReportTo(shell, owner)
                ? {}
                : { reportToInactive: "The owner thread can no longer receive notices." },
      ),
      Effect.orElseSucceed(() => ({})),
    );
  };
  const providerRegistry = yield* ProviderRegistry.ProviderRegistry;
  const providerAdapters = yield* ProviderAdapterRegistry.ProviderAdapterRegistryV2;
  const scheduledTasks = yield* ScheduledTaskService.ScheduledTaskService;
  const projects = yield* ProjectService.ProjectService;
  const threadLaunch = yield* ThreadLaunchService.ThreadLaunchService;
  const gitDriver = yield* GitVcsDriver.GitVcsDriver;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const remoteDelegation = yield* RemoteDelegation.RemoteDelegation;
  const threadAccounts = yield* ThreadAccountService.ThreadAccounts;
  const threadAccountRouting = yield* ThreadAccountRouting.ThreadAccountRouting;

  // Fork: maps a folder to the threads using it, across projects, so cleanup tools can tell
  // which checkouts are still claimed.
  const listThreadsUsingPath = Effect.fn("OrchestratorMcpService.listThreadsUsingPath")(function* (
    scope: McpInvocationScope,
    currentThreadId: ThreadId | null,
    input: OrchestratorMcpThreadListInput,
    path: string,
  ) {
    const canonical = canonicalAbsolutePath(path);
    if (canonical === null) {
      return yield* failure("invalid_request", "`path` must be an absolute path.");
    }
    // Clients that fill every optional field send `[]` and `false`, which filter nothing.
    const ignored = [
      input.projectId !== undefined && "projectId",
      input.allProjects === true && "allProjects",
      (input.statuses?.length ?? 0) > 0 && "statuses",
      input.titleContains !== undefined && "titleContains",
      input.settled !== undefined && "settled",
      input.snoozed !== undefined && "snoozed",
      input.stalled !== undefined && "stalled",
      input.includeSubagents === false && "includeSubagents",
      input.archived === true && "archived",
    ].filter((name) => name !== false);
    if (ignored.length > 0) {
      return yield* failure(
        "invalid_request",
        `\`path\` lists every project's threads and takes only includeArchived, cursor and limit; drop ${ignored.join(", ")}.`,
      );
    }
    const listFailure = (error: unknown) =>
      failure("orchestration_error", `Unable to list threads: ${errorMessage(error)}`);
    const found = yield* threadManagement
      .findThreadsUsingPath(canonical)
      .pipe(Effect.mapError(listFailure));
    const uses = found.threads.filter(
      (use) => input.includeArchived === true || (!use.archived && !use.deleted),
    );
    const cursor = input.cursor ?? 0;
    const limit = input.limit ?? DEFAULT_THREAD_LIST_LIMIT;
    const page = uses.slice(cursor, cursor + limit);
    const shellsIn = (location: "active" | "archive", threadIds: ReadonlyArray<ThreadId>) =>
      threadIds.length === 0
        ? Effect.succeed([])
        : threadManagement.getShellSnapshot({ location, threadIds }).pipe(
            Effect.map((snapshot) =>
              location === "archive" ? snapshot.archivedThreads : snapshot.threads,
            ),
            Effect.mapError(listFailure),
          );
    const retained = page.filter((use) => !use.deleted);
    const shells = new Map(
      [
        ...(yield* shellsIn(
          "active",
          retained.flatMap((use) => (use.archived ? [] : [use.threadId])),
        )),
        ...(yield* shellsIn(
          "archive",
          retained.flatMap((use) => (use.archived ? [use.threadId] : [])),
        )),
      ].map((shell) => [shell.id, shell] as const),
    );
    return {
      projectId: null,
      currentThreadId,
      threads: [],
      pathMatches: page.map((use): OrchestratorMcpThreadPathMatch => {
        const shell = shells.get(use.threadId);
        return {
          threadId: use.threadId,
          projectId: use.projectId,
          title: use.title,
          link: threadLinkFor(scope, use.threadId, use.title),
          status: shell === undefined ? "idle" : threadStatus(shell),
          archived: use.archived,
          deleted: use.deleted,
          settled: use.settled,
          updatedAt: DateTime.formatIso(use.updatedAt),
          matchedField: use.field,
          matchedPath: use.path,
          relation: use.relation,
        };
      }),
      projectPathMatches: found.projects.map((project) => ({
        projectId: project.projectId,
        title: project.title,
        deleted: project.deleted,
        matchedField: project.field,
        matchedPath: project.path,
        relation: project.relation,
      })),
      pathBound: found.bound,
      nextCursor: cursor + limit < uses.length ? cursor + limit : null,
      total: uses.length,
    } satisfies OrchestratorMcpThreadListResult;
  });

  const requireProject = (projectId: ProjectId) =>
    projects.getById(projectId).pipe(
      Effect.mapError((error) =>
        failure("orchestration_error", `Unable to read project ${projectId}: ${error.message}`),
      ),
      Effect.flatMap(
        Option.match({
          onNone: () =>
            Effect.fail(failure("invalid_request", `Project ${projectId} was not found.`)),
          onSome: Effect.succeed,
        }),
      ),
    );

  const projectDefaultModelSelection = Effect.fn(
    "OrchestratorMcpService.projectDefaultModelSelection",
  )(function* (project: Effect.Success<ReturnType<typeof requireProject>>) {
    const settings = yield* serverSettings.getSettings.pipe(
      Effect.mapError(() => failure("orchestration_error", "Unable to read server settings.")),
    );
    const selection = replaceHiddenModel(
      { settings, providers: yield* providerRegistry.getProviders },
      project.id,
      resolveProjectSettings(settings, project.id, project).settings.defaultModelSelection,
    );
    if (selection === null)
      return yield* failure(
        "invalid_request",
        `Project ${project.id} has no default model, so this caller cannot pick one for it.`,
      );
    return selection;
  });
  const secretRequests = yield* SecretRequests.SecretRequests;

  const requireCapability = (scope: McpInvocationScope) =>
    scope.capabilities.has("orchestration")
      ? Effect.void
      : Effect.fail(
          failure(
            "capability_denied",
            "This MCP credential does not grant orchestration capabilities.",
          ),
        );

  const loadThreadRecords = <K extends ProjectionRecordField>(
    threadId: ThreadId,
    fields: ReadonlyArray<K>,
    filter?: ProjectionRecordFilter,
  ) =>
    threadManagement
      .getThreadRecords(threadId, fields, filter)
      .pipe(
        Effect.mapError((error) =>
          failure(
            "orchestration_error",
            `Unable to read thread ${threadId}: ${errorMessage(error)}`,
          ),
        ),
      );

  // Runs on every MCP call, and long threads hold thousands of records; callers need only active runs.
  const loadCallerRecords = <K extends "runs">(threadId: ThreadId, fields: ReadonlyArray<K>) =>
    loadThreadRecords(threadId, fields, {
      runStatuses: ThreadManagementService.ACTIVE_RUN_STATUSES,
    });

  // A dispatcher thread holds thousands of tasks, each with its full prompt; read only the ones named.
  const loadTasks = (threadId: ThreadId, taskIds: ReadonlyArray<NodeId>) =>
    threadManagement.getThreadRecords(threadId, ["subagents"], { subagentIds: taskIds }).pipe(
      Effect.map(({ subagents }) => subagents),
      Effect.mapError((error) =>
        failure("orchestration_error", `Unable to read thread ${threadId}: ${errorMessage(error)}`),
      ),
    );

  const loadCaller = Effect.fn("OrchestratorMcpService.loadCaller")(function* <K extends "runs">(
    scope: McpInvocationScope,
    fields: ReadonlyArray<K>,
  ) {
    yield* requireCapability(scope);
    if (scope.thread === undefined) {
      return {
        parent: undefined,
        limits: clientModeCeiling(scope.client),
      } as const;
    }
    const parent = yield* loadCallerRecords(scope.thread.threadId, fields);
    return {
      parent,
      limits: {
        runtimeMode: parent.thread.runtimeMode,
        interactionMode: parent.thread.interactionMode,
      },
    } as const;
  });

  const loadThreadCaller = Effect.fn("OrchestratorMcpService.loadThreadCaller")(function* (
    scope: McpInvocationScope,
    operation: string,
  ) {
    yield* requireCapability(scope);
    const threadScope = yield* requireThreadScope(scope, operation);
    const parent = yield* loadCallerRecords(threadScope.thread.threadId, ["runs"]);
    return { scope: threadScope, parent } as const;
  });

  const resolveProjectTarget = (
    scope: McpInvocationScope,
    parent: Pick<OrchestrationV2ThreadProjection, "thread"> | undefined,
    projectId: ProjectId | undefined,
    missing = targetRequired(scope, "projectId"),
  ) =>
    projectId !== undefined
      ? Effect.succeed(projectId)
      : parent !== undefined
        ? Effect.succeed(parent.thread.projectId)
        : Effect.fail(missing);

  const loadTargetThread = Effect.fn("OrchestratorMcpService.loadTargetThread")(function* (
    scope: McpInvocationScope,
    threadId: ThreadId,
    turnItemId?: TurnItemId,
  ) {
    const shell = yield* threadManagement
      .getThreadShell(threadId)
      .pipe(Effect.mapError(threadManagementFailure));
    if (shell === null || shell.deletedAt !== null) {
      return yield* threadNotFound(
        threadManagement,
        scope,
        threadId,
        `Thread ${threadId} was not found.`,
      );
    }
    return yield* threadManagement
      .getProjectThreadRecords(
        { projectId: shell.projectId, threadId },
        turnItemId === undefined ? [] : ["turnItems"],
        turnItemId === undefined ? undefined : { turnItemId },
      )
      .pipe(Effect.mapError(threadManagementFailure));
  });

  const loadScopedThread = Effect.fn("OrchestratorMcpService.loadScopedThread")(function* <
    K extends "runs",
  >(scope: McpInvocationScope, threadId: ThreadId, callerFields: ReadonlyArray<K>) {
    const caller = yield* loadCaller(scope, callerFields);
    // Only the thread row: the caller's own record holds just its active runs.
    const target: Pick<OrchestrationV2ThreadProjection, "thread"> =
      caller.parent !== undefined && threadId === caller.parent.thread.id
        ? caller.parent
        : yield* loadTargetThread(scope, threadId);
    return { ...caller, target } as const;
  });

  /** Cross-thread writes require a live caller run; stale session credentials cannot authorize them. */
  const assertLiveCallerForOtherThread = (
    scope: McpInvocationScope,
    parent: Pick<OrchestrationV2ThreadProjection, "thread" | "runs"> | undefined,
    target: Pick<OrchestrationV2ThreadProjection, "thread">,
  ) =>
    parent === undefined || target.thread.id === parent.thread.id
      ? Effect.void
      : assertLiveCaller(scope, parent);

  const assertLiveCallerForOtherProject = (
    scope: McpInvocationScope,
    parent: Pick<OrchestrationV2ThreadProjection, "thread" | "runs"> | undefined,
    projectId: ProjectId,
  ) =>
    parent === undefined || projectId === parent.thread.projectId
      ? Effect.void
      : assertLiveCaller(scope, parent);

  const assertLiveCaller = (
    scope: McpInvocationScope,
    parent: Pick<OrchestrationV2ThreadProjection, "thread" | "runs">,
  ) => {
    const notActive = failure(
      "parent_not_active",
      "The calling provider no longer owns an active thread run.",
    );
    const activeRun = ThreadManagementService.latestActiveRun(parent);
    if (parent.thread.archivedAt === null && activeRun === undefined) {
      // Decide from this one fresh snapshot: a run may have started since `parent` was read.
      return threadManagement.getThreadShell(parent.thread.id).pipe(
        Effect.mapError(threadManagementFailure),
        Effect.flatMap((shell) =>
          isLiveCallerShell(shell, scope.thread?.providerInstanceId)
            ? Effect.void
            : Effect.fail(notActive),
        ),
      );
    }
    return parent.thread.archivedAt !== null ||
      activeRun === undefined ||
      activeRun.providerInstanceId !== scope.thread?.providerInstanceId
      ? Effect.fail(notActive)
      : Effect.void;
  };

  // A background subagent keeps calling tools after the run that started it settles. Its
  // delegations join that latest run, whose completion cohort wakes the thread once they finish.
  const backgroundSubagentRun = Effect.fn("OrchestratorMcpService.backgroundSubagentRun")(
    function* (scope: McpInvocationScope, threadId: ThreadId) {
      const shell = yield* threadManagement
        .getThreadShell(threadId)
        .pipe(Effect.mapError(threadManagementFailure));
      if (
        shell?.activeRunId !== null ||
        shell.latestRunId === null ||
        !isLiveCallerShell(shell, scope.thread?.providerInstanceId)
      ) {
        return undefined;
      }
      const { runs } = yield* loadThreadRecords(threadId, ["runs"], {
        runIds: [shell.latestRunId],
      });
      return runs[0];
    },
  );

  const loadReadableThread = Effect.fn("OrchestratorMcpService.loadReadableThread")(function* (
    scope: McpInvocationScope,
    threadId: ThreadId,
    runLimit: number,
  ) {
    const { parent } = yield* loadCaller(scope, []);
    const exactShell = yield* threadManagement
      .getThreadShell(threadId)
      .pipe(Effect.mapError(threadManagementFailure));
    const candidate = exactShell === null ? readableDelegatedTaskId(threadId) : null;
    const shell =
      candidate === null
        ? exactShell
        : yield* threadManagement
            .getThreadShell(candidate)
            .pipe(Effect.mapError(threadManagementFailure));
    if (shell === null || shell.deletedAt !== null) {
      // Handoff sources of every version match this exact text when an import never landed.
      if (scope.client?.linked === true && isMovedThreadId(threadId)) {
        return yield* failure("thread_not_found", `Thread ${threadId} is no longer available.`);
      }
      return yield* threadNotFound(
        threadManagement,
        scope,
        threadId,
        `Thread ${threadId} was not found.`,
      );
    }
    const input = { projectId: shell.projectId, threadId: shell.id };
    // Acknowledging a caller's child-task result matches it against every run and transfer.
    if (
      parent !== undefined &&
      shell.lineage.parentThreadId === parent.thread.id &&
      shell.lineage.relationshipToParent === "subagent"
    ) {
      const target = yield* threadManagement
        .getProjectThreadRecords(
          input,
          ["runs", "providerTurns", "runtimeRequests", "contextTransfers"],
          { inboxRuns: "hide" },
        )
        .pipe(Effect.mapError(threadManagementFailure));
      return { parent, target, shell, runCount: target.runs.length } as const;
    }
    // Long threads hold thousands of runs; the read shows only the recent and active ones.
    const [records, runCount] = yield* Effect.all([
      threadManagement.getProjectThreadRecords(input, ["runs", "runtimeRequests"], {
        latestRunLimit: runLimit,
        runStatuses: ThreadManagementService.ACTIVE_RUN_STATUSES,
        runtimeRequestStatuses: ["pending"],
        inboxRuns: "hide",
      }),
      threadManagement.getRunCount(shell.id),
    ]).pipe(Effect.mapError(threadManagementFailure));
    const { providerTurns } =
      records.runs.length === 0
        ? { providerTurns: [] }
        : yield* threadManagement
            .getProjectThreadRecords(input, ["providerTurns"], {
              providerTurnAttemptIds: records.runs.flatMap((run) => run.activeAttemptId ?? []),
            })
            .pipe(Effect.mapError(threadManagementFailure));
    const target = { ...records, providerTurns, contextTransfers: [] };
    return { parent, target, shell, runCount } as const;
  });

  const loadProviders = providerRegistry.getProviders;

  /** The folder the composer's model picker scans for this thread. */
  const parentWorkspaceCwd = (parent: Pick<OrchestrationV2ThreadProjection, "thread">) =>
    parent.thread.worktreePath
      ? Effect.succeed(parent.thread.worktreePath)
      : projects.getById(parent.thread.projectId).pipe(
          Effect.map((project) =>
            Option.getOrUndefined(Option.map(project, ({ workspaceRoot }) => workspaceRoot)),
          ),
          Effect.orElseSucceed(() => undefined),
        );

  const scanWorkspace = (
    instanceId: ServerProvider["instanceId"],
    cwd: string,
    options?: { readonly fresh?: boolean; readonly modelsOnly?: boolean },
  ) =>
    projects
      .workspaceScanDirectory(cwd)
      .pipe(
        Effect.flatMap((scanCwd) =>
          providerRegistry.refreshWorkspaceSnapshot({ instanceId, cwd, scanCwd, ...options }),
        ),
      );

  const loadOrchestrationCapableInstanceIds = () =>
    providerAdapters.list().pipe(Effect.map((instanceIds) => new Set(instanceIds)));

  /** Background agents miss foreground-only health probes; re-probe once before refusing. */
  const assertTargetEnabledForProject = (
    parent: Pick<OrchestrationV2ThreadProjection, "thread">,
    commandId: CommandId,
    target: ResolvedTarget,
  ) =>
    threadManagement
      .assertProviderInstanceEnabled({
        projectId: parent.thread.projectId,
        commandId,
        instanceId: target.modelSelection.instanceId,
      })
      .pipe(Effect.mapError(threadManagementFailure));

  const resolveTargetRechecking = Effect.fn("OrchestratorMcpService.resolveTargetRechecking")((
    input: Parameters<typeof resolveTarget>[0] & {
      readonly cwd: string | undefined;
      readonly acceptedFamilySelection?: ModelSelection | undefined;
    },
  ) => {
    if (input.acceptedFamilySelection !== undefined) {
      return Effect.succeed({
        modelSelection: input.acceptedFamilySelection,
        supportedRuntimeModes: undefined,
      });
    }
    const providers = withWorkspaceModels(input.providers, input.cwd);
    const requested = input.target;
    const model = requested?.model;
    const inheritedInstanceId = input.parent.thread.modelSelection.instanceId;
    const implicitFamily =
      model !== undefined &&
      isModelFamilyAlias(model) &&
      requested?.providerInstanceId === undefined &&
      requested?.driverKind === undefined;
    const instanceId =
      requested?.providerInstanceId ??
      (implicitFamily
        ? FamilyAliases.defaultFamilyProvider(model)
        : requested?.driverKind === undefined
          ? inheritedInstanceId
          : undefined);
    const resolved = resolveTarget({
      ...input,
      providers,
    });
    if (instanceId === undefined) return resolved;
    const cwd = input.cwd;
    return resolved.pipe(
      // The folder can offer options, such as its own agents, that the machine's models lack.
      Effect.catchIf(
        (error) => error.code === "invalid_request" && input.target?.options !== undefined,
        (error) =>
          cwd === undefined
            ? Effect.fail(error)
            : scanWorkspace(instanceId, cwd, { modelsOnly: true }).pipe(
                Effect.flatMap((providers) =>
                  resolveTarget({ ...input, providers: withWorkspaceModels(providers, cwd) }),
                ),
              ),
      ),
      Effect.catchIf(
        (error) => error.code === "provider_unavailable" || error.code === "model_unavailable",
        () =>
          (input.cwd === undefined
            ? providerRegistry.refreshInstance(instanceId)
            : providerRegistry
                .refreshInstance(instanceId)
                .pipe(Effect.andThen(scanWorkspace(instanceId, input.cwd)))
          ).pipe(
            Effect.flatMap((providers) =>
              resolveTarget({
                ...input,
                providers: withWorkspaceModels(providers, input.cwd),
              }),
            ),
          ),
      ),
    );
  });

  // Fork: a model the caller's provider lacks picks the one other usable provider offering it.
  const inferInstanceForModel = Effect.fn("OrchestratorMcpService.inferInstanceForModel")(
    function* (input: {
      readonly model: string;
      readonly options: ReadonlyArray<ProviderOptionSelection> | undefined;
      readonly inheritedInstanceId: ProviderInstanceId;
      readonly projectId: ProjectId;
      readonly providers: ReadonlyArray<ServerProvider>;
      readonly orchestrationCapableInstanceIds: ReadonlySet<ProviderInstanceId>;
      readonly skipProjectEnablementFilter: boolean;
    }) {
      const inherited = input.providers.find(
        (provider) => provider.instanceId === input.inheritedInstanceId,
      );
      if (
        inherited === undefined ||
        inherited.models.length === 0 ||
        offersModel(inherited, input.model) ||
        modelCatalogSwitchedByOptions(inherited, input.model, input.options) !== undefined
      ) {
        return undefined;
      }
      const matches: Array<ProviderInstanceId> = [];
      for (const candidate of input.providers) {
        if (
          candidate === inherited ||
          !input.orchestrationCapableInstanceIds.has(candidate.instanceId) ||
          providerConstraints(candidate, true).length > 0 ||
          !offersModel(candidate, input.model)
        ) {
          continue;
        }
        const enabledForProject =
          input.skipProjectEnablementFilter ||
          (yield* threadManagement.isProviderInstanceEnabledForProject({
            projectId: input.projectId,
            instanceId: candidate.instanceId,
          }));
        if (enabledForProject) matches.push(candidate.instanceId);
      }
      if (matches.length > 1) {
        return yield* failure(
          "invalid_request",
          `Model ${input.model} is offered by providers ${matches.join(", ")}. Pass target.providerInstanceId.`,
        );
      }
      return matches[0];
    },
  );

  /**
   * The user's top starred model on this instance, else their top visible model. With every model
   * hidden it falls back to the provider's first model, as before, rather than refusing the call.
   */
  const instanceDefaultModel = Effect.fn("OrchestratorMcpService.instanceDefaultModel")(function* (
    provider: ServerProvider,
  ) {
    const settings = yield* serverSettings.getSettings.pipe(
      Effect.mapError(() => failure("orchestration_error", "Unable to read server settings.")),
    );
    const starred = new Set(
      (settings.favorites ?? [])
        .filter((favorite) => favorite.provider === provider.instanceId)
        .map((favorite) => resolveModelFavoriteSlug([provider], favorite)),
    );
    // Fork: a retired ID a CLI Proxy hub serves as another model is never the default.
    const models = visibleModels(
      provider,
      settings.providerModelPreferences?.[provider.instanceId],
    ).filter((model) => model.servedBy === undefined);
    return (models.find((model) => starred.has(model.slug)) ?? models[0] ?? provider.models[0])
      ?.slug;
  });

  const resolveTarget = Effect.fn("OrchestratorMcpService.resolveTarget")(function* (input: {
    readonly parent: {
      readonly thread: Pick<
        OrchestrationV2ThreadProjection["thread"],
        "modelSelection" | "projectId" | "runtimeMode"
      >;
    };
    readonly target: OrchestratorMcpTarget | undefined;
    readonly projectId?: ProjectId;
    readonly providers: ReadonlyArray<ServerProvider>;
    /** Receipt replays bypass current settings because they start no work. Dispatch must reuse the checked command ID. */
    readonly skipProjectEnablementFilter?: boolean;
    /** What the provider is refused for, in the error. */
    readonly work?: string;
    /** A retry replays its accepted command; refusing it here would lose that replay. */
    readonly skipAgentModeRefusal?: boolean;
    readonly callerOptionSelection?: ModelSelection | null;
    readonly familyPreferredInstanceId?: ProviderInstanceId | null | undefined;
  }): Effect.fn.Return<ResolvedTarget, OrchestratorMcpFailure> {
    const requestedInstanceId = input.target?.providerInstanceId;
    const requestedDriver = input.target?.driverKind;
    const orchestrationCapableInstanceIds = yield* loadOrchestrationCapableInstanceIds();
    let instanceId = requestedInstanceId;

    if (instanceId === undefined && requestedDriver !== undefined) {
      const candidates = input.providers.filter(
        (provider) =>
          provider.driver === requestedDriver &&
          orchestrationCapableInstanceIds.has(provider.instanceId),
      );
      if (candidates.length === 0) {
        return yield* failure(
          "provider_unavailable",
          `No V2 provider adapter is registered for driver ${requestedDriver}.`,
        );
      }
      const healthyCandidates = candidates.filter(
        (candidate) => providerConstraints(candidate, true).length === 0,
      );
      const inheritedCandidate = healthyCandidates.find(
        (candidate) => candidate.instanceId === input.parent.thread.modelSelection.instanceId,
      );
      const orderedCandidates = [
        ...(inheritedCandidate === undefined ? [] : [inheritedCandidate]),
        ...healthyCandidates.filter((candidate) => candidate !== inheritedCandidate),
      ];
      for (const candidate of orderedCandidates) {
        const enabledForProject =
          input.skipProjectEnablementFilter === true ||
          (yield* threadManagement.isProviderInstanceEnabledForProject({
            projectId: input.projectId ?? input.parent.thread.projectId,
            instanceId: candidate.instanceId,
          }));
        if (enabledForProject) {
          instanceId = candidate.instanceId;
          break;
        }
      }
      if (instanceId === undefined) {
        return yield* failure(
          "provider_unavailable",
          healthyCandidates.length === 0
            ? `No available V2 provider instance for driver ${requestedDriver}.`
            : `No instance of driver ${requestedDriver} is enabled for this project.`,
        );
      }
    }
    if (instanceId === undefined && input.target?.model !== undefined) {
      const { model } = input.target;
      const inheritedInstanceId = input.parent.thread.modelSelection.instanceId;
      const projectId = input.projectId ?? input.parent.thread.projectId;
      instanceId = isModelFamilyAlias(model)
        ? yield* resolveFamilyProvider(
            model,
            input.providers,
            input.familyPreferredInstanceId === undefined
              ? inheritedInstanceId
              : (input.familyPreferredInstanceId ?? undefined),
            (instanceId) =>
              input.skipProjectEnablementFilter === true
                ? Effect.succeed(true)
                : threadManagement.isProviderInstanceEnabledForProject({ projectId, instanceId }),
            orchestrationCapableInstanceIds,
          )
        : yield* inferInstanceForModel({
            model,
            options: input.target.options,
            inheritedInstanceId,
            projectId,
            providers: input.providers,
            orchestrationCapableInstanceIds,
            skipProjectEnablementFilter: input.skipProjectEnablementFilter === true,
          });
    }
    instanceId ??= input.parent.thread.modelSelection.instanceId;

    const provider = input.providers.find((candidate) => candidate.instanceId === instanceId);
    if (provider === undefined) {
      return yield* failure(
        "provider_unavailable",
        `Provider instance ${instanceId} is not registered.`,
      );
    }
    if (requestedDriver !== undefined && provider.driver !== requestedDriver) {
      return yield* failure(
        "invalid_request",
        `Provider instance ${instanceId} uses driver ${provider.driver}, not ${requestedDriver}.`,
      );
    }
    const constraints = providerConstraints(
      provider,
      orchestrationCapableInstanceIds.has(provider.instanceId),
    );
    if (constraints.length > 0) {
      return yield* failure(
        "provider_unavailable",
        `Provider ${instanceId} cannot run ${input.work ?? "a child task"}: ${constraints.join(" ")}`,
      );
    }

    const inheritedSelection = input.parent.thread.modelSelection;
    const requestedModel = input.target?.model;
    const antigravityTarget =
      requestedModel === undefined ? undefined : antigravitySuffixedModel(provider, requestedModel);
    const modelInput =
      antigravityTarget?.model ??
      requestedModel ??
      (instanceId === inheritedSelection.instanceId
        ? inheritedSelection.model
        : input.skipProjectEnablementFilter === true
          ? // A retry only replays its accepted command, so it resolves as before preferences.
            provider.models[0]?.slug
          : yield* instanceDefaultModel(provider));
    if (modelInput === undefined) {
      return yield* failure(
        "model_unavailable",
        `Provider ${instanceId} has no model available for inheritance.`,
      );
    }
    const model =
      requestedModel === undefined
        ? modelInput
        : yield* requireAdvertisedModel(provider, modelInput, input.target?.options);
    const optionCatalogModel =
      requestedModel === undefined
        ? undefined
        : modelCatalogSwitchedByOptions(provider, model, input.target?.options);
    const advertised = advertisedModel(provider, model);
    const descriptors = (advertised ?? optionCatalogModel)?.capabilities?.optionDescriptors;
    const validatedOptions = validateModelOptions(
      provider,
      model,
      input.target?.options,
      optionCatalogModel,
    );
    // A retry only replays its accepted command; options it can no longer validate must not refuse it.
    const requestedOptions = yield* input.skipAgentModeRefusal === true
      ? validatedOptions.pipe(Effect.orElseSucceed(() => undefined))
      : validatedOptions;
    if (input.skipAgentModeRefusal !== true) {
      const heldSelection =
        input.callerOptionSelection === undefined
          ? inheritedSelection
          : input.callerOptionSelection;
      yield* refuseAgentModePick({
        callerRuntimeMode: input.parent.thread.runtimeMode,
        picked: requestedOptions,
        descriptors: descriptors ?? [],
        held: instanceId === heldSelection?.instanceId ? heldSelection.options : undefined,
      });
    }

    let options: ReadonlyArray<ProviderOptionSelection> | undefined;
    if (selectsModel(inheritedSelection, provider, model)) {
      options = knownOptions(
        withLegacyUltracodeEffort(descriptors, inheritedSelection.options),
        descriptors,
      );
    } else if (input.skipProjectEnablementFilter !== true) {
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError(() => failure("orchestration_error", "Unable to read server settings.")),
      );
      options = savedModelOptions(
        resolveProjectSettings(settings, input.projectId ?? input.parent.thread.projectId).settings,
        provider,
        model,
      );
    }
    if (requestedOptions !== undefined || antigravityTarget !== undefined) {
      const selections = new Map(
        (requestedOptions?.length === 0 ? [] : (options ?? [])).map((selection) => [
          selection.id,
          selection,
        ]),
      );
      if (antigravityTarget !== undefined && requestedOptions?.length !== 0) {
        selections.set(antigravityTarget.thinking.id, antigravityTarget.thinking);
      }
      for (const selection of requestedOptions ?? []) {
        selections.set(selection.id, selection);
      }
      options = [...selections.values()];
    }
    return {
      modelSelection: { instanceId, model, ...(options === undefined ? {} : { options }) },
      supportedRuntimeModes: provider.supportedRuntimeModes,
    };
  });

  const requestKey = (clientRequestId: string | undefined): Effect.Effect<string> =>
    clientRequestId === undefined ? random.uuidV4() : Effect.succeed(clientRequestId);

  // Fork: a new thread's account, resolved on its instance's hub before anything is created.
  const launchAccountChoice = Effect.fn("OrchestratorMcpService.launchAccountChoice")(function* (
    instanceId: ProviderInstanceId,
    target: OrchestratorMcpTarget | undefined,
  ) {
    if (target?.waitWhenOut === true && !target.account) {
      return yield* failure(
        "invalid_request",
        "waitWhenOut needs an account. Nothing was created.",
      );
    }
    if (target?.account === null) return null;
    if (!target?.account) return undefined;
    return yield* threadAccounts
      .launchChoice({ instanceId, account: target.account, stall: target.waitWhenOut })
      .pipe(
        Effect.mapError((error) =>
          failure("invalid_request", `${error.detail} Nothing was created.`),
        ),
      );
  });

  const taskNotFound = Effect.fn("OrchestratorMcpService.taskNotFound")(function* (
    scope: McpThreadInvocationScope,
    taskId: NodeId,
  ): Effect.fn.Return<never, OrchestratorMcpFailure> {
    const owner = yield* threadManagement
      .findAppOwnedTaskThreadId(taskId)
      .pipe(Effect.mapError(threadManagementFailure));
    if (owner !== null && owner !== scope.thread.threadId) {
      return yield* failure(
        "task_not_found",
        `Delegated task ${taskId} belongs to thread ${owner}, not thread ${scope.thread.threadId}. ` +
          "Only the thread that delegated a task can check or cancel it.",
      );
    }
    const { subagents } = yield* loadThreadRecords(scope.thread.threadId, ["subagents"], {
      omitSettledSubagents: true,
    });
    const open = subagents.filter(
      (task) =>
        task.origin === "app_owned" &&
        (task.childThreadId !== null || task.remoteChild !== undefined),
    );
    const listed = open
      .slice(0, MAX_LISTED_TASKS)
      .map((task) => (task.title ? `${task.id} (${task.title})` : task.id))
      .join(", ");
    const more =
      open.length > MAX_LISTED_TASKS ? `, and ${open.length - MAX_LISTED_TASKS} more` : "";
    const restoredId = prefixlessDelegatedThreadId(taskId);
    const canonicalHint = restoredId === undefined ? "" : ` Check the full ID \`${restoredId}\`.`;
    // Fork: a near-miss among every task this thread delegated, settled ones included.
    const owned = (yield* loadThreadRecords(scope.thread.threadId, ["subagents"])).subagents.filter(
      (task) => task.origin === "app_owned" && task.threadId === scope.thread.threadId,
    );
    const nearMiss =
      restoredId === undefined
        ? findNearMiss(
            taskId,
            owned.map((task) => ({ id: task.id, title: task.title ?? undefined })),
          )
        : undefined;
    return yield* failure(
      "task_not_found",
      `No delegated task with id ${taskId} exists on thread ${scope.thread.threadId}. ` +
        (open.length === 0
          ? "This thread has no open delegated tasks."
          : `Open delegated tasks on this thread: ${listed}${more}.`) +
        canonicalHint +
        (nearMiss === undefined ? "" : nearMissHint(nearMiss)) +
        " To read a thread you did not delegate, use t3_thread_read with its thread address.",
    );
  });

  const loadOwnedTask = Effect.fn("OrchestratorMcpService.loadOwnedTask")(function* (
    scope: McpThreadInvocationScope,
    taskId: NodeId,
  ) {
    const isOwned = (task: OrchestrationV2ThreadProjection["subagents"][number]) =>
      task.origin === "app_owned" &&
      task.threadId === scope.thread.threadId &&
      (task.childThreadId !== null || task.remoteChild !== undefined);
    const exact = (yield* loadTasks(scope.thread.threadId, [taskId])).find(
      (task) => task.id === taskId && isOwned(task),
    );
    if (exact !== undefined) return exact;

    const link = readThreadAddressLink(taskId);
    const address = link?.threadId ?? taskId;
    const localAddress = link?.environmentId == null || link.environmentId === scope.environmentId;
    const restoredId = link === undefined ? prefixlessDelegatedThreadId(address) : undefined;
    const matchesChild = (
      task: OrchestrationV2ThreadProjection["subagents"][number],
      matchesId: (id: ThreadId) => boolean,
    ) =>
      (localAddress && task.childThreadId !== null && matchesId(task.childThreadId)) ||
      (task.remoteChild !== undefined &&
        (link?.environmentId == null || task.remoteChild.environmentId === link.environmentId) &&
        matchesId(task.remoteChild.threadId));
    const { subagents } = yield* loadThreadRecords(scope.thread.threadId, ["subagents"]);
    const owned = subagents.filter(isOwned);
    // Distinct delegated children can have IDs whose percent encodings overlap.
    const literalChild = restoredId ?? address;
    let matches = owned.filter((task) => matchesChild(task, (id) => id === literalChild));
    if (matches.length === 0 && link === undefined && restoredId === undefined) {
      const exactNodeId = exactDelegatedNodeId(address);
      const exactNode = owned.find((task) => task.id === exactNodeId);
      if (exactNode !== undefined) return exactNode;

      const nodeAddresses = delegatedTaskAddresses(address, "node");
      const childAddresses = delegatedTaskAddresses(address, "thread");
      matches = owned.filter(
        (task) =>
          nodeAddresses.includes(task.id) ||
          trailingIdMatches(address, task.id) ||
          matchesChild(task, (id) => childAddresses.includes(id) || trailingIdMatches(address, id)),
      );
    }
    if (matches.length > 1) {
      return yield* failure(
        "invalid_request",
        ambiguousMessage(
          taskId,
          "of your delegated tasks",
          matches.map((task) => ({ id: task.id, title: task.title ?? undefined })),
        ),
      );
    }
    return matches[0];
  });

  const readTask = Effect.fn("OrchestratorMcpService.readTask")(function* (
    scope: McpThreadInvocationScope,
    address: NodeId,
    waitTimedOut = false,
    acknowledgeTerminal = false,
    acknowledgementOperation = "task-status-acknowledge",
  ): Effect.fn.Return<OrchestratorMcpDelegateTaskResult, OrchestratorMcpFailure> {
    yield* requireCapability(scope);
    const task = yield* loadOwnedTask(scope, address);
    if (task === undefined || (task.childThreadId === null && task.remoteChild === undefined)) {
      return yield* taskNotFound(scope, address);
    }
    const taskId = task.id;
    if (task.childThreadId === null) {
      return yield* readRemoteTask(scope, task, waitTimedOut, acknowledgeTerminal);
    }
    const records = yield* threadManagement
      .getThreadRecords(
        task.childThreadId,
        [
          "runs",
          "messages",
          "contextTransfers",
          "subagents",
          "providerThreads",
          "providerTurns",
          "runtimeRequests",
          "nodes",
        ],
        // Progress reads only active or undelivered tasks under the child.
        { messageRoles: ["user"], omitSettledLeafNodes: true, omitSettledSubagents: true },
      )
      .pipe(Effect.mapError(threadManagementFailure));
    const childControls = { ...records, runs: attributedRuns(records) };
    const { childRun, progress, followupRuns, taskResultRun } = delegatedTaskWork(
      childControls,
      task,
    );
    const taskWorkState =
      followupRuns === undefined
        ? progress.state
        : !isTerminalTaskStatus(taskStatusForRun(taskResultRun))
          ? "working"
          : // As finalization holds it: under `settled` for any of the child's work, under
            // `every_turn` only for work the child marked with t3_background_wait.
            taskResultRun !== undefined &&
              runOutcome(taskResultRun) === "completed" &&
              ((task.notifyParent === "settled" &&
                (delegatedTaskAwaitsWork(followupRuns, childControls) ||
                  progress.state !== "result_available")) ||
                childControls.providerThreads.some((thread) =>
                  awaitedBackgroundWorkHolds(thread.pendingBackgroundTasks ?? []),
                ))
            ? "waiting_for_children"
            : "result_available";
    const heldForRestart =
      task.result === null &&
      taskWorkState === "result_available" &&
      (yield* threadManagement
        .delegatedTaskResultPending(task.childThreadId, childRun?.delegatedTaskId)
        .pipe(Effect.mapError(threadManagementFailure)));
    const recoveredQuestion =
      taskResultRun !== undefined &&
      (yield* threadManagement
        .recoveredQuestionPending(task.childThreadId, taskResultRun, childControls.runtimeRequests)
        .pipe(Effect.mapError(threadManagementFailure)));
    // Also correct receipts stored before promotion was distinguished from cancellation.
    const receipt =
      taskResultRun?.delegatedTaskId === task.id && cancelledBeforeStart(taskResultRun)
        ? promotionReceipt(
            taskResultRun,
            yield* threadManagement
              .getThreadRecords(task.childThreadId, ["runs", "messages", "turnItems"], {
                messageIds: [taskResultRun.userMessageId],
                runForMessageId: taskResultRun.userMessageId,
                firstUserMessageItemForMessageId: taskResultRun.userMessageId,
              })
              .pipe(Effect.mapError(threadManagementFailure)),
          )
        : undefined;
    const terminalRun =
      receipt !== undefined
        ? undefined
        : latestTerminalResultRun(
            childControls,
            childRun,
            heldForRestart ? taskResultRun : undefined,
          );
    const workState =
      receipt !== undefined || task.result !== null
        ? "result_available"
        : heldForRestart
          ? "working"
          : taskWorkState;
    const runStatus = taskStatusForRun(taskResultRun ?? childRun);
    const codexUsageHold = childRun?.status === "starting" ? childRun.codexUsageHold : null;
    // A follow-up can wait too, after the task's own run has ended.
    const startHeld = childControls.runs.map(activeStartHold).find((hold) => hold !== undefined);
    const status =
      receipt !== undefined
        ? ("completed" as const)
        : task.result === null && codexUsageHold != null
          ? ("waiting" as const)
          : task.result !== null
            ? taskStatusForRun(
                task.status === "completed" ||
                  task.status === "failed" ||
                  task.status === "cancelled" ||
                  task.status === "interrupted"
                  ? { status: task.status }
                  : childRun,
              )
            : workState === "result_available"
              ? // A cancelled task's finished turn settles it as interrupted.
                task.cancelledRunId !== undefined && runStatus === "completed"
                ? "interrupted"
                : runStatus
              : workingTaskStatus(runStatus);
    // Fetch assistant transcript records only when deriving an unstored result or a distinct follow-up summary.
    const summaryRun =
      receipt === undefined && task.result === null && isTerminalTaskStatus(status)
        ? taskResultRun
        : undefined;
    const latestSummaryRun =
      canExposeTaskRunResult(terminalRun) &&
      (terminalRun.id !== childRun?.id || workState === "waiting_for_children") &&
      terminalRun.id !== summaryRun?.id
        ? terminalRun
        : undefined;
    const runsNeedingText = [summaryRun, latestSummaryRun].filter(
      (run): run is OrchestrationV2Run => run !== undefined,
    );
    // Only the task's own result looks back for its report, and only among its own runs.
    const reportRuns =
      task.result === null &&
      taskResultRun !== undefined &&
      runsNeedingText.some((run) => run.id === taskResultRun.id)
        ? delegatedTaskReportRuns(childControls, taskResultRun).filter(
            (run) => followupRuns === undefined || followupRuns.some((own) => own.id === run.id),
          )
        : [];
    const resultRunIds = [...new Set([...runsNeedingText, ...reportRuns].map((run) => run.id))];
    const resultRecords =
      resultRunIds.length === 0
        ? { messages: [], turnItems: [] }
        : yield* threadManagement
            .getThreadRecords(task.childThreadId, ["messages", "turnItems"], {
              messageRoles: ["assistant"],
              messageRunIds: resultRunIds,
              turnItemRunIds: resultRunIds,
              turnItemTypes: SUBAGENT_RESULT_TURN_ITEM_TYPES,
            })
            .pipe(Effect.mapError(threadManagementFailure));
    const resultText = (run: OrchestrationV2Run) =>
      subagentResultForRun(
        {
          providerTurns: childControls.providerTurns,
          messages: [...childControls.messages, ...resultRecords.messages],
          turnItems: resultRecords.turnItems,
          runs: run.id === taskResultRun?.id ? reportRuns : [],
        },
        run,
      ).text;
    const derivedResult = summaryRun === undefined ? task.result : resultText(summaryRun);
    const latestTerminalSummary =
      latestSummaryRun === undefined ? null : resultText(latestSummaryRun);
    const resultTransfers = childControls.contextTransfers.filter(
      (transfer) =>
        transfer.type === "subagent_result" &&
        transfer.sourceThreadId === task.childThreadId &&
        transfer.targetThreadId === scope.thread.threadId,
    );
    const resultTransferForRun = (run: OrchestrationV2Run | undefined) =>
      !canExposeTaskRunResult(run)
        ? null
        : (resultTransfers.find((transfer) => transfer.sourcePoint.runId === run.id) ??
          (run.id === childRun?.id
            ? resultTransfers.find((transfer) => transfer.sourcePoint.runId === undefined)
            : undefined) ??
          null);
    const resultTransfer = taskResultTransfer(scope.thread.threadId, childControls, task) ?? null;
    const terminalStatus = terminalRun === undefined ? null : taskStatusForRun(terminalRun);
    const resultContextTransferId = resultTransfer?.id ?? null;
    const latestTerminalResultContextTransferId = resultTransferForRun(terminalRun)?.id ?? null;
    const executionRun =
      task.result === null
        ? (taskResultRun ?? childRun)
        : (childControls.runs.find((run) => run.id === resultTransfer?.sourcePoint.runId) ??
          childRun);
    const modelSelection = executionRun?.modelSelection ??
      childControls.thread.modelSelection ?? {
        instanceId: task.providerInstanceId,
        model: task.model,
      };
    // Attempts of the one execution run only; the child may have thousands of runs.
    const usage =
      executionRun === undefined
        ? null
        : summarizeRunUsage(
            {
              attempts: (yield* threadManagement
                .getThreadRecords(task.childThreadId, ["attempts"], {
                  attemptRunIds: [executionRun.id],
                })
                .pipe(Effect.mapError(threadManagementFailure))).attempts,
              providerTurns: childControls.providerTurns,
            },
            executionRun.id,
          );
    const result = {
      taskId: task.id,
      childThreadId: task.childThreadId,
      link: formatThreadLink(
        { environmentId: scope.environmentId, threadId: task.childThreadId },
        childControls.thread.title,
      ),
      childRunId: childRun?.id ?? null,
      childNodeId: task.id,
      status,
      workState,
      hasPendingChildRuns: hasPendingChildRuns(childControls, childRun),
      ...backgroundWorkField(
        childControls.providerThreads.flatMap((thread) => thread.pendingBackgroundTasks ?? []),
      ),
      providerInstanceId: modelSelection.instanceId,
      model: modelSelection.model,
      executedModel: runExecutedModel(childControls, executionRun),
      options: modelSelection.options ?? [],
      ...(usage === null ? {} : { usage }),
      summary: receipt ?? derivedResult,
      resultContextTransferId,
      latestTerminalRunId: terminalRun?.id ?? null,
      latestTerminalStatus:
        terminalStatus !== null && isTerminalTaskStatus(terminalStatus) ? terminalStatus : null,
      latestTerminalSummary: latestTerminalSummary === derivedResult ? null : latestTerminalSummary,
      latestTerminalResultContextTransferId:
        latestTerminalResultContextTransferId === resultContextTransferId
          ? null
          : latestTerminalResultContextTransferId,
      hasPendingQuestion:
        !isTerminalTaskStatus(status) &&
        (recoveredQuestion ||
          childControls.runtimeRequests.some(
            (request) =>
              request.kind === "user_input" &&
              request.status === "pending" &&
              request.responseCapability.type === "live",
          )),
      pendingApproval:
        isTerminalTaskStatus(status) || task.completionDelivery?.state === "disposed"
          ? null
          : pendingTaskApproval(
              childControls,
              // Legacy tasks own only their original run, not later turns in the child thread.
              followupRuns ??
                (childRun?.delegatedTaskId === undefined && childRun ? [childRun] : []),
            ),
      waitTimedOut,
      ...(task.result !== null || codexUsageHold == null ? {} : { codexUsageHold }),
      ...(startHeld === undefined ? {} : { startHeld }),
    } satisfies OrchestratorMcpDelegateTaskResult;
    const response: OrchestratorMcpDelegateTaskResult =
      result.codexUsageHold !== undefined
        ? {
            ...result,
            next: codexHoldNext(result.codexUsageHold, yield* DateTime.now),
          }
        : endsTaskWait(result) || task.completionDelivery?.state === "disposed"
          ? result
          : {
              ...result,
              next:
                startHeld === undefined
                  ? ORCHESTRATOR_MCP_RUNNING_TASK_NEXT
                  : `${startHoldNotice(startHeld)} ${ORCHESTRATOR_MCP_RUNNING_TASK_NEXT}`,
            };
    if (
      acknowledgeTerminal &&
      isTerminalTaskStatus(status) &&
      task.completionDelivery?.state !== "acknowledged" &&
      task.completionDelivery?.state !== "disposed"
    ) {
      const parentProjection = yield* loadCallerRecords(scope.thread.threadId, ["runs"]);
      const observingRun = ThreadManagementService.latestActiveRun({
        runs: parentProjection.runs.filter(
          (run) => run.providerInstanceId === scope.thread.providerInstanceId,
        ),
      });
      const acknowledgementRequestKey = yield* requestKey(undefined);
      yield* threadManagement
        .dispatch({
          type: "delegated_task.completion-delivery.acknowledge",
          commandId: stableCommandId({
            scope,
            requestKey: acknowledgementRequestKey,
            operation: acknowledgementOperation,
          }),
          parentThreadId: scope.thread.threadId,
          taskId,
          observedByRunId: observingRun?.id ?? null,
        })
        .pipe(
          Effect.mapError((error) =>
            failure(
              "orchestration_error",
              `Unable to acknowledge delegated task ${taskId}: ${errorMessage(error)}`,
            ),
          ),
        );
    }
    if (resultRunIds.length > 0) observe?.("taskResultLookup", resultRecords.turnItems);
    return response;
  });

  /**
   * Blocks for `mode=wait`. A wait that ends without a terminal result, including an
   * interrupted tools/call, upgrades the wake so a later result still reaches the parent.
   */
  const awaitTask = Effect.fn("OrchestratorMcpService.awaitTask")(function* (
    scope: McpThreadInvocationScope,
    taskId: NodeId,
    wakePolicyRequestKey: string,
    requestedTimeoutMs: number | undefined,
    restore: <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R> = (effect) =>
      effect,
    observeStart?: (waitMs?: number) => Effect.Effect<OrchestratorMcpRunStartOutcome | undefined>,
  ): Effect.fn.Return<OrchestratorMcpDelegateTaskResult, OrchestratorMcpFailure> {
    const timeoutMs = Math.min(
      MAX_WAIT_TIMEOUT_MS,
      Math.max(1, requestedTimeoutMs ?? DEFAULT_WAIT_TIMEOUT_MS),
    );
    const upgradeWake = threadManagement
      .dispatch({
        type: "delegated_task.wake-policy",
        commandId: stableCommandId({
          scope,
          requestKey: wakePolicyRequestKey,
          operation: "delegate-task-wake-policy",
        }),
        parentThreadId: scope.thread.threadId,
        taskId,
        completionWake: "always",
      })
      .pipe(
        Effect.catch((error) =>
          Effect.logWarning("orchestrator-mcp.delegate-task.wake-policy-failed", {
            taskId,
            outcome:
              error._tag === "OrchestratorCommandPreviouslyRejectedError"
                ? "previously_rejected"
                : "dispatch_failed",
            error,
          }),
        ),
        Effect.catchCause((cause) =>
          Effect.logWarning("orchestrator-mcp.delegate-task.wake-policy-failed", {
            taskId,
            outcome: "defect",
            cause,
          }),
        ),
      );
    const delivered = (waited: Option.Option<OrchestratorMcpDelegateTaskResult>) =>
      Option.isSome(waited) && isTerminalTaskStatus(waited.value.status);
    // The finalizer runs uninterruptibly, and only the wait and the fallback read are
    // restored, so a cancel just before or after the wait still upgrades without the read
    // acknowledging a result the caller never receives.
    const taskWait = waitForTask(scope, taskId, timeoutMs);
    const startupBlock = observeStart?.(requestedTimeoutMs).pipe(
      Effect.flatMap((startOutcome) =>
        startOutcome !== undefined &&
        (startOutcome.state === "held" || startOutcome.state === "failed")
          ? readTask(scope, taskId).pipe(
              Effect.map((result) => Option.some(withDelegateStartOutcome(result, startOutcome))),
            )
          : Effect.never,
      ),
    );
    const waited = yield* restore(
      startupBlock === undefined ? taskWait : Effect.raceFirst(taskWait, startupBlock),
    ).pipe(
      Effect.onExit((exit) =>
        Exit.isSuccess(exit) && delivered(exit.value) ? Effect.void : upgradeWake,
      ),
    );
    const selected = Option.getOrUndefined(waited);
    if (selected?.startOutcome !== undefined && !isTerminalTaskStatus(selected.status))
      return selected;
    return yield* Effect.gen(function* () {
      const startOutcome =
        selected?.startOutcome ?? (yield* restore(observeStart?.(1) ?? Effect.undefined));
      // Both raced branches only observe. This read acknowledges the terminal result we return.
      const receipt = yield* restore(readTask(scope, taskId, Option.isNone(waited), true));
      return withDelegateStartOutcome(receipt, startOutcome);
    }).pipe(
      Effect.onExit((exit) =>
        delivered(waited) && Exit.isFailure(exit) ? upgradeWake : Effect.void,
      ),
    );
  });

  /**
   * A task that runs in a linked environment, answered from its row here:
   * the follower records its result once its thread there ends.
   */
  const readRemoteTask = Effect.fn("OrchestratorMcpService.readRemoteTask")(function* (
    scope: McpThreadInvocationScope,
    task: OrchestrationV2Subagent,
    waitTimedOut: boolean,
    acknowledgeTerminal: boolean,
  ): Effect.fn.Return<OrchestratorMcpDelegateTaskResult, OrchestratorMcpFailure> {
    const remoteRun = task.result === null ? yield* remoteDelegation.readRun(scope, task) : null;
    const hold = remoteRun?.codexUsageHold;
    const startHeld = remoteRun?.startHeld;
    const status: OrchestratorMcpDelegateTaskResult["status"] =
      task.result === null
        ? hold !== undefined
          ? "waiting"
          : workingTaskStatus(
              remoteRun?.status ?? (task.status === "pending" ? "queued" : "running"),
            )
        : task.status === "completed" ||
            task.status === "failed" ||
            task.status === "cancelled" ||
            task.status === "interrupted"
          ? task.status
          : "completed";
    const terminal = isTerminalTaskStatus(status);
    if (
      acknowledgeTerminal &&
      terminal &&
      task.completionDelivery?.state !== "acknowledged" &&
      (task.completionDelivery?.state !== "disposed" || task.completionDelivery.sharedRemoteResult)
    ) {
      const parentProjection = yield* loadCallerRecords(scope.thread.threadId, ["runs"]);
      const observingRun = ThreadManagementService.latestActiveRun({
        runs: parentProjection.runs.filter(
          (run) => run.providerInstanceId === scope.thread.providerInstanceId,
        ),
      });
      yield* threadManagement
        .dispatch({
          type: "delegated_task.completion-delivery.acknowledge",
          commandId: stableCommandId({
            scope,
            requestKey: yield* requestKey(undefined),
            operation: "task-status-acknowledge",
          }),
          parentThreadId: scope.thread.threadId,
          taskId: task.id,
          observedByRunId: observingRun?.id ?? null,
        })
        .pipe(
          Effect.mapError((error) =>
            failure(
              "orchestration_error",
              `Unable to acknowledge delegated task ${task.id}: ${errorMessage(error)}`,
            ),
          ),
        );
    }
    return {
      taskId: task.id,
      childThreadId: null,
      ...(task.remoteChild === undefined
        ? {}
        : {
            remoteChild: task.remoteChild,
            link: formatThreadLink(task.remoteChild, task.remoteChild.title),
          }),
      childRunId: null,
      childNodeId: task.id,
      ...(hold === undefined
        ? {}
        : { codexUsageHold: hold, next: codexHoldNext(hold, yield* DateTime.now) }),
      ...(startHeld === undefined ? {} : { startHeld, next: startHoldNotice(startHeld) }),
      status,
      workState: terminal ? "result_available" : "working",
      hasPendingChildRuns: false,
      // After a hand-off to its follow-up, the thread there's work is that task's to report.
      ...(task.backgroundWork === undefined || task.remoteChild?.stoppedThere === true
        ? {}
        : { backgroundWork: task.backgroundWork }),
      providerInstanceId: task.providerInstanceId,
      model: task.model,
      executedModel: task.executedModel ?? null,
      options: task.modelSelection?.options ?? [],
      summary: task.result,
      resultContextTransferId: null,
      latestTerminalRunId: null,
      latestTerminalStatus: terminal
        ? (status as OrchestratorMcpDelegateTaskResult["latestTerminalStatus"])
        : null,
      latestTerminalSummary: null,
      latestTerminalResultContextTransferId: null,
      // Its questions and approvals are answered in the environment it runs in.
      hasPendingQuestion: false,
      pendingApproval: null,
      waitTimedOut,
    } satisfies OrchestratorMcpDelegateTaskResult;
  });

  const waitForTask = Effect.fn("OrchestratorMcpService.waitForTask")(
    function* (scope: McpThreadInvocationScope, taskId: NodeId, _timeoutMs: number) {
      const streamError = (error: unknown) =>
        failure(
          "orchestration_error",
          `Unable to watch delegated task ${taskId}: ${errorMessage(error)}`,
        );
      // One global cursor before both reads captures later events from either thread.
      const afterSequence = yield* threadManagement
        .getThreadEventSequence(scope.thread.threadId)
        .pipe(Effect.mapError(streamError));
      const initial = yield* readTask(scope, taskId);
      if (endsTaskWait(initial)) {
        return Option.some(initial);
      }
      // One stream per event type, so transcript events never fill a buffer.
      // A remote task has no child here; its completion lands on the parent.
      const childThreadId = initial.childThreadId;
      const wakeEvents =
        childThreadId === null
          ? TASK_WAKE_EVENTS.filter(({ thread }) => thread === "parent")
          : TASK_WAKE_EVENTS;
      return yield* Stream.mergeAll(
        wakeEvents.map(({ thread, eventType }) =>
          threadManagement
            .streamStoredEventsFrom({
              threadId:
                thread === "parent" || childThreadId === null
                  ? scope.thread.threadId
                  : childThreadId,
              afterSequence,
              eventType,
            })
            .pipe(
              Stream.filter(
                ({ event }) =>
                  thread === "child" ||
                  event.type !== "subagent.updated" ||
                  event.payload.id === taskId,
              ),
            ),
        ),
        { concurrency: "unbounded" },
      ).pipe(
        Stream.mapError(streamError),
        Stream.mapEffect(() => readTask(scope, taskId)),
        Stream.filter(endsTaskWait),
        Stream.runHead,
      );
    },
    (effect, _scope, _taskId, timeoutMs) =>
      effect.pipe(Effect.timeoutOption(Duration.millis(timeoutMs)), Effect.map(Option.flatten)),
  );

  const refExists = (cwd: string, revision: string) =>
    gitDriver.resolveCommit({ cwd, revision }).pipe(
      Effect.as(true),
      Effect.orElseSucceed(() => false),
    );

  const resolveScheduledTaskBaseRef = Effect.fn(
    "OrchestratorMcpService.resolveScheduledTaskBaseRef",
  )(function* (cwd: string) {
    const remoteName = yield* gitDriver
      .resolvePrimaryRemoteName(cwd)
      .pipe(Effect.orElseSucceed(() => null));
    const conventional = ["main", "master"];
    if (remoteName !== null) {
      const remoteDefault = yield* gitDriver
        .resolveDefaultBranchName(cwd, remoteName)
        .pipe(Effect.orElseSucceed(() => null));
      // Fetch does not update a recorded HEAD, so it can outlive the branch it names.
      for (const branch of remoteDefault === null
        ? conventional
        : [remoteDefault, ...conventional]) {
        // Launch resolves a bare name through a local branch's upstream, or else assumes `origin`.
        if (yield* refExists(cwd, `refs/remotes/${remoteName}/${branch}`)) {
          return `${remoteName}/${branch}`;
        }
      }
    }
    // Local-only repositories, or a remote with neither a usable HEAD nor a conventional branch.
    for (const branch of conventional) {
      if (yield* refExists(cwd, `refs/heads/${branch}`)) return branch;
    }
    return "main";
  });

  const scheduledTaskWorkspaceStrategy = Effect.fn(
    "OrchestratorMcpService.scheduledTaskWorkspaceStrategy",
  )(function* (boundToThread: boolean, projectId: ProjectId) {
    if (boundToThread) return { type: "root" as const };
    const { workspaceRoot } = yield* requireProject(projectId);
    return {
      type: "worktree" as const,
      baseRef: yield* resolveScheduledTaskBaseRef(workspaceRoot),
      startFromOrigin: true,
    };
  });

  const scheduledTaskRunModes = Effect.fn("OrchestratorMcpService.scheduledTaskRunModes")(
    function* (task: ScheduledTask) {
      const modes = [{ runtimeMode: task.runtimeMode, interactionMode: task.interactionMode }];
      if (task.threadId === null) return modes;
      const bound = yield* threadManagement
        .getThreadShell(task.threadId)
        .pipe(Effect.mapError(threadManagementFailure));
      return bound === null || bound.deletedAt !== null ? modes : [...modes, bound];
    },
  );

  const withinLimits = (
    limits: {
      readonly runtimeMode: RuntimeMode;
      readonly interactionMode: ProviderInteractionMode;
    },
    modes: { readonly runtimeMode: RuntimeMode; readonly interactionMode: ProviderInteractionMode },
  ) =>
    runtimeModeRank(modes.runtimeMode) <= runtimeModeRank(limits.runtimeMode) &&
    interactionModeRank(modes.interactionMode) <= interactionModeRank(limits.interactionMode);

  /**
   * Creation returns a webhook URL only to callers allowed to start its runs: never a read-only
   * client, and a thread caller only with a live turn at modes covering every mode the task runs at.
   */
  const summarizeScheduledTask = Effect.fn("OrchestratorMcpService.summarizeScheduledTask")(
    function* (
      scope: McpInvocationScope,
      caller: {
        readonly parent: Pick<OrchestrationV2ThreadProjection, "thread" | "runs"> | undefined;
        readonly limits: {
          readonly runtimeMode: RuntimeMode;
          readonly interactionMode: ProviderInteractionMode;
        };
      },
      task: ScheduledTask,
    ) {
      const live =
        caller.parent === undefined
          ? scope.client?.access !== "read-only"
          : Exit.isSuccess(yield* Effect.exit(assertLiveCaller(scope, caller.parent)));
      const modes = yield* scheduledTaskRunModes(task).pipe(Effect.option);
      return scheduledTaskSummary(
        task,
        live &&
          Option.isSome(modes) &&
          modes.value.every((mode) => withinLimits(caller.limits, mode)),
      );
    },
  );

  const requireScheduledTaskWithinLimits = Effect.fn(
    "OrchestratorMcpService.requireScheduledTaskWithinLimits",
  )(function* (
    task: ScheduledTask,
    limits: {
      readonly runtimeMode: RuntimeMode;
      readonly interactionMode: ProviderInteractionMode;
    },
  ) {
    for (const modes of yield* scheduledTaskRunModes(task)) {
      yield* resolveRuntimeMode(limits.runtimeMode, modes.runtimeMode);
      yield* resolveInteractionMode(limits.interactionMode, modes.interactionMode);
    }
  });

  /**
   * A scheduled task the caller may change: one whose runs execute at modes no
   * broader than the caller's own, so editing its prompt cannot run work above
   * the caller's limits.
   */
  const loadScheduledTask = Effect.fn("OrchestratorMcpService.loadScheduledTask")(function* (
    scheduledTaskId: ScheduledTask["id"],
    limits: {
      readonly runtimeMode: RuntimeMode;
      readonly interactionMode: ProviderInteractionMode;
    },
  ): Effect.fn.Return<ScheduledTask, OrchestratorMcpFailure> {
    const { tasks } = yield* scheduledTasks
      .list()
      .pipe(
        Effect.mapError((error) =>
          failure("orchestration_error", `Could not load scheduled task: ${error.message}`),
        ),
      );
    const task = yield* findScheduledTask(tasks, scheduledTaskId);
    if (task === undefined) {
      return yield* failure(
        "task_not_found",
        `Scheduled task ${scheduledTaskId} was not found. Find its scheduledTaskId with list_scheduled_tasks.` +
          scheduledTaskNearMiss(tasks, scheduledTaskId),
      );
    }
    yield* requireScheduledTaskWithinLimits(task, limits);
    return task;
  });

  // Fork: a task's model is checked as a child's target is, so a bad pick fails here, not each run.
  const scheduledTaskModel = Effect.fn("OrchestratorMcpService.scheduledTaskModel")(function* (
    projectId: ProjectId,
    current: ModelSelection | undefined,
    requested: McpModelSelection | null | undefined,
    callerRuntimeMode: RuntimeMode,
    callerModelSelection: ModelSelection | null,
  ) {
    if (requested === undefined && current !== undefined) return current;
    if (requested == null)
      return yield* projectDefaultModelSelection(yield* requireProject(projectId));
    const providers = yield* loadProviders;
    const instanceId = requested.instanceId;
    if (instanceId === undefined && !isModelFamilyAlias(requested.model)) {
      return yield* failure(
        "invalid_request",
        "Pass modelSelection.instanceId when selecting an exact model.",
      );
    }
    const target = yield* resolveTargetRechecking({
      parent: {
        thread: {
          modelSelection: current ?? {
            ...requested,
            instanceId: instanceId ?? FamilyAliases.defaultFamilyProvider(requested.model),
          },
          projectId,
          runtimeMode: callerRuntimeMode,
        },
      },
      callerOptionSelection: callerModelSelection,
      familyPreferredInstanceId: callerModelSelection?.instanceId ?? null,
      target: {
        ...(instanceId === undefined ? {} : { providerInstanceId: instanceId }),
        model: requested.model,
        ...(requested.options === undefined ? {} : { options: requested.options }),
      },
      providers,
      cwd: undefined,
      work: "scheduled tasks",
    });
    return target.modelSelection;
  });

  const fundingSettings = serverSettings.getSettings.pipe(
    Effect.mapError((error) =>
      failure("orchestration_error", `Could not read the credit permission: ${error.message}`),
    ),
  );

  // Concurrent retries must see the accepted task before resolving an alias or saving a script.
  const keyedSchedules = yield* Semaphore.make(1);

  /**
   * Starts a delegated task under `parent`'s run: from its own turn (delegate_task) or, with
   * `outsideParentTurn`, from a caller outside it, joining its latest run even after it settled.
   */
  const startDelegatedTask = Effect.fn("OrchestratorMcpService.startDelegatedTask")(function* <A>(
    {
      scope,
      parent,
      parentRun,
      input,
      operation,
      outsideParentTurn = false,
      fork = false,
    }: {
      readonly scope: McpInvocationScope;
      readonly parent: Effect.Success<ReturnType<typeof loadCallerRecords<"runs">>>;
      /** Its `rootNodeId` is checked as set. */
      readonly parentRun: OrchestrationV2Run;
      readonly input: Omit<OrchestratorMcpDelegateTaskInput, "mode" | "timeoutMs"> & {
        readonly mode?: OrchestratorMcpDelegateTaskInput["mode"];
      };
      readonly operation: string;
      readonly outsideParentTurn?: boolean;
      /** Starts the child from a native fork of the parent's conversation, on this account. */
      readonly fork?: boolean;
    },
    finish: (
      started: {
        readonly key: string;
        readonly taskId: NodeId;
        readonly childThreadId: ThreadId;
        readonly childRunId: RunId | null;
      },
      restore: <X, E, R>(effect: Effect.Effect<X, E, R>) => Effect.Effect<X, E, R>,
    ) => Effect.Effect<A, OrchestratorMcpFailure>,
  ) {
    const projectId = input.target?.projectId ?? parent.thread.projectId;
    const crossProject = projectId !== parent.thread.projectId;
    if (crossProject)
      yield* assertNotLinked({ scope, caller: parent.thread }, "delegate to another project");
    if (crossProject && (parent.thread.archivedAt !== null || parent.thread.deletedAt !== null)) {
      return yield* failure(
        "parent_not_active",
        "Delegated tasks require an active run owned by this MCP provider session.",
      );
    }
    const key = yield* requestKey(input.clientRequestId);
    const commandId = stableCommandId({
      scope,
      requestKey: key,
      operation,
    });
    const isRetryOfAcceptedDelegation = yield* threadManagement.hasReceipt(commandId, "accepted");
    if (!isRetryOfAcceptedDelegation) yield* checkCodexFunding(input.target, fundingSettings);
    const forkSource =
      fork && !isRetryOfAcceptedDelegation
        ? yield* threadManagement
            .getDelegatedForkSource(parent.thread.id)
            .pipe(Effect.mapError(threadManagementFailure))
        : undefined;
    if (fork && !isRetryOfAcceptedDelegation && forkSource === undefined) {
      return yield* failure("invalid_request", "The parent has no completed turn to fork.");
    }
    const destination =
      crossProject && !isRetryOfAcceptedDelegation ? yield* requireProject(projectId) : undefined;
    let target: ResolvedTarget;
    const committed = isRetryOfAcceptedDelegation
      ? (yield* loadTasks(parent.thread.id, [
          IdAllocator.derive.delegatedTaskNode({ commandId }),
        ]))[0]
      : undefined;
    if (committed?.childThreadId) {
      // Fork: a retry replays the task it accepted. Older task records omit modelSelection;
      // canonical thread records survive soft deletion.
      const modelSelection =
        committed.modelSelection ??
        (yield* threadManagement
          .getThreadRecords(committed.childThreadId, [])
          .pipe(Effect.mapError(threadManagementFailure))).thread.modelSelection;
      target = { modelSelection, supportedRuntimeModes: undefined };
    } else {
      // A first call, or a retry whose task is not readable: resolve the target, and on a retry
      // skip the checks that could refuse replaying the accepted command, as upstream does.
      target = yield* resolveTargetRechecking({
        skipProjectEnablementFilter: isRetryOfAcceptedDelegation,
        skipAgentModeRefusal: isRetryOfAcceptedDelegation,
        parent,
        projectId,
        target:
          forkSource === undefined
            ? input.target
            : {
                ...input.target,
                providerInstanceId: forkSource.modelSelection.instanceId,
                model: forkSource.modelSelection.model,
                options: forkSource.modelSelection.options ?? [],
              },
        providers: yield* loadProviders,
        cwd: destination?.workspaceRoot ?? (yield* parentWorkspaceCwd(parent)),
      });
    }
    const runtimeMode = yield* resolveRuntimeMode(
      parent.thread.runtimeMode,
      input.runtimeMode,
      target,
    );
    const interactionMode = yield* resolveInteractionMode(
      parent.thread.interactionMode,
      input.interactionMode,
    );
    // An explicit account gives the child its own pin; omitted, the child has no stored choice.
    const accountChoice = isRetryOfAcceptedDelegation
      ? undefined
      : forkSource !== undefined
        ? yield* forkAccountChoice(
            parent.thread,
            forkSource,
            input.target?.account,
            input.target?.waitWhenOut,
          )
        : yield* launchAccountChoice(target.modelSelection.instanceId, input.target);
    const needsWorktree = input.isolation === "worktree" && !isRetryOfAcceptedDelegation;
    const useRepositoryDefaults =
      needsWorktree &&
      crossProject &&
      (yield* threadLaunch
        .worktreeUsesRepositoryDefaults(projectId)
        .pipe(Effect.mapError((error) => failure("invalid_request", error.message))));
    let workspaceStrategy: OrchestrationV2ThreadLaunchWorkspaceStrategy | undefined;
    const childRepositories = Effect.fn("OrchestratorMcpService.childRepositories")(function* () {
      const repositories = yield* threadLaunch
        .childWorktreeRepositories({
          projectId,
          parentWorktreePath: parent.thread.worktreePath,
        })
        .pipe(
          Effect.mapError((error) =>
            failure(
              "invalid_request",
              `${error.detail} Use isolation "shared" to work in the parent's folder.`,
            ),
          ),
        );
      if (repositories === undefined) return {};
      // At the project root these are every repository, picked because the agent cannot name
      // them; a parent's task folder holds ones someone chose.
      return parent.thread.worktreePath === null
        ? { repositories, discoveredOptional: true }
        : { repositories };
    });
    if (useRepositoryDefaults) {
      workspaceStrategy = { type: "worktree", baseRef: "HEAD", startFromOrigin: false };
    } else if (needsWorktree && !crossProject && (yield* threadLaunch.isNonGitProject(projectId))) {
      const repositories = yield* childRepositories();
      // A plain project folder has no commit of its own: each repository starts from the
      // parent's branch where it has it, and `HEAD` leaves it on its default branch.
      workspaceStrategy = {
        type: "worktree",
        baseRef: parent.thread.branch ?? "HEAD",
        ...repositories,
      };
    } else if (needsWorktree) {
      const project = destination ?? (yield* requireProject(projectId));
      let revision = "HEAD";
      if (crossProject) {
        const defaultRef = yield* gitDriver.resolvePrimaryRemoteName(project.workspaceRoot).pipe(
          Effect.flatMap((remote) =>
            gitDriver
              .resolveDefaultBranchName(project.workspaceRoot, remote)
              .pipe(
                Effect.map((branch) =>
                  branch === null ? null : `refs/remotes/${remote}/${branch}`,
                ),
              ),
          ),
          Effect.mapError(() =>
            failure("invalid_request", "Unable to resolve the target project's default branch."),
          ),
        );
        if (defaultRef === null)
          return yield* failure(
            "invalid_request",
            "The target project's default branch was not found.",
          );
        revision = defaultRef;
      }
      const base = yield* gitDriver
        .resolveCommit({
          cwd: crossProject
            ? project.workspaceRoot
            : (parent.thread.worktreePath ?? project.workspaceRoot),
          revision,
        })
        .pipe(
          Effect.mapError(() =>
            failure(
              "invalid_request",
              crossProject
                ? "Unable to resolve the target default branch commit."
                : "Unable to resolve the parent checkout commit.",
            ),
          ),
        );
      // Launch preparation creates the worktree from the project root, so a
      // parent checkout in another repository (such as a Git folder inside
      // Scratch) would hand it a commit it cannot find.
      if (!crossProject && parent.thread.worktreePath !== null) {
        yield* gitDriver
          .resolveCommit({ cwd: project.workspaceRoot, revision: base.commitSha })
          .pipe(
            Effect.mapError(() =>
              failure(
                "invalid_request",
                `Isolation "worktree" creates the child checkout in project "${project.title}" (${project.workspaceRoot}), which does not contain the parent checkout's commit. Use isolation "shared" to work in the parent's checkout.`,
              ),
            ),
          );
      }
      // Other repositories in the same project can match the parent's branch by name.
      const branch = crossProject ? null : parent.thread.branch;
      const branchAtBase =
        branch !== null &&
        (yield* gitDriver
          .resolveCommit({ cwd: project.workspaceRoot, revision: `refs/heads/${branch}` })
          .pipe(
            Effect.map((resolved) => resolved.commitSha === base.commitSha),
            Effect.orElseSucceed(() => false),
          ));
      workspaceStrategy = {
        type: "worktree",
        baseRef: branchAtBase ? branch : base.commitSha,
        startFromOrigin: false,
        // Past its cap the launch's default selection takes no nested repository. A parent in a
        // worktree keeps the launch default: its saved selection may name untracked folders.
        // Another project's checkout keeps its own repository defaults.
        ...(!crossProject && parent.thread.worktreePath === null ? yield* childRepositories() : {}),
      };
    }
    const title = firstLineTitle(input.title);
    const parentNodeId = parentRun.rootNodeId;
    if (parentNodeId === null) return yield* Effect.die("A parent run has no root node.");
    // The command commits the child's preparing run, which only this call
    // prepares, so a caller that goes away must not stop it in between.
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        // ThreadManagementService.dispatch is the chokepoint for this command
        // type's own enablement check, using the same command id and its
        // receipt-replay exemption, so no separate assert runs here.
        const result = yield* threadManagement
          .dispatch({
            type: "delegated_task.request",
            createdBy: "agent",
            creationSource: "mcp",
            commandId,
            ...(crossProject ? { projectId } : {}),
            parentThreadId: parent.thread.id,
            parentRunId: parentRun.id,
            parentNodeId,
            task: taskPrompt(input),
            ...(title === undefined ? {} : { title }),
            modelSelection: target.modelSelection,
            runtimeMode,
            interactionMode,
            ...(workspaceStrategy === undefined ? {} : { workspaceStrategy }),
            ...(accountChoice === undefined ? {} : { accountChoice }),
            ...(input.target?.compactAfterIdle === undefined
              ? {}
              : { compactAfterIdle: input.target.compactAfterIdle }),
            ...(input.target?.compactionLimits === undefined
              ? {}
              : { compactionLimits: input.target.compactionLimits }),
            ...(input.target?.planUsageOnly === undefined
              ? {}
              : { planUsageOnly: input.target.planUsageOnly }),
            ...codexUsageFields(input.target ?? {}),
            ...(input.notifyParent === undefined ? {} : { notifyParent: input.notifyParent }),
            // Async delegations wake the parent on every child terminal; wait
            // delegations deliver through the blocking tool call until `awaitTask`
            // gives up the wait (timeout, cancelled call) and upgrades the wake.
            completionWake: input.mode === "wait" ? "settled_only" : "always",
            ...(outsideParentTurn ? { outsideParentTurn } : {}),
            ...(fork ? { context: "fork" as const } : {}),
            ...(forkSource === undefined
              ? {}
              : {
                  forkSource: {
                    runId: forkSource.runId,
                    ...(forkSource.nativeSession === undefined
                      ? {}
                      : { nativeSession: forkSource.nativeSession }),
                  },
                }),
          })
          .pipe(
            Effect.provideService(CurrentAgentWork, input.work),
            Effect.mapError((error) =>
              error._tag === "ThreadManagementProviderInstanceDisabledError"
                ? threadManagementFailure(error)
                : failure(
                    "orchestration_error",
                    `Unable to create delegated task: ${userFacingDispatchErrorMessage(error) ?? errorMessage(error)}`,
                  ),
            ),
          );
        const taskEvent = result.storedEvents.find(
          (stored) =>
            stored.event.type === "subagent.updated" && stored.event.payload.origin === "app_owned",
        );
        if (taskEvent?.event.type !== "subagent.updated") {
          return yield* failure(
            "orchestration_error",
            "Delegated task command did not produce a task projection.",
          );
        }
        const taskId = taskEvent.event.payload.id;
        const childThreadId = taskEvent.event.payload.childThreadId;
        const childRunEvent = result.storedEvents.find(
          (stored) =>
            stored.event.type === "run.created" && stored.event.threadId === childThreadId,
        );
        if (
          childThreadId !== null &&
          childRunEvent?.event.type === "run.created" &&
          childRunEvent.event.payload.workspacePreparation !== undefined
        ) {
          yield* threadLaunch.prepareRun({
            commandId,
            ...(crossProject ? { projectId } : {}),
            threadId: childThreadId,
            runId: childRunEvent.event.payload.id,
          });
        }
        if (childThreadId === null) {
          return yield* failure("orchestration_error", "Delegated task has no child thread.");
        }
        return yield* finish(
          {
            key,
            taskId,
            childThreadId,
            childRunId:
              childRunEvent?.event.type === "run.created" ? childRunEvent.event.payload.id : null,
          },
          restore,
        );
      }),
    );
  });

  // Signed thinking fixes the account for a native history fork. Otherwise only a parent pin carries over.
  const forkAccountChoice = Effect.fn("OrchestratorMcpService.forkAccountChoice")(function* (
    thread: OrchestrationV2ThreadProjection["thread"],
    source: { readonly modelSelection: ModelSelection; readonly nativeSession?: string },
    requestedAccount: string | null | undefined,
    waitWhenOut: boolean | undefined,
  ) {
    const instanceId = source.modelSelection.instanceId;
    const unavailable = (error: { readonly detail: string }) =>
      failure("orchestration_error", `${error.detail} Nothing was created.`);
    const owner =
      source.nativeSession === undefined
        ? null
        : yield* threadAccounts
            .forkSourceOwner(source.modelSelection, source.nativeSession)
            .pipe(Effect.mapError(unavailable));
    const parentPin = threadAccountChoiceFor(thread.accountChoice, instanceId);
    // A parent's one-time move stays the parent's, unless the call names that account itself.
    const inherits = requestedAccount != null || !threadAccountMoveSent(parentPin);
    const account = owner ?? (inherits ? parentPin?.account : undefined);
    const stall =
      owner === null
        ? requestedAccount != null
          ? waitWhenOut
          : parentPin?.stall === true
        : (yield* providerAdapters
            .get(instanceId)
            .pipe(
              Effect.mapError(() =>
                failure("provider_unavailable", `${instanceId} is not available.`),
              ),
            )).driver === "claudeAgent";
    const choice =
      account === undefined
        ? undefined
        : yield* threadAccounts
            .launchChoice({ instanceId, account, stall })
            .pipe(Effect.mapError(unavailable));
    if (requestedAccount != null) {
      const mismatch = () =>
        failure(
          "invalid_request",
          "Start the fork with a fresh request ID and omit target.account, then move it with t3_thread_configure account.",
        );
      if (choice === undefined) return yield* mismatch();
      const requested = yield* threadAccounts
        .launchChoice({ instanceId, account: requestedAccount, stall: false })
        .pipe(Effect.mapError(mismatch));
      if (requested.account !== choice.account) return yield* mismatch();
    }
    return choice;
  });

  const service: OrchestratorMcpServiceShape = OrchestratorMcpService.of({
    scheduleTask: Effect.fn("OrchestratorMcpService.scheduleTask")(function* (scope, input) {
      const { parent, limits } = yield* loadCaller(scope, ["runs"]);
      const projectId = yield* resolveProjectTarget(scope, parent, input.projectId);
      yield* assertLiveCallerForOtherProject(scope, parent, projectId);
      yield* scriptNeedsFullAccess(input.script, limits);
      const familyAlias = FamilyAliases.usesScheduledFamilyAlias(input.modelSelection);
      // Scope the idempotency key by provider session so two callers
      // reusing the same clientRequestId cannot collide on one task row.
      const commandId =
        input.clientRequestId === undefined
          ? undefined
          : stableCommandId({
              scope,
              requestKey: input.clientRequestId,
              operation: "schedule-task",
            });
      const accepted = yield* FamilyAliases.findAcceptedSchedule(
        scheduledTasks,
        FamilyAliases.keepsAcceptedSchedule(input) ? commandId : undefined,
        projectId,
      );
      if (accepted !== null)
        return yield* summarizeScheduledTask(scope, { parent, limits }, accepted);
      yield* requireProject(projectId);
      if (input.bindToAlias != null && input.bindToCurrentThread !== undefined) {
        return yield* failure("invalid_request", "Choose bindToAlias or bindToCurrentThread.");
      }
      const bindToCurrentThread =
        input.bindToAlias === undefined &&
        (input.bindToCurrentThread ??
          (!familyAlias && parent !== undefined && parent.thread.projectId === projectId));
      const hasBinding = input.bindToAlias != null || bindToCurrentThread;
      if (bindToCurrentThread && (parent === undefined || parent.thread.projectId !== projectId)) {
        return yield* failure(
          "invalid_request",
          parent === undefined
            ? "bindToCurrentThread needs an agent running inside a T3 thread."
            : "bindToCurrentThread binds to this thread, which belongs to a different project.",
        );
      }
      if (hasBinding && familyAlias) return yield* FamilyAliases.boundScheduledFamilyAliasFailure();
      if (hasBinding) yield* refuseBoundTaskFunding(input);
      yield* checkCodexFunding(input, fundingSettings);
      const modelSelection = yield* scheduledTaskModel(
        projectId,
        parent?.thread.modelSelection,
        input.modelSelection,
        limits.runtimeMode,
        parent?.thread.modelSelection ?? null,
      );
      const derivedTitle = promptTitle(input.prompt);
      const title =
        firstLineTitle(input.title) ?? (derivedTitle.length > 0 ? derivedTitle : "Scheduled task");
      const createdFrom = callerThread(scope);
      const upsertInput: ScheduledTaskUpsertInput = {
        title,
        prompt: input.prompt,
        enabled: input.enabled ?? true,
        schedule: input.schedule,
        projectId,
        threadId:
          input.bindToAlias != null
            ? ThreadId.make(input.bindToAlias)
            : bindToCurrentThread && parent !== undefined
              ? parent.thread.id
              : null,
        threadMode: input.freshSession ? "fresh_session" : hasBinding ? "continue" : "new_thread",
        workspaceStrategy: yield* scheduledTaskWorkspaceStrategy(hasBinding, projectId),
        modelSelection,
        ...FamilyAliases.scheduledTaskFollowLatestModel(input.followLatestModel, familyAlias),
        ...(input.planUsageOnly === undefined ? {} : { planUsageOnly: input.planUsageOnly }),
        ...codexUsageFields(input),
        ...(input.reportTo == null
          ? {}
          : {
              reportTo: yield* resolveReportTo({
                reportTo: input.reportTo,
                reportOn: input.reportOn,
                callerThreadId: parent?.thread.id,
                caller: { scope, caller: parent?.thread, limits },
                threadId: undefined,
                threads: threadManagement,
              }),
            }),
        runtimeMode: limits.runtimeMode,
        interactionMode: limits.interactionMode,
        ...(input.sendMode === undefined ? {} : { sendMode: input.sendMode }),
        createdBy: "agent",
        creationSource: "mcp",
        ...(input.script === undefined ? {} : { script: input.script }),
        ...(createdFrom === undefined ? {} : { createdFrom }),
        ...(commandId === undefined ? {} : { commandId }),
      };
      // A replayed key rewrites the task it created, which its user may since have raised or
      // rebound: that is an edit of the task as it now stands.
      if (commandId !== undefined) {
        const replayedId = ScheduledTaskService.scheduledTaskIdForCommand(commandId);
        const { tasks } = yield* scheduledTasks
          .list()
          .pipe(
            Effect.mapError((error) =>
              failure("orchestration_error", `Could not load scheduled task: ${error.message}`),
            ),
          );
        const replayed = tasks.find((candidate) => candidate.id === replayedId);
        if (replayed !== undefined) yield* requireScheduledTaskWithinLimits(replayed, limits);
      }
      const { task } = yield* scheduledTasks
        .upsert(upsertInput)
        .pipe(
          Effect.mapError((error) =>
            failure("orchestration_error", `Could not schedule task: ${error.message}`),
          ),
        );
      return yield* summarizeScheduledTask(scope, { parent, limits }, task);
    }),
    listScheduledTasks: Effect.fn("OrchestratorMcpService.listScheduledTasks")(
      function* (scope, input) {
        const { parent } = yield* loadCaller(scope, []);
        const projectId = input.projectId ?? parent?.thread.projectId;
        const { tasks } = yield* scheduledTasks
          .list()
          .pipe(
            Effect.mapError((error) =>
              failure("orchestration_error", `Could not list scheduled tasks: ${error.message}`),
            ),
          );
        const inProject = tasks.filter(
          (task) => projectId === undefined || task.projectId === projectId,
        );
        const match =
          input.scheduledTaskId === undefined
            ? undefined
            : yield* findScheduledTask(inProject, input.scheduledTaskId);
        const selected =
          input.scheduledTaskId === undefined ? inProject : match === undefined ? [] : [match];
        return {
          tasks: selected.map((task) => {
            const summary = scheduledTaskSummary(task, false);
            if (input.scheduledTaskId !== undefined) return summary;
            const { prompt: _prompt, ...row } = summary;
            return row;
          }),
        };
      },
    ),
    updateScheduledTask: Effect.fn("OrchestratorMcpService.updateScheduledTask")(
      function* (scope, input) {
        const { parent, limits } = yield* loadCaller(scope, ["runs"]);
        const existing = yield* loadScheduledTask(input.scheduledTaskId, limits);
        yield* assertLiveCallerForOtherProject(scope, parent, existing.projectId);
        if (
          input.bindToCurrentThread === true &&
          (parent === undefined || parent.thread.projectId !== existing.projectId)
        ) {
          return yield* failure(
            "invalid_request",
            parent === undefined
              ? "bindToCurrentThread needs an agent running inside a T3 thread."
              : "bindToCurrentThread binds to this thread, which belongs to a different project.",
          );
        }
        // A save keeps a bound thread unless the task goes back to new threads, so this pair
        // would leave runs in the old thread.
        if (
          (input.bindToCurrentThread === false || input.bindToAlias === null) &&
          input.freshSession === true &&
          existing.threadId !== null
        ) {
          return yield* failure(
            "invalid_request",
            "To move this task to a new thread with fresh sessions, first unbind it with bindToCurrentThread: false, then set freshSession: true in a second call.",
          );
        }
        if (input.bindToAlias !== undefined && input.bindToCurrentThread !== undefined) {
          return yield* failure("invalid_request", "Choose bindToAlias or bindToCurrentThread.");
        }
        if (input.threadId !== undefined) {
          if (input.bindToAlias !== undefined || input.bindToCurrentThread !== undefined) {
            return yield* failure(
              "invalid_request",
              "Choose threadId, bindToAlias, or bindToCurrentThread.",
            );
          }
          const target = yield* loadTargetThread(scope, input.threadId);
          yield* assertLiveCallerForOtherThread(scope, parent, target);
          yield* assertTargetWithinLimits(limits, target.thread);
        }
        const bindingUnchanged =
          input.threadId === undefined &&
          input.bindToAlias === undefined &&
          input.bindToCurrentThread === undefined;
        const unbind = input.bindToAlias === null || input.bindToCurrentThread === false;
        const threadId =
          input.threadId ??
          (bindingUnchanged
            ? existing.threadId
            : input.bindToAlias != null
              ? ThreadId.make(input.bindToAlias)
              : input.bindToCurrentThread && parent !== undefined
                ? parent.thread.id
                : null);
        const familyAlias = FamilyAliases.usesScheduledFamilyAlias(input.modelSelection);
        if (threadId !== null && familyAlias)
          return yield* FamilyAliases.boundScheduledFamilyAliasFailure();
        if (threadId !== null) yield* refuseBoundTaskFunding(input);
        yield* checkCodexFunding(input, fundingSettings);
        yield* scriptNeedsFullAccess(input.script, limits);
        // Reset the workspace only when the binding flips, so unbinding cannot leave runs in the shared checkout.
        const workspaceStrategy =
          (threadId === null) === (existing.threadId === null)
            ? existing.workspaceStrategy
            : yield* scheduledTaskWorkspaceStrategy(threadId !== null, existing.projectId);
        const upsertInput: ScheduledTaskUpsertInput = {
          id: existing.id,
          requireExisting: true,
          title: firstLineTitle(input.title) ?? existing.title,
          prompt: input.prompt ?? existing.prompt,
          enabled: input.enabled ?? existing.enabled,
          schedule: input.schedule ?? existing.schedule,
          projectId: existing.projectId,
          threadId,
          ...(input.bindToAlias === null ? { unbindThread: true } : {}),
          threadMode:
            input.freshSession === undefined && bindingUnchanged
              ? scheduledTaskThreadMode(existing)
              : (input.freshSession ??
                  (!unbind && scheduledTaskThreadMode(existing) === "fresh_session"))
                ? "fresh_session"
                : threadId === null &&
                    (unbind || scheduledTaskThreadMode(existing) === "new_thread")
                  ? "new_thread"
                  : "continue",
          workspaceStrategy,
          modelSelection: yield* scheduledTaskModel(
            existing.projectId,
            existing.modelSelection,
            input.modelSelection,
            limits.runtimeMode,
            parent?.thread.modelSelection ?? null,
          ),
          ...FamilyAliases.scheduledTaskFollowLatestModel(input.followLatestModel, familyAlias),
          ...(input.planUsageOnly === undefined ? {} : { planUsageOnly: input.planUsageOnly }),
          ...codexUsageFields(input),
          ...(input.reportTo === null
            ? { reportTo: null }
            : input.reportTo === undefined && input.reportOn === undefined
              ? {}
              : input.reportTo === undefined && existing.reportTo === undefined
                ? yield* failure("invalid_request", "reportOn needs reportTo.")
                : {
                    reportTo: yield* resolveReportTo({
                      reportTo: input.reportTo ?? existing.reportTo!.threadId,
                      reportOn: input.reportOn ?? existing.reportTo?.on,
                      callerThreadId: parent?.thread.id,
                      caller: { scope, caller: parent?.thread, limits },
                      threadId: undefined,
                      threads: threadManagement,
                    }),
                  }),
          // Omitted keeps the stored mode, which may be one only Settings offers.
          ...(input.sendMode === undefined ? {} : { sendMode: input.sendMode }),
          runtimeMode: existing.runtimeMode,
          interactionMode: existing.interactionMode,
          createdBy: existing.createdBy,
          creationSource: existing.creationSource,
          ...(input.script === undefined ? {} : { script: input.script }),
        };
        const { task } = yield* scheduledTasks
          .upsert(upsertInput, { requireUnbound: familyAlias })
          .pipe(
            Effect.mapError((error) =>
              failure("orchestration_error", `Could not update scheduled task: ${error.message}`),
            ),
          );
        return scheduledTaskSummary(task, false);
      },
    ),
    deleteScheduledTask: Effect.fn("OrchestratorMcpService.deleteScheduledTask")(
      function* (scope, input) {
        const { parent, limits } = yield* loadCaller(scope, ["runs"]);
        const existing = yield* loadScheduledTask(input.scheduledTaskId, limits);
        yield* assertLiveCallerForOtherProject(scope, parent, existing.projectId);
        yield* scheduledTasks
          .delete({ id: existing.id })
          .pipe(
            Effect.mapError((error) =>
              failure("orchestration_error", `Could not delete scheduled task: ${error.message}`),
            ),
          );
        return { scheduledTaskId: existing.id, deleted: true };
      },
    ),
    requestSecret: Effect.fn("OrchestratorMcpService.requestSecret")(function* (scope, input) {
      const { scope: threadScope, parent } = yield* loadThreadCaller(scope, "request_secret");
      const threadId = threadScope.thread.threadId;
      const run = ThreadManagementService.latestActiveRun(parent);
      if (
        run === undefined ||
        run.rootNodeId === null ||
        run.providerInstanceId !== threadScope.thread.providerInstanceId
      ) {
        return yield* failure(
          "parent_not_active",
          "Asking for a secret requires an active run owned by this MCP provider session.",
        );
      }
      if (
        input.fields !== undefined &&
        (input.value !== undefined || input.delivery === "secretRef")
      ) {
        return yield* failure(
          "invalid_request",
          '`fields` values are saved as files. Leave out `value` and `delivery: "secretRef"`.',
        );
      }
      const delivery = input.fields === undefined ? input.delivery : "file";
      // A secret the user already pasted needs no card: it goes straight to a file, or to a ref.
      if (input.value !== undefined) {
        const pasted = {
          threadId,
          requestNamespace: scope.requestNamespace,
          requestKey: yield* requestKey(input.clientRequestId),
          value: input.value,
        };
        const orFail = Effect.mapError((error: { readonly message: string }) =>
          failure("orchestration_error", error.message),
        );
        const saved =
          input.delivery === "secretRef"
            ? {
                secretRef: yield* secretRequests
                  .savePastedRef({ ...pasted, projectId: parent.thread.projectId })
                  .pipe(orFail),
              }
            : { file: yield* secretRequests.savePasted(pasted).pipe(orFail) };
        yield* Effect.annotateCurrentSpan({ "secret_request.status": "saved_pasted" });
        yield* Metrics.increment(Metrics.secretRequestsTotal, { status: "saved_pasted" });
        return { status: "saved" as const, ...saved };
      }
      const runId = run.id;
      const nodeId = run.rootNodeId;
      const key = `${runId}:${yield* requestKey(input.clientRequestId)}`;
      const turnItemId = TurnItemId.make(
        `turn-item:secret-request:${stablePart(threadId)}:${stablePart(key)}`,
      );
      const record = (secretStatus: "pending" | "cancelled") =>
        threadManagement
          .dispatch({
            type: "secret_request.record",
            commandId: stableCommandId({
              scope,
              requestKey: key,
              operation: `secret-${secretStatus}`,
            }),
            threadId: threadId,
            runId,
            nodeId,
            turnItemId,
            label: input.label,
            reason: input.reason,
            ...(input.url === undefined ? {} : { url: input.url }),
            ...(input.placeholder === undefined ? {} : { placeholder: input.placeholder }),
            ...(delivery === "file" ? { delivery: "file" as const } : {}),
            ...(input.fields === undefined ? {} : { fields: input.fields }),
            secretStatus,
          })
          .pipe(
            Effect.mapError((error) =>
              failure(
                "orchestration_error",
                `Could not record the secret request: ${errorMessage(error)}`,
              ),
            ),
          );
      // Only this call can hand the agent its ref, so the card must not
      // outlive it: a timeout, a failed wait or an aborted call closes it as
      // cancelled.
      const closeCard = record("cancelled").pipe(
        Effect.catch((error) =>
          Effect.logWarning("Could not close a secret request card", { error: error.message }),
        ),
      );

      const answered = yield* Effect.acquireUseRelease(
        record("pending"),
        () =>
          Effect.gen(function* () {
            while (true) {
              const projection = yield* threadManagement
                .getThreadRecords(threadId, ["runs", "turnItems"], {
                  runIds: [runId],
                  turnItemTypes: ["secret_request"],
                  messageRoles: [],
                })
                .pipe(
                  Effect.mapError((error) =>
                    failure(
                      "orchestration_error",
                      `Unable to read the secret request: ${errorMessage(error)}`,
                    ),
                  ),
                );
              const item = projection.turnItems.find((candidate) => candidate.id === turnItemId);
              const current = projection.runs.find((candidate) => candidate.id === runId);
              if (item?.type === "secret_request" && item.secretStatus !== "pending") {
                if (item.secretStatus !== "cancelled") {
                  return { kind: "answered" as const, status: item.secretStatus };
                }
                return current !== undefined &&
                  !ThreadManagementService.isTerminalRunStatus(current.status) &&
                  current.rootNodeId === nodeId
                  ? { kind: "cancelled_in_run" as const }
                  : { kind: "cancelled" as const };
              }
              if (
                current === undefined ||
                ThreadManagementService.isTerminalRunStatus(current.status)
              ) {
                yield* record("cancelled");
                return { kind: "cancelled" as const };
              }
              // A steering restart replaced the run's root, so this request belonged to
              // the superseded attempt: its card can never be answered into that attempt,
              // and the call must stop blocking the agent's turn.
              if (current.rootNodeId !== nodeId) {
                yield* record("cancelled");
                return { kind: "cancelled" as const };
              }
              yield* Effect.sleep(Duration.millis(SECRET_REQUEST_POLL_INTERVAL_MS));
            }
          }).pipe(
            Effect.timeoutOption(
              Duration.millis(
                Math.min(
                  input.timeoutMs ?? DEFAULT_SECRET_REQUEST_TIMEOUT_MS,
                  MAX_SECRET_REQUEST_TIMEOUT_MS,
                ),
              ),
            ),
          ),
        (_, exit) => (Exit.isSuccess(exit) && Option.isSome(exit.value) ? Effect.void : closeCard),
      );
      if (Option.isSome(answered) && answered.value.kind === "cancelled_in_run") {
        // Let fast steers reach the provider before returning cancelled; bounded so adapters
        // whose steer waits on tool return (ACP, Cursor) never stall.
        yield* threadManagement
          .awaitActiveSteerDelivery(threadId)
          .pipe(Effect.timeoutOption(Duration.millis(SECRET_REQUEST_STEER_DELIVERY_WAIT_MS)));
      }
      const status = Option.isSome(answered)
        ? answered.value.kind === "answered"
          ? answered.value.status
          : ("cancelled" as const)
        : yield* threadManagement
            .getThreadRecords(threadId, ["turnItems"], {
              turnItemTypes: ["secret_request"],
              messageRoles: [],
            })
            .pipe(
              Effect.map((records) => {
                const item = records.turnItems.find((candidate) => candidate.id === turnItemId);
                return item?.type === "secret_request" &&
                  (item.secretStatus === "saved" || item.secretStatus === "declined")
                  ? item.secretStatus
                  : ("timed_out" as const);
              }),
              Effect.orElseSucceed(() => "timed_out" as const),
            );
      yield* Effect.annotateCurrentSpan({ "secret_request.status": status });
      yield* Metrics.increment(Metrics.secretRequestsTotal, { status });
      if (status !== "saved") return { status, note: SECRET_REQUEST_UNSAVED_NOTE[status] };
      if (delivery === "file") {
        const saved = yield* secretRequests
          .saveToFile({ threadId, turnItemId })
          .pipe(Effect.mapError((error) => failure("orchestration_error", error.message)));
        return { status, ...saved };
      }
      const secretRef = yield* secretRequests.savedRef({ threadId: threadId, turnItemId });
      if (Option.isNone(secretRef)) {
        return yield* failure(
          "orchestration_error",
          "The user saved the secret, but it could not be read. Ask again with a new clientRequestId.",
        );
      }
      return { status, secretRef: secretRef.value };
    }),

    capabilities: Effect.fn("OrchestratorMcpService.capabilities")(function* (scope, input = {}) {
      const { parent, limits } = yield* loadCaller(scope, []);
      const familyTarget = scope.client?.linked === true ? input.familyTarget : undefined;
      if (familyTarget !== undefined && !isModelFamilyAlias(familyTarget.model)) {
        return yield* FamilyAliases.noUsableFamilyProvider(familyTarget.model);
      }
      const cwd =
        familyTarget !== undefined
          ? (yield* requireProject(familyTarget.projectId)).workspaceRoot
          : parent === undefined
            ? undefined
            : yield* parentWorkspaceCwd(parent);
      const orchestrationCapableInstanceIds = yield* loadOrchestrationCapableInstanceIds();
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError(() => failure("orchestration_error", "Unable to read server settings.")),
      );
      const enabledForCaller = (provider: ServerProvider) =>
        parent === undefined ||
        resolveProjectProviderInstanceEnabled(
          settings,
          parent.thread.projectId,
          provider.instanceId,
        );
      const providerInstances = yield* Effect.serviceOption(
        ProviderInstanceRegistry.ProviderInstanceRegistry,
      );
      if (input.refresh === true) {
        yield* providerRegistry.invalidateModelCaches({ cwd, fresh: true });
        yield* providerRegistry.refresh();
        if (Option.isSome(providerInstances)) {
          const refreshedProviders = yield* loadProviders;
          const instances = yield* providerInstances.value.listInstances;
          yield* Effect.forEach(
            instances.filter(
              (instance) =>
                instance.refreshModels !== undefined &&
                refreshedProviders.some(
                  (provider) =>
                    provider.instanceId === instance.instanceId &&
                    provider.enabled &&
                    provider.installed,
                ),
            ),
            (instance) =>
              (instance.refreshModels?.() ?? Effect.void).pipe(
                Effect.ignore({ log: true }),
                Effect.andThen(providerRegistry.refreshInstance(instance.instanceId)),
              ),
            { concurrency: "unbounded", discard: true },
          );
        }
      }
      const cachedProviders = yield* loadProviders;
      // Periodic health checks need a client lease, so a headless or peer-driven host re-probes here.
      const unhealthy =
        input.refresh === true
          ? []
          : cachedProviders.filter(
              (provider) =>
                provider.enabled &&
                provider.installed &&
                (provider.status === "error" || provider.auth.status === "unauthenticated") &&
                enabledForCaller(provider) &&
                orchestrationCapableInstanceIds.has(provider.instanceId),
            );
      yield* Effect.forEach(
        unhealthy,
        (provider) => providerRegistry.refreshInstance(provider.instanceId),
        { concurrency: "unbounded", discard: true },
      );
      const machineProviders = unhealthy.length > 0 ? yield* loadProviders : cachedProviders;
      const toScan =
        cwd === undefined
          ? []
          : machineProviders.filter(
              (provider) =>
                provider.enabled &&
                (input.refresh === true ||
                  !provider.workspaceSnapshots?.some((snapshot) => snapshot.cwd === cwd)),
            );
      if (cwd !== undefined && toScan.length > 0) {
        if (input.refresh === true) {
          // `fresh: true` drops sibling snapshots for `cwd`; run it once first so concurrent scans don't drop each other.
          const [first, ...rest] = toScan;
          if (first !== undefined) {
            yield* scanWorkspace(first.instanceId, cwd, { fresh: true });
          }
          if (rest.length > 0) {
            yield* Effect.forEach(rest, (provider) => scanWorkspace(provider.instanceId, cwd), {
              concurrency: "unbounded",
              discard: true,
            });
          }
        } else {
          yield* Effect.forEach(
            toScan,
            (provider) => scanWorkspace(provider.instanceId, cwd, { modelsOnly: true }),
            {
              concurrency: "unbounded",
              discard: true,
            },
          );
        }
      }
      const providers = withWorkspaceModels(
        toScan.length > 0 ? yield* loadProviders : machineProviders,
        cwd,
      );
      const inherited = parent?.thread.modelSelection;
      const familySelection =
        familyTarget === undefined
          ? undefined
          : yield* resolveFamilyProvider(
              familyTarget.model,
              providers,
              familyTarget.preferredInstanceId,
              (instanceId) =>
                Effect.succeed(
                  resolveProjectProviderInstanceEnabled(
                    settings,
                    familyTarget.projectId,
                    instanceId,
                  ),
                ),
              orchestrationCapableInstanceIds,
            );
      const searchTerms = foldSearchText(input.search ?? "")
        .split(/\s+/)
        .filter(Boolean);
      return {
        ...(familySelection === undefined ? {} : { familyProviderInstanceId: familySelection }),
        parentThreadId: parent?.thread.id ?? null,
        inheritedProviderInstanceId: inherited?.instanceId ?? null,
        inheritedModel: inherited?.model ?? null,
        inheritedOptions:
          knownOptions(
            inherited?.options,
            providers
              .find((provider) => provider.instanceId === inherited?.instanceId)
              ?.models.find((model) => model.slug === inherited?.model)?.capabilities
              ?.optionDescriptors,
          ) ?? [],
        runtimeMode: limits.runtimeMode,
        interactionMode: limits.interactionMode,
        providers: providers.map((provider) => {
          // Snapshots list instances any project enables; delegate_task checks the caller's project.
          const constraints = providerConstraints(
            enabledForCaller(provider) ? provider : { ...provider, enabled: false },
            orchestrationCapableInstanceIds.has(provider.instanceId),
          );
          const isInherited = (model: ServerProviderModel) =>
            inherited?.instanceId === provider.instanceId && inherited.model === model.slug;
          const isFavorite = (model: ServerProviderModel) =>
            (settings.favorites ?? []).some(
              (favorite) =>
                favorite.provider === provider.instanceId &&
                resolveModelFavoriteSlug([provider], favorite) === model.slug,
            );
          const { listed, omitted } = listCapabilityModels({
            provider,
            preferences: settings.providerModelPreferences?.[provider.instanceId],
            searchTerms,
            isInherited,
            isPinned: (model) => model.isCustom || isInherited(model) || isFavorite(model),
          });
          return {
            providerInstanceId: provider.instanceId,
            driverKind: provider.driver,
            displayName: provider.displayName ?? null,
            models: listed.map((model) => {
              const options = model.capabilities?.optionDescriptors ?? [];
              const label =
                model.name.toLowerCase() === model.slug.toLowerCase() ? undefined : model.name;
              return {
                id: model.slug,
                ...(model.servedBy !== undefined
                  ? { label: `${label ?? model.slug}, answered by ${model.servedBy}` }
                  : label === undefined
                    ? {}
                    : { label }),
                ...(options.length === 0 ? {} : { options: options.map(capabilityModelOption) }),
                ...(isFavorite(model) ? { favorite: true as const } : {}),
              };
            }),
            ...(omitted === 0 ? {} : { omittedModels: omitted }),
            ...(provider.supportedRuntimeModes === undefined ||
            provider.supportedRuntimeModes.length === 0
              ? {}
              : { runtimeModes: [...provider.supportedRuntimeModes] }),
            canRunChildTask: constraints.length === 0,
            canRunCrossProviderChildTask: constraints.length === 0,
            constraints: [...constraints],
          };
        }),
        features: {
          appOwnedSubagents: true,
          asyncPolling: true,
          cancellation: true,
          batchThreadCreation: true,
          threadManagement: true,
          incrementalThreadRead: true,
          scheduledTasks: true,
          maxBatchThreads: 20,
          launchAccount: true,
          compactionLimits: true,
          planUsageOnly: true,
          codexFunding: true,
        },
      };
    }),
    delegateTask: Effect.fn("OrchestratorMcpService.delegateTask")(function* (callerScope, input) {
      const title = firstLineTitle(input.title);
      const environmentId =
        input.target === undefined
          ? undefined
          : PeerForwarding.remoteTarget(callerScope, input.target.environmentId);
      if (input.target !== undefined && environmentId !== undefined) {
        yield* requireCapability(callerScope);
        const scope = yield* requireThreadScope(callerScope, "delegate_task");
        // The task's child runs as an ordinary thread there; this thread keeps the task.
        const { taskId, startOutcome, modeNote } = yield* remoteDelegation.delegate(scope, {
          ...input,
          ...(title === undefined ? {} : { title }),
          target: { ...input.target, environmentId },
        });
        const result = yield* input.mode === "wait"
          ? awaitTask(
              scope,
              taskId,
              taskId,
              input.timeoutMs,
              undefined,
              startOutcome === undefined ? undefined : () => Effect.succeed(startOutcome),
            )
          : readTask(scope, taskId, false, true);
        const receipt =
          input.mode === "wait" ? result : withDelegateStartOutcome(result, startOutcome);
        return modeNote === undefined ? receipt : { ...receipt, modeNote };
      }
      const { scope, parent } = yield* loadThreadCaller(callerScope, "delegate_task");
      const parentRun =
        ThreadManagementService.latestActiveRun(parent) ??
        (yield* backgroundSubagentRun(scope, parent.thread.id));
      if (
        parentRun === undefined ||
        parentRun.rootNodeId === null ||
        parentRun.providerInstanceId !== scope.thread.providerInstanceId
      ) {
        return yield* failure(
          "parent_not_active",
          "Delegated tasks require an active run owned by this MCP provider session.",
        );
      }
      return yield* startDelegatedTask(
        { scope, parent, parentRun, input, operation: "delegate-task" },
        (started, restore) =>
          Effect.gen(function* () {
            const { taskId, childThreadId, childRunId } = started;
            if (childRunId === null) {
              return yield* input.mode === "wait"
                ? awaitTask(scope, taskId, started.key, input.timeoutMs, restore)
                : restore(readTask(scope, taskId, false, true));
            }
            const readStart = (waitMs?: number) =>
              observeRunStart(threadManagement, {
                threadId: childThreadId,
                runId: childRunId,
                ...(waitMs === undefined ? {} : { waitMs }),
              }).pipe(
                Effect.flatMap((outcome) =>
                  withStartAccount(threadAccounts, {
                    threadId: childThreadId,
                    outcome,
                    requested: input.target?.account,
                    once: input.mode === "wait",
                  }),
                ),
              );
            const follow = (outcome: OrchestratorMcpRunStartOutcome | undefined) =>
              followStartAccount(
                threadAccounts,
                threadManagement,
                {
                  callerId: scope.thread.threadId,
                  threadId: childThreadId,
                  runId: childRunId,
                  link: threadLinkFor(scope, childThreadId, input.title),
                },
                outcome,
              );
            if (input.mode === "wait") {
              const result = yield* awaitTask(
                scope,
                taskId,
                started.key,
                input.timeoutMs,
                restore,
                readStart,
              );
              const startOutcome = yield* follow(result.startOutcome);
              return startOutcome === undefined ? result : { ...result, startOutcome };
            }
            const startOutcome = yield* follow(yield* restore(readStart()));
            const result = yield* restore(readTask(scope, taskId, false, true));
            return withDelegateStartOutcome(result, startOutcome);
          }),
      );
    }),
    delegateForThread: Effect.fn("OrchestratorMcpService.delegateForThread")(
      function* (scope, input) {
        yield* requireCapability(scope);
        if (scope.thread !== undefined) {
          return yield* failure(
            "invalid_request",
            "A thread starts its own tasks with delegate_task; t3_thread_delegate is for callers outside a thread.",
          );
        }
        // A linked environment's work carries its link, which a task under a local thread would drop.
        if (scope.client?.linked === true) {
          return yield* failure(
            "capability_denied",
            "A linked environment cannot start tasks under this environment's threads.",
          );
        }
        const context = input.context ?? "fresh";
        if (input.target?.environmentId !== undefined) {
          return yield* failure(
            "invalid_request",
            "t3_thread_delegate starts tasks in this environment. Omit target.environmentId.",
          );
        }
        if (context === "fork" && input.isolation === "worktree") {
          return yield* failure(
            "invalid_request",
            "A fork continues in the parent's checkout. Omit isolation or use shared.",
          );
        }
        if (
          context === "fork" &&
          input.target !== undefined &&
          Object.keys(input.target).some((key) => key !== "account")
        ) {
          return yield* failure(
            "invalid_request",
            "A fork uses the source model and project. Omit target.",
          );
        }
        const shell = yield* threadManagement
          .getThreadShell(input.threadId)
          .pipe(Effect.mapError(threadManagementFailure));
        if (shell === null || shell.deletedAt !== null || shell.archivedAt !== null) {
          return yield* failure(
            "thread_not_found",
            `Thread ${input.threadId} was not found or is archived.`,
          );
        }
        const parent = yield* loadCallerRecords(input.threadId, ["runs"]);
        // The task joins the parent's latest run, so the parent runs no turn for it.
        const parentRun =
          ThreadManagementService.latestActiveRun(parent) ??
          (shell.latestRunId === null
            ? undefined
            : (yield* loadThreadRecords(input.threadId, ["runs"], { runIds: [shell.latestRunId] }))
                .runs[0]);
        if (parentRun === undefined || parentRun.rootNodeId === null) {
          return yield* failure(
            "parent_not_active",
            `Thread ${input.threadId} has not run a turn yet, and a task joins its latest run.`,
          );
        }
        const fork = context === "fork";
        return yield* startDelegatedTask(
          {
            // Keyed to the parent, not the client session: the CLI and hooks sign in afresh,
            // so a retry with the same clientRequestId must find the task it started.
            scope: { ...scope, requestNamespace: `thread-delegate:${input.threadId}` },
            parent,
            parentRun,
            input,
            operation: "thread-delegate",
            outsideParentTurn: true,
            fork,
          },
          (started, restore) =>
            restore(
              Effect.gen(function* () {
                const { taskId, childThreadId, childRunId } = started;
                const startOutcome =
                  childRunId === null
                    ? undefined
                    : yield* observeRunStart(threadManagement, {
                        threadId: childThreadId,
                        runId: childRunId,
                      }).pipe(
                        Effect.flatMap((outcome) =>
                          withStartAccount(threadAccounts, {
                            threadId: childThreadId,
                            outcome,
                            requested: input.target?.account,
                          }),
                        ),
                      );
                return {
                  taskId,
                  childThreadId,
                  childRunId,
                  link: threadLinkFor(scope, childThreadId),
                  context,
                  ...(startOutcome === undefined ? {} : { startOutcome }),
                } satisfies OrchestratorMcpThreadDelegateResult;
              }),
            ),
        );
      },
    ),
    taskStatus: Effect.fn("OrchestratorMcpService.taskStatus")(function* (callerScope, taskId) {
      const scope = yield* requireThreadScope(callerScope, "task_status");
      return yield* readTask(scope, taskId, false, true);
    }),
    cancelTask: Effect.fn("OrchestratorMcpService.cancelTask")(function* (callerScope, request) {
      const scope = yield* requireThreadScope(callerScope, "task_cancel");
      const runId = request.expectedRunId;
      if (runId !== undefined) {
        const { parent } = yield* loadThreadCaller(scope, "task_cancel");
        yield* assertLiveCaller(scope, parent);
        const owner = scope.thread.threadId;
        const [task] = yield* loadTasks(owner, [request.taskId]);
        if (
          !task ||
          task.id !== request.taskId ||
          task.threadId !== owner ||
          task.origin !== "app_owned"
        )
          return yield* unboundRun();
        const threadId = task.childThreadId;
        if (threadId === null) return yield* remoteDelegation.cancel(scope, task, request);
        const {
          thread: child,
          runs: [run],
          contextTransfers,
        } = yield* loadThreadRecords(threadId, ["runs", "contextTransfers"], { runIds: [runId] });
        if (run?.id !== runId) return yield* unboundRun();
        // Until the task has a result, its owner's follow-up continues it without delegatedTaskId.
        // Such runs can absorb each other's messages, and a steer can restart a person's turn.
        const { messages } = yield* loadThreadRecords(threadId, ["messages"], {
          messageRunIds: [runId],
          messageRoles: ["user"],
        });
        const continuesTask =
          run.delegatedTaskId === undefined &&
          run.queuedReportMessageIds === undefined &&
          child.forkedFrom?.type === "node" &&
          child.forkedFrom.nodeId === task.id &&
          messages.length > 0 &&
          messages.every((message) => message.senderThreadId === owner);
        // Fork: a message that joined another run's turn has no turn of its own to stop, and a
        // turn that also took someone else's follow-up is not only this owner's to stop.
        const others = new Set(
          messages.flatMap((message) => (message.senderThreadId !== owner ? [message.id] : [])),
        );
        const { runs: childRuns } =
          others.size > 0 || run.delegatedTaskId !== undefined
            ? yield* loadThreadRecords(threadId, ["runs"])
            : { runs: [] };
        const followUps = childRuns.filter(
          (other) =>
            other.id !== runId &&
            other.delegatedTaskId !== undefined &&
            other.delegatedTaskId !== task.id,
        );
        if (
          run.joinedRunId !== undefined ||
          followUps.some((other) => others.has(other.userMessageId))
        )
          return yield* unboundRun();
        // A wake or restart of a shared turn still works for each follow-up without a result.
        const turnRunIds = new Set(
          childRuns.flatMap((other) =>
            other.delegatedTaskId === task.id && other.ordinal < run.ordinal ? [other.id] : [],
          ),
        );
        const joined = followUps.filter(
          (other) => other.joinedRunId !== undefined && turnRunIds.has(other.joinedRunId),
        );
        if (joined.length > 0) {
          const joinedTasks = yield* loadTasks(
            owner,
            joined.flatMap((other) => other.delegatedTaskId ?? []),
          );
          const open = new Set<NodeId | undefined>(
            joinedTasks.flatMap((other) => (other.result === null ? [other.id] : [])),
          );
          const { messages: joinedMessages } = yield* loadThreadRecords(threadId, ["messages"], {
            messageIds: joined.flatMap((other) =>
              open.has(other.delegatedTaskId) ? [other.userMessageId] : [],
            ),
          });
          if (joinedMessages.some((message) => message.senderThreadId !== owner))
            return yield* unboundRun();
        }
        // Original spawns link to the parent's task item. Later follow-ups carry delegatedTaskId.
        if (run.delegatedTaskId !== task.id && !continuesTask) {
          const spawn = contextTransfers.find(
            (transfer) =>
              transfer.type === "subagent_spawn" &&
              transfer.sourceThreadId === owner &&
              transfer.targetThreadId === threadId &&
              transfer.targetRunId === runId,
          );
          if (!spawn || run.delegatedTaskId !== undefined) return yield* unboundRun();
          const { turnItems } = yield* loadThreadRecords(owner, ["turnItems"], {
            turnItemNodeIds: [task.id],
          });
          if (
            !turnItems.some(
              (item) =>
                item.type === "subagent" &&
                item.subagentId === task.id &&
                item.id === spawn.sourcePoint.turnItemId,
            )
          )
            return yield* unboundRun();
        }
        const result = yield* service.interruptThread(scope, {
          threadId,
          runId,
          exactRun: true,
          clientRequestId: cancelRunKey(task, runId),
          ...(request.reason === undefined ? {} : { reason: request.reason }),
        });
        return yield* cancelRunReceipt(task, threadId, runId, result);
      }
      const current = yield* readTask(scope, request.taskId);
      const input = { ...request, taskId: current.taskId };
      const childThreadId = current.childThreadId;
      if (childThreadId === null) {
        // The task runs in a linked environment: its thread there is stopped through the link.
        const subagents = yield* loadTasks(scope.thread.threadId, [input.taskId]);
        const remoteTask = subagents.find(
          (task) =>
            task.id === input.taskId &&
            task.origin === "app_owned" &&
            task.remoteChild !== undefined,
        );
        if (remoteTask === undefined) {
          return yield* taskNotFound(scope, input.taskId);
        }
        return yield* remoteDelegation.cancel(scope, remoteTask, input);
      }
      const key = yield* requestKey(input.clientRequestId);
      const parentProjection = yield* loadThreadRecords(scope.thread.threadId, []);
      // Cancelling stops the child and every task under it, each a write to a
      // thread its user may have raised above the parent's modes since it was
      // delegated. All of them are checked before anything is stopped.
      const assertStoppable = Effect.fn("OrchestratorMcpService.assertStoppable")(function* (
        threadId: ThreadId,
      ): Effect.fn.Return<void, OrchestratorMcpFailure> {
        const shell = yield* threadManagement
          .getThreadShell(threadId)
          .pipe(Effect.mapError(threadManagementFailure));
        if (shell !== null && shell.deletedAt === null) {
          yield* resolveRuntimeMode(parentProjection.thread.runtimeMode, shell.runtimeMode);
          yield* resolveInteractionMode(
            parentProjection.thread.interactionMode,
            shell.interactionMode,
          );
        }
        const childThreadIds = yield* threadManagement
          .listAppOwnedChildThreadIds(threadId)
          .pipe(Effect.mapError(threadManagementFailure));
        for (const childThreadId of childThreadIds) {
          yield* assertStoppable(childThreadId);
        }
      });
      yield* assertStoppable(childThreadId);
      const parentTask = (yield* loadTasks(scope.thread.threadId, [input.taskId])).find(
        (task) => task.id === input.taskId && task.origin === "app_owned",
      );
      const disposeCompletionDelivery = Effect.gen(function* () {
        // The child can finish successfully before Stop takes its lock. The orchestrator
        // has already pruned that child's stale reports, so leave a successful result alone.
        const [latest] = yield* loadTasks(scope.thread.threadId, [input.taskId]);
        if (latest?.status === "completed" || latest?.completionDelivery?.state === "disposed")
          return;
        yield* threadManagement
          .dispatch({
            type: "delegated_task.completion-delivery.dispose",
            commandId: stableCommandId({
              scope,
              requestKey: key,
              operation: "cancel-task-completion-delivery",
            }),
            parentThreadId: scope.thread.threadId,
            taskId: input.taskId,
          })
          .pipe(
            Effect.asVoid,
            Effect.mapError((error) =>
              failure(
                "orchestration_error",
                `Unable to dispose delegated task ${input.taskId} completion delivery: ${userFacingDispatchErrorMessage(error) ?? errorMessage(error)}`,
              ),
            ),
          );
      });
      // An answer to the open original task's question starts a run without a task id.
      const isTaskRun = (
        child: Pick<OrchestrationV2ThreadProjection, "thread">,
        run: OrchestrationV2Run,
      ) =>
        run.delegatedTaskId === input.taskId ||
        run.id === current.childRunId ||
        (!isTerminalTaskStatus(current.status) &&
          run.delegatedTaskId === undefined &&
          run.userMessageId.startsWith("async-answer:") &&
          child.thread.forkedFrom?.type === "node" &&
          child.thread.forkedFrom.nodeId === input.taskId);
      const stopChild = Effect.gen(function* () {
        const commandId = stableCommandId({ scope, requestKey: key, operation: "cancel-task" });
        const reason = agentStopReason(input.reason);
        const command = {
          type: "thread.stop" as const,
          commandId,
          threadId: childThreadId,
          stopDelegatedTasks: false,
          reason,
          stoppedBy: { threadId: scope.thread.threadId },
        };
        yield* threadManagement
          .cancelDelegatedTask({
            parentThreadId: scope.thread.threadId,
            taskId: input.taskId,
            command,
            stopDescendants: (remoteDispatch) =>
              threadManagement.stopDelegatedTasks({
                threadId: childThreadId,
                commandId,
                reason,
                stoppedBy: command.stoppedBy,
                remoteDispatch,
              }),
          })
          .pipe(
            Effect.mapError((error) =>
              failure(
                "task_not_cancellable",
                `Unable to stop delegated task ${input.taskId}: ${userFacingDispatchErrorMessage(error) ?? errorMessage(error)}`,
              ),
            ),
          );
        const stopped = yield* threadManagement
          .getThreadRecords(childThreadId, ["runs", "messages"], { messageRoles: ["user"] })
          .pipe(Effect.mapError(threadManagementFailure));
        const parentMessageIds = new Set(
          stopped.messages
            .filter((message) => message.senderThreadId === scope.thread.threadId)
            .map((message) => message.id),
        );
        for (const run of stopped.runs) {
          if (
            run.status !== "queued" ||
            (!isTaskRun(stopped, run) && !parentMessageIds.has(run.userMessageId))
          )
            continue;
          // Stop preserves the queue for Resume. Cancelling a task must also
          // remove its queued turns, including the parent's follow-ups and held ones.
          yield* threadManagement
            .dispatch({
              type: "queued-run.cancel",
              commandId: stableCommandId({
                scope,
                requestKey: key,
                operation: `cancel-task-queued-run:${run.id}`,
              }),
              threadId: childThreadId,
              runId: run.id,
            })
            .pipe(Effect.mapError(threadManagementFailure));
        }
      });
      // Checked above; a user raising one of these threads meanwhile is
      // caught again under that thread's lock, which leaves it running.
      const refused = yield* Ref.make<DispatchModeRefusal | undefined>(undefined);
      const stopWithinLimit = stopChild.pipe(
        Effect.provideService(DispatchModeLimit, {
          runtimeMode: parentProjection.thread.runtimeMode,
          interactionMode: parentProjection.thread.interactionMode,
          refused,
        }),
        Effect.catch((error) =>
          Effect.flatMap(Ref.get(refused), (refusal) =>
            Effect.fail(
              refusal === undefined
                ? error
                : failure(
                    refusal.mode === "runtime"
                      ? "runtime_mode_escalation_denied"
                      : "interaction_mode_escalation_denied",
                    `Thread ${refusal.threadId} now runs in ${refusal.runtimeMode}/${refusal.interactionMode} mode, above this thread's; its user changed it while the task was being cancelled.`,
                  ),
            ),
          ),
        ),
      );
      // A follow-up that lost its child run stays running on the parent, while its
      // status here comes from the child's last run. Stop on the parent cancels that task.
      const cancelOrphan = Effect.gen(function* () {
        if (parentTask?.runId == null || !isOrchestrationV2WorkActive(parentTask.status))
          return false;
        yield* threadManagement.dispatch({
          type: "subagent.stop",
          commandId: stableCommandId({
            scope,
            requestKey: key,
            operation: "cancel-task-orphan",
          }),
          threadId: scope.thread.threadId,
          runId: parentTask.runId,
          subagentId: parentTask.id,
        });
        const { subagents } = yield* threadManagement.getThreadRecords(
          scope.thread.threadId,
          ["subagents"],
          { subagentIds: [input.taskId] },
        );
        return subagents.some((task) => task.id === input.taskId && task.status === "cancelled");
      }).pipe(Effect.mapError(threadManagementFailure));
      if (isTerminalTaskStatus(current.status)) {
        // The child can still run work for another turn, so it is stopped either way.
        yield* stopWithinLimit;
        const cancelled = yield* cancelOrphan;
        yield* disposeCompletionDelivery;
        return {
          taskId: input.taskId,
          status: cancelled ? "cancelled" : current.status,
        } satisfies OrchestratorMcpTaskCancelResult;
      }
      const child = yield* loadThreadRecords(childThreadId, ["runs"]);
      if (
        !current.hasPendingQuestion &&
        current.workState !== "waiting_for_children" &&
        ThreadManagementService.latestActiveRun(child) === undefined &&
        !child.runs.some((run) => run.status === "queued" && isTaskRun(child, run))
      ) {
        if (yield* cancelOrphan) return { taskId: input.taskId, status: "cancelled" };
        return yield* failure(
          "task_not_cancellable",
          `Delegated task ${input.taskId} has no interruptible child run.`,
        );
      }
      yield* stopWithinLimit;
      yield* disposeCompletionDelivery.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("orchestrator-mcp.cancel-task.delivery-dispose-failed", {
            taskId: input.taskId,
            cause,
          }),
        ),
      );
      return {
        taskId: input.taskId,
        status: "cancel_requested",
      };
    }),
    createThreads: Effect.fn("OrchestratorMcpService.createThreads")(
      function* (callerScope, input) {
        const { scope, parent } = yield* loadThreadCaller(callerScope, "create_threads");
        const parentRun = ThreadManagementService.latestActiveRun(parent);
        if (
          parentRun === undefined ||
          parentRun.rootNodeId === null ||
          parentRun.providerInstanceId !== scope.thread.providerInstanceId
        ) {
          return yield* failure(
            "parent_not_active",
            "Thread creation requires an active run owned by this MCP provider session.",
          );
        }
        const parentNodeId = parentRun.rootNodeId;
        const providers = yield* loadProviders;
        const cwd = yield* parentWorkspaceCwd(parent);
        const key = yield* requestKey(input.clientRequestId);
        const commandIdAt = (operation: string, index: number) =>
          stableCommandId({ scope, requestKey: key, operation, index });
        // Fork: refused before the first thread is created, so a batch never stops halfway.
        yield* Effect.forEach(input.threads, (request, index) =>
          threadManagement
            .hasReceipt(commandIdAt("create-thread", index))
            .pipe(
              Effect.flatMap((accepted) =>
                accepted ? Effect.void : checkCodexFunding(request.target, fundingSettings),
              ),
            ),
        );
        // Fork: every named account of a thread not yet created resolves before the first is.
        // A retry resolves an accepted thread's account on its committed instance, below.
        const accountChoices = yield* Effect.forEach(input.threads, (request, index) =>
          Effect.gen(function* () {
            if (request.target?.account === undefined && request.target?.waitWhenOut !== true) {
              return undefined;
            }
            if (yield* threadManagement.hasReceipt(commandIdAt("create-thread", index))) {
              return undefined;
            }
            const target = yield* resolveTargetRechecking({
              parent,
              target: request.target,
              providers,
              cwd,
            });
            return yield* launchAccountChoice(target.modelSelection.instanceId, request.target);
          }),
        );
        const prepared = yield* Effect.forEach(
          input.threads,
          (request, index) =>
            Effect.gen(function* () {
              const commandId = stableCommandId({
                scope,
                requestKey: key,
                operation: "create-thread",
                index,
              });
              const threadId = stableThreadId({
                scope,
                requestKey: key,
                index,
              });
              const isRetryOfAcceptedCreation = yield* threadManagement.hasReceipt(commandId);
              const committedThread = isRetryOfAcceptedCreation
                ? yield* threadManagement
                    .getThreadShell(threadId)
                    .pipe(Effect.mapError(threadManagementFailure))
                : null;
              const target = yield* resolveTargetRechecking({
                parent,
                target:
                  committedThread === null
                    ? request.target
                    : {
                        ...request.target,
                        providerInstanceId: committedThread.modelSelection.instanceId,
                      },
                providers,
                cwd,
                skipProjectEnablementFilter: isRetryOfAcceptedCreation,
                acceptedFamilySelection: FamilyAliases.acceptedFamilySelection(
                  request.target?.model,
                  committedThread?.modelSelection,
                ),
                skipAgentModeRefusal: isRetryOfAcceptedCreation,
              });
              const runtimeMode = yield* resolveRuntimeMode(
                parent.thread.runtimeMode,
                request.runtimeMode,
                target,
              );
              const interactionMode = yield* resolveInteractionMode(
                parent.thread.interactionMode,
                request.interactionMode,
              );
              yield* assertTargetEnabledForProject(parent, commandId, target);
              const title = threadTitle({
                parentTitle: parent.thread.title,
                prompt: request.prompt,
                title: request.title,
                index,
              });
              const initialMessage =
                request.prompt === undefined
                  ? undefined
                  : {
                      senderThreadId: scope.thread.threadId,
                      messageId: stableMessageId({
                        scope,
                        requestKey: key,
                        index,
                      }),
                      text: request.prompt,
                      attachments: [],
                    };
              if (request.reportOn !== undefined && request.reportTo === undefined)
                return yield* failure("invalid_request", "reportOn needs reportTo.");
              const reportTo =
                request.reportTo === undefined || isRetryOfAcceptedCreation
                  ? undefined
                  : yield* resolveReportTo({
                      inspectPeerOwner: launchOwnerInspector(
                        forwarding,
                        scope,
                        { runtimeMode, interactionMode },
                        request.reportOn,
                      ),
                      reportTo: request.reportTo,
                      reportOn: request.reportOn,
                      callerThreadId: scope.thread.threadId,
                      caller: { scope, caller: parent.thread, limits: parent.thread },
                      threadId,
                      threads: threadManagement,
                    });
              return {
                commandId,
                threadId,
                isRetryOfAcceptedCreation,
                target,
                runtimeMode,
                interactionMode,
                title,
                initialMessage,
                reportTo,
                request,
              };
            }),
          { concurrency: 1 },
        );
        // No creation may escape before all reporting owners have passed validation.
        const created = yield* Effect.forEach(
          prepared,
          (creationInput, index) =>
            Effect.gen(function* () {
              const {
                commandId,
                threadId,
                isRetryOfAcceptedCreation,
                target,
                runtimeMode,
                interactionMode,
                title,
                initialMessage,
                reportTo,
                request,
              } = creationInput;
              const accountChoice = accountChoices[index];
              const created = yield* threadManagement
                .dispatch({
                  type: "thread.create",
                  createdBy: "agent",
                  creationSource: "mcp",
                  commandId,
                  threadId,
                  projectId: parent.thread.projectId,
                  title,
                  ...(request.title?.trim() ? { titleRenamed: true } : {}),
                  modelSelection: target.modelSelection,
                  ...(accountChoice == null ? {} : { accountChoice }),
                  runtimeMode,
                  interactionMode,
                  ...(request.target?.compactAfterIdle === undefined
                    ? {}
                    : { compactAfterIdle: request.target.compactAfterIdle }),
                  ...(request.target?.compactionLimits === undefined
                    ? {}
                    : { compactionLimits: request.target.compactionLimits }),
                  ...(request.target?.planUsageOnly === undefined
                    ? {}
                    : { planUsageOnly: request.target.planUsageOnly }),
                  ...codexUsageFields(request.target ?? {}),
                  ...(reportTo === undefined ? {} : { reportTo }),
                  branch: parent.thread.branch,
                  worktreePath: parent.thread.worktreePath,
                  ...(parent.thread.toolOverrides === undefined
                    ? {}
                    : { toolOverrides: parent.thread.toolOverrides }),
                  ...(parent.thread.linkOrigin === undefined
                    ? {}
                    : { linkOrigin: parent.thread.linkOrigin }),
                  launchedFrom: { threadId: scope.thread.threadId },
                  ...(initialMessage === undefined ? {} : { initialMessage }),
                })
                .pipe(
                  Effect.provideService(CurrentAgentWork, request.work),
                  Effect.mapError((error) =>
                    failure(
                      "orchestration_error",
                      `Unable to create thread ${index + 1}: ${userFacingDispatchErrorMessage(error) ?? errorMessage(error)}`,
                    ),
                  ),
                );
              const accountCommandId = commandIdAt("account-thread", index);
              // Older receipts saved the choice in a separate command after creation.
              const creation = created.storedEvents.find(
                ({ event }) => event.type === "thread.created",
              )?.event;
              const legacyChoice =
                created.replayed === true &&
                request.target?.account &&
                creation?.type === "thread.created" &&
                creation.payload.accountChoice == null &&
                !(yield* threadManagement.hasReceipt(accountCommandId))
                  ? yield* launchAccountChoice(
                      creation.payload.modelSelection.instanceId,
                      request.target,
                    )
                  : undefined;
              if (legacyChoice != null) {
                yield* threadManagement
                  .dispatch({
                    type: "thread.account-choice.set",
                    commandId: accountCommandId,
                    threadId,
                    accountChoice: legacyChoice,
                  })
                  .pipe(
                    Effect.mapError((error) =>
                      failure(
                        "orchestration_error",
                        `Unable to set thread ${index + 1}'s account: ${errorMessage(error)}`,
                      ),
                    ),
                  );
              }
              // A receipt can appear after target resolution; use the committed thread's selection.
              const resolvedModelSelection = (yield* threadManagement
                .getThreadRecords(threadId, [])
                .pipe(Effect.mapError(threadManagementFailure))).thread.modelSelection;
              // A replayed creation that carried no prompt has no run yet.
              if (
                initialMessage !== undefined &&
                !created.storedEvents.some(({ event }) => event.type === "run.created")
              ) {
                const currentParent = (yield* loadThreadRecords(scope.thread.threadId, [])).thread;
                const refused = yield* Ref.make<DispatchModeRefusal | undefined>(undefined);
                yield* threadManagement
                  .dispatch({
                    ...initialMessage,
                    type: "message.dispatch",
                    createdBy: "agent",
                    creationSource: "mcp",
                    commandId: stableCommandId({
                      scope,
                      requestKey: key,
                      operation: "dispatch-thread",
                      index,
                    }),
                    threadId,
                    modelSelection: resolvedModelSelection,
                    dispatchMode: { type: "start_immediately" },
                  })
                  .pipe(
                    Effect.provideService(CurrentAgentWork, request.work),
                    Effect.provideService(DispatchModeLimit, {
                      runtimeMode: currentParent.runtimeMode,
                      interactionMode: currentParent.interactionMode,
                      refused,
                    }),
                    Effect.mapError((error) =>
                      error._tag === "ThreadManagementProviderInstanceDisabledError"
                        ? threadManagementFailure(error)
                        : failure(
                            "orchestration_error",
                            `Unable to start thread ${index + 1}: ${userFacingDispatchErrorMessage(error) ?? errorMessage(error)}`,
                          ),
                    ),
                    Effect.catch((error) =>
                      Effect.flatMap(Ref.get(refused), (refusal) =>
                        Effect.fail(
                          refusal === undefined
                            ? error
                            : failure(
                                refusal.mode === "runtime"
                                  ? "runtime_mode_escalation_denied"
                                  : "interaction_mode_escalation_denied",
                                `Thread ${refusal.threadId} now runs in ${refusal.runtimeMode}/${refusal.interactionMode} mode, above this thread's.`,
                              ),
                        ),
                      ),
                    ),
                  );
              }
              const projection = yield* loadThreadRecords(threadId, ["runs"]);
              const run = projection.runs.at(-1);
              yield* threadManagement
                .dispatch({
                  type: "thread.created.record",
                  commandId: stableCommandId({
                    scope,
                    requestKey: key,
                    operation: "record-created-thread",
                    index,
                  }),
                  parentThreadId: scope.thread.threadId,
                  parentRunId: parentRun.id,
                  parentNodeId,
                  targetThreadId: threadId,
                  targetRunId: run?.id ?? null,
                })
                .pipe(
                  Effect.mapError((error) =>
                    failure(
                      "orchestration_error",
                      `Unable to record thread ${index + 1} in the parent timeline: ${userFacingDispatchErrorMessage(error) ?? errorMessage(error)}`,
                    ),
                  ),
                );
              // A retry leaves the thread's group to the user. One that raced the first call
              // only shows as a replay.
              if (!isRetryOfAcceptedCreation && !created.replayed)
                yield* SpawnGroup.groupSpawnedThread(
                  scope,
                  threadManagement,
                  scope.thread.threadId,
                  (group) => SpawnGroup.joinSpawnGroup(threadManagement, threadId, group),
                );
              return {
                threadId,
                link: formatThreadLink(
                  { environmentId: scope.environmentId, threadId },
                  projection.thread.title,
                ),
                runId: run?.id ?? null,
                status: run?.status ?? "idle",
                title: projection.thread.title,
                createdBy: projection.thread.createdBy,
                creationSource: projection.thread.creationSource,
                providerInstanceId: resolvedModelSelection.instanceId,
                model: resolvedModelSelection.model,
              } satisfies OrchestratorMcpCreatedThread;
            }),
          { concurrency: 1 },
        );
        const threads = yield* Effect.forEach(
          created,
          Effect.fnUntraced(function* (thread, index) {
            const { threadId, runId } = thread;
            if (runId === null) return thread;
            const observed = yield* observeRunReceipt(threadManagement, { threadId, runId });
            if (observed === undefined) return thread;
            const startOutcome = yield* followStartAccount(
              threadAccounts,
              threadManagement,
              { callerId: scope.thread.threadId, threadId, runId, link: thread.link },
              yield* withStartAccount(threadAccounts, {
                threadId,
                outcome: observed.startOutcome,
                requested: input.threads[index]?.target?.account,
              }),
            );
            return {
              ...thread,
              ...(startOutcome === undefined ? {} : { startOutcome }),
              status: runReceiptStatus(observed.status, startOutcome),
            };
          }),
          { concurrency: "unbounded" },
        );
        return { threads };
      },
    ),
    listThreads: Effect.fn("OrchestratorMcpService.listThreads")(function* (scope, input) {
      const { parent } = yield* loadCaller(scope, []);
      if (input.path !== undefined) {
        return yield* listThreadsUsingPath(scope, parent?.thread.id ?? null, input, input.path);
      }
      // Fork: ignoring it would list only active threads, as if the archived one did not exist.
      if (input.includeArchived === true) {
        return yield* failure(
          "invalid_request",
          "`includeArchived` works only with `path`. Drop it, and pass `archived: true` to list archived threads.",
        );
      }
      const projectId = input.allProjects
        ? null
        : yield* resolveProjectTarget(
            scope,
            parent,
            input.projectId,
            failure(
              "target_required",
              scope.client?.linked === true
                ? "Pass projectId, or allProjects: true for every project, explicitly for calls to a linked environment."
                : "Pass projectId, or allProjects: true for every project. This MCP client is not running inside a T3 thread.",
            ),
          );
      if (!input.allProjects && input.projectId !== undefined) {
        yield* requireProject(input.projectId);
      }
      const listFailure = (error: unknown) =>
        failure("orchestration_error", `Unable to list threads: ${errorMessage(error)}`);
      const archived = input.archived === true;
      // An empty list is no filter: clients that fill every optional field send `[]`.
      const statuses =
        input.statuses === undefined || input.statuses.length === 0
          ? null
          : new Set(input.statuses);
      const threadId =
        input.clientRequestId === undefined
          ? undefined
          : ThreadId.make(
              yield* launchCommandId(scope.requestNamespace, input.clientRequestId).pipe(
                Effect.provideService(Digest.Digest, digest),
              ),
            );
      const cursor = input.cursor ?? 0;
      const limit = input.limit ?? DEFAULT_THREAD_LIST_LIMIT;
      const unfiltered =
        !archived &&
        threadId === undefined &&
        input.includeSubagents !== false &&
        input.titleContains === undefined &&
        input.settled === undefined &&
        statuses === null &&
        input.snoozed === undefined &&
        input.stalled === undefined;
      const listing = unfiltered
        ? yield* threadManagement
            .listActiveThreadPage({ projectId, cursor, limit })
            .pipe(Effect.mapError(listFailure))
        : yield* threadManagement
            .listProjectThreads({
              threadId,
              projectId: projectId ?? undefined,
              includeSubagents: input.includeSubagents !== false,
              archived,
              // The index can rule out inactive threads. Shells still determine the exact status.
              liveCandidatesOnly:
                !archived &&
                statuses !== null &&
                [...statuses].every((status) => LIVE_LISTED_THREAD_STATUSES.has(status)),
            })
            .pipe(Effect.mapError(listFailure));
      const nowMs = yield* Clock.currentTimeMillis;
      // Shells are the costly part, so build them only for the threads the page needs.
      const shellsOf = (threads: ReadonlyArray<{ readonly id: ThreadId }>) =>
        threads.length === 0
          ? Effect.succeed([])
          : threadManagement
              .getShellSnapshot({
                location: archived ? "archive" : "active",
                threadIds: threads.map(({ id }) => id),
              })
              .pipe(
                Effect.map((snapshot) => {
                  const shells = archived ? snapshot.archivedThreads : snapshot.threads;
                  const shellsById = new Map(shells.map((shell) => [shell.id, shell]));
                  return threads.flatMap(({ id }) => shellsById.get(id) ?? []);
                }),
                Effect.mapError(listFailure),
              );
      let page: ReadonlyArray<OrchestrationV2ThreadShell>;
      // What `cursor` counts. A thread with no shell is in here and not in `page`.
      let counted: ReadonlyArray<{ readonly id: ThreadId }>;
      let total: number;
      if ("total" in listing) {
        total = listing.total;
        counted = listing.threads;
        page = yield* shellsOf(counted);
      } else {
        const titleContains =
          input.titleContains === undefined ? undefined : foldSearchText(input.titleContains);
        // Fork: open holds are covered by mayBeLive, so a stalled-only listing skips building
        // shells for inactive threads (live statuses use the indexed liveCandidatesOnly read).
        const mayBeLiveIds =
          input.stalled === true && !archived
            ? new Set(
                (yield* threadManagement
                  .listActiveShellIndex()
                  .pipe(Effect.mapError(listFailure))).flatMap((entry) =>
                  entry.mayBeLive ? [entry.id] : [],
                ),
              )
            : null;
        const candidates = listing
          .filter((thread) => mayBeLiveIds === null || mayBeLiveIds.has(thread.id))
          .filter(
            (thread) =>
              input.settled === undefined || threadSettlement(thread).settled === input.settled,
          )
          .filter(
            (thread) =>
              titleContains === undefined || foldSearchText(thread.title).includes(titleContains),
          )
          // Only a snooze that ends later can hold, so the rest skip building a shell.
          .filter(
            (thread) =>
              input.snoozed !== true ||
              (thread.snoozedUntil != null && DateTime.toEpochMillis(thread.snoozedUntil) > nowMs),
          );
        if (statuses === null && input.snoozed === undefined && input.stalled === undefined) {
          total = candidates.length;
          counted = candidates.slice(cursor, cursor + limit);
          page = yield* shellsOf(counted);
        } else {
          // Status, snooze and stall state are derived from the shell.
          const filtered = (yield* shellsOf(candidates))
            .filter((thread) => statuses === null || statuses.has(threadStatus(thread)))
            .filter((thread) => input.stalled !== true || thread.keepWarmHold != null)
            .filter(
              (thread) => input.snoozed === undefined || isSnoozed(thread, nowMs) === input.snoozed,
            );
          total = filtered.length;
          page = filtered.slice(cursor, cursor + limit);
          counted = page;
        }
      }
      const currentThreadId = parent?.thread.id ?? null;
      const ownerTitles = yield* reportToOwnerTitles(page);
      const rows = page.map((shell) =>
        threadListRowFor(scope, projectId, listItemFromShell(scope, shell, nowMs, ownerTitles)),
      );
      const kept = threadListRowsWithinBudget({ projectId, currentThreadId, total }, rows);
      // A page cut short for size resumes at the first thread left out.
      const leftOut = page.at(kept);
      const resumeAt =
        leftOut === undefined
          ? cursor + limit
          : cursor + counted.findIndex(({ id }) => id === leftOut.id);
      return {
        projectId,
        currentThreadId,
        threads: rows.slice(0, kept),
        nextCursor: resumeAt < total ? resumeAt : null,
        total,
      } satisfies OrchestratorMcpThreadListResult;
    }),
    readThread: Effect.fn("OrchestratorMcpService.readThread")(function* (scope, input) {
      const requestedRunLimit =
        input.runLimit ??
        (input.itemId !== undefined || input.afterPosition !== undefined
          ? 0
          : DEFAULT_THREAD_RUN_LIMIT);
      const { parent, target, shell, runCount } = yield* loadReadableThread(
        scope,
        input.threadId,
        requestedRunLimit,
      );
      const view = input.view ?? "messages";
      const limit = input.limit ?? DEFAULT_THREAD_READ_LIMIT;
      const maxChars = input.maxCharsPerItem ?? DEFAULT_THREAD_ITEM_MAX_CHARS;
      const newestFirst = input.beforePosition !== undefined || input.afterPosition === undefined;
      const contextNote = target.thread.contextNote;
      const replaceOpening =
        contextNote?.mode === "replace" &&
        view === "messages" &&
        !newestFirst &&
        input.beforePosition === undefined &&
        (input.afterPosition === undefined || input.afterPosition === -1) &&
        input.itemId === undefined &&
        input.includeOriginalMessages !== true;
      const visible = replaceOpening
        ? { items: [], totalItems: shell.visibleItemCount, hasMore: false, hasEarlier: false }
        : yield* threadManagement
            .getTimelinePage(shell.id, {
              ...(input.afterPosition === undefined ? {} : { afterPosition: input.afterPosition }),
              ...(newestFirst
                ? { beforePosition: input.beforePosition ?? Number.POSITIVE_INFINITY }
                : {}),
              limit,
              view,
              ...(input.itemId === undefined ? {} : { itemId: input.itemId }),
            })
            .pipe(Effect.mapError(threadManagementFailure));
      const { itemId } = input;
      const exactActivity = view === "activity" && itemId !== undefined;
      let timeline = visible;
      if (
        exactActivity &&
        visible.items.length === 0 &&
        sideChatContextThreadId(target.thread.lineage) !== null &&
        target.thread.forkedFrom?.type === "run"
      ) {
        const { contextHandoffs } = yield* threadManagement
          .getThreadRecords(shell.id, ["contextHandoffs"], { fullHandoffOmittingItemId: itemId })
          .pipe(Effect.mapError(threadManagementFailure));
        // The handoff records fork-time visibility. Live timelines hide side chat prefixes
        // and runs the source later rewound, even when a descendant inherited them.
        if (contextHandoffs.length > 0) {
          const seen = new Set([shell.id]);
          let current = target.thread;
          while (current.forkedFrom?.type === "run" && !seen.has(current.forkedFrom.threadId)) {
            const { threadId } = current.forkedFrom;
            seen.add(threadId);
            const source: Pick<OrchestrationV2ThreadProjection, "thread" | "turnItems"> | null =
              yield* loadTargetThread(scope, threadId, itemId).pipe(
                Effect.catchIf(
                  (error) => error.code === "thread_not_found",
                  () => Effect.succeed(null),
                ),
              );
            if (source === null) break;
            const item: OrchestrationV2TurnItem | undefined = source.turnItems[0];
            if (item?.id === itemId) {
              const row = {
                sourceThreadId: threadId,
                sourceItemId: itemId,
                position: item.ordinal,
                item,
              };
              timeline = { ...visible, items: [{ ...row, visibility: "inherited" }] };
              break;
            }
            current = source.thread;
          }
        }
      }
      const messageIdsByThread = new Map<ThreadId, Array<MessageId>>();
      for (const row of timeline.items) {
        if (row.item.type !== "user_message" && row.item.type !== "assistant_message") continue;
        const ids = messageIdsByThread.get(row.sourceThreadId) ?? [];
        ids.push(row.item.messageId);
        messageIdsByThread.set(row.sourceThreadId, ids);
      }
      const sourceMessages = yield* Effect.forEach(
        [...messageIdsByThread],
        ([threadId, messageIds]) =>
          threadManagement.getThreadRecords(threadId, ["messages"], { messageIds }).pipe(
            Effect.map((records) => [threadId, records.messages] as const),
            Effect.mapError(threadManagementFailure),
          ),
        { concurrency: 1 },
      );
      const messagesByThreadId = new Map(sourceMessages);
      const firstPage =
        input.afterPosition === undefined &&
        input.itemId === undefined &&
        (input.beforePosition === undefined || input.beforePosition >= timeline.totalItems);
      const thread = threadDetail(
        scope,
        target,
        runCount,
        timeline.totalItems,
        shell,
        yield* Clock.currentTimeMillis,
        firstPage,
        target.thread.accountChoice
          ? {
              name: (yield* threadAccounts.describeChoice(target.thread.accountChoice)).name,
              ...((yield* threadAccountRouting.pinFailed(target.thread.id))
                ? { pinned: false as const }
                : {}),
            }
          : undefined,
        {
          ownerTitles: yield* reportToOwnerTitles([shell]),
          ...(yield* reportToInactiveReason(shell)),
          reporting: yield* threadManagement
            .getReportingThreads(target.thread.id)
            .pipe(Effect.orElseSucceed(() => [])),
          promptHelpers: yield* threadManagement
            .getPromptHelpers(target.thread.id)
            .pipe(Effect.orElseSucceed(() => [])),
        },
      );
      const effectiveRunLimit = input.runLimit ?? (firstPage ? DEFAULT_THREAD_RUN_LIMIT : 0);
      const recentRuns =
        effectiveRunLimit === 0
          ? []
          : target.runs
              .toSorted((left, right) => right.ordinal - left.ordinal)
              .slice(0, effectiveRunLimit)
              .map((run) => threadRun(target, run));
      const pageFor = (read: OrchestratorMcpThreadReadResult) =>
        threadReadPageFor(
          scope,
          input,
          contextNote == null
            ? read
            : { ...read, contextNote: { label: "Thread note", ...contextNote } },
        );
      const { items, start } = timelineItemsWithinBudget(
        {
          thread,
          recentRuns,
          nextPosition: null,
          hasMore: timeline.hasMore,
          ...(timeline.hasEarlier ? { earlierPosition: 0 } : {}),
          note: THREAD_READ_TRUNCATED_NOTE,
        },
        timeline.items.map((row) => ({
          row,
          maxChars,
          messagesByThreadId,
          pastedTextSources:
            exactActivity && row.item.type === "user_message"
              ? ContextHandoffService.pastedTextSources(row.item, attachmentsDir)
              : "",
          ...(input.itemId === undefined ? {} : { textOffset: input.textOffset ?? 0 }),
        })),
        newestFirst,
        pageFor,
      );
      const page = timeline.items.slice(start, start + items.length);
      const returnedRunIds = new Set(
        page.filter((row) => row.sourceThreadId === target.thread.id).map((row) => row.item.runId),
      );
      if (
        parent !== undefined &&
        target.thread.reportTo?.environmentId === undefined &&
        target.thread.reportTo?.threadId === parent.thread.id &&
        (input.textOffset ?? 0) === 0
      ) {
        const returnedCompleted = target.runs.filter(
          (run) => run.status === "completed" && returnedRunIds.has(run.id),
        );
        if (returnedCompleted.length > 0) {
          const runIds = returnedCompleted.map((run) => run.id);
          const resultRecords = yield* threadManagement
            .getThreadRecords(target.thread.id, ["messages", "turnItems"], {
              messageRoles: ["assistant"],
              messageRunIds: runIds,
              turnItemRunIds: runIds,
              turnItemTypes: SUBAGENT_RESULT_TURN_ITEM_TYPES,
            })
            .pipe(Effect.mapError(threadManagementFailure));
          const acknowledged = new Set(
            returnedCompleted
              .filter((run) =>
                pageIncludesRunResult(
                  items,
                  target.thread.id,
                  subagentResultForRun({ ...target, ...resultRecords }, run),
                ),
              )
              .map((run) => finishedReportToNoticeMessageId(target.thread.id, run.id)),
          );
          if (acknowledged.size > 0) yield* dropReadReportToNotices(parent.thread.id, acknowledged);
        }
      }
      let taskTarget = target;
      if (
        parent !== undefined &&
        target.thread.lineage.parentThreadId === parent.thread.id &&
        target.runs.some((run) => run.delegatedTaskId !== undefined)
      ) {
        const { messages } = yield* threadManagement
          .getThreadRecords(target.thread.id, ["messages"], {
            messageRoles: ["user"],
            delegatedTaskMessagesOnly: true,
          })
          .pipe(Effect.mapError(threadManagementFailure));
        taskTarget = { ...target, runs: attributedRuns({ runs: target.runs, messages }) };
      }
      const taskRunIds = shownTaskRunIds(taskTarget.runs, returnedRunIds);
      const tasks =
        parent === undefined
          ? []
          : directAppOwnedChildTasks(
              {
                thread: parent.thread,
                subagents: yield* loadTasks(
                  parent.thread.id,
                  directChildTaskIds(taskTarget, taskRunIds),
                ),
              },
              taskTarget,
              taskRunIds,
            );
      // A read past the end of an item's text shows the agent nothing to acknowledge.
      const readPastEnd = (input.textOffset ?? 0) > 0 && items.every((item) => !item.text);
      if (parent !== undefined && scope.thread !== undefined && tasks.length > 0 && !readPastEnd) {
        for (const task of tasks) {
          const transfer = taskResultTransfer(parent.thread.id, taskTarget, task);
          const resultRunId = taskResultSourceRun(taskTarget, task, transfer)?.id;
          const resultRunIds = resultRunId === undefined ? [] : [resultRunId];
          const resultRecords = yield* threadManagement
            .getThreadRecords(target.thread.id, ["messages", "turnItems"], {
              messageRoles: ["assistant"],
              messageRunIds: resultRunIds,
              turnItemRunIds: resultRunIds,
              turnItemTypes: SUBAGENT_RESULT_TURN_ITEM_TYPES,
            })
            .pipe(Effect.mapError(threadManagementFailure));
          if (
            pageIncludesTerminalTaskResult({
              parentThreadId: parent.thread.id,
              items,
              task,
              target: { ...taskTarget, ...resultRecords },
            })
          ) {
            yield* readTask(
              scope as McpThreadInvocationScope,
              task.id,
              false,
              true,
              "thread-read-acknowledge",
            );
          }
        }
      }
      const earlierPosition =
        timeline.hasEarlier || start > 0 ? (items[0]?.position ?? null) : null;
      if (!readPastEnd) observe?.(view === "messages" ? "agentMessages" : "agentActivity", page);
      return pageFor({
        thread,
        recentRuns,
        items,
        nextPosition: visible.items.length > 0 ? (items.at(-1)?.position ?? null) : null,
        hasMore: timeline.hasMore || (!newestFirst && items.length < timeline.items.length),
        ...(earlierPosition === null ? {} : { earlierPosition }),
        ...(items.some((item) => item.textTruncated) ? { note: THREAD_READ_TRUNCATED_NOTE } : {}),
      });
    }),
    sendToThread: Effect.fn("OrchestratorMcpService.sendToThread")(function* (scope, input) {
      const { parent, limits, target } = yield* loadScopedThread(scope, input.threadId, ["runs"]);
      yield* assertLiveCallerForOtherThread(scope, parent, target);
      yield* assertTargetWithinLimits(
        isSubagentParentMessage(parent?.thread, input.threadId, input)
          ? { ...limits, runtimeMode: target.thread.runtimeMode }
          : limits,
        target.thread,
        scope.client,
      );
      yield* assertSendableThread(target.thread, parent?.thread.id);

      const problem = sendOptionProblem(input);
      if (problem) return yield* failure("invalid_request", problem);
      const mode = input.mode ?? "auto";
      const key = yield* requestKey(input.clientRequestId);
      const operation = threadSendOperation(input.alias);
      const commandId = stableCommandId({ scope, requestKey: key, operation });
      const messageId = stableOperationMessageId({
        scope,
        requestKey: key,
        operation,
      });
      const result = yield* threadManagement
        .sendToThread({
          projectId: target.thread.projectId,
          commandId,
          threadId: input.threadId,
          ...(parent === undefined ? {} : { senderThreadId: parent.thread.id }),
          // A linked environment's agent has no thread here; the link names it.
          ...(parent === undefined && scope.client?.senderThread !== undefined
            ? { linkedSender: scope.client.senderThread }
            : {}),
          messageId,
          text: input.message,
          attachments: [],
          ...(input.contextPolicy === undefined ? {} : { contextPolicy: input.contextPolicy }),
          mode,
          ...(input.priority === "fyi" ? { inboxOnly: true } : {}),
          ...(input.priority === "fyi" && input.deliverWithinMinutes !== undefined
            ? {
                inboxFlushAt: DateTime.add(yield* DateTime.now, {
                  milliseconds: Math.round(input.deliverWithinMinutes * 60_000),
                }),
              }
            : {}),
          ...(input.freshContext ? { freshContext: true } : {}),
          ...(input.outputSchema === undefined ? {} : { outputSchema: input.outputSchema }),
          createdBy: "agent",
          creationSource: "mcp",
        })
        .pipe(
          Effect.provideService(CurrentAgentWork, input.work),
          Effect.mapError((error) =>
            isThreadManagementError(error)
              ? threadManagementFailure(error)
              : error._tag === "OrchestratorSteerBlockedByQuestionError" ||
                  error._tag === "OrchestratorSubagentThreadReadOnlyError"
                ? failure("thread_not_sendable", error.message)
                : failure(
                    "orchestration_error",
                    `Unable to send to thread ${input.threadId}: ${userFacingDispatchErrorMessage(error) ?? errorMessage(error)}`,
                  ),
          ),
        );
      // The key alone names the send, so a replay under it would drop a different message unseen.
      // Compare with what the first send stored, not the message a user may since have edited;
      // with its events pruned, the replay stands.
      const sent = result.dispatch.storedEvents.find(
        ({ event }) => event.type === "message.updated" && event.payload.id === messageId,
      )?.event;
      if (
        result.dispatch.replayed === true &&
        sent?.type === "message.updated" &&
        sent.payload.text !== input.message
      ) {
        return yield* failure(
          "invalid_request",
          `clientRequestId ${input.clientRequestId} was already used for a different message, so this message was not sent. Use a new clientRequestId.`,
        );
      }
      if (input.alias !== undefined) {
        yield* Effect.logInfo("Thread alias dispatched", {
          alias: input.alias,
          threadId: input.threadId,
          commandId,
        });
      }
      const inboxOnly = input.priority === "fyi";
      const activeShell =
        !inboxOnly && (result.delivery === "queued" || result.delivery === "steered")
          ? yield* threadManagement
              .getThreadShell(input.threadId)
              .pipe(
                Effect.catch((cause) =>
                  Effect.logWarning("Could not read the receiving thread's hold", { cause }).pipe(
                    Effect.as(null),
                  ),
                ),
              )
          : null;
      const observed =
        result.delivery === "started" || result.delivery === "restarted"
          ? yield* observeRunReceipt(threadManagement, {
              threadId: input.threadId,
              runId: result.run.id,
            })
          : undefined;
      const observedStart =
        observed?.startOutcome ??
        (!inboxOnly && result.delivery === "queued"
          ? yield* queuedReceiptOutcome(threadManagement, result.run)
          : undefined);
      const destination = scope.client?.linked === true ? scope.environmentId : undefined;
      const startOutcome = startupOutcomeInEnvironment(observedStart, destination);
      const liveHold =
        activeShell?.activeRunId == null || activeShell.keepWarmHold == null
          ? null
          : yield* (yield* ClaudeKeepWarm).find(input.threadId);
      const activeHold =
        liveHold !== null &&
        liveHold.turn.runId === activeShell?.activeRunId &&
        !liveHold.turn.hold.released &&
        routerHoldFollowsTurn(liveHold.turn.hold, liveHold.turn.startedAt)
          ? routerHoldOutcome(input.threadId, liveHold.turn.hold)
          : undefined;
      return {
        ...(startOutcome === undefined ? {} : { startOutcome }),
        ...(activeHold?.hold === undefined || activeShell?.activeRunId == null
          ? {}
          : {
              activeHold: { ...activeHold.hold, runId: activeShell.activeRunId },
              ...(activeHold.next === undefined
                ? {}
                : { next: holdActionInEnvironment(activeHold.next, destination) }),
            }),
        ...(input.alias === undefined ? {} : { alias: input.alias }),
        threadId: input.threadId,
        link: threadLinkFor(scope, input.threadId, target.thread.title),
        messageId,
        runId: result.run.id,
        ...(destination === undefined || result.runCreatedSequence === undefined
          ? {}
          : {
              runCreatedSequence: result.runCreatedSequence,
              runRequestedAt: DateTime.formatIso(result.run.requestedAt),
            }),
        ...(result.run.delegatedTaskId === undefined ? {} : { taskId: result.run.delegatedTaskId }),
        status: runReceiptStatus(observed?.status ?? result.run.status, startOutcome),
        delivery: result.delivery,
        ...(!inboxOnly && result.run.queueHeld === true ? { queueHeld: true } : {}),
        ...(result.delivery === "queued"
          ? {
              deliveryNote: inboxOnly
                ? "Saved to the thread inbox for the next turn's prompt."
                : result.run.queueHeld === true
                  ? 'Held: the thread\'s queue is on hold (stopped by the user, or paused after a provider failure or usage limit), and the message runs once it resumes. Resending adds a second copy. Only a new message sent with mode: "restart" starts ahead of the held queue.'
                  : result.run.nowDelivery === true
                    ? "Waiting to steer or start a turn ahead of Queue messages. This receipt does not confirm reading."
                    : result.message.atToolBoundary === true
                      ? "Pending delivery. Messages are delivered when the agent can safely receive them. For Claude, this update may arrive during the current turn at a tool boundary; otherwise it waits for a later turn. This receipt does not confirm the agent has read the message."
                      : "Queued for a later turn. This receipt does not confirm the agent has read the message.",
            }
          : {}),
        ...(result.read === undefined ? {} : { read: result.read }),
      } satisfies OrchestratorMcpThreadSendResult;
    }),
    waitForThread: Effect.fn("OrchestratorMcpService.waitForThread")(function* (scope, input) {
      const { parent, target } = yield* loadScopedThread(scope, input.threadId, []);
      // Older linked peers send 50 s wait slices and treat invalid_request as terminal.
      const timeoutMs =
        scope.client?.linked === true
          ? Math.min(MAX_WAIT_TIMEOUT_MS, Math.max(1, input.timeoutMs ?? DEFAULT_WAIT_TIMEOUT_MS))
          : yield* validateThreadWaitTimeoutMs(input.timeoutMs);
      const result = yield* threadManagement
        .waitForThread({
          projectId: target.thread.projectId,
          threadId: input.threadId,
          ...(input.runId === undefined ? {} : { runId: input.runId }),
          ...(scope.questionCursor !== undefined ? { questionCursor: scope.questionCursor } : {}),
          timeoutMs,
          ...(input.untilDelegatedWorkSettled === true ? { untilDelegatedWorkSettled: true } : {}),
          ...(input.untilOutput === true ? { untilOutput: true } : {}),
        })
        .pipe(Effect.mapError(threadManagementFailure));
      const status = result.run === null ? "idle" : runOutcome(result.run);
      // A task's first run carries no task id; the child's untagged runs continue that task
      // until it has a result.
      const taskId =
        result.run?.delegatedTaskId ??
        (target.thread.forkedFrom?.type === "node" ? target.thread.forkedFrom.nodeId : undefined);
      const ownedTask =
        result.timedOut && status !== "waiting" && parent !== undefined && taskId !== undefined
          ? (yield* loadTasks(parent.thread.id, [taskId])).find(
              (task) =>
                task.id === taskId &&
                task.origin === "app_owned" &&
                task.threadId === parent.thread.id &&
                task.childThreadId === input.threadId &&
                task.completionDelivery?.state !== "disposed" &&
                (result.run?.delegatedTaskId !== undefined || task.result === null),
            )
          : undefined;
      // A child waiting on a question or approval needs an answer, not a wake.
      const childRequests = ownedTask
        ? (yield* threadManagement
            .getThreadRecords(input.threadId, ["runtimeRequests"], {
              runtimeRequestStatuses: ["pending"],
            })
            .pipe(Effect.mapError(threadManagementFailure))).runtimeRequests
        : [];
      let wakesCaller =
        ownedTask !== undefined &&
        !childRequests.some(
          (request) => request.status === "pending" && request.responseCapability.type === "live",
        );
      // A question answered by message blocks the task only once a restart cancelled the run that
      // asked it, which can be a later run than the one this wait names.
      if (
        wakesCaller &&
        ownedTask !== undefined &&
        childRequests.some(
          (request) => request.status === "pending" && request.kind === "user_input",
        )
      ) {
        const child = yield* threadManagement
          .getThreadRecords(
            input.threadId,
            ["runs", "messages", "contextTransfers", "subagents", "providerThreads"],
            { messageRoles: ["user"], omitSettledSubagents: true },
          )
          .pipe(Effect.mapError(threadManagementFailure));
        const { taskResultRun } = delegatedTaskWork(
          { ...child, runs: attributedRuns(child) },
          ownedTask,
        );
        wakesCaller =
          taskResultRun === undefined ||
          !(yield* threadManagement
            .recoveredQuestionPending(input.threadId, taskResultRun, childRequests)
            .pipe(Effect.mapError(threadManagementFailure)));
      }
      return {
        threadId: input.threadId,
        runId: result.run?.id ?? null,
        status,
        ...(result.pendingQuestionRequestIds === undefined
          ? {}
          : { pendingQuestionRequestIds: result.pendingQuestionRequestIds }),
        timedOut: result.timedOut,
        ...(result.run?.queueHeld === true ? { queueHeld: true } : {}),
        ...(wakesCaller ? { next: ORCHESTRATOR_MCP_RUNNING_TASK_NEXT } : {}),
        ...(result.resultRun === undefined
          ? {}
          : {
              resultRun: { runId: result.resultRun.id, status: runOutcome(result.resultRun) },
            }),
        // What a follower of a remote task reads to know the thread may report again.
        ...(input.untilDelegatedWorkSettled === true && !result.timedOut
          ? backgroundWorkField(
              (yield* threadManagement
                .getThreadShell(input.threadId)
                .pipe(Effect.mapError(threadManagementFailure)))?.pendingBackgroundTasks ?? [],
            )
          : {}),
        // Fork: and the FYIs it settled without reading, for the remote task's completion.
        ...(input.untilDelegatedWorkSettled === true && !result.timedOut
          ? unreadFyiCountField(
              (yield* threadManagement
                .getThreadRecords(input.threadId, ["runs"], { inboxRuns: "pending" })
                .pipe(Effect.mapError(threadManagementFailure))).runs,
            )
          : {}),
        ...(result.run?.output === undefined ? {} : { output: result.run.output.value }),
      } satisfies OrchestratorMcpThreadWaitResult;
    }),
    interruptThread: Effect.fn("OrchestratorMcpService.interruptThread")(function* (scope, input) {
      const { exactRun } = input;
      if (exactRun && (input.stop || input.runId === undefined || !input.clientRequestId))
        return yield* unboundRun();
      const { parent, limits, target } = yield* loadScopedThread(scope, input.threadId, ["runs"]);
      yield* assertLiveCallerForOtherThread(scope, parent, target);
      yield* assertTargetWithinLimits(limits, target.thread, scope.client);
      const key = yield* requestKey(input.clientRequestId);
      const stoppedBy = callerThread(scope);
      // A peer from before `stop` drops it when decoding, so it interrupts
      // the run instead, as this call did then.
      if (input.stop === true) {
        const commandId = stableCommandId({ scope, requestKey: key, operation: "thread-stop" });
        const reason = agentStopReason(input.reason);
        // The cause goes to the log; the caller learns only that the stop failed.
        const stopFailed = (error: unknown) =>
          Effect.logWarning("orchestrator-mcp.thread-stop-failed", {
            threadId: input.threadId,
            error,
          }).pipe(
            Effect.andThen(
              Effect.fail(
                failure("orchestration_error", `Unable to stop thread ${input.threadId}.`),
              ),
            ),
          );
        const refused = yield* Ref.make<DispatchModeRefusal | undefined>(undefined);
        const stopped = yield* Effect.gen(function* () {
          const stopped = yield* threadManagement.dispatch({
            type: "thread.stop",
            commandId,
            threadId: input.threadId,
            // Descendants are stopped below, under the same mode limit, not by the orchestrator.
            stopDelegatedTasks: false,
            reason,
            ...(stoppedBy === undefined ? {} : { stoppedBy }),
          });
          // A retry with the same clientRequestId repeats only the stops that failed.
          yield* threadManagement.stopDelegatedTasks({
            threadId: input.threadId,
            commandId,
            reason,
            stoppedBy,
          });
          return stopped;
        }).pipe(
          Effect.provideService(DispatchModeLimit, { ...limits, refused }),
          Effect.catch((error) =>
            Effect.flatMap(Ref.get(refused), (refusal) =>
              refusal === undefined
                ? stopFailed(error)
                : Effect.fail(
                    failure(
                      refusal.mode === "runtime"
                        ? "runtime_mode_escalation_denied"
                        : "interaction_mode_escalation_denied",
                      `Thread ${refusal.threadId} now runs in ${refusal.runtimeMode}/${refusal.interactionMode} mode, above this caller's.`,
                    ),
                  ),
            ),
          ),
        );
        // The run this stop interrupted, from its own events, so a retry
        // reports the same run even if another has started since. Stop also
        // holds queued runs and marks runs it could not interrupt, with no
        // provider turn; neither is the run it interrupted.
        const interrupted = stopped.storedEvents.find(
          ({ event }) =>
            (event.type === "run.updated" && event.payload.status === "interrupted") ||
            (event.type === "turn-item.updated" &&
              event.payload.type === "run_interrupt_request" &&
              event.payload.providerTurnId !== null),
        )?.event.runId;
        return {
          threadId: input.threadId,
          runId: interrupted ?? null,
          status: interrupted === undefined ? "no_active_run" : "interrupt_requested",
        } satisfies OrchestratorMcpThreadInterruptResult;
      }
      const interrupt = (followRestart: boolean) =>
        threadManagement.interruptThread({
          projectId: target.thread.projectId,
          commandId: stableCommandId({
            scope: exactRun ? { ...scope, requestNamespace: "task-run-cancel" } : scope,
            requestKey: key,
            operation: exactRun
              ? canonicalJsonDigest(["task-run-interrupt", input.threadId, input.runId])
              : followRestart
                ? "thread-interrupt-restarted"
                : "thread-interrupt",
          }),
          threadId: input.threadId,
          ...(exactRun ? { exactRun } : {}),
          ...(input.runId === undefined ? {} : { runId: input.runId }),
          followRestart,
          reason: agentStopReason(input.reason),
          ...(stoppedBy === undefined ? {} : { stoppedBy }),
        });
      const result = yield* interrupt(false).pipe(
        // A run that a restart cut off is stopped where it continues, as its wait follows it.
        Effect.filterOrElse(
          (stopped) => exactRun || input.runId === undefined || stopped.type !== "already_terminal",
          () => interrupt(true),
        ),
        Effect.provideService(DispatchModeLimit, limits),
        Effect.mapError((error) =>
          isThreadManagementError(error)
            ? threadManagementFailure(error)
            : failure(
                "orchestration_error",
                `Unable to interrupt thread ${input.threadId}: ${userFacingDispatchErrorMessage(error) ?? errorMessage(error)}`,
              ),
        ),
      );
      if (result.type === "no_active_run") {
        return {
          threadId: input.threadId,
          runId: null,
          status: "no_active_run",
        } satisfies OrchestratorMcpThreadInterruptResult;
      }
      return {
        threadId: input.threadId,
        runId: result.run.id,
        status: result.type === "already_terminal" ? result.run.status : "interrupt_requested",
      } satisfies OrchestratorMcpThreadInterruptResult;
    }),
    forceStopThread: Effect.fn("OrchestratorMcpService.forceStopThread")(function* (scope, input) {
      if (scope.thread !== undefined) {
        return yield* failure("capability_denied", "Force stop requires an external MCP client.");
      }
      const { limits, target } = yield* loadScopedThread(scope, input.threadId, []);
      yield* assertTargetWithinLimits(limits, target.thread, scope.client);
      const refused = yield* Ref.make<DispatchModeRefusal | undefined>(undefined);
      return yield* threadManagement
        .forceStopThread({ threadId: input.threadId, runId: input.runId })
        .pipe(
          Effect.provideService(DispatchModeLimit, { ...limits, refused }),
          Effect.catch((error) =>
            Effect.gen(function* () {
              const refusal = yield* Ref.get(refused);
              if (refusal !== undefined) {
                yield* assertTargetWithinLimits(
                  limits,
                  { ...refusal, id: refusal.threadId },
                  scope.client,
                );
              }
              return yield* failure(
                error.reason === "superseded" ? "thread_not_interruptible" : "orchestration_error",
                error.message,
              );
            }),
          ),
        );
    }),
  });
  return {
    ...service,
    scheduleTask: FamilyAliases.serializeScheduleTask(service.scheduleTask, keyedSchedules),
  };
});

export const layer: Layer.Layer<
  OrchestratorMcpService,
  never,
  | ServerConfig.ServerConfig
  | SecureRandom.SecureRandom
  | Digest.Digest
  | ThreadManagementService.ThreadManagementService
  | ThreadLaunchService.ThreadLaunchService
  | GitVcsDriver.GitVcsDriver
  | ProviderRegistry.ProviderRegistry
  | ProviderAdapterRegistry.ProviderAdapterRegistryV2
  | ScheduledTaskService.ScheduledTaskService
  | ProjectService.ProjectService
  | SecretRequests.SecretRequests
  | ServerSettings.ServerSettingsService
  | RemoteDelegation.RemoteDelegation
> = Layer.effect(OrchestratorMcpService, make);
