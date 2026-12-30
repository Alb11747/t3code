import {
  ScheduledTaskId,
  TrimmedNonEmptyString,
  RuntimeRequestId,
  IsoDateTime,
  ThreadId,
  RunId,
  NonNegativeInt,
  PositiveInt,
  ProjectId,
  EnvironmentId,
  MessageId,
} from "@t3tools/contracts/baseSchemas";
import { ModelSelection, McpModelSelection } from "@t3tools/contracts/modelSelection";
import {
  OrchestrationV2ThreadForkSourcePoint,
  OrchestrationV2ContextTransfer,
  OrchestrationV2DispatchCommandResult,
  ThreadGroup,
  CodexFunding,
  CodexQuotaWait,
} from "@t3tools/contracts/orchestrationV2";
import {
  OrchestratorMcpEnvironmentTarget,
  OrchestratorMcpFailure,
  clampedPositiveInt,
  COMPACTION_LIMITS_DESCRIPTION,
  OrchestratorMcpBooleanOrOnce,
  OrchestratorMcpCompactAfterIdle,
  OrchestratorMcpConfigurePriority,
  OrchestratorMcpFoldChildren,
  OrchestratorMcpLead,
  OrchestratorMcpReportOn,
  OrchestratorMcpReportOnChoice,
  OrchestratorMcpReportToUpdate,
  OrchestratorMcpAutoSettle,
  OrchestratorMcpAutoSettleChoice,
  OrchestratorMcpResetWindow,
  OrchestratorMcpQueueStartResult,
} from "@t3tools/contracts/orchestratorMcp";
import {
  RuntimeMode,
  ProviderInteractionMode,
  ProviderUserInputAnswers,
} from "@t3tools/contracts/providerPolicy";
import {
  MessageDeliveryReceipt,
  PendingDeliveryPage,
} from "@t3tools/contracts/pendingDelivery.fork";
import { ScheduledTask } from "@t3tools/contracts/scheduledTask";
import { ScheduledTaskScriptCheck } from "@t3tools/contracts/scheduledTaskScript.fork";
import {
  OrchestrationSearchThreadsInput,
  OrchestrationThreadSearchMatch,
} from "@t3tools/contracts/threadSearch";
import {
  SubscribeToFields,
  ThreadSubscriptionReadFields,
} from "@t3tools/contracts/threadSubscriptions.fork";
import { AccountName, ThreadAccountError } from "@t3tools/contracts/threadAccount.fork";
import {
  McpNeedsAttention,
  ThreadNeedsAttention,
} from "@t3tools/contracts/threadNeedsAttention.fork";
import {
  CompactionLimitsPatch,
  ResolvedCompactionLimits,
} from "@t3tools/contracts/compactionLimits.fork";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Schema from "effect/Schema";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as ThreadSearch from "../../../orchestration-v2/ThreadSearch.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import { PeerForwarding } from "../../../peer/PeerForwarding.ts";
import {
  PeerReportersTool,
  PeerReportToTool,
  PeerSubscriptionTool,
} from "../../../peer/reportToProtocol.fork.ts";
import * as ScheduledTaskService from "../../../scheduledTasks/ScheduledTaskService.ts";
import { ServerSettingsService } from "../../../serverSettings.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ThreadAccountService from "../../../usage/ThreadAccountService.fork.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import { queueOriginFields } from "./queueOrigin.fork.ts";

const ThreadOrganizeTool = Tool.make("t3_thread_organize", {
  description:
    "Pin, snooze, settle, archive, or mark a thread unread. Omit `threadId` for this thread, `snoozedUntil` to never wake. `snooze_until_reset` wakes it when its next account has quota again, or when `resetWindow` resets. This thread settles or archives at turn end; a failed turn or queued message cancels it. To keep a thread open until the user acts, set `needsAttention` with `t3_thread_configure` instead.",
  parameters: Schema.Struct({
    environmentId: OrchestratorMcpEnvironmentTarget,
    threadId: Schema.optional(ThreadId),
    action: Schema.Literals([
      "pin",
      "unpin",
      "snooze",
      "snooze_until_reset",
      "unsnooze",
      "settle",
      "unsettle",
      "archive",
      "unarchive",
      "mark_unread",
    ]),
    snoozedUntil: Schema.optional(IsoDateTime),
    resetWindow: OrchestratorMcpResetWindow,
  }),
  success: Schema.Union([
    Schema.Struct({ ...OrchestrationV2DispatchCommandResult.fields, snoozedUntil: IsoDateTime }),
    OrchestrationV2DispatchCommandResult,
    Schema.Struct({ settlesWhenTurnEnds: Schema.Literal(true) }),
    Schema.Struct({ archivesWhenTurnEnds: Schema.Literal(true) }),
  ]),
  failure: Schema.Union([OrchestratorMcpFailure, ThreadAccountError]),
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    SecureRandom.SecureRandom,
    ThreadAccountService.ThreadAccounts,
  ],
})
  .annotate(Tool.Title, "Organize a thread")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true);

const commandTool = {
  success: OrchestrationV2DispatchCommandResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    SecureRandom.SecureRandom,
  ],
};
// Its own tool, so a machine with Labs → Thread groups off advertises nothing about groups.
const ThreadGroupTool = Tool.make("t3_thread_group", {
  ...commandTool,
  description:
    'Put a thread in a group, or take it out. Omit `threadId` for this thread. `group` needs `group` {id, name, icon?}: threads that share an id form one group across projects and machines. Reuse a group by passing its id, name and icon exactly as `t3_thread_list` shows them, or use a new UUID and a short topic name. For a new group, set `icon` {kind: "lucide", name, color}: the Lucide name that best fits the work (any name on lucide.dev, such as credit-card, flask-conical or rocket) and a color other groups do not use. Changing a group\'s name or icon updates one thread: apply it to every member. To organize loose threads, list with `allProjects` and group only threads that have no group. A thread in another group needs `ungroup` first.',
  parameters: Schema.Struct({
    environmentId: OrchestratorMcpEnvironmentTarget,
    threadId: Schema.optional(ThreadId),
    action: Schema.Literals(["group", "ungroup"]),
    group: Schema.optional(ThreadGroup),
  }),
})
  .annotate(Tool.Title, "Group a thread")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWhileThreadGroupsOff);

const queueEntry = Schema.Struct({
  queuedRunId: RunId,
  text: Schema.String,
  truncated: Schema.Boolean,
  deliveryUncertain: Schema.optional(Schema.Literal(true)),
  ...queueOriginFields,
  waitReason: Schema.optional(Schema.String),
});
const QUEUE_READ_ACTIONS = ["list", "read", "pending", "receipt"] as const;
const QueueTool = Tool.make("t3_queue", {
  ...commandTool,
  description:
    "Manage a thread's queued messages. Omit `threadId` for this thread. receipt: look up messageId after reconnect. Never resend on unknown delivery. Run completion does not prove acknowledgement. pending: queue and inbox IDs, age and state without reading message text. Pass nextCursor back unchanged. list: send order, paged by `cursor` and `limit`. read: up to 16,000 chars of one. edit: replace its `text`; attachments stay. cancel. reorder: before `beforeRunId`, or to the end with null. promote_to_steer: steer active `targetRunId`. start: send it now while the thread is idle; `status` says whether it left the queue. Writes fail once the message leaves the queue. Claude uses its native queue by default. At tool boundary waits for the next tool batch or turn. Other providers with interrupting steering defer text-only steers and keep messages with attachments queued.",
  parameters: Schema.Struct({
    action: Schema.Literals([
      ...QUEUE_READ_ACTIONS,
      "edit",
      "cancel",
      "reorder",
      "promote_to_steer",
      "start",
    ]),
    environmentId: OrchestratorMcpEnvironmentTarget,
    threadId: Schema.optional(ThreadId),
    messageId: Schema.optional(MessageId),
    queuedRunId: Schema.optional(RunId),
    text: Schema.optional(Schema.String.check(Schema.isMaxLength(100000))),
    beforeRunId: Schema.optional(Schema.NullOr(RunId)).annotateKey({ advertiseNull: true }),
    targetRunId: Schema.optional(RunId),
    cursor: Schema.optional(NonNegativeInt),
    limit: Schema.optional(clampedPositiveInt(100)),
  }),
  success: Schema.Union([
    MessageDeliveryReceipt,
    PendingDeliveryPage,
    Schema.Struct({ items: Schema.Array(queueEntry), nextCursor: Schema.NullOr(NonNegativeInt) }),
    queueEntry,
    OrchestratorMcpQueueStartResult,
    OrchestrationV2DispatchCommandResult,
  ]),
}).annotate(Tool.Destructive, true);

const question = Schema.Struct({
  id: Schema.String,
  header: Schema.String,
  question: Schema.String,
  options: Schema.Array(
    Schema.Struct({
      label: Schema.String,
      description: Schema.String,
      value: Schema.optional(Schema.String),
      preview: Schema.optional(Schema.String),
    }),
  ),
  multiSelect: Schema.optional(Schema.Boolean),
  minSelections: Schema.optional(PositiveInt),
  allowCustomAnswer: Schema.optional(Schema.Boolean),
  initialAnswer: Schema.optional(Schema.String),
  required: Schema.optional(Schema.Boolean),
});
const PendingRequestTool = Tool.make("t3_pending_request", {
  ...commandTool,
  description:
    "Pending user questions in a thread. Omit `threadId` for this thread. list: their ids. read: one by `requestId`. respond: answer one with `answers`. Approvals are listed (`approvalRequestIds`), read and decided (`decision`) only by the thread's reportTo owner running in full access; otherwise only the user approves.",
  parameters: Schema.Struct({
    action: Schema.Literals(["list", "read", "respond"]),
    environmentId: OrchestratorMcpEnvironmentTarget,
    threadId: Schema.optional(ThreadId),
    requestId: Schema.optional(RuntimeRequestId),
    answers: Schema.optional(ProviderUserInputAnswers),
    decision: Schema.optional(Schema.Literals(["accept", "decline", "cancel"])),
  }),
  success: Schema.Union([
    Schema.Struct({
      requestIds: Schema.Array(RuntimeRequestId),
      approvalRequestIds: Schema.optional(Schema.Array(RuntimeRequestId)),
    }),
    Schema.Struct({ requestId: RuntimeRequestId, questions: Schema.Array(question) }),
    Schema.Struct({
      requestId: RuntimeRequestId,
      approval: Schema.Struct({
        kind: Schema.String,
        prompt: Schema.optional(Schema.String),
        reason: Schema.optional(Schema.String),
      }),
    }),
    OrchestrationV2DispatchCommandResult,
  ]),
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true);

const CompactBeforeCacheExpiresValue = OrchestratorMcpBooleanOrOnce;
const threadConfiguration = Schema.Struct({
  threadId: ThreadId,
  modelSelection: ModelSelection,
  pendingModelSelection: Schema.optional(ModelSelection),
  runtimeMode: RuntimeMode,
  interactionMode: ProviderInteractionMode,
  compactBeforeCacheExpires: CompactBeforeCacheExpiresValue,
  compactAfterIdle: OrchestratorMcpCompactAfterIdle,
  compactionLimits: Schema.optional(ResolvedCompactionLimits),
  planUsageOnly: Schema.optional(Schema.Boolean),
  codexFunding: Schema.optional(CodexFunding),
  codexQuotaWait: Schema.optional(CodexQuotaWait),
  priority: Schema.optional(Schema.Boolean),
  // Fork: the live Claude process still sends the other mark; it applies when the process restarts.
  priorityPending: Schema.optional(Schema.Boolean),
  // Fork: only an older linked environment answers with these names.
  coordinator: Schema.optional(Schema.Boolean),
  coordinatorPending: Schema.optional(Schema.Boolean),
  autoSettle: OrchestratorMcpAutoSettleChoice,
  needsAttention: Schema.optional(ThreadNeedsAttention),
  // Fork: the thread this one reports to, and when it hears of finished work.
  reportTo: Schema.optional(Schema.NullOr(ThreadId)),
  reportToEnvironmentId: Schema.optional(EnvironmentId),
  reportOn: Schema.optional(OrchestratorMcpReportOnChoice),
  ...ThreadSubscriptionReadFields,
  foldChildren: Schema.optional(Schema.Boolean),
  lead: Schema.optional(Schema.Boolean),
  // Fork: CLI Proxy quota-router accounts, present when the provider routes through one.
  account: Schema.optional(
    Schema.NullOr(Schema.Struct({ account: AccountName, waitWhenOut: Schema.Boolean })),
  ),
  // Fork: a move that applies when the thread's next compaction finishes.
  pendingAccount: Schema.optional(
    Schema.Struct({ account: AccountName, waitWhenOut: Schema.Boolean }),
  ),
  accounts: Schema.optional(
    Schema.Array(
      Schema.Struct({
        account: AccountName,
        next: Schema.optional(Schema.Boolean),
        owner: Schema.optional(Schema.Boolean),
        /** Served the thread's latest completed request within the last hour. */
        current: Schema.optional(Schema.Boolean),
      }),
    ),
  ),
});
const CompactBeforeCacheExpires = CompactBeforeCacheExpiresValue.annotate({
  description:
    'Claude: true compacts this thread before its cache expires while idle, for waits over an hour; false never; null follows settings. "once": compact if nobody replies before the cache expires after this turn; use it when ending a turn that waits on the user (question, review, decision) with a large context.',
});
const ThreadConfigureTool = Tool.make("t3_thread_configure", {
  ...commandTool,
  description:
    "Read a thread's provider, model, and modes, or set options such as `modelSelection`, `compactBeforeCacheExpires`, `compactionLimits`, `priority`, `autoSettle`, or `needsAttention`. Set `reportTo` to route notices to another thread (null stops). `environmentId` selects the thread being configured. For a linked reportTo owner, pass its thread link or its thread id and `reportToEnvironmentId`. Set `reportOn: \"never\"` for lineage and sidebar nesting with no notices. Set `subscribeTo` to every source thread whose finished turns this thread reviews (replaces the list, [] clears); they arrive as quiet reports, batched until the next turn or `subscriptionDeliverWithinMinutes` (null: only the next turn). Omit `threadId` for this thread. Your own provider switch waits for the turn to end. `modelSelection` stays active until `pendingModelSelection` applies. Pick the active selection to cancel. For Codex, set `codexFunding` and `codexQuotaWait` separately. Legacy `planUsageOnly:true` uses subscription quota and waits at exhaustion on Codex, or protects subscription quota on Claude. Permission modes stay. Behind a CLI Proxy hub, the read lists `accounts`; `account` (email or alias) sends the thread to one (null: automatic). `waitWhenOut: true` keeps it there, waiting while it is out; otherwise a Claude thread can move on after one request; a request already waiting follows a change at once, so don't interrupt it. A switch applies at once and rewrites the context cache once; to compact on the warm account first instead, use t3_thread_stall_action `compact` with `account`.",
  parameters: Schema.Struct({
    environmentId: OrchestratorMcpEnvironmentTarget,
    threadId: Schema.optional(ThreadId),
    modelSelection: Schema.optional(McpModelSelection),
    planUsageOnly: Schema.optional(Schema.Boolean),
    codexFunding: Schema.optional(
      CodexFunding.annotate({
        description:
          "Allow credits only if the task needs them and the owner permits it. Inherit uses the T3 default.",
      }),
    ),
    codexQuotaWait: Schema.optional(
      CodexQuotaWait.annotate({
        description:
          "Codex quota recovery. Until-reset waits and resumes automatically. Return-error raises the usage-limit error. Default waits when the reported reset is less than an hour away.",
      }),
    ),
    compactBeforeCacheExpires: Schema.optional(CompactBeforeCacheExpires),
    compactAfterIdle: OrchestratorMcpCompactAfterIdle,
    compactionLimits: Schema.optional(
      CompactionLimitsPatch.annotate({
        description: `${COMPACTION_LIMITS_DESCRIPTION} Omitted ones stay; null returns one to the environment's compactionRules setting. Applies from the next turn. A read shows each limit's effective value and source.`,
      }),
    ),
    priority: OrchestratorMcpConfigurePriority,
    autoSettle: OrchestratorMcpAutoSettle,
    needsAttention: McpNeedsAttention,
    reportTo: OrchestratorMcpReportToUpdate,
    reportToEnvironmentId: Schema.optional(EnvironmentId).annotate({
      description: "Linked environment of the reportTo owner. Pass with the owner thread id.",
    }),
    reportOn: OrchestratorMcpReportOn,
    ...SubscribeToFields,
    foldChildren: OrchestratorMcpFoldChildren,
    lead: OrchestratorMcpLead,
    account: Schema.optional(
      Schema.Union([
        TrimmedNonEmptyString,
        Schema.Null.annotate({
          description: "Clear the account choice and use automatic routing.",
        }),
      ]),
    ),
    waitWhenOut: Schema.optional(Schema.Boolean),
  }),
  success: Schema.Union([
    threadConfiguration,
    Schema.Struct({
      sequence: NonNegativeInt,
      modelSelection: Schema.optional(ModelSelection),
      pendingModelSelection: Schema.optional(ModelSelection),
      handoffRequest: Schema.optional(Schema.String),
      accountWarning: Schema.optional(Schema.String),
    }),
  ]),
  failure: Schema.Union([OrchestratorMcpFailure, ThreadAccountError]),
  dependencies: [
    ...commandTool.dependencies,
    PeerForwarding,
    ThreadAccountService.ThreadAccounts,
    ServerSettingsService,
    ProjectService.ProjectService,
    ProviderRegistry.ProviderRegistry,
  ],
}).annotate(Tool.Destructive, true);

const ThreadTransferTool = Tool.make("t3_thread_transfer", {
  ...commandTool,
  description:
    "Move context between threads. Omit `threadId` for this thread. fork: copy it from `sourcePoint` (default latest stable run) into a new thread with the same setup; no turn runs yet. merge_back: merge it from `sourcePoint` into a related `targetThreadId` in the same project. status: its context transfers.",
  parameters: Schema.Struct({
    action: Schema.Literals(["fork", "merge_back", "status"]),
    environmentId: OrchestratorMcpEnvironmentTarget,
    threadId: Schema.optional(ThreadId),
    sourcePoint: Schema.optional(OrchestrationV2ThreadForkSourcePoint),
    targetThreadId: Schema.optional(ThreadId),
    title: Schema.optional(TrimmedNonEmptyString),
  }),
  success: Schema.Union([
    Schema.Struct({ sequence: NonNegativeInt, targetThreadId: ThreadId }),
    Schema.Struct({
      transfers: Schema.Array(
        Schema.Struct({
          id: OrchestrationV2ContextTransfer.fields.id,
          sourceThreadId: OrchestrationV2ContextTransfer.fields.sourceThreadId,
          targetThreadId: OrchestrationV2ContextTransfer.fields.targetThreadId,
          status: OrchestrationV2ContextTransfer.fields.status,
        }),
      ),
    }),
  ]),
}).annotate(Tool.Destructive, true);

const ThreadSearchTool = Tool.make("t3_thread_search", {
  ...commandTool,
  description:
    "Search active non-subagent threads by title, branch, PR, project, then messages. `projectId`: one project, else yours, else all outside a thread. Not exhaustive.",
  parameters: Schema.Struct({
    environmentId: OrchestratorMcpEnvironmentTarget,
    ...OrchestrationSearchThreadsInput.fields,
    projectId: Schema.optional(ProjectId),
  }),
  success: Schema.Struct({
    currentThreadId: Schema.optional(Schema.NullOr(ThreadId)),
    matches: Schema.Array(
      Schema.Struct({
        threadId: OrchestrationThreadSearchMatch.fields.threadId,
        projectId: OrchestrationThreadSearchMatch.fields.projectId,
        title: Schema.String,
        link: Schema.optional(Schema.String),
        source: Schema.Literals(["title", "user", "assistant"]),
        snippet: Schema.optional(OrchestrationThreadSearchMatch.fields.snippet),
        messageCreatedAt: Schema.optional(OrchestrationThreadSearchMatch.fields.messageCreatedAt),
      }),
    ),
  }),
  dependencies: [...commandTool.dependencies, ThreadSearch.ThreadSearch],
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);

const ScheduledTaskRunTool = Tool.make("run_scheduled_task_now", {
  ...commandTool,
  description:
    "Run one scheduled task now. Needs a full-access or default caller. Returns its thread, or null if not started. Success means started, not finished.",
  parameters: Schema.Struct({
    environmentId: OrchestratorMcpEnvironmentTarget,
    taskId: ScheduledTaskId,
  }),
  success: Schema.Struct({
    taskId: ScheduledTaskId,
    threadId: ScheduledTask.fields.threadId,
    link: Schema.optional(Schema.String),
    scriptCheck: Schema.optionalKey(
      Schema.Struct({
        at: IsoDateTime,
        outcome: ScheduledTaskScriptCheck.fields.outcome,
        message: ScheduledTaskScriptCheck.fields.message,
      }),
    ),
    lastRunStatus: ScheduledTask.fields.lastRunStatus,
    lastRunQueued: ScheduledTask.fields.lastRunQueued,
    lastRunError: ScheduledTask.fields.lastRunError,
    runCount: NonNegativeInt,
    nextRunAt: ScheduledTask.fields.nextRunAt,
  }),
  dependencies: [...commandTool.dependencies, ScheduledTaskService.ScheduledTaskService],
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true);

const SubmitOutputTool = Tool.make("t3_submit_output", {
  ...commandTool,
  description:
    "Return this turn's result as data, when the message asked for one. `json`: JSON text matching the schema it gave. A rejection says what did not fit; fix it and call again.",
  // Stored on the run, which every client of the thread holds.
  parameters: Schema.Struct({ json: Schema.String.check(Schema.isMaxLength(200000)) }),
  success: Schema.Struct({ runId: RunId }),
})
  // It writes only the caller's own run, so a read-only or plan-mode agent can still answer.
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const ThreadToolkit = Toolkit.make(
  ScheduledTaskRunTool,
  ThreadSearchTool,
  ThreadConfigureTool,
  PeerReportToTool,
  PeerReportersTool,
  PeerSubscriptionTool,
  ThreadTransferTool,
  ThreadOrganizeTool,
  ThreadGroupTool,
  PendingRequestTool,
  QueueTool,
  SubmitOutputTool,
);
