import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SchemaTransformation from "effect/SchemaTransformation";
import * as Struct from "effect/Struct";

import { AuthMcpClientAccess } from "./auth.ts";
import { OrchestratorMcpAgentWork } from "./agentWork.fork.ts";
import {
  ContextTransferId,
  EnvironmentId,
  GitRefName,
  IsoDateTime,
  MessageId,
  NodeId,
  NonNegativeInt,
  PositiveInt,
  ProjectId,
  RunId,
  RuntimeRequestId,
  ScheduledTaskId,
  SecretRef,
  ThreadId,
  TrimmedNonEmptyString,
  TurnItemId,
  ThreadAlias,
} from "./baseSchemas.ts";
import {
  ScheduledTask,
  ScheduledTaskRunStatus,
  ScheduledTaskSchedule,
  ScheduledTaskUpsertSchedule,
} from "./scheduledTask.ts";
import { ScheduledTaskScriptCheck, ScheduledTaskScriptSource } from "./scheduledTaskScript.fork.ts";
import { ProviderInteractionMode, ProviderRequestKind, RuntimeMode } from "./providerPolicy.ts";
import { PullRequestState } from "./pullRequest.ts";
import {
  ThreadLinkedPullRequest,
  ThreadPullRequestKey,
  ThreadPullRequestLinkSource,
} from "./threadPullRequest.ts";
import { secretRequestPageUrl } from "./secretRequest.ts";
import { hasOnlyPairedSurrogates } from "./threadMetadataMcp.ts";
import { LastThreadTitleRegeneration, ThreadTitleRegeneration } from "./threadTitle.ts";
import { DEFAULT_THREAD_REPORT_ON } from "./threadReportTo.fork.ts";
import { AccountName, UsageWindowKey } from "./threadAccount.fork.ts";
import { ThreadContextNote } from "./threadContextNote.fork.ts";
import {
  CodexFunding,
  CodexQuotaWait,
  CodexUsagePolicy,
  ThreadGroup,
  OrchestrationV2Actor,
  OrchestrationV2CreationSource,
  OrchestrationV2DelegatedFrom,
  OrchestrationV2FileOperation,
  OrchestrationV2RunStatus,
  OrchestrationV2ThreadShell,
  OrchestrationV2TurnItemStatus,
  type OrchestrationV2ThreadHandoff,
  isProviderNativeSubagentThread,
  OrchestrationV2TaskBackgroundWork,
  CodexIdleCompactionOverride,
  CodexUsageHold,
  DelegateStartHold,
} from "./orchestrationV2.ts";
import {
  ProviderOptionSelection,
  ProviderOptionSelections,
  ProviderOptionSelectionValue,
} from "./model.ts";
import { ModelSelection, McpModelSelection } from "./modelSelection.ts";
import { ProviderDriverKind, ProviderInstanceId } from "./providerInstance.ts";
import {
  ClaudeKeepWarmAction,
  OrchestratorMcpThreadAccountHold,
  OrchestratorMcpThreadStall,
} from "./claudeKeepWarm.fork.ts";
import { CompactionLimits } from "./compactionLimits.fork.ts";
import { RunUsageSummary } from "./runUsage.fork.ts";

export { MessageDeliveryReceipt, PendingDeliveryPage } from "./pendingDelivery.fork.ts";

const OrchestratorMcpPrompt = TrimmedNonEmptyString.check(Schema.isMaxLength(120_000));
const OrchestratorMcpTitle = TrimmedNonEmptyString.check(Schema.isMaxLength(512));
export const OrchestratorMcpClientRequestId = TrimmedNonEmptyString.check(Schema.isMaxLength(256))
  .check(
    Schema.makeFilter((value) =>
      hasOnlyPairedSurrogates(value)
        ? true
        : "clientRequestId must contain valid paired Unicode surrogates.",
    ),
  )
  .annotate({ description: "Reuse it to retry the same call. A new call gets a new key." });

// OpenCode 1.15 serializes nested MCP union objects as JSON strings; decode that form at the boundary.
const OrchestratorMcpScheduleFromJsonString = Schema.fromJsonString(
  ScheduledTaskUpsertSchedule,
).annotate({
  description: "JSON-text schedule. Prefer the object form.",
});

const OrchestratorMcpSchedule = Schema.Union([
  ScheduledTaskUpsertSchedule,
  OrchestratorMcpScheduleFromJsonString,
]).annotate({
  description:
    "Trigger object: {type:'interval', everyMs}, {type:'fixed_time', timeOfDay, weekdays?, timeZone?}, {type:'once', runAt}, or {type:'webhook'} to run on each request to a generated URL. Fixed times accept an IANA timeZone such as 'UTC'; null resets to server-local time. Omit for server-local time on creation, or to keep the existing zone on update. Never stringify it unless the provider requires the compatibility form.",
});

const OrchestratorMcpTargetOptionsFromRecord = Schema.Record(
  Schema.String,
  ProviderOptionSelectionValue,
).pipe(
  Schema.decodeTo(
    Schema.Array(ProviderOptionSelection),
    SchemaTransformation.transformEffect({
      decode: (record) =>
        Effect.succeed(Object.entries(record).map(([id, value]) => ({ id, value }))),
      encode: (selections: ReadonlyArray<ProviderOptionSelection>) =>
        Effect.succeed(
          Object.fromEntries(selections.map((selection) => [selection.id, selection.value])),
        ),
    }),
  ),
);

export const OrchestratorMcpTargetOptions = Schema.Union([
  Schema.Array(ProviderOptionSelection),
  OrchestratorMcpTargetOptionsFromRecord,
]);
export type OrchestratorMcpTargetOptions = typeof OrchestratorMcpTargetOptions.Type;

/**
 * Fork: the CLI Proxy hub account a new thread pins before its first request, resolved by the
 * environment it runs in. Older environments ignore both.
 */
export const OrchestratorMcpLaunchAccountFields = {
  account: Schema.optional(
    Schema.NullOr(TrimmedNonEmptyString).annotate({
      description:
        "CLI Proxy hub account (email or alias; `t3_usage` lists them), only when the user names one; the router balances quota itself. Omit: automatic.",
    }),
  ),
  waitWhenOut: Schema.optional(
    Schema.Boolean.annotate({
      description:
        "With `account`: wait while it is out, up to its weekly reset. Default true on Claude, except priority threads. false: only start there.",
    }),
  ),
};

/** Fork: what each limit does, for every tool that takes them. */
export const COMPACTION_LIMITS_DESCRIPTION =
  'Context sizes in tokens, or "off". `reminder` only tells the agent. `autoCompact` compacts after a turn ends. `provider` is Claude Code\'s or Codex\'s own limit and can compact mid-turn, so keep it above `autoCompact`; "off" leaves the provider\'s default.';

export const OrchestratorMcpCompactionLimits = Schema.optional(
  CompactionLimits.annotate({
    description: `${COMPACTION_LIMITS_DESCRIPTION} Omitted ones follow the environment's compactionRules setting.`,
  }),
);

/**
 * Fork: Claude Code passes a parameter whose schema allows a string as the text the model wrote,
 * so `true` arrives as "true". The JSON-text fallback stays out of the advertised schema.
 */
export const OrchestratorMcpBooleanOrOnce = Schema.Union([
  CodexIdleCompactionOverride,
  Schema.fromJsonString(Schema.NullOr(Schema.Boolean)),
]);

export const OrchestratorMcpCompactAfterIdle = Schema.optional(
  OrchestratorMcpBooleanOrOnce.annotate({
    description: "Deprecated and ignored. See compactionLimits.",
  }),
);

/**
 * Fork: the thread's Priority mark, stored as `routerCoordinator` and sent to the quota router as
 * `X-T3-Router-Coordinator`, which replaces its Worker and Delegate marks. Agents must not mark
 * themselves to escape a hold.
 */
const priorityMark =
  "Priority mark (was `coordinator`; not message priority): the quota router puts this thread first";
const priorityGuard =
  "Only for a thread that coordinates other agents. Never set it to get past a hold, pause or worker limit.";
export const OrchestratorMcpLaunchPriority = Schema.optional(
  Schema.Boolean.annotate({
    description: `${priorityMark}, from its first turn. ${priorityGuard}`,
  }),
);
export const OrchestratorMcpConfigurePriority = Schema.optional(
  Schema.Boolean.annotate({
    description: `${priorityMark}. ${priorityGuard} Set it on a coordinator, its standby or one taking over; false clears it, as on an outgoing coordinator. It can move a warm thread to another account instead of waiting. A live Claude process applies it at its next turn (after any background work ends); the read's priorityPending is true until then.`,
  }),
);

/** Fork: the thread menu's auto-settle choice (Follow settings, When done, Never). */
export const OrchestratorMcpAutoSettleChoice = Schema.Literals(["settings", "when_done", "never"]);
export type OrchestratorMcpAutoSettleChoice = typeof OrchestratorMcpAutoSettleChoice.Type;
export const OrchestratorMcpAutoSettle = Schema.optional(
  OrchestratorMcpAutoSettleChoice.annotate({
    description:
      'When it settles by itself: "when_done" as soon as a turn completes (for a thread still running), "never" stays active until settled by hand, "settings" follows the auto-settle settings.',
  }),
);
export const autoSettleFromChoice = (choice: OrchestratorMcpAutoSettleChoice) => ({
  enabled: choice !== "never",
  always: choice === "when_done",
});
export const autoSettleChoiceOf = (thread: {
  readonly autoSettleDisabledAt?: unknown;
  readonly autoSettleAlwaysAt?: unknown;
}): OrchestratorMcpAutoSettleChoice =>
  thread.autoSettleDisabledAt != null
    ? "never"
    : thread.autoSettleAlwaysAt != null
      ? "when_done"
      : "settings";

/** Fork: `snooze_until_reset` waits for one usage window's reset instead of quota coming back. */
export const OrchestratorMcpResetWindow = Schema.optional(
  UsageWindowKey.annotate({
    description:
      'snooze_until_reset only, when asked for a window: wake when the 5-hour ("5h") or weekly ("7d") window resets. Omit to wake when quota is back.',
  }),
);

/** Fork: who a thread reports to. "caller" names the calling thread. */
const ReportToTarget = TrimmedNonEmptyString.annotate({
  description:
    'Thread to report to, like a subagent without lineage: "caller" (you, the calling thread; no id needed) or a thread id here. It gets turn results as FYIs by default and wakes when this thread is marked settled, interrupted, fails, needs a person or is held. For long work; delegate_task for short.',
});
export const OrchestratorMcpReportTo = Schema.optional(ReportToTarget);
/** Fork: `t3_thread_configure` also takes null, which stops reporting. */
export const OrchestratorMcpReportToUpdate = Schema.optional(
  Schema.Union([ReportToTarget, Schema.Null.annotate({ description: "Stop reporting." })]),
);
export const OrchestratorMcpReportOnChoice = Schema.Literals([
  "never",
  DEFAULT_THREAD_REPORT_ON,
  "settle",
  "turn",
]);
export type OrchestratorMcpReportOnChoice = typeof OrchestratorMcpReportOnChoice.Type;
export const OrchestratorMcpReportOn = Schema.optional(
  OrchestratorMcpReportOnChoice.annotate({
    description: `"never": lineage and sidebar nesting, with no notices. "${DEFAULT_THREAD_REPORT_ON}" (default): ordinary turn results go to the owner’s inbox as FYIs. Marking the reporter settled or interrupting it wakes the owner. "settle": wake with a turn report when no more work is ready to run. "turn": wake after every turn. Every notifying mode wakes for failures, requests and holds.`,
  }),
);
export const OrchestratorMcpFoldChildren = Schema.optional(
  Schema.Boolean.annotate({
    description:
      "Sidebar: false shows threads that report to this one as top-level rows (for a main coordinator). Default true.",
  }),
);
/** Fork: lists the thread among the sidebar's leads. */
export const OrchestratorMcpLead = Schema.optional(
  Schema.Boolean.annotate({
    description:
      "Sidebar: true lists the thread under Leads with those reporting to it. For a long-running owner that starts workers, never a worker or one-off task. Leads never auto-settle; false unmarks.",
  }),
);
/** Fork: a thread's reportTo owner as thread reads show it. */
export const OrchestratorMcpThreadReportTo = Schema.Struct({
  threadId: ThreadId,
  environmentId: Schema.optional(EnvironmentId),
  title: Schema.optional(Schema.String),
  link: Schema.optional(Schema.String),
  reportOn: OrchestratorMcpReportOnChoice,
  inactive: Schema.optional(Schema.String).annotate({
    description: "Why notices to the owner are not being delivered.",
  }),
});
export const OrchestratorMcpReportingThread = Schema.Struct({
  threadId: ThreadId,
  environmentId: Schema.optional(EnvironmentId),
  title: Schema.String,
  link: Schema.optional(Schema.String),
});

const OrchestratorMcpModelSelectionJsonSchema = Schema.toJsonSchemaDocument(
  Schema.Struct({
    instanceId: Schema.String,
    model: Schema.String,
    options: Schema.optional(Schema.NullOr(ProviderOptionSelections)),
  }),
).schema;

// Advertise the canonical shape, but decode with ModelSelection so legacy `provider` calls still work.
export const OrchestratorMcpModelSelection = Schema.Any.check(
  Schema.makeFilter(() => true, { toJsonSchema: () => OrchestratorMcpModelSelectionJsonSchema }),
).pipe(Schema.decodeTo(ModelSelection, SchemaTransformation.passthrough({ strict: false })));

/** Fork: the Codex funding and quota wait of a thread a tool creates. */
export const OrchestratorMcpCodexUsageFields = {
  codexFunding: Schema.optional(
    CodexFunding.annotate({
      description:
        "Codex only. Allow credits only if the task needs them and the owner permits it. Inherit uses the T3 default.",
    }),
  ),
  codexQuotaWait: Schema.optional(
    CodexQuotaWait.annotate({
      description:
        "Codex only, at quota exhaustion. Until-reset waits and resumes. Return-error fails the turn. Default waits for a reset less than an hour away.",
    }),
  ),
};

export const OrchestratorMcpTarget = Schema.Struct({
  providerInstanceId: Schema.optional(
    ProviderInstanceId.annotate({
      description: "Provider instance id from `orchestrator_capabilities`.",
    }),
  ),
  driverKind: Schema.optional(
    ProviderDriverKind.annotate({
      description: "Prefer `providerInstanceId`.",
    }),
  ),
  model: Schema.optional(
    TrimmedNonEmptyString.annotate({
      description:
        "Catalog model or family name such as claude-opus or gpt-sol. With no provider specified, a family uses your provider if it offers that family, otherwise the family's default provider.",
    }),
  ),
  options: Schema.optional(
    OrchestratorMcpTargetOptions.annotate({
      description:
        "Use exact IDs from orchestrator_capabilities (Codex reasoningEffort, Claude effort). Overrides inherited values. [] or {} clears.",
    }),
  ),
  environmentId: Schema.optional(
    EnvironmentId.annotate({
      description:
        "Linked environment to run in. Provider and model default to yours; others come from `orchestrator_capabilities` with this `environmentId`.",
    }),
  ),
  projectId: Schema.optional(
    ProjectId.annotate({
      description:
        "With `environmentId`: its project to run in. Default: the one with this project's repository.",
    }),
  ),
  ...OrchestratorMcpLaunchAccountFields,
  compactionLimits: OrchestratorMcpCompactionLimits,
  planUsageOnly: Schema.optional(
    Schema.Boolean.annotate({
      description:
        "For Codex, true is short for `codexFunding: plan-only` with `codexQuotaWait: until-reset`. False means `inherit` and does not grant paid credit. For Claude, true protects subscription quota.",
    }),
  ),
  ...OrchestratorMcpCodexUsageFields,
  compactAfterIdle: OrchestratorMcpCompactAfterIdle,
  account: Schema.optional(
    Schema.NullOr(TrimmedNonEmptyString).annotate({
      description:
        "CLI Proxy hub account (email or alias; `t3_usage` lists them). Set only when the user names an account. Omit or pass null for an independent router pick.",
    }),
  ),
});
export type OrchestratorMcpTarget = typeof OrchestratorMcpTarget.Type;

export const OrchestratorMcpRuntimeMode = Schema.Union([Schema.Literal("inherit"), RuntimeMode]);
export type OrchestratorMcpRuntimeMode = typeof OrchestratorMcpRuntimeMode.Type;

export const OrchestratorMcpInteractionMode = Schema.Union([
  Schema.Literal("inherit"),
  ProviderInteractionMode,
]);
export type OrchestratorMcpInteractionMode = typeof OrchestratorMcpInteractionMode.Type;

export const OrchestratorMcpTaskRole = Schema.Literals([
  "implementation",
  "research",
  "review",
  "design",
  "test",
  "general",
]);
export type OrchestratorMcpTaskRole = typeof OrchestratorMcpTaskRole.Type;

export const OrchestratorMcpDelegatedTaskStatus = Schema.Literals([
  "queued",
  "starting",
  "running",
  "waiting",
  "completed",
  "failed",
  "cancelled",
  "interrupted",
]);
export type OrchestratorMcpDelegatedTaskStatus = typeof OrchestratorMcpDelegatedTaskStatus.Type;

export const OrchestratorMcpTerminalDelegatedTaskStatus = Schema.Literals([
  "completed",
  "failed",
  "cancelled",
  "interrupted",
]);
export type OrchestratorMcpTerminalDelegatedTaskStatus =
  typeof OrchestratorMcpTerminalDelegatedTaskStatus.Type;

const OrchestratorMcpDelegateTarget = Schema.Struct({
  ...OrchestratorMcpTarget.fields,
  projectId: Schema.optional(
    ProjectId.annotate({
      description:
        "Destination project. Defaults to the parent project locally or the matching repository remotely.",
    }),
  ),
});

export const OrchestratorMcpDelegateTaskInput = Schema.Struct({
  task: OrchestratorMcpPrompt,
  // Some providers send the whole target object as JSON text.
  target: Schema.optional(
    Schema.Union([
      OrchestratorMcpDelegateTarget,
      Schema.fromJsonString(OrchestratorMcpDelegateTarget),
    ]),
  ),
  title: Schema.optional(OrchestratorMcpTitle),
  role: Schema.optional(OrchestratorMcpTaskRole),
  work: OrchestratorMcpAgentWork,
  isolation: Schema.optional(
    Schema.Literals(["shared", "worktree"]).annotate({
      description:
        "Shared (default): parent checkout or target root. Worktree: parent commit or other project's cached primary-remote default (no fetch).",
    }),
  ),
  mode: Schema.optional(
    Schema.Literals(["async", "wait"]).annotate({
      description:
        "Default 'async'. 'wait' only if this turn needs the result. A question or approval ends the wait.",
    }),
  ),
  notifyParent: Schema.optional(
    Schema.Literals(["every_turn", "settled"]).annotate({
      description:
        "'settled': its finished turns wake you only once it has no live child tasks or background work; failures, questions and its messages still do, so brief it to t3_thread_send you what cannot wait. Default 'every_turn': every finished turn, except while work it marked with t3_background_wait runs. Omitted: inherits your own task's.",
    }),
  ),
  timeoutMs: Schema.optional(Schema.Finite).annotate({
    description: "Mode 'wait' only. At most 45 s. A timeout does not cancel the child.",
  }),
  clientRequestId: Schema.optional(OrchestratorMcpClientRequestId),
  runtimeMode: Schema.optional(
    OrchestratorMcpRuntimeMode.annotate({
      description:
        "Omit unless the user asks for a supervised child. Narrow modes pause for human approval, not read-only. Above yours is rejected.",
    }),
  ),
  interactionMode: Schema.optional(OrchestratorMcpInteractionMode),
});
export type OrchestratorMcpDelegateTaskInput = typeof OrchestratorMcpDelegateTaskInput.Type;

/** Why `t3_thread_send` refused a thread whose turn waits on these live questions. */
export const orchestratorMcpQuestionBlocksSend = (
  threadId: string,
  requestIds: ReadonlyArray<string>,
): string =>
  `Nothing was sent: thread ${threadId} is waiting on a question, and a message cannot reach it. Read the question with t3_pending_request action read, threadId ${threadId}, and requestId ${requestIds.join(" or ")}. Answer it with action respond only when the answer follows from the user's instructions; otherwise ask the user. Never guess an answer.`;

/** Why `t3_thread_send` refused a subagent its provider runs. Nothing was sent or claimed. */
export const orchestratorMcpReadOnlySubagentSend = (input: {
  readonly threadId: string;
  readonly parentThreadId: string | null;
  readonly callerIsParent: boolean;
}): string => {
  const next = input.callerIsParent
    ? " It is your own subagent: use your provider's subagent tool if it can still reach it."
    : input.parentThreadId === null
      ? ""
      : ` To change its work, message its parent thread ${input.parentThreadId}.`;
  return `Nothing was sent: thread ${input.threadId} is a subagent its provider runs, so it is read-only. Do not send to it again. t3_thread_read shows its work.${next}`;
};

const OrchestratorMcpThreadReadOnly = Schema.optional(Schema.Literal(true)).annotate({
  description:
    "A subagent its provider runs. Read it, but t3_thread_send refuses it; to change its work, message its parent thread. Absent when the thread takes messages.",
});

/** `readOnly` for a list or read result: set only on provider-run subagents. */
export const orchestratorMcpThreadReadOnly = (
  thread: Parameters<typeof isProviderNativeSubagentThread>[0],
): { readonly readOnly?: true } =>
  isProviderNativeSubagentThread(thread) ? { readOnly: true } : {};

const OrchestratorMcpThreadMovedTo = Schema.optional(
  Schema.Struct({ environmentId: EnvironmentId, label: Schema.String, threadId: ThreadId }),
).annotate({
  description:
    "This thread moved to a linked environment and continues there as `threadId`. This is the old copy: its status and settled state are out of date.",
});

/** `movedTo` for a list or read result: set only on the copy a finished move left behind. */
export const orchestratorMcpThreadMovedTo = ({
  handoff,
}: {
  readonly handoff?: OrchestrationV2ThreadHandoff | null | undefined;
}): { readonly movedTo?: typeof OrchestratorMcpThreadMovedTo.Type } =>
  handoff?.state === "departed"
    ? {
        movedTo: {
          environmentId: handoff.environmentId,
          label: handoff.label,
          threadId: handoff.threadId,
        },
      }
    : {};

// Set only on results for still-running tasks whose completion will wake the parent.
export const ORCHESTRATOR_MCP_RUNNING_TASK_NEXT =
  "Completion wakes this thread. Do not wait on it or poll it. Continue other work, and end your turn when none is left.";
// A string, not a literal: linked environments on other versions send their own wording.
const OrchestratorMcpRunningTaskNext = Schema.String;

// Optional: absent when there is none, and from linked environments on older versions.
const OrchestratorMcpBackgroundWork = Schema.Array(OrchestrationV2TaskBackgroundWork).annotate({
  description:
    "Background work the thread still runs (a command, Monitor or subagent). Its harness wakes it when each ends, so a finished turn may not be its last. `awaited`: it waits on that work.",
});

// Optional: linked environments on older versions omit it.
const OrchestratorMcpExecutedModel = Schema.NullOr(Schema.String).annotate({
  description:
    "Model the provider reported running, or null when unavailable. Can differ from the requested `model`.",
});

const OrchestratorMcpRouterHold = Schema.Struct({
  // "paced": linked environments on versions before pacing was removed.
  kind: Schema.Literals(["keep_warm", "account_hold", "paced", "reserve", "short_cap"]),
  /** The router's kind: stalled refreshes the prompt cache, held does not. Absent from older environments. */
  wait: Schema.optional(Schema.Literals(["stalled", "held"])),
  /** The router's reason, verbatim. */
  routerReason: Schema.optional(Schema.String),
  account: Schema.optional(Schema.String),
  reason: Schema.String,
  resetAt: Schema.NullOr(IsoDateTime),
  releaseAt: IsoDateTime,
  action: ClaudeKeepWarmAction,
});

/**
 * Fork: the account a newly started thread runs on, by email and plan. Absent when T3 cannot tell,
 * after a failed start, for a message to an existing thread, and from older environments.
 */
const OrchestratorMcpStartAccount = Schema.Struct({
  /** Null until the router has confirmed it. */
  serving: Schema.NullOr(Schema.String),
  /** The account this call asked for. */
  requested: Schema.optional(Schema.String),
  /** The account a held thread waits for; `until` says when it is expected to continue. */
  waitingFor: Schema.optional(Schema.String),
});

export const OrchestratorMcpRunStartOutcome = Schema.Union([
  Schema.Struct({
    state: Schema.Literals(["started", "failed", "still-starting"]),
    reason: Schema.String,
    account: Schema.optional(OrchestratorMcpStartAccount),
  }),
  Schema.Struct({
    state: Schema.Literal("held"),
    reason: Schema.String,
    until: Schema.NullOr(IsoDateTime),
    hold: Schema.optional(OrchestratorMcpRouterHold),
    next: Schema.optional(Schema.String),
    account: Schema.optional(OrchestratorMcpStartAccount),
  }),
]);
export type OrchestratorMcpRunStartOutcome = typeof OrchestratorMcpRunStartOutcome.Type;

/** Fork: `t3_queue` `start` reports whether the message left the queue, and what holds it if not. */
export const OrchestratorMcpQueueStartResult = Schema.Struct({
  sequence: NonNegativeInt,
  queuedRunId: RunId,
  status: OrchestrationV2RunStatus.annotate({
    description: "queued: still in the queue, see startOutcome.reason; starting or running: sent.",
  }),
  startOutcome: Schema.optional(OrchestratorMcpRunStartOutcome),
});

export const OrchestratorMcpDelegateTaskResult = Schema.Struct({
  modeNote: Schema.optional(Schema.String),
  startOutcome: Schema.optional(OrchestratorMcpRunStartOutcome),
  codexUsageHold: Schema.optional(CodexUsageHold),
  startHeld: Schema.optional(DelegateStartHold),
  taskId: NodeId,
  /** Null for a task that runs in a linked environment; see `remoteChild`. */
  childThreadId: Schema.NullOr(ThreadId),
  /** The linked environment and thread a remote task runs as. */
  remoteChild: Schema.optional(
    Schema.Struct({ environmentId: EnvironmentId, threadId: ThreadId, label: Schema.String }),
  ),
  link: Schema.optional(Schema.String),
  childRunId: Schema.NullOr(RunId),
  childNodeId: NodeId,
  status: OrchestratorMcpDelegatedTaskStatus.annotate({
    description:
      "starting means the child's provider has not started its turn yet, so no work has begun.",
  }),
  workState: Schema.Literals(["working", "waiting_for_children", "result_available"]),
  hasPendingChildRuns: Schema.Boolean,
  backgroundWork: Schema.optional(OrchestratorMcpBackgroundWork),
  latestTerminalRunId: Schema.NullOr(RunId),
  latestTerminalStatus: Schema.NullOr(OrchestratorMcpTerminalDelegatedTaskStatus),
  latestTerminalSummary: Schema.NullOr(Schema.String),
  latestTerminalResultContextTransferId: Schema.NullOr(ContextTransferId),
  providerInstanceId: ProviderInstanceId,
  model: Schema.NullOr(Schema.String),
  executedModel: Schema.optional(OrchestratorMcpExecutedModel),
  options: Schema.optional(Schema.Array(ProviderOptionSelection)),
  usage: Schema.optional(RunUsageSummary).annotate({
    description:
      "Main-agent tokens the provider reported for the task's run, with attempts and elapsed time. Not quota or credits. Absent for remote tasks.",
  }),
  summary: Schema.NullOr(Schema.String),
  resultContextTransferId: Schema.NullOr(ContextTransferId),
  hasPendingQuestion: Schema.Boolean.annotate({
    description:
      "A question blocks the child and ends a wait. Answer via `t3_pending_request` on `childThreadId`, or the user does.",
  }),
  pendingApproval: Schema.NullOr(
    Schema.Struct({ requestId: RuntimeRequestId, kind: ProviderRequestKind, runId: RunId }),
  ).annotate({
    description: "Oldest pending approval, or null. Ends a wait. Grants no approval rights.",
  }),
  waitTimedOut: Schema.Boolean.annotate({
    description: "True only on the timed-out wait call. The child keeps running.",
  }),
  next: Schema.optional(OrchestratorMcpRunningTaskNext),
});
export type OrchestratorMcpDelegateTaskResult = typeof OrchestratorMcpDelegateTaskResult.Type;

/** Fork: `delegate_task` for a caller outside any thread, such as a hook, script or the CLI. */
export const OrchestratorMcpThreadDelegateInput = Schema.Struct({
  threadId: ThreadId.annotate({
    description:
      "Parent thread. It owns the child and is woken by its results; it runs no turn for this call.",
  }),
  context: Schema.optional(
    Schema.Literals(["fresh", "fork"]).annotate({
      description:
        "fresh (default): the child gets only `task`. fork: the child continues a native fork of the parent's conversation at its latest completed turn, then gets `task`. Omit `target`. The fork keeps the source thinking owner or a parent pin when present.",
    }),
  ),
  task: OrchestratorMcpDelegateTaskInput.fields.task,
  target: OrchestratorMcpDelegateTaskInput.fields.target,
  title: OrchestratorMcpDelegateTaskInput.fields.title,
  role: OrchestratorMcpDelegateTaskInput.fields.role,
  work: OrchestratorMcpDelegateTaskInput.fields.work,
  isolation: OrchestratorMcpDelegateTaskInput.fields.isolation,
  notifyParent: OrchestratorMcpDelegateTaskInput.fields.notifyParent,
  clientRequestId: OrchestratorMcpDelegateTaskInput.fields.clientRequestId,
  runtimeMode: OrchestratorMcpDelegateTaskInput.fields.runtimeMode,
  interactionMode: OrchestratorMcpDelegateTaskInput.fields.interactionMode,
});
export type OrchestratorMcpThreadDelegateInput = typeof OrchestratorMcpThreadDelegateInput.Type;

export const OrchestratorMcpThreadDelegateResult = Schema.Struct({
  startOutcome: Schema.optional(OrchestratorMcpRunStartOutcome),
  taskId: NodeId,
  childThreadId: ThreadId,
  childRunId: Schema.NullOr(RunId),
  link: Schema.String,
  context: Schema.Literals(["fresh", "fork"]),
});
export type OrchestratorMcpThreadDelegateResult = typeof OrchestratorMcpThreadDelegateResult.Type;

export const OrchestratorMcpTaskStatusInput = Schema.Struct({
  taskId: NodeId,
});
export type OrchestratorMcpTaskStatusInput = typeof OrchestratorMcpTaskStatusInput.Type;

export const OrchestratorMcpTaskCancelInput = Schema.Struct({
  expectedRunId: Schema.optional(
    RunId.annotate({
      description:
        "Only interrupt this exact run of the owned task. Use the full taskId. Retry with the same pair. Never omit this field on retry.",
    }),
  ),
  taskId: NodeId,
  reason: Schema.optional(Schema.String.check(Schema.isMaxLength(2_000))),
  clientRequestId: Schema.optional(OrchestratorMcpClientRequestId),
});
export type OrchestratorMcpTaskCancelInput = typeof OrchestratorMcpTaskCancelInput.Type;

export const OrchestratorMcpTaskCancelResult = Schema.Struct({
  runId: Schema.optional(RunId),
  taskId: NodeId,
  status: Schema.Literals(["cancel_requested", "completed", "failed", "cancelled", "interrupted"]),
});
export type OrchestratorMcpTaskCancelResult = typeof OrchestratorMcpTaskCancelResult.Type;

export const OrchestratorMcpCreateThreadRequest = Schema.Struct({
  prompt: Schema.optional(OrchestratorMcpPrompt),
  title: Schema.optional(OrchestratorMcpTitle),
  target: Schema.optional(OrchestratorMcpTarget),
  work: OrchestratorMcpAgentWork,
  runtimeMode: Schema.optional(OrchestratorMcpRuntimeMode),
  interactionMode: Schema.optional(OrchestratorMcpInteractionMode),
  reportTo: OrchestratorMcpReportTo,
  reportOn: OrchestratorMcpReportOn,
});
export type OrchestratorMcpCreateThreadRequest = typeof OrchestratorMcpCreateThreadRequest.Type;

export const OrchestratorMcpCreateThreadsInput = Schema.Struct({
  threads: Schema.Array(OrchestratorMcpCreateThreadRequest).check(
    Schema.isMinLength(1),
    Schema.isMaxLength(20),
  ),
  clientRequestId: Schema.optional(OrchestratorMcpClientRequestId),
});
export type OrchestratorMcpCreateThreadsInput = typeof OrchestratorMcpCreateThreadsInput.Type;

export const OrchestratorMcpCreatedThreadStatus = Schema.Union([
  Schema.Literal("idle"),
  Schema.Literal("preparing"),
  OrchestratorMcpDelegatedTaskStatus,
  Schema.Literal("rolled_back"),
]);
export type OrchestratorMcpCreatedThreadStatus = typeof OrchestratorMcpCreatedThreadStatus.Type;

export const OrchestratorMcpCreatedThread = Schema.Struct({
  startOutcome: Schema.optional(OrchestratorMcpRunStartOutcome),
  threadId: ThreadId,
  link: Schema.optional(Schema.String),
  runId: Schema.NullOr(RunId),
  status: OrchestratorMcpCreatedThreadStatus,
  title: Schema.String,
  createdBy: OrchestrationV2Actor,
  creationSource: OrchestrationV2CreationSource,
  providerInstanceId: ProviderInstanceId,
  model: Schema.String,
});
export type OrchestratorMcpCreatedThread = typeof OrchestratorMcpCreatedThread.Type;

export const OrchestratorMcpCreateThreadsResult = Schema.Struct({
  threads: Schema.Array(OrchestratorMcpCreatedThread),
});
export type OrchestratorMcpCreateThreadsResult = typeof OrchestratorMcpCreateThreadsResult.Type;

export const OrchestratorMcpThreadStatus = Schema.Union([
  Schema.Literal("idle"),
  OrchestrationV2RunStatus,
]);
export type OrchestratorMcpThreadStatus = typeof OrchestratorMcpThreadStatus.Type;

const OrchestratorMcpProjectTarget = Schema.optional(
  ProjectId.annotate({
    description: "Project to use. Default: your thread's project. Required outside a thread.",
  }),
);

/**
 * A linked environment to act in instead of this one. The tools that take it
 * forward the call there, where the link's access and the caller's own modes
 * both apply.
 */
export const OrchestratorMcpEnvironmentTarget = Schema.optional(
  EnvironmentId.annotate({
    description:
      "Linked environment to act in. Omit for this one. Ids are then that environment's.",
  }),
);

// Codex hides `minimum` and `maximum` from the model, so a value above the maximum clamps on
// decode instead of failing the call; pagination returns the rest. Values below 1 still fail:
// 0 asks for nothing, and answering it with one item would be a different request.
export const clampedPositiveInt = (maximum: number) =>
  PositiveInt.pipe(
    Schema.decodeTo(
      PositiveInt.check(Schema.isLessThanOrEqualTo(maximum)),
      SchemaTransformation.transform({
        decode: (value) => Math.min(value, maximum),
        encode: (value) => value,
      }),
    ),
  );

export const OrchestratorMcpThreadListInput = Schema.Struct({
  environmentId: OrchestratorMcpEnvironmentTarget,
  projectId: OrchestratorMcpProjectTarget,
  allProjects: Schema.optional(Schema.Boolean),
  clientRequestId: Schema.optional(OrchestratorMcpClientRequestId),
  statuses: Schema.optional(
    Schema.Array(OrchestratorMcpThreadStatus).check(Schema.isMaxLength(10)),
  ),
  titleContains: Schema.optional(TrimmedNonEmptyString.check(Schema.isMaxLength(256))),
  settled: Schema.optional(Schema.Boolean),
  snoozed: Schema.optional(Schema.Boolean),
  stalled: Schema.optional(Schema.Literal(true)),
  includeSubagents: Schema.optional(Schema.Boolean),
  /** Lists archived threads instead of active ones. Not combined with `path`. */
  archived: Schema.optional(Schema.Boolean),
  path: Schema.optional(TrimmedNonEmptyString.check(Schema.isMaxLength(4096))),
  /** Only with `path`: adds archived and deleted threads. */
  includeArchived: Schema.optional(Schema.Boolean),
  cursor: Schema.optional(NonNegativeInt),
  limit: Schema.optional(clampedPositiveInt(100)),
});
export type OrchestratorMcpThreadListInput = typeof OrchestratorMcpThreadListInput.Type;

/** state is null until the host is read. */
export const OrchestratorMcpThreadPullRequest = Schema.Struct({
  ...ThreadPullRequestKey.fields,
  url: TrimmedNonEmptyString,
  source: ThreadPullRequestLinkSource,
  state: Schema.NullOr(PullRequestState),
  watching: Schema.Boolean,
  watchStartedAt: Schema.NullOr(IsoDateTime),
});
export type OrchestratorMcpThreadPullRequest = typeof OrchestratorMcpThreadPullRequest.Type;

/** Background work still open on the thread, as its provider reported it. */
export const OrchestratorMcpThreadBackgroundTask = Schema.Struct({
  taskId: TrimmedNonEmptyString,
  /** The run that started this task, when known. It can precede the latest run. */
  runId: Schema.optional(RunId),
  kind: Schema.Literals(["subagent", "command", "monitor", "background_task"]),
  description: Schema.optional(TrimmedNonEmptyString),
  /** The agent waits on this command or monitor. Other kinds always hold the thread. */
  awaited: Schema.optional(Schema.Literal(true)),
  childThreadId: Schema.optional(ThreadId),
});
export type OrchestratorMcpThreadBackgroundTask = typeof OrchestratorMcpThreadBackgroundTask.Type;

const OrchestratorMcpAgentInbox = Schema.Struct({
  count: PositiveInt,
  oldestAt: IsoDateTime,
  oldestAgeMs: NonNegativeInt,
});

export const OrchestratorMcpThreadListItem = Schema.Struct({
  agentInbox: Schema.optional(OrchestratorMcpAgentInbox),
  threadId: ThreadId,
  projectId: ProjectId,
  title: Schema.String,
  link: Schema.optional(Schema.String),
  createdBy: OrchestrationV2Actor,
  creationSource: OrchestrationV2CreationSource,
  status: OrchestratorMcpThreadStatus,
  latestRunId: Schema.NullOr(RunId),
  providerInstanceId: ProviderInstanceId,
  model: Schema.String,
  runtimeMode: RuntimeMode,
  interactionMode: ProviderInteractionMode,
  linkedPullRequest: Schema.NullOr(ThreadLinkedPullRequest),
  /** Up to 5 open linked pull requests, watched first; list_thread_pull_requests pages all of them. */
  pullRequests: Schema.optional(Schema.Array(OrchestratorMcpThreadPullRequest)),
  pullRequestCount: Schema.optional(NonNegativeInt),
  openPullRequestCount: Schema.optional(NonNegativeInt),
  settled: Schema.Boolean,
  settledAt: Schema.NullOr(IsoDateTime),
  snoozed: Schema.Boolean,
  snoozedUntil: Schema.NullOr(IsoDateTime),
  stalled: Schema.optional(Schema.NullOr(OrchestratorMcpThreadStall)),
  held: Schema.optional(OrchestratorMcpThreadAccountHold),
  /** Fork: T3's launch queue has not started this thread's delegated run yet. */
  startHeld: Schema.optional(DelegateStartHold),
  /** Fork: the thread this one reports to; absent when none. */
  reportTo: Schema.optional(OrchestratorMcpThreadReportTo),
  /** Absent from linked environments that predate it. */
  pinned: Schema.optional(Schema.Boolean),
  group: Schema.optional(ThreadGroup),
  /** Absent from linked environments that predate it. */
  blockedOnThreadWait: Schema.optional(Schema.Boolean),
  /** Absent from linked environments that predate it. */
  pendingBackgroundTasks: Schema.optional(Schema.Array(OrchestratorMcpThreadBackgroundTask)),
  /** A question or approval waits on an answer. Absent from linked environments that predate it. */
  waitingForInput: Schema.optional(Schema.Boolean),
  parentThreadId: Schema.NullOr(ThreadId),
  relationshipToParent: Schema.NullOr(Schema.Literals(["fork", "subagent"])),
  readOnly: OrchestratorMcpThreadReadOnly,
  movedTo: OrchestratorMcpThreadMovedTo,
  /** The linked environment's thread that delegated this one; absent otherwise. */
  delegatedFrom: Schema.optional(OrchestrationV2DelegatedFrom),
  /** Set on archived threads only. */
  archivedAt: Schema.optional(IsoDateTime),
  itemCount: NonNegativeInt,
  createdAt: IsoDateTime,
  updatedAt: IsoDateTime,
});
export type OrchestratorMcpThreadListItem = typeof OrchestratorMcpThreadListItem.Type;

const OrchestratorMcpPathRelation = Schema.Literals(["exact", "inside", "contains"]);

/**
 * Fork: a thread using a listed `path`: its folder is the path (`exact`), inside it (`inside`), or
 * above it (`contains`). The folder is its worktree, the task folder holding that worktree, or,
 * without a worktree, its project's root or a tracked folder. Each thread appears once, by its
 * closest match.
 */
export const OrchestratorMcpThreadPathMatch = Schema.Struct({
  threadId: ThreadId,
  projectId: ProjectId,
  title: Schema.String,
  link: Schema.optional(Schema.String),
  /** Deleted threads report `idle`. */
  status: OrchestratorMcpThreadStatus,
  archived: Schema.Boolean,
  deleted: Schema.Boolean,
  settled: Schema.Boolean,
  updatedAt: IsoDateTime,
  matchedField: Schema.Literals(["worktreePath", "taskFolder", "projectRoot", "trackedFolder"]),
  matchedPath: Schema.String,
  relation: OrchestratorMcpPathRelation,
});
export type OrchestratorMcpThreadPathMatch = typeof OrchestratorMcpThreadPathMatch.Type;

/** Fork: a project whose root or tracked folder relates to a listed `path`, with or without threads. */
export const OrchestratorMcpProjectPathMatch = Schema.Struct({
  projectId: ProjectId,
  title: Schema.String,
  deleted: Schema.Boolean,
  matchedField: Schema.Literals(["projectRoot", "trackedFolder"]),
  matchedPath: Schema.String,
  relation: OrchestratorMcpPathRelation,
});
export type OrchestratorMcpProjectPathMatch = typeof OrchestratorMcpProjectPathMatch.Type;

/**
 * A listed thread. Clients outside a thread (the CLI, linked environments on other versions) get
 * every `OrchestratorMcpThreadListItem` field. An agent's rows leave out most unset and default ones,
 * a `projectId` the list already names, and `latestRunId`, which `t3_thread_read` returns. They
 * always have `settledAt` and `snoozedUntil`, null when it is neither, so not the matching booleans.
 */
export const OrchestratorMcpThreadListRow = OrchestratorMcpThreadListItem.mapFields(
  Struct.mapPick(
    [
      "projectId",
      "latestRunId",
      "interactionMode",
      "linkedPullRequest",
      "settled",
      "snoozed",
      "parentThreadId",
      "relationshipToParent",
    ],
    Schema.optional,
  ),
);
export type OrchestratorMcpThreadListRow = typeof OrchestratorMcpThreadListRow.Type;

export const OrchestratorMcpThreadListResult = Schema.Struct({
  /** null with `allProjects`. */
  projectId: Schema.NullOr(ProjectId),
  currentThreadId: Schema.NullOr(ThreadId),
  threads: Schema.Array(OrchestratorMcpThreadListRow),
  /** Fork: present only with `path`, which leaves `threads` empty. Paged, ordered by thread id. */
  pathMatches: Schema.optional(Schema.Array(OrchestratorMcpThreadPathMatch)),
  /** Fork: with `path`, every matching project on every page. */
  projectPathMatches: Schema.optional(Schema.Array(OrchestratorMcpProjectPathMatch)),
  /**
   * Fork: with `path`, whether anything still uses it, in any relation and across all pages: a
   * thread that is not deleted (archived counts) or a project that is not deleted.
   */
  pathBound: Schema.optional(Schema.Boolean),
  nextCursor: Schema.NullOr(NonNegativeInt),
  total: NonNegativeInt,
});
export type OrchestratorMcpThreadListResult = typeof OrchestratorMcpThreadListResult.Type;

export const OrchestratorMcpThreadReadInput = Schema.Struct({
  environmentId: OrchestratorMcpEnvironmentTarget,
  threadId: ThreadId.annotate({
    description: "Thread id (last segment of `t3-thread://v2/<envId>/<threadId>`).",
  }),
  itemId: Schema.optional(TurnItemId),
  textOffset: Schema.optional(NonNegativeInt),
  view: Schema.optional(Schema.Literals(["messages", "activity"])),
  includeOriginalMessages: Schema.optional(Schema.Boolean).annotate({
    description:
      "Read the original opening messages even when a thread note replaces their preview.",
  }),
  afterPosition: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(-1))),
  beforePosition: Schema.optional(NonNegativeInt),
  limit: Schema.optional(clampedPositiveInt(100)).annotate({ description: "Max 100." }),
  runLimit: Schema.optional(clampedPositiveInt(50)).annotate({ description: "Max 50." }),
  maxCharsPerItem: Schema.optional(clampedPositiveInt(20_000)).annotate({
    description: "Max 20000.",
  }),
});
export type OrchestratorMcpThreadReadInput = typeof OrchestratorMcpThreadReadInput.Type;

export const OrchestratorMcpThreadDetail = Schema.Struct({
  agentInbox: Schema.optional(OrchestratorMcpAgentInbox),
  threadId: ThreadId,
  projectId: ProjectId,
  title: Schema.String,
  link: Schema.optional(Schema.String),
  createdBy: OrchestrationV2Actor,
  creationSource: OrchestrationV2CreationSource,
  status: OrchestratorMcpThreadStatus,
  latestRunId: Schema.NullOr(RunId),
  lastErrorClass: OrchestrationV2ThreadShell.fields.lastErrorClass,
  usageLimitResetAt: OrchestrationV2ThreadShell.fields.usageLimitResetAt,
  activeRunId: Schema.NullOr(RunId),
  providerInstanceId: ProviderInstanceId,
  model: Schema.String,
  runtimeMode: RuntimeMode,
  interactionMode: ProviderInteractionMode,
  linkedPullRequest: Schema.NullOr(ThreadLinkedPullRequest),
  /** Up to 5 open linked pull requests, watched first, on the first page only; list_thread_pull_requests pages all of them. */
  pullRequests: Schema.optional(Schema.Array(OrchestratorMcpThreadPullRequest)),
  pullRequestCount: Schema.optional(NonNegativeInt),
  openPullRequestCount: Schema.optional(NonNegativeInt),
  titleRegeneration: Schema.NullOr(ThreadTitleRegeneration),
  lastTitleRegeneration: Schema.optional(Schema.NullOr(LastThreadTitleRegeneration)),
  branch: Schema.NullOr(Schema.String),
  worktreePath: Schema.NullOr(Schema.String),
  parentThreadId: Schema.NullOr(ThreadId),
  relationshipToParent: Schema.NullOr(Schema.Literals(["fork", "subagent"])),
  readOnly: OrchestratorMcpThreadReadOnly,
  movedTo: OrchestratorMcpThreadMovedTo,
  /** The linked environment's thread that delegated this one; absent otherwise. */
  delegatedFrom: Schema.optional(OrchestrationV2DelegatedFrom),
  runCount: NonNegativeInt,
  itemCount: NonNegativeInt,
  pendingRequestCount: NonNegativeInt,
  /** Live questions the active turn waits on; answer them with `t3_pending_request`. Absent when none. */
  pendingQuestionRequestIds: Schema.optional(Schema.Array(RuntimeRequestId)),
  archived: Schema.Boolean,
  settled: Schema.Boolean,
  settledAt: Schema.NullOr(IsoDateTime),
  snoozed: Schema.Boolean,
  snoozedUntil: Schema.NullOr(IsoDateTime),
  stalled: Schema.optional(Schema.NullOr(OrchestratorMcpThreadStall)),
  held: Schema.optional(OrchestratorMcpThreadAccountHold),
  /** Fork: T3's launch queue has not started this thread's delegated run yet. */
  startHeld: Schema.optional(DelegateStartHold),
  /** Fork: the thread this one reports to; absent when none. */
  reportTo: Schema.optional(OrchestratorMcpThreadReportTo),
  /** Fork: threads that report to this one; absent when none. */
  reportingThreads: Schema.optional(Schema.Array(OrchestratorMcpReportingThread)),
  /** Fork: hidden threads in which Help me write drafted messages for this one; absent when none. */
  promptHelpers: Schema.optional(Schema.Array(OrchestratorMcpReportingThread)),
  /** Fork: false when this thread's reporting threads show at top level. */
  foldChildren: Schema.optional(Schema.Literal(false)),
  /** Fork: true when the sidebar lists this thread under Leads. */
  lead: Schema.optional(Schema.Literal(true)),
  /** Fork: the CLI Proxy account chosen for the thread's requests; absent or null is automatic. */
  account: Schema.optional(
    Schema.NullOr(
      Schema.Struct({
        account: AccountName,
        waitWhenOut: Schema.Boolean,
        pinned: Schema.optional(
          Schema.Literal(false).annotate({
            description: "The last turn could not pin it; that turn's requests may go elsewhere.",
          }),
        ),
      }),
    ),
  ),
  /** Absent from linked environments that predate it. */
  pinned: Schema.optional(Schema.Boolean),
  group: Schema.optional(ThreadGroup),
  /** Absent from linked environments that predate it. */
  blockedOnThreadWait: Schema.optional(Schema.Boolean),
  /** Absent from linked environments that predate it. */
  pendingBackgroundTasks: Schema.optional(Schema.Array(OrchestratorMcpThreadBackgroundTask)),
  createdAt: IsoDateTime,
  updatedAt: IsoDateTime,
});
export type OrchestratorMcpThreadDetail = typeof OrchestratorMcpThreadDetail.Type;

export const OrchestratorMcpThreadRun = Schema.Struct({
  runId: RunId,
  ordinal: PositiveInt,
  status: OrchestrationV2RunStatus,
  codexUsageHold: Schema.optional(CodexUsageHold),
  startHeld: Schema.optional(DelegateStartHold),
  providerInstanceId: ProviderInstanceId,
  model: Schema.String,
  executedModel: Schema.optional(OrchestratorMcpExecutedModel),
  requestedAt: IsoDateTime,
  startedAt: Schema.NullOr(IsoDateTime),
  completedAt: Schema.NullOr(IsoDateTime),
});
export type OrchestratorMcpThreadRun = typeof OrchestratorMcpThreadRun.Type;

export const OrchestratorMcpThreadTimelineItem = Schema.Struct({
  position: NonNegativeInt,
  visibility: Schema.Literals(["local", "inherited", "synthetic"]),
  sourceThreadId: ThreadId,
  itemId: TurnItemId,
  subagentId: Schema.optional(NodeId),
  runId: Schema.NullOr(RunId),
  messageId: Schema.NullOr(MessageId),
  createdBy: Schema.NullOr(OrchestrationV2Actor),
  creationSource: Schema.NullOr(OrchestrationV2CreationSource),
  senderThreadId: Schema.optional(ThreadId),
  type: Schema.String,
  fileOperation: Schema.optional(OrchestrationV2FileOperation),
  status: OrchestrationV2TurnItemStatus,
  title: Schema.NullOr(Schema.String),
  /** A provider description appears on the first text page only. */
  commandDescription: Schema.optional(Schema.String),
  commandDescriptionTruncated: Schema.optional(Schema.Literal(true)),
  text: Schema.NullOr(Schema.String),
  /** Redacted command fragments covered by this text page, without the prompt or separator. */
  commandInput: Schema.optional(Schema.String),
  commandOutput: Schema.optional(Schema.String),
  textTruncated: Schema.Boolean,
  nextTextOffset: Schema.optional(Schema.NullOr(NonNegativeInt)),
  updatedAt: IsoDateTime,
});
export type OrchestratorMcpThreadTimelineItem = typeof OrchestratorMcpThreadTimelineItem.Type;

export const OrchestratorMcpThreadReadResult = Schema.Struct({
  contextNote: Schema.optional(
    Schema.Struct({
      label: Schema.Literal("Thread note"),
      ...ThreadContextNote.fields,
    }),
  ),
  thread: OrchestratorMcpThreadDetail,
  recentRuns: Schema.Array(OrchestratorMcpThreadRun),
  items: Schema.Array(OrchestratorMcpThreadTimelineItem),
  nextPosition: Schema.NullOr(NonNegativeInt),
  hasMore: Schema.Boolean,
  /** null when nothing is older than the page. Missing from peers that only read forward. */
  earlierPosition: Schema.optional(Schema.NullOr(NonNegativeInt)),
  /** How to read the rest of cut-off items; present only when an item has `textTruncated`. */
  note: Schema.optional(Schema.String),
});
export type OrchestratorMcpThreadReadResult = typeof OrchestratorMcpThreadReadResult.Type;

/** A read item. An agent's leave out unset and default fields, and `text` that the command fields repeat. */
export const OrchestratorMcpThreadReadItem = OrchestratorMcpThreadTimelineItem.mapFields(
  Struct.mapPick(
    [
      "visibility",
      "sourceThreadId",
      "messageId",
      "createdBy",
      "creationSource",
      "status",
      "title",
      "text",
      "textTruncated",
    ],
    Schema.optional,
  ),
);
export type OrchestratorMcpThreadReadItem = typeof OrchestratorMcpThreadReadItem.Type;

/**
 * What `t3_thread_read` returns. Clients outside a thread (the CLI, linked environments on other
 * versions) get every `OrchestratorMcpThreadReadResult` field. An agent's items are short, and its
 * later pages only identify the thread.
 */
export const OrchestratorMcpThreadReadPage = Schema.Struct({
  ...OrchestratorMcpThreadReadResult.fields,
  thread: Schema.Struct({
    ...Struct.map(OrchestratorMcpThreadDetail.fields, Schema.optional),
    ...Struct.pick(OrchestratorMcpThreadDetail.fields, ["threadId", "title", "link"]),
  }),
  items: Schema.Array(OrchestratorMcpThreadReadItem),
});
export type OrchestratorMcpThreadReadPage = typeof OrchestratorMcpThreadReadPage.Type;

export const AgentMessageContextPolicy = Schema.Literals(["compact", "keep"]).annotate({
  description:
    "compact: compact an existing Claude or Codex conversation before the message; another thread must be idle, your own thread compacts after your turn. keep: retain full history. Required for large cold Claude conversations; otherwise optional.",
});

export const OrchestratorMcpThreadSendInput = Schema.Struct({
  environmentId: OrchestratorMcpEnvironmentTarget,
  threadId: ThreadId,
  message: OrchestratorMcpPrompt,
  priority: Schema.optional(
    Schema.Literal("fyi").annotate({
      description:
        "Passive inbox message. Omit mode and turn options. For immediate steering omit priority and deliverWithinMinutes.",
    }),
  ),
  deliverWithinMinutes: Schema.optional(
    Schema.Number.check(
      Schema.isFinite(),
      Schema.isBetween({ minimum: 0, maximum: 24 * 60 }),
    ).annotate({
      description:
        "With priority:'fyi': if no turn starts within this many minutes, start one that delivers it with every other pending FYI. Omit to wait for the next turn.",
    }),
  ),
  contextPolicy: Schema.optional(AgentMessageContextPolicy),
  mode: Schema.optional(Schema.Literals(["auto", "queue", "steer", "restart"])),
  work: OrchestratorMcpAgentWork,
  freshContext: Schema.optional(
    Schema.Boolean.annotate({
      description:
        "Start a new provider session without the thread's earlier context, like /clear. Never steers.",
    }),
  ),
  outputSchema: Schema.optional(
    Schema.Record(Schema.String, Schema.Json).annotate({
      description:
        "JSON Schema for a result the turn must return as data, read back as `output` from `t3_thread_wait`. Never steers.",
    }),
  ),
  clientRequestId: Schema.optional(OrchestratorMcpClientRequestId),
});
export type OrchestratorMcpThreadSendInput = typeof OrchestratorMcpThreadSendInput.Type;

export const OrchestratorMcpThreadSendResult = Schema.Struct({
  startOutcome: Schema.optional(OrchestratorMcpRunStartOutcome),
  /** Hold on the receiving thread's active turn when the message is queued or steered. */
  activeHold: Schema.optional(Schema.Struct({ ...OrchestratorMcpRouterHold.fields, runId: RunId })),
  next: Schema.optional(Schema.String),
  alias: Schema.optional(ThreadAlias),
  queueHeld: Schema.optional(Schema.Boolean),
  threadId: ThreadId,
  link: Schema.optional(Schema.String),
  messageId: MessageId,
  runId: RunId,
  /** The receiving server's immutable run creation order, supplied to linked callers. */
  runCreatedSequence: Schema.optional(NonNegativeInt),
  runRequestedAt: Schema.optional(IsoDateTime),
  taskId: Schema.optional(NodeId),
  status: OrchestrationV2RunStatus,
  delivery: Schema.Literals(["started", "queued", "steered", "restarted"]),
  deliveryNote: Schema.optional(Schema.String),
  /** With `steered`: whether the provider has read the message yet. */
  read: Schema.optional(Schema.Boolean),
});
export type OrchestratorMcpThreadSendResult = typeof OrchestratorMcpThreadSendResult.Type;

export const OrchestratorMcpThreadWaitInput = Schema.Struct({
  environmentId: OrchestratorMcpEnvironmentTarget,
  threadId: ThreadId,
  runId: Schema.optional(RunId),
  timeoutMs: Schema.optional(Schema.Finite).annotate({
    description: "Default 30000, max 45000.",
  }),
  untilDelegatedWorkSettled: Schema.optional(
    Schema.Boolean.annotate({
      description:
        "Wait for delegates, background work and completions to settle. Returns the final `resultRun` and any unread FYI count.",
    }),
  ),
  untilOutput: Schema.optional(
    Schema.Boolean.annotate({
      description:
        "Also wait for the `output` the run was asked for, which a later turn may submit.",
    }),
  ),
});
export type OrchestratorMcpThreadWaitInput = typeof OrchestratorMcpThreadWaitInput.Type;

export const OrchestratorMcpThreadWaitResult = Schema.Struct({
  queueHeld: Schema.optional(Schema.Boolean),
  pendingQuestionRequestIds: Schema.optional(Schema.Array(RuntimeRequestId)),
  threadId: ThreadId,
  runId: Schema.NullOr(RunId),
  status: OrchestratorMcpThreadStatus,
  timedOut: Schema.Boolean,
  next: Schema.optional(OrchestratorMcpRunningTaskNext),
  /** With untilDelegatedWorkSettled, once settled: the run whose reply is the thread's result. */
  resultRun: Schema.optional(Schema.Struct({ runId: RunId, status: OrchestrationV2RunStatus })),
  backgroundWork: Schema.optional(OrchestratorMcpBackgroundWork),
  /** Fork: with untilDelegatedWorkSettled, once settled: FYIs the thread has not read yet. */
  unreadFyiCount: Schema.optional(PositiveInt),
  /** What the run returned against the `outputSchema` it was sent with. Absent until submitted. */
  output: Schema.optional(Schema.Json),
});
export type OrchestratorMcpThreadWaitResult = typeof OrchestratorMcpThreadWaitResult.Type;

export const OrchestratorMcpThreadInterruptInput = Schema.Struct({
  environmentId: OrchestratorMcpEnvironmentTarget,
  threadId: ThreadId,
  runId: Schema.optional(RunId),
  reason: Schema.optional(Schema.String.check(Schema.isMaxLength(2_000))),
  /**
   * Stop the thread as its Stop button does instead: interrupt its running
   * turn whichever run that is, hold its queued messages, end its pull request
   * watches and stop every task it delegated. `runId` is then not used.
   */
  stop: Schema.optional(Schema.Boolean),
  clientRequestId: Schema.optional(OrchestratorMcpClientRequestId),
});
export type OrchestratorMcpThreadInterruptInput = typeof OrchestratorMcpThreadInterruptInput.Type;

export const OrchestratorMcpThreadInterruptResult = Schema.Struct({
  threadId: ThreadId,
  runId: Schema.NullOr(RunId),
  status: Schema.Union([
    Schema.Literal("interrupt_requested"),
    Schema.Literal("no_active_run"),
    Schema.Literals(["completed", "failed", "cancelled", "interrupted", "rolled_back"]),
  ]),
});
export type OrchestratorMcpThreadInterruptResult = typeof OrchestratorMcpThreadInterruptResult.Type;

export const OrchestratorMcpThreadForceStopInput = Schema.Struct({
  environmentId: OrchestratorMcpEnvironmentTarget,
  threadId: ThreadId,
  runId: RunId.annotate({
    description: "The run that ignored Stop. Force stop refuses if a newer run has started.",
  }),
});
export type OrchestratorMcpThreadForceStopInput = typeof OrchestratorMcpThreadForceStopInput.Type;

export const OrchestratorMcpCapabilitiesInput = Schema.Struct({
  environmentId: OrchestratorMcpEnvironmentTarget,
  /** Linked delegation resolves a family against the destination project's catalog. */
  familyTarget: Schema.optional(
    Schema.Struct({
      projectId: ProjectId,
      model: TrimmedNonEmptyString,
      preferredInstanceId: ProviderInstanceId,
    }),
  ),
  search: Schema.optional(
    TrimmedNonEmptyString.check(Schema.isMaxLength(200)).annotate({
      description: "Match model ids and labels. Replaces the short list.",
    }),
  ),
  refresh: Schema.optional(
    Schema.Boolean.annotate({
      description: "Re-probe provider model catalogs.",
    }),
  ),
});
export type OrchestratorMcpCapabilitiesInput = typeof OrchestratorMcpCapabilitiesInput.Type;

export const OrchestratorMcpModelOption = Schema.Struct({
  id: Schema.String,
  values: Schema.Array(ProviderOptionSelectionValue),
  default: Schema.optional(ProviderOptionSelectionValue),
});
export type OrchestratorMcpModelOption = typeof OrchestratorMcpModelOption.Type;

export const OrchestratorMcpProviderCapability = Schema.Struct({
  providerInstanceId: ProviderInstanceId,
  driverKind: ProviderDriverKind,
  displayName: Schema.NullOr(Schema.String),
  models: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      /** Omitted when it only restates the id. */
      label: Schema.optional(Schema.String),
      options: Schema.optional(Schema.Array(OrchestratorMcpModelOption)),
      /** Set only on the user's favorite models. */
      favorite: Schema.optional(Schema.Literal(true)),
    }),
  ),
  /** Models left out of `models`: unlisted visible models, or matches past the cap with `search`. */
  omittedModels: Schema.optional(NonNegativeInt),
  runtimeModes: Schema.optional(Schema.Array(RuntimeMode)),
  canRunChildTask: Schema.Boolean,
  canRunCrossProviderChildTask: Schema.Boolean,
  constraints: Schema.Array(Schema.String),
});
export type OrchestratorMcpProviderCapability = typeof OrchestratorMcpProviderCapability.Type;

/** One message of a conversation moved here from another environment. */
export const OrchestratorMcpImportedMessage = Schema.Struct({
  role: Schema.Literals(["user", "assistant"]),
  text: Schema.String.check(Schema.isMaxLength(200_000)),
  createdAt: IsoDateTime,
});
export type OrchestratorMcpImportedMessage = typeof OrchestratorMcpImportedMessage.Type;

export const MAX_HANDOFF_SUBAGENT_BRANCHES = 500;

export const OrchestratorMcpThreadImportInput = Schema.Struct({
  codexFunding: Schema.optional(Schema.Literal("plan-only")),
  group: Schema.optional(ThreadGroup),
  /** Set when the thread was pinned, with its place among the pins. */
  pin: Schema.optional(
    Schema.Struct({
      pinnedAt: Schema.DateTimeUtcFromString,
      orderKey: Schema.NullOr(TrimmedNonEmptyString),
    }),
  ),
  lead: Schema.optional(Schema.Struct({ orderKey: Schema.NullOr(TrimmedNonEmptyString) })),
  /** Where the conversation comes from; with `handoffId`, this names the import. */
  source: Schema.Struct({
    environmentId: EnvironmentId,
    threadId: ThreadId,
    handoffId: TrimmedNonEmptyString.check(Schema.isMaxLength(128)),
  }),
  /** A No project move carries its folder as a pending tar upload instead of a project. */
  projectId: Schema.optional(ProjectId),
  scratch: Schema.optional(TrimmedNonEmptyString.check(Schema.isMaxLength(256))),
  title: TrimmedNonEmptyString.check(Schema.isMaxLength(512)),
  modelSelection: ModelSelection,
  runtimeMode: Schema.optional(RuntimeMode),
  interactionMode: Schema.optional(ProviderInteractionMode),
  /** The checkout the thread works in here, already prepared. Omit for the project root. */
  worktreePath: Schema.optional(TrimmedNonEmptyString),
  branch: Schema.optional(GitRefName),
  /**
   * The thread's git work, uploaded with t3_attachment_prepare_upload: a
   * bundle of its branch and working tree. It lands in a new worktree here,
   * which the thread then works in; worktreePath must then be omitted.
   */
  bundle: Schema.optional(
    Schema.Struct({
      attachmentId: TrimmedNonEmptyString.check(Schema.isMaxLength(256)),
      branch: Schema.NullOr(GitRefName),
      tip: TrimmedNonEmptyString.check(Schema.isMaxLength(64)),
      snapshot: TrimmedNonEmptyString.check(Schema.isMaxLength(64)),
    }),
  ),
  // Older receivers reject unknown top-level arguments, but silently discard nested fields.
  subagentBranches: Schema.optional(
    Schema.Array(
      Schema.Struct({
        branch: TrimmedNonEmptyString.check(Schema.isMaxLength(255)),
        commit: TrimmedNonEmptyString.check(Schema.isMaxLength(64)),
      }),
    ).check(Schema.isMaxLength(MAX_HANDOFF_SUBAGENT_BRANCHES)),
  ),
  messages: Schema.Array(OrchestratorMcpImportedMessage).check(Schema.isMaxLength(2_000)),
  /** Sent as the thread's first message here, so its agent picks up where it left off. */
  continuationPrompt: Schema.optional(OrchestratorMcpPrompt),
});
export type OrchestratorMcpThreadImportInput = typeof OrchestratorMcpThreadImportInput.Type;

/** The message that starts a moved thread's first turn where it landed. */
export const threadMoveMessageId = (threadId: ThreadId) => MessageId.make(`${threadId}:continue`);

/**
 * Whether a user message is the one a move started the thread with. It names the thread it
 * came from as its sender, and clients draw it as a divider instead of a message.
 */
export const isThreadMoveMessage = (message: {
  readonly id: string;
  readonly linkedSender?: unknown;
}): boolean =>
  message.linkedSender !== undefined && /^thread:import:[0-9a-f]+:continue$/.test(message.id);

export const OrchestratorMcpThreadImportResult = Schema.Struct({
  threadId: ThreadId,
  projectId: ProjectId,
  /** False when this import already happened; the thread is returned as it is. */
  created: Schema.Boolean,
  runId: Schema.NullOr(RunId),
});
export type OrchestratorMcpThreadImportResult = typeof OrchestratorMcpThreadImportResult.Type;

export const OrchestratorMcpThreadHandoffInput = Schema.Struct({
  environmentId: Schema.optional(
    EnvironmentId.annotate({
      description: "Suggested machine, linked or not. Omit to let the user pick.",
    }),
  ),
  projectId: Schema.optional(
    ProjectId.annotate({
      description: "That environment's project; omit for the one with this thread's repository.",
    }),
  ),
  continuationPrompt: Schema.optional(
    OrchestratorMcpPrompt.annotate({
      description: "What is left to do.",
    }),
  ),
});
export type OrchestratorMcpThreadHandoffInput = typeof OrchestratorMcpThreadHandoffInput.Type;

export const OrchestratorMcpThreadHandoffResult = Schema.Struct({
  /** `proposed`: the user was asked. `queued`: it moves when the turn ends, without asking. */
  state: Schema.Literals(["proposed", "queued"]),
  /** The suggested environment, when one was named. */
  environmentId: Schema.NullOr(EnvironmentId),
  label: Schema.NullOr(Schema.String),
  message: Schema.String,
});
export type OrchestratorMcpThreadHandoffResult = typeof OrchestratorMcpThreadHandoffResult.Type;

export const OrchestratorMcpEnvironmentLink = Schema.Struct({
  environmentId: EnvironmentId,
  label: Schema.String,
  /** Whether it answered just now. An expired link must be linked again there. */
  status: Schema.Literals(["reachable", "unreachable", "expired"]),
  /** The most the linked environment lets this one's agents do there. */
  access: AuthMcpClientAccess,
  expiresAt: IsoDateTime,
  lastError: Schema.NullOr(Schema.String),
});
export type OrchestratorMcpEnvironmentLink = typeof OrchestratorMcpEnvironmentLink.Type;

export const OrchestratorMcpEnvironmentLinksResult = Schema.Struct({
  environmentId: EnvironmentId,
  links: Schema.Array(OrchestratorMcpEnvironmentLink),
  /** What to do when the machine the user means is not among `links`. */
  notListed: Schema.String,
});
export type OrchestratorMcpEnvironmentLinksResult =
  typeof OrchestratorMcpEnvironmentLinksResult.Type;

export const OrchestratorMcpCapabilitiesResult = Schema.Struct({
  familyProviderInstanceId: Schema.optional(ProviderInstanceId),
  parentThreadId: Schema.NullOr(ThreadId),
  inheritedProviderInstanceId: Schema.NullOr(ProviderInstanceId),
  inheritedModel: Schema.NullOr(Schema.String),
  inheritedOptions: Schema.optional(Schema.Array(ProviderOptionSelection)),
  runtimeMode: RuntimeMode,
  interactionMode: ProviderInteractionMode,
  providers: Schema.Array(OrchestratorMcpProviderCapability),
  features: Schema.Struct({
    appOwnedSubagents: Schema.Boolean,
    asyncPolling: Schema.Boolean,
    cancellation: Schema.Boolean,
    batchThreadCreation: Schema.Boolean,
    threadManagement: Schema.Boolean,
    incrementalThreadRead: Schema.Boolean,
    scheduledTasks: Schema.Boolean,
    maxBatchThreads: Schema.Number,
    /** Fork: launches take `account`; absent from environments that would ignore it. */
    launchAccount: Schema.optional(Schema.Boolean),
    planUsageOnly: Schema.optional(Schema.Boolean),
    /** Fork: launches, scheduled tasks and threads take `codexFunding` and `codexQuotaWait`. */
    codexFunding: Schema.optional(Schema.Boolean),
    /** Fork: threads take `compactionLimits`; absent where they would be ignored. */
    compactionLimits: Schema.optional(Schema.Boolean),
  }),
});
export type OrchestratorMcpCapabilitiesResult = typeof OrchestratorMcpCapabilitiesResult.Type;

const OrchestratorMcpScheduledTaskModel = Schema.optional(
  Schema.NullOr(McpModelSelection).annotate({
    description:
      "From `orchestrator_capabilities`, or a family name such as claude-opus or gpt-sol with instanceId omitted. Omitted: your thread's model on create, unchanged on update. null: the project's default. A bound thread runs on its own model.",
  }),
);

// Fork: the check script; full access only, like the editor's terminal scope.
const OrchestratorMcpScheduledTaskScript = Schema.optional(
  Schema.NullOr(ScheduledTaskScriptSource).annotate({
    description:
      "Check script run before each run. Omitted keeps it; null removes it. Full-access/default callers only.",
  }),
);

export const OrchestratorMcpScheduleTaskInput = Schema.Struct({
  environmentId: OrchestratorMcpEnvironmentTarget,
  projectId: OrchestratorMcpProjectTarget,
  prompt: OrchestratorMcpPrompt,
  schedule: OrchestratorMcpSchedule,
  title: Schema.optional(OrchestratorMcpTitle),
  enabled: Schema.optional(Schema.Boolean.annotate({ description: "Default true." })),
  bindToAlias: Schema.optional(
    Schema.NullOr(ThreadAlias).annotate({
      description: "Resolve this @alias each time the task fires. Null unbinds on update.",
    }),
  ),
  bindToCurrentThread: Schema.optional(
    Schema.Boolean.annotate({
      description:
        "Post here, else new thread per run. Unset: true in own project unless you name a model family. Updates keep the binding.",
    }),
  ),
  freshSession: Schema.optional(
    Schema.Boolean.annotate({
      description: "Runs share one thread, each in a fresh session.",
    }),
  ),
  sendMode: Schema.optional(
    Schema.Literals(["queue", "auto"]).annotate({
      description:
        "For runs that continue a thread. `auto`, the default for new tasks, may join a running turn. `queue` gives each prompt its own turn. Updates keep the stored mode.",
    }),
  ),
  // Fork: follow the newest model of the task's family.
  followLatestModel: Schema.optional(
    Schema.Boolean.annotate({
      description:
        "Runs use the newest model of the task's family, e.g. gpt-6.2-sol for gpt-6.1-sol.",
    }),
  ),
  // Fork: the model runs start new threads on.
  modelSelection: OrchestratorMcpScheduledTaskModel,
  planUsageOnly: Schema.optional(Schema.Boolean).annotate({
    description:
      "Use subscription quota on new threads this task creates. Codex runs wait at quota exhaustion and resume automatically after a reset.",
  }),
  codexFunding: Schema.optional(CodexFunding).annotate({
    description:
      "Codex only, for threads this task creates; a task that keeps its first thread uses it once. Refused on a bound task: use t3_thread_configure. A saved allow-credits stays when the owner later withdraws the permission.",
  }),
  codexQuotaWait: OrchestratorMcpCodexUsageFields.codexQuotaWait,
  script: OrchestratorMcpScheduledTaskScript,
  reportTo: Schema.optional(
    Schema.Union([
      TrimmedNonEmptyString.annotate({
        description: 'Threads this task creates report to: "caller" or a thread id.',
      }),
      Schema.Null,
    ]),
  ),
  reportOn: OrchestratorMcpReportOn,
  clientRequestId: Schema.optional(OrchestratorMcpClientRequestId),
});
export type OrchestratorMcpScheduleTaskInput = typeof OrchestratorMcpScheduleTaskInput.Type;

const OrchestratorMcpScheduledTaskDestination = Schema.optional(
  ThreadId.annotate({
    description:
      "On update only, move future runs to this thread in the task's project. The webhook URL and signing secret stay the same. Use by itself for the destination, without bindToAlias or bindToCurrentThread.",
  }),
);

/** `schedule_task` creates a task, or updates one when `scheduledTaskId` is given. */
export const OrchestratorMcpSaveScheduledTaskInput = Schema.Struct({
  ...OrchestratorMcpScheduleTaskInput.fields,
  threadId: OrchestratorMcpScheduledTaskDestination,
  scheduledTaskId: Schema.optional(ScheduledTaskId),
  prompt: Schema.optional(OrchestratorMcpPrompt),
  schedule: Schema.optional(OrchestratorMcpSchedule),
});
export type OrchestratorMcpSaveScheduledTaskInput =
  typeof OrchestratorMcpSaveScheduledTaskInput.Type;

export const OrchestratorMcpScheduledTask = Schema.Struct({
  scheduledTaskId: ScheduledTaskId,
  title: Schema.String,
  prompt: Schema.optional(Schema.String).annotate({
    description: "Lists omit it unless `scheduledTaskId` is given.",
  }),
  enabled: Schema.Boolean,
  projectId: ProjectId,
  boundThreadId: Schema.NullOr(ThreadId),
  freshSession: Schema.Boolean,
  sendMode: ScheduledTask.fields.sendMode,
  schedule: ScheduledTaskSchedule,
  nextRunAt: Schema.NullOr(IsoDateTime),
  lastRunStatus: ScheduledTaskRunStatus,
  lastRunQueued: ScheduledTask.fields.lastRunQueued,
  webhookUrl: Schema.optional(Schema.String).annotate({
    description:
      "Webhook bearer URL, returned only on task creation to callers allowed to run it. Lists and updates omit it; the user can copy it from Settings. Creation may omit it without T3 Connect remote access or run permission.",
  }),
  webhookSignature: Schema.optional(Schema.Literals(["none", "set"])),
  blockedByPolicy: Schema.optional(Schema.String).annotate({
    description: "Present when an administrator's policy stops this task from running.",
  }),
  followLatestModel: Schema.optionalKey(Schema.Boolean),
  planUsageOnly: Schema.optional(Schema.Boolean),
  ...CodexUsagePolicy,
  /** Fork: the thread new threads of this task report to. */
  reportTo: Schema.optional(ThreadId),
  reportOn: Schema.optional(OrchestratorMcpReportOnChoice),
  modelSelection: Schema.optional(ModelSelection),
  /** Fork: present when the task has a check script, with its latest check (no logs). */
  script: Schema.optionalKey(
    Schema.Struct({
      lastCheck: Schema.NullOr(
        Schema.Struct({
          at: IsoDateTime,
          outcome: ScheduledTaskScriptCheck.fields.outcome,
          message: Schema.NullOr(Schema.String),
        }),
      ),
    }),
  ),
});
export type OrchestratorMcpScheduledTask = typeof OrchestratorMcpScheduledTask.Type;

export const OrchestratorMcpScheduleTaskResult = OrchestratorMcpScheduledTask;
export type OrchestratorMcpScheduleTaskResult = typeof OrchestratorMcpScheduleTaskResult.Type;

export const OrchestratorMcpListScheduledTasksInput = Schema.Struct({
  environmentId: OrchestratorMcpEnvironmentTarget,
  projectId: Schema.optional(
    ProjectId.annotate({
      description: "Default: your thread's project, or all outside a thread.",
    }),
  ),
  scheduledTaskId: Schema.optional(ScheduledTaskId),
});
export type OrchestratorMcpListScheduledTasksInput =
  typeof OrchestratorMcpListScheduledTasksInput.Type;

export const OrchestratorMcpListScheduledTasksResult = Schema.Struct({
  tasks: Schema.Array(OrchestratorMcpScheduledTask),
});
export type OrchestratorMcpListScheduledTasksResult =
  typeof OrchestratorMcpListScheduledTasksResult.Type;

export const OrchestratorMcpUpdateScheduledTaskInput = Schema.Struct({
  environmentId: OrchestratorMcpEnvironmentTarget,
  scheduledTaskId: ScheduledTaskId,
  prompt: Schema.optional(OrchestratorMcpPrompt),
  title: Schema.optional(OrchestratorMcpTitle),
  schedule: Schema.optional(OrchestratorMcpSchedule),
  enabled: Schema.optional(Schema.Boolean),
  threadId: OrchestratorMcpScheduledTaskDestination,
  bindToAlias: Schema.optional(Schema.NullOr(ThreadAlias)),
  bindToCurrentThread: Schema.optional(Schema.Boolean),
  freshSession: Schema.optional(Schema.Boolean),
  planUsageOnly: Schema.optional(Schema.Boolean),
  ...CodexUsagePolicy,
  followLatestModel: Schema.optional(Schema.Boolean),
  modelSelection: OrchestratorMcpScheduledTaskModel,
  reportTo: Schema.optional(Schema.NullOr(TrimmedNonEmptyString)),
  reportOn: OrchestratorMcpReportOn,
  script: OrchestratorMcpScheduledTaskScript,
  sendMode: OrchestratorMcpScheduleTaskInput.fields.sendMode,
});
export type OrchestratorMcpUpdateScheduledTaskInput =
  typeof OrchestratorMcpUpdateScheduledTaskInput.Type;

// Not trimmed: whitespace in a password matters. The check stays out of the advertised schema.
const PastedSecretValue = Schema.String.check(
  Schema.makeFilter((value: string) => value.length > 0, { expected: "a non-empty string" }),
);

const RequestSecretFields = Schema.Array(
  Schema.Struct({
    name: TrimmedNonEmptyString.check(Schema.isPattern(/^[A-Za-z][A-Za-z0-9_]{0,31}$/)),
    label: TrimmedNonEmptyString,
    placeholder: Schema.optional(TrimmedNonEmptyString),
    secret: Schema.optional(Schema.Boolean).annotate({
      description: "false shows the typed value, e.g. an email.",
    }),
    optional: Schema.optional(Schema.Boolean).annotate({
      description: "true: may be left empty, then missing from `files`.",
    }),
  }),
)
  .check(Schema.isMinLength(1), Schema.isMaxLength(8))
  .check(
    Schema.makeFilter((fields) =>
      new Set(fields.map((field) => field.name)).size === fields.length
        ? true
        : "Field names must be unique.",
    ),
  );

export const OrchestratorMcpRequestSecretInput = Schema.Struct({
  label: TrimmedNonEmptyString.annotate({
    description: "Card title, such as 'GitHub webhook secret'.",
  }),
  reason: TrimmedNonEmptyString.annotate({
    description: "What it is for and where to get it. A link goes in `url`.",
  }),
  url: Schema.optional(
    TrimmedNonEmptyString.check(
      Schema.makeFilter((value) => secretRequestPageUrl(value) !== null, {
        expected: "an http(s) URL",
      }),
    ),
  ).annotate({
    description: "Sign-in or setup page for the value. Shown as a button.",
  }),
  placeholder: Schema.optional(TrimmedNonEmptyString),
  delivery: Schema.optional(Schema.Literals(["secretRef", "file"])).annotate({
    description: "secretRef (default, except with `value`) for a T3 tool; file for a command.",
  }),
  fields: Schema.optional(RequestSecretFields).annotate({
    description:
      'Values only the user has, in one card, e.g. email + password, with delivery "file". Returns `files` by name.',
  }),
  value: Schema.optional(PastedSecretValue).annotate({
    description: "Already in this thread; no card.",
  }),
  /** Default 10 minutes. */
  timeoutMs: Schema.optional(
    Schema.Int.check(Schema.isBetween({ minimum: 1_000, maximum: 60 * 60 * 1_000 })),
  ),
  clientRequestId: Schema.optional(OrchestratorMcpClientRequestId).annotate({
    description: "Retry key.",
  }),
});
export type OrchestratorMcpRequestSecretInput = typeof OrchestratorMcpRequestSecretInput.Type;

export const OrchestratorMcpRequestSecretResult = Schema.Union([
  Schema.Struct({
    status: Schema.Literal("saved"),
    secretRef: SecretRef.annotate({
      description: "One-use. Pass to a tool that accepts a secretRef.",
    }),
  }),
  Schema.Struct({
    status: Schema.Literal("saved").annotate({ description: "file holds the value." }),
    file: Schema.String.annotate({
      description:
        "Owner-only file with the value. Read it inside commands and never print it. Deleted after 24 hours.",
    }),
  }),
  Schema.Struct({
    status: Schema.Literal("saved"),
    files: Schema.Record(Schema.String, Schema.String).annotate({
      description: "One file per field name, used like `file`.",
    }),
  }),
  Schema.Struct({
    status: Schema.Literals(["declined", "cancelled", "timed_out"]).annotate({
      description:
        "declined: user chose not to; don't ask again. cancelled: ended with the run. timed_out: no answer in time. After cancelled or timed_out, ask again with a new `clientRequestId` only if still needed.",
    }),
    note: Schema.optional(Schema.String).annotate({ description: "What to do next." }),
  }),
]);
export type OrchestratorMcpRequestSecretResult = typeof OrchestratorMcpRequestSecretResult.Type;

export const OrchestratorMcpEnvironmentLinkInput = Schema.Struct({
  environmentId: Schema.optional(EnvironmentId).annotate({
    description:
      "The machine, when known, e.g. from a mentioned machine. Otherwise the user picks it in the card.",
  }),
  url: Schema.optional(TrimmedNonEmptyString).annotate({
    description:
      "Only an address the user gave: https, Tailscale, LAN or loopback. Never guess one.",
  }),
  hint: Schema.optional(TrimmedNonEmptyString).annotate({
    description: 'The user\'s words for the machine, e.g. "vps". Preselects it in the card.',
  }),
  reason: Schema.optional(TrimmedNonEmptyString).annotate({
    description: "One sentence for the card.",
  }),
  requestedAccess: Schema.optional(AuthMcpClientAccess).annotate({
    description: "Suggested access. The user picks; default approval-required.",
  }),
  clientRequestId: Schema.optional(OrchestratorMcpClientRequestId),
});
export type OrchestratorMcpEnvironmentLinkInput = typeof OrchestratorMcpEnvironmentLinkInput.Type;

export const OrchestratorMcpEnvironmentLinkResult = Schema.Union([
  Schema.Struct({
    status: Schema.Literal("pending").annotate({
      description:
        "The card is waiting for the user. Their answer arrives as a message in this thread.",
    }),
    turnItemId: TurnItemId,
  }),
  Schema.Struct({
    status: Schema.Literal("linked"),
    environmentId: EnvironmentId.annotate({
      description: "Pass it as environmentId to act there; t3_environment_links lists it.",
    }),
    label: Schema.String,
    access: AuthMcpClientAccess.annotate({ description: "The access the user chose." }),
  }),
  Schema.Struct({
    status: Schema.Literals(["declined", "cancelled"]).annotate({
      description:
        "declined: the user chose not to. cancelled: the card closed unanswered, when the thread was stopped or archived.",
    }),
  }),
  Schema.Struct({
    status: Schema.Literal("failed"),
    message: Schema.String.annotate({
      description: "Why the other environment refused the link, as the user saw it.",
    }),
  }),
]);
export type OrchestratorMcpEnvironmentLinkResult = typeof OrchestratorMcpEnvironmentLinkResult.Type;

export const OrchestratorMcpEnvironmentUnlinkInput = Schema.Struct({
  environmentId: EnvironmentId.annotate({
    description: "The linked environment to forget, from t3_environment_links.",
  }),
});
export type OrchestratorMcpEnvironmentUnlinkInput =
  typeof OrchestratorMcpEnvironmentUnlinkInput.Type;

export const OrchestratorMcpEnvironmentUnlinkResult = Schema.Struct({
  environmentId: EnvironmentId,
  removed: Schema.Boolean,
  endedThere: Schema.Boolean,
});
export type OrchestratorMcpEnvironmentUnlinkResult =
  typeof OrchestratorMcpEnvironmentUnlinkResult.Type;

export const OrchestratorMcpDeleteScheduledTaskInput = Schema.Struct({
  environmentId: OrchestratorMcpEnvironmentTarget,
  scheduledTaskId: ScheduledTaskId,
});
export type OrchestratorMcpDeleteScheduledTaskInput =
  typeof OrchestratorMcpDeleteScheduledTaskInput.Type;

export const OrchestratorMcpDeleteScheduledTaskResult = Schema.Struct({
  scheduledTaskId: ScheduledTaskId,
  deleted: Schema.Boolean,
});
export type OrchestratorMcpDeleteScheduledTaskResult =
  typeof OrchestratorMcpDeleteScheduledTaskResult.Type;

export class OrchestratorMcpFailure extends Schema.TaggedError<OrchestratorMcpFailure>()(
  "OrchestratorMcpFailure",
  {
    code: Schema.Literals([
      "capability_denied",
      "parent_not_active",
      "provider_unavailable",
      "model_unavailable",
      "runtime_mode_escalation_denied",
      "interaction_mode_escalation_denied",
      "task_not_found",
      "task_not_cancellable",
      "thread_not_found",
      "run_not_found",
      "thread_not_sendable",
      "thread_not_interruptible",
      "invalid_request",
      "orchestration_error",
      "thread_credential_required",
      "target_required",
    ]),
    message: Schema.String,
  },
) {}
