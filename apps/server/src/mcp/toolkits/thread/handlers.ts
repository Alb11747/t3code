import { graphemePrefixByCodePoints } from "@t3tools/shared/graphemes";

import {
  type CommandId,
  type RuntimeRequestId,
  type RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ThreadProjection,
  OrchestrationV2Command,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import {
  OrchestratorMcpFailure,
  autoSettleChoiceOf,
  autoSettleFromChoice,
} from "@t3tools/contracts/orchestratorMcp";
import type { ProviderUserInputAnswers } from "@t3tools/contracts/providerPolicy";
import { INDEFINITE_SNOOZE_UNTIL } from "@t3tools/contracts/settings";
import type { ServerProvider } from "@t3tools/contracts/server";
import {
  ROUTER_PIN_MAY_LINGER,
  threadAccountChoiceFor,
  threadAccountChoiceStalls,
  threadAccountMoveSent,
} from "@t3tools/contracts/threadAccount.fork";
import { selectionResult, selfSelection } from "../../../orchestration-v2/PendingSelection.fork.ts";
import { handoffRequest } from "../../../orchestration-v2/PreparedHandoff.fork.ts";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as DateTime from "effect/DateTime";
import * as Clock from "effect/Clock";
import { modelSelectionCommandType } from "@t3tools/shared/model";
import { topOfPinnedRunOrderKey } from "@t3tools/shared/pinOrderKey";
import { isModelFamilyAlias } from "@t3tools/shared/latestModel";

import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import {
  dispatchFailure,
  newCommandId,
  readCaller,
  readThread,
  unavailable,
} from "../../threadAccess.ts";
import { readSubscriptions, resolveSubscribeTo } from "../../threadSubscriptions.fork.ts";
import {
  providerOptionDescriptors,
  refuseAgentModePick,
  refuseUnverifiedAgentOption,
} from "../../delegatedTaskModes.ts";
import { firstLineTitle } from "../../firstLineTitle.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import { PeerForwarding } from "../../../peer/PeerForwarding.ts";
import { PeerReportToTool } from "../../../peer/reportToProtocol.fork.ts";
import type * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ThreadMessageIntake from "../../../orchestration-v2/ThreadMessageIntake.ts";
import * as ThreadSearch from "../../../orchestration-v2/ThreadSearch.ts";
import * as ScheduledTasks from "../../../scheduledTasks/ScheduledTaskService.ts";
import { ServerSettingsService } from "../../../serverSettings.ts";
import {
  queuedRunsInDeliveryOrder,
  isPassiveInboxRun,
} from "../../../orchestration-v2/QueuedRunOrder.ts";
import { rejectionText } from "../../../orchestration-v2/runOutput.ts";
import { backgroundWorkWaitNotice } from "../../../orchestration-v2/BackgroundWorkWait.fork.ts";
import { routerCoordinatorPending } from "../../../orchestration-v2/RouterCoordinator.fork.ts";
import * as ThreadAccountService from "../../../usage/ThreadAccountService.fork.ts";
import * as OrchestrationMcp from "../../OrchestratorMcpService.ts";
import { assertNotLinked } from "../../linkOrigin.ts";
import { reportOnChoiceOf, resolveReportTo } from "../../reportTo.fork.ts";
import { readThreadCompactionLimits } from "../../compactionLimits.fork.ts";
import { findScheduledTask, scheduledTaskNearMiss } from "../../mcpAddresses.fork.ts";
import {
  observeRunReceipt,
  runReceiptStatus,
  startupOutcomeInEnvironment,
} from "../../RunStartOutcome.fork.ts";
import { ThreadToolkit } from "./tools.ts";
import {
  claudeWaitFields,
  messageDeliveryReceipt,
  pendingDeliveryPage,
} from "./PendingDelivery.fork.ts";
import { peerReporters, peerReportTo, peerSubscription } from "./peerReportTo.fork.ts";
import { checkCodexFunding } from "../../codexFundingAccess.fork.ts";
import { queueOrigin } from "./queueOrigin.fork.ts";

function cutQueuedText(text: string, limit: number) {
  const kept = graphemePrefixByCodePoints(text, limit);
  return { text: kept, truncated: kept.length < text.length };
}

export function queueEntry(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
  runId: RunId,
  limit: number,
) {
  const run = projection.runs.find(
    (run) => run.id === runId && run.status === "queued" && !isPassiveInboxRun(run),
  );
  const message = projection.messages.find((message) => message.id === run?.userMessageId);
  if (run === undefined || message === undefined) return undefined;
  return {
    queuedRunId: run.id,
    ...cutQueuedText(message.text, limit),
    ...(run.deliveryUncertain === true ? { deliveryUncertain: true as const } : {}),
    ...queueOrigin(run, message),
    ...claudeWaitFields(run),
  };
}
const dispatch = Effect.fn("mcp.dispatchThreadCommand")(function* (
  threadId: ThreadId | undefined,
  command: (common: { commandId: CommandId; threadId: ThreadId }) => OrchestrationV2Command,
) {
  const { threads, projection } = yield* readThread(threadId);
  const result = yield* threads
    .dispatch(command({ commandId: yield* newCommandId(), threadId: projection.thread.id }))
    .pipe(Effect.mapError(dispatchFailure));
  return { sequence: result.sequence };
});

/**
 * Places an agent pin at the top of the Pinned section, as a client pin is placed.
 * Without a key the sidebar sorts the pin below every keyed pin. Ordering is
 * best effort: if the index cannot be read, the pin still lands, keyless.
 */
const topOfPinnedRunKey = Effect.fn("mcp.topOfPinnedRunKey")(function* (
  threads: Pick<ThreadManagement.ThreadManagementService["Service"], "listActiveShellIndex">,
) {
  const index = yield* threads.listActiveShellIndex().pipe(Effect.orElseSucceed(() => null));
  if (index === null) return undefined;
  const pinnedKeys = index.flatMap((entry) => (entry.pinnedAt == null ? [] : [entry.pinOrderKey]));
  return topOfPinnedRunOrderKey(pinnedKeys) ?? undefined;
});

const decodeQuotedQuestionId = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.String));

function unwrapQuotedQuestionId(key: string, questionIds: ReadonlySet<string>): string | undefined {
  if (key.length < 2 || !key.startsWith('"') || !key.endsWith('"')) return undefined;
  const parsed = decodeQuotedQuestionId(key);
  if (Option.isSome(parsed) && questionIds.has(parsed.value)) {
    return parsed.value;
  }
  const stripped = key.slice(1, -1);
  return questionIds.has(stripped) ? stripped : undefined;
}

/**
 * Some MCP tool-call harnesses (such as Antigravity/Gemini) wrap non-identifier object keys
 * like `"0"` or full-sentence question IDs in literal double quotes (`"\"0\""`).
 * When a key does not match a pending question ID directly, unwrap one pair of quotes if doing so
 * unambiguously matches a question ID not already answered directly.
 */
export function normalizeAnswerKeys(
  answers: ProviderUserInputAnswers,
  questionIds: ReadonlySet<string>,
): ProviderUserInputAnswers {
  const remapped = new Map<string, string>();
  const targetCounts = new Map<string, number>();

  for (const key of Object.keys(answers)) {
    if (questionIds.has(key)) continue;
    const unwrapped = unwrapQuotedQuestionId(key, questionIds);
    if (unwrapped === undefined || Object.hasOwn(answers, unwrapped)) continue;
    remapped.set(key, unwrapped);
    targetCounts.set(unwrapped, (targetCounts.get(unwrapped) ?? 0) + 1);
  }

  if (remapped.size === 0) return answers;

  let changed = false;
  const normalized = Object.fromEntries(
    Object.entries(answers).map(([key, value]) => {
      const target = remapped.get(key);
      if (target !== undefined && targetCounts.get(target) === 1) {
        changed = true;
        return [target, value] as const;
      }
      return [key, value] as const;
    }),
  );
  return changed ? normalized : answers;
}

const readQuestion = Effect.fn("mcp.readQuestion")(function* (input: {
  threadId?: ThreadId | undefined;
  requestId: RuntimeRequestId;
}) {
  const context = yield* readThread(input.threadId, ["runtimeRequests", "turnItems"], {
    turnItemRequestIds: [input.requestId],
  });
  const request = context.projection.runtimeRequests.find(
    (request) => request.id === input.requestId && request.kind === "user_input",
  );
  const item = context.projection.turnItems.find(
    (item) => item.type === "user_input_request" && item.requestId === input.requestId,
  );
  if (request === undefined || item?.type !== "user_input_request")
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "The pending user-input request was not found.",
    });
  if (request.status !== "pending")
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message:
        request.status === "resolved"
          ? "The user-input request was already answered."
          : `The user-input request is no longer pending (${request.status}).`,
    });
  return { ...context, request, item };
});
// Fork: a thread's reportTo owner may decide its approvals, as the user would, when the owner
// itself runs in full access, so the decision grants nothing the owner could not do itself.
// Sign-in, tool-call and elicitation requests stay with the user, and so do full-access overrides.
const OWNER_APPROVABLE_KINDS: ReadonlySet<string> = new Set([
  "command",
  "file-read",
  "file-change",
  "permission",
]);
const isOwnerApprovable = (kind: string) => OWNER_APPROVABLE_KINDS.has(kind);
const callerOwnsReportingThread = Effect.fn("mcp.callerOwnsReportingThread")(function* (
  shell: Pick<OrchestrationV2ThreadShell, "reportTo">,
) {
  const { caller, limits } = yield* readCaller();
  return (
    caller !== undefined &&
    limits.runtimeMode === "full-access" &&
    shell.reportTo?.environmentId === undefined &&
    shell.reportTo?.on !== "never" &&
    shell.reportTo?.threadId === caller.id
  );
});
const readOwnerApproval = Effect.fn("mcp.readOwnerApproval")(function* (input: {
  threadId?: ThreadId | undefined;
  requestId: RuntimeRequestId;
}) {
  const context = yield* readThread(input.threadId, ["runtimeRequests", "turnItems"], {
    turnItemTypes: ["approval_request"],
    turnItemRequestIds: [input.requestId],
  });
  const request = context.projection.runtimeRequests.find(
    (candidate) => candidate.id === input.requestId,
  );
  if (request === undefined || !isOwnerApprovable(request.kind)) return undefined;
  if (!(yield* callerOwnsReportingThread(context.shell))) return undefined;
  const item = context.projection.turnItems.find(
    (candidate) => candidate.type === "approval_request" && candidate.requestId === input.requestId,
  );
  if (item?.type !== "approval_request" || item.fullAccessOverride !== undefined) return undefined;
  if (request.status !== "pending")
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: `The approval request is no longer pending (${request.status}).`,
    });
  return { ...context, request, item };
});
/** A field the chosen action needs. `null` counts as given, as in `beforeRunId: null`. */
const required = <A>(value: A | undefined, name: string) =>
  value === undefined
    ? Effect.fail(
        new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `This action needs \`${name}\`.`,
        }),
      )
    : Effect.succeed(value);
const writesThread = <P extends { readonly threadId?: ThreadId | undefined }, A, E, R>(
  handle: (params: P) => Effect.Effect<A, E, R>,
) => McpToolAccess.writesThreads((params: P) => [params.threadId], handle);

// The tool is hidden while the setting is off. A call that still arrives is refused here too.
const threadGroupsOn = McpInvocationContext.McpInvocationContext.pipe(
  Effect.flatMap((scope) =>
    scope.threadGroups === true
      ? Effect.void
      : Effect.fail(
          new OrchestratorMcpFailure({
            code: "capability_denied",
            message:
              "Thread groups is off on this machine. The user can turn it on in its Settings → Labs.",
          }),
        ),
  ),
);

export const layer = McpToolAccess.toLayer(ThreadToolkit, {
  t3_peer_report_to: peerReportTo,
  t3_peer_subscription: peerSubscription,
  t3_peer_reporters: peerReporters,
  run_scheduled_task_now: McpToolAccess.writesEnvironment((input) =>
    Effect.gen(function* () {
      const scheduler = yield* ScheduledTasks.ScheduledTaskService;
      const { tasks } = yield* scheduler.list().pipe(Effect.mapError(unavailable));
      const existing = yield* findScheduledTask(tasks, input.taskId);
      if (existing === undefined)
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message:
            "The scheduled task was not found. Find its scheduledTaskId with list_scheduled_tasks." +
            scheduledTaskNearMiss(tasks, input.taskId),
        });
      const { task, threadId, scriptCheck } = yield* scheduler
        .runNow({ id: existing.id })
        .pipe(
          Effect.mapError(
            (error) =>
              new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message }),
          ),
        );
      const scope = yield* McpInvocationContext.McpInvocationContext;
      return {
        taskId: task.id,
        threadId,
        ...(threadId === null
          ? {}
          : {
              link: McpInvocationContext.threadLinkFor(scope, threadId),
            }),
        ...(scriptCheck && { scriptCheck }),
        lastRunStatus:
          task.lastRunStatus === "succeeded" && (task.lastRunQueued || task.lastRunInProgress)
            ? "running"
            : task.lastRunStatus,
        ...(task.lastRunQueued ? { lastRunQueued: true } : {}),
        lastRunError: task.lastRunError,
        runCount: task.runCount,
        nextRunAt: task.nextRunAt,
      };
    }),
  ),
  t3_thread_search: McpToolAccess.readsHistory((input) =>
    Effect.gen(function* () {
      const { caller } = yield* readCaller();
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const threadSearch = yield* ThreadSearch.ThreadSearch;
      const { matches } = yield* threadSearch
        .searchThreads({ ...input, projectId: input.projectId ?? caller?.projectId })
        .pipe(Effect.mapError(unavailable));
      return {
        currentThreadId: scope.thread?.threadId ?? null,
        matches: matches.map((match) => ({
          ...match,
          link: McpInvocationContext.threadLinkFor(scope, match.threadId, match.title),
        })),
      };
    }),
  ),
  t3_thread_transfer: McpToolAccess.either(
    (input) => input.action === "status",
    McpToolAccess.reads((input) =>
      Effect.gen(function* () {
        const { projection } = yield* readThread(input.threadId, ["contextTransfers"]);
        return {
          transfers: projection.contextTransfers.map(
            ({ id, sourceThreadId, targetThreadId, status }) => ({
              id,
              sourceThreadId,
              targetThreadId,
              status,
            }),
          ),
        };
      }),
    ),
    McpToolAccess.writesThreads(
      (input) => [input.threadId, input.targetThreadId],
      (input) =>
        Effect.gen(function* () {
          const sourcePoint = input.sourcePoint ?? { type: "latest_stable" as const };
          const { threads, projection } = yield* readThread(input.threadId);
          const commandId = yield* newCommandId();
          if (input.action === "merge_back") {
            const targetThreadId = yield* required(input.targetThreadId, "targetThreadId");
            yield* readThread(targetThreadId);
            const result = yield* threads
              .dispatch({
                type: "thread.merge_back",
                commandId,
                sourceThreadId: projection.thread.id,
                targetThreadId,
                sourcePoint,
                createdBy: "agent",
                creationSource: "mcp",
              })
              .pipe(Effect.mapError(dispatchFailure));
            return { sequence: result.sequence, targetThreadId };
          }
          const targetThreadId = ThreadId.make(`${commandId}:fork`);
          const title = firstLineTitle(input.title);
          const result = yield* threads
            .dispatch({
              type: "thread.fork",
              commandId,
              sourceThreadId: projection.thread.id,
              targetThreadId,
              sourcePoint,
              ...(title === undefined ? {} : { title }),
              createdBy: "agent",
              creationSource: "mcp",
            })
            .pipe(Effect.mapError(dispatchFailure));
          return { sequence: result.sequence, targetThreadId };
        }),
    ),
  ),
  t3_thread_configure: McpToolAccess.either(
    (input) =>
      input.modelSelection === undefined &&
      input.compactBeforeCacheExpires === undefined &&
      input.compactAfterIdle === undefined &&
      input.compactionLimits === undefined &&
      input.planUsageOnly === undefined &&
      input.codexFunding === undefined &&
      input.codexQuotaWait === undefined &&
      input.priority === undefined &&
      input.autoSettle === undefined &&
      input.needsAttention === undefined &&
      input.reportTo === undefined &&
      input.reportToEnvironmentId === undefined &&
      input.subscribeTo === undefined &&
      input.subscriptionDeliverWithinMinutes === undefined &&
      input.reportOn === undefined &&
      input.foldChildren === undefined &&
      input.lead === undefined &&
      input.account === undefined,
    McpToolAccess.reads((input) =>
      Effect.gen(function* () {
        const { shell, projection, threads } = yield* readThread(input.threadId, [
          "providerThreads",
        ]);
        const { thread } = projection;
        const threadAccounts = yield* ThreadAccountService.ThreadAccounts;
        const accounts = yield* threadAccounts
          .state({ threadId: thread.id, modelSelection: thread.modelSelection })
          .pipe(Effect.orElseSucceed(() => null));
        // Fork: `state` clears a choice whose one-time move is over.
        const { accountChoice } = threadAccountMoveSent(thread.accountChoice)
          ? (yield* readThread(input.threadId, [])).projection.thread
          : thread;
        const chosen = threadAccountChoiceFor(accountChoice, thread.modelSelection.instanceId);
        const chosenAccount = chosen ? (yield* threadAccounts.describeChoice(chosen)).name : null;
        const pendingAccount =
          accounts === null ? null : yield* threadAccounts.pendingMove(thread.id);
        // Shares the router read `state` made.
        const current =
          accounts === null
            ? null
            : yield* threadAccounts
                .preview({
                  threadId: thread.id,
                  modelSelection: thread.modelSelection,
                  kind: "next",
                })
                .pipe(
                  Effect.map((next) => next?.current ?? null),
                  Effect.orElseSucceed(() => null),
                );
        return {
          threadId: thread.id,
          ...selectionResult(thread),
          runtimeMode: thread.runtimeMode,
          interactionMode: thread.interactionMode,
          compactBeforeCacheExpires: shell.compactOnce
            ? ("once" as const)
            : (thread.compactBeforeCacheExpires ?? null),
          compactAfterIdle: thread.compactAfterIdle ?? null,
          compactionLimits: yield* readThreadCompactionLimits(thread).pipe(
            Effect.mapError(unavailable),
          ),
          planUsageOnly: shell.planUsageOnly ?? false,
          ...(shell.codexFunding === undefined ? {} : { codexFunding: shell.codexFunding }),
          ...(shell.codexQuotaWait === undefined ? {} : { codexQuotaWait: shell.codexQuotaWait }),
          priority: thread.routerCoordinator === true,
          ...((yield* routerCoordinatorPending(projection)) ? { priorityPending: true } : {}),
          autoSettle: autoSettleChoiceOf(thread),
          ...(thread.needsAttention ? { needsAttention: thread.needsAttention } : {}),
          reportTo: thread.reportTo?.threadId ?? null,
          ...(thread.reportTo?.environmentId === undefined
            ? {}
            : { reportToEnvironmentId: thread.reportTo.environmentId }),
          ...(thread.reportTo ? { reportOn: reportOnChoiceOf(thread.reportTo) } : {}),
          foldChildren: thread.foldChildren !== false,
          lead: thread.lead === true,
          ...(yield* readSubscriptions(shell, threads)),
          ...(accounts === null
            ? {}
            : {
                account:
                  chosen && chosenAccount
                    ? {
                        account: chosenAccount,
                        waitWhenOut: threadAccountChoiceStalls(
                          chosen,
                          yield* Clock.currentTimeMillis,
                        ),
                      }
                    : null,
                ...(pendingAccount === null ? {} : { pendingAccount }),
                accounts: accounts.accounts.flatMap((account, _index, all) =>
                  account.routerAlias === undefined
                    ? []
                    : [
                        {
                          account:
                            ThreadAccountService.accountNamesIn(all)(account) ??
                            account.routerAlias,
                          ...(accounts.next === account.routerAlias ? { next: true } : {}),
                          ...(accounts.owner === account.routerAlias ? { owner: true } : {}),
                          ...(current === account.routerAlias ? { current: true } : {}),
                        },
                      ],
                ),
              }),
        };
      }),
    ),
    writesThread((input) =>
      Effect.gen(function* () {
        const {
          threads,
          projection: { thread },
        } = yield* readThread(input.threadId);
        yield* checkCodexFunding(
          input,
          Effect.flatMap(ServerSettingsService, (settings) =>
            settings.getSettings.pipe(Effect.mapError(unavailable)),
          ),
        );
        const requested = input.modelSelection;
        let modelSelection: ModelSelection | undefined;
        if (requested !== undefined) {
          const { caller, limits } = yield* readCaller();
          const callerRuntimeMode = limits.runtimeMode;
          const checkOptions = (
            provider: ServerProvider | undefined,
            model: string,
            picked: ModelSelection["options"],
          ) => {
            const held =
              thread.modelSelection.instanceId === (provider?.instanceId ?? requested.instanceId)
                ? thread.modelSelection
                : undefined;
            return refuseAgentModePick({
              callerRuntimeMode,
              picked,
              descriptors: providerOptionDescriptors(provider),
              held: held?.options,
            }).pipe(
              Effect.andThen(
                refuseUnverifiedAgentOption({
                  callerRuntimeMode,
                  picked,
                  descriptors: OrchestrationMcp.modelOptionDescriptors(provider, model),
                  held: held?.model === model ? held.options : undefined,
                }),
              ),
              Effect.as(picked),
            );
          };
          const cwd = thread.worktreePath ?? undefined;
          if (requested.instanceId === undefined || isModelFamilyAlias(requested.model)) {
            modelSelection = yield* OrchestrationMcp.resolveAdvertisedModelSelection(
              requested,
              cwd,
              (provider, model, options) =>
                (provider === undefined
                  ? Effect.succeed(options)
                  : OrchestrationMcp.validateModelOptions(provider, model, options)
                ).pipe(Effect.flatMap((picked) => checkOptions(provider, model, picked))),
              {
                preferredInstanceId: caller?.modelSelection.instanceId,
                isEnabledForProject: (instanceId) =>
                  threads.isProviderInstanceEnabledForProject({
                    projectId: thread.projectId,
                    instanceId,
                  }),
              },
            );
          } else {
            modelSelection = { ...requested, instanceId: requested.instanceId };
            if (requested.options?.length && callerRuntimeMode !== "full-access") {
              const providers = OrchestrationMcp.withWorkspaceModels(
                yield* (yield* ProviderRegistry.ProviderRegistry).getProviders,
                cwd,
              );
              yield* checkOptions(
                providers.find((provider) => provider.instanceId === requested.instanceId),
                requested.model,
                requested.options,
              );
            }
          }
        }
        let sequence: number | undefined;
        const forwarding = yield* PeerForwarding;
        const scope = yield* McpInvocationContext.McpInvocationContext;
        // Fork: reportOn alone changes when the current owner hears; null stops reporting.
        if (input.reportToEnvironmentId !== undefined && input.reportTo == null)
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "reportToEnvironmentId needs a reportTo thread id.",
          });
        const reportOn = input.reportOn ?? thread.reportTo?.on;
        const reportTo =
          input.reportTo === null
            ? null
            : input.reportTo === undefined && input.reportOn === undefined
              ? undefined
              : input.reportTo === undefined && reportOn === "never" && thread.reportTo != null
                ? { ...thread.reportTo, on: "never" as const }
                : yield* resolveReportTo({
                    ownerEnvironmentId:
                      input.reportTo === undefined
                        ? thread.reportTo?.environmentId
                        : input.reportToEnvironmentId,
                    inspectPeerOwner: (environmentId, threadId) =>
                      assertNotLinked(
                        { scope, caller: thread },
                        "use this environment's links",
                      ).pipe(
                        Effect.andThen(
                          forwarding.call(scope, PeerReportToTool, environmentId, {
                            threadId,
                            ...(reportOn === "never"
                              ? {}
                              : {
                                  reporterModes: {
                                    runtimeMode: thread.runtimeMode,
                                    interactionMode: thread.interactionMode,
                                  },
                                }),
                          }),
                        ),
                      ),
                    reportTo:
                      input.reportTo ??
                      thread.reportTo?.threadId ??
                      (yield* new OrchestratorMcpFailure({
                        code: "invalid_request",
                        message: "reportOn needs reportTo; this thread reports to no thread.",
                      })),
                    reportOn,
                    callerThreadId: (yield* readCaller()).caller?.id,
                    caller: yield* readCaller(),
                    threadId: thread.id,
                    threads,
                  });
        const subscribeTo =
          input.subscribeTo &&
          (yield* resolveSubscribeTo(input.subscribeTo, thread, yield* readCaller(), threads));
        if (
          subscribeTo !== undefined ||
          input.subscriptionDeliverWithinMinutes !== undefined ||
          input.compactBeforeCacheExpires !== undefined ||
          input.compactAfterIdle !== undefined ||
          input.compactionLimits !== undefined ||
          input.planUsageOnly !== undefined ||
          input.codexFunding !== undefined ||
          input.codexQuotaWait !== undefined ||
          input.priority !== undefined ||
          reportTo !== undefined ||
          input.foldChildren !== undefined ||
          input.lead !== undefined
        ) {
          const result = yield* threads
            .dispatch({
              type: "thread.metadata.update",
              threadId: thread.id,
              commandId: yield* newCommandId(),
              ...(input.compactBeforeCacheExpires === undefined
                ? {}
                : { compactBeforeCacheExpires: input.compactBeforeCacheExpires }),
              ...(input.compactAfterIdle === undefined
                ? {}
                : { compactAfterIdle: input.compactAfterIdle }),
              ...(input.compactionLimits === undefined
                ? {}
                : { compactionLimits: input.compactionLimits }),
              ...(input.planUsageOnly === undefined ? {} : { planUsageOnly: input.planUsageOnly }),
              ...(input.codexFunding === undefined ? {} : { codexFunding: input.codexFunding }),
              ...(input.codexQuotaWait === undefined
                ? {}
                : { codexQuotaWait: input.codexQuotaWait }),
              ...(input.priority === undefined ? {} : { routerCoordinator: input.priority }),
              ...(reportTo === undefined ? {} : { reportTo }),
              subscribeTo,
              subscriptionDeliverWithinMinutes: input.subscriptionDeliverWithinMinutes,
              ...(input.foldChildren === undefined ? {} : { foldChildren: input.foldChildren }),
              ...(input.lead === undefined ? {} : { lead: input.lead }),
            })
            .pipe(Effect.mapError(dispatchFailure));
          sequence = result.sequence;
        }
        if (input.autoSettle !== undefined) {
          const result = yield* threads
            .dispatch({
              type: "thread.auto-settle.set",
              threadId: thread.id,
              commandId: yield* newCommandId(),
              ...autoSettleFromChoice(input.autoSettle),
            })
            .pipe(Effect.mapError(dispatchFailure));
          sequence = result.sequence;
        }
        // Fork: after autoSettle, which clears the mark.
        if (input.needsAttention !== undefined) {
          const result = yield* threads
            .dispatch({
              type: "thread.metadata.update",
              threadId: thread.id,
              commandId: yield* newCommandId(),
              needsAttention: input.needsAttention,
            })
            .pipe(Effect.mapError(dispatchFailure));
          sequence = result.sequence;
        }
        let accountWarning: string | undefined;
        if (input.account !== undefined) {
          const result = yield* (yield* ThreadAccountService.ThreadAccounts).set({
            threadId: thread.id,
            account: input.account,
            ...(input.waitWhenOut === undefined ? {} : { stall: input.waitWhenOut }),
          });
          const work = yield* (yield* ThreadAccountService.ThreadAccounts).workBlockingMove(
            thread.id,
          );
          if (result === "pin-may-linger") {
            accountWarning = ROUTER_PIN_MAY_LINGER;
          } else if (work.length > 0) {
            accountWarning = backgroundWorkWaitNotice(work);
          }
          sequence ??= 0;
        }
        const self = scope.client === undefined && scope.thread?.threadId === thread.id;
        let selection;
        if (modelSelection !== undefined) {
          const type = modelSelectionCommandType(thread.providerInstanceId, modelSelection);
          const commandId = yield* newCommandId();
          const result = yield* threads
            .dispatch({
              type,
              threadId: thread.id,
              commandId,
              modelSelection,
            })
            .pipe(
              Effect.provideService(
                selfSelection,
                self ? { threadId: thread.id, commandId } : undefined,
              ),
              Effect.mapError(dispatchFailure),
            );
          sequence = result.sequence;
          const current = selectionResult((yield* readThread(thread.id, [])).projection.thread);
          selection = current;
          if (self && current.pendingModelSelection?.instanceId === modelSelection.instanceId) {
            const providers = yield* (yield* ProviderRegistry.ProviderRegistry).getProviders;
            const driver = (id: ModelSelection["instanceId"]) =>
              providers.find((p) => p.instanceId === id)?.driver;
            selection = {
              ...current,
              ...handoffRequest(
                driver(current.modelSelection.instanceId),
                driver(modelSelection.instanceId),
              ),
            };
          }
        }
        return {
          sequence: yield* required(
            sequence,
            "modelSelection`, `compactBeforeCacheExpires`, `compactAfterIdle`, `compactionLimits`, `priority`, `autoSettle`, `needsAttention`, `reportTo`, `subscribeTo` or `account",
          ),
          ...selection,
          ...(accountWarning === undefined ? {} : { accountWarning }),
        };
      }),
    ),
  ),
  t3_pending_request: McpToolAccess.either(
    (input) => input.action !== "respond",
    McpToolAccess.reads((input) =>
      Effect.gen(function* () {
        if (input.action === "list") {
          const { projection, shell } = yield* readThread(input.threadId, ["runtimeRequests"], {
            runtimeRequestStatuses: ["pending"],
          });
          const pending = projection.runtimeRequests;
          const approvals = (yield* callerOwnsReportingThread(shell))
            ? pending.filter((request) => isOwnerApprovable(request.kind))
            : [];
          return {
            requestIds: pending
              .filter((request) => request.kind === "user_input")
              .map((request) => request.id),
            ...(approvals.length === 0
              ? {}
              : { approvalRequestIds: approvals.map((request) => request.id) }),
          };
        }
        const requestId = yield* required(input.requestId, "requestId");
        const approval = yield* readOwnerApproval({ threadId: input.threadId, requestId });
        if (approval !== undefined)
          return {
            requestId,
            approval: {
              kind: approval.item.requestKind,
              ...(approval.item.prompt === undefined ? {} : { prompt: approval.item.prompt }),
              ...(approval.item.reason === undefined ? {} : { reason: approval.item.reason }),
            },
          };
        const { item } = yield* readQuestion({ threadId: input.threadId, requestId });
        return { requestId, questions: item.questions };
      }),
    ),
    writesThread((input) =>
      Effect.gen(function* () {
        const requestId = yield* required(input.requestId, "requestId");
        if (input.decision !== undefined) {
          const approval = yield* readOwnerApproval({ threadId: input.threadId, requestId });
          if (approval === undefined)
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message:
                "Only the thread's reportTo owner, running in full access, can decide its approvals; this request is not one it can decide.",
            });
          const result = yield* approval.threads
            .dispatch({
              type: "runtime-request.respond",
              threadId: approval.projection.thread.id,
              commandId: yield* newCommandId(),
              requestId,
              decision: input.decision,
            })
            .pipe(Effect.mapError(dispatchFailure));
          return { sequence: result.sequence };
        }
        const answers = yield* required(input.answers, "answers");
        const answeredBy = McpInvocationContext.callerThread(
          yield* McpInvocationContext.McpInvocationContext,
        );
        const { threads, projection, item } = yield* readQuestion({
          threadId: input.threadId,
          requestId,
        });
        const questionIds = new Set(item.questions.map((question) => question.id));
        const result = yield* threads
          .dispatch({
            type: "runtime-request.respond",
            threadId: projection.thread.id,
            commandId: yield* newCommandId(),
            requestId,
            answers: normalizeAnswerKeys(answers, questionIds),
            createdBy: "agent",
            creationSource: "mcp",
            ...(answeredBy === undefined ? {} : { answeredBy }),
          })
          .pipe(Effect.mapError(dispatchFailure));
        return { sequence: result.sequence };
      }),
    ),
  ),
  t3_submit_output: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const { scope, threads } = yield* readCaller();
      if (scope.thread === undefined) return yield* unavailable();
      return yield* threads
        .submitRunOutput({
          threadId: scope.thread.threadId,
          commandId: yield* newCommandId(),
          json: input.json,
        })
        .pipe(
          Effect.mapError((error) =>
            error._tag === "ThreadManagementRunOutputRejectedError"
              ? new OrchestratorMcpFailure({
                  code: "invalid_request",
                  // The agent wrote the value, so it is told what in it did not fit.
                  message: rejectionText(error),
                })
              : unavailable(),
          ),
        );
    }),
  ),
  t3_queue: McpToolAccess.either(
    (input) =>
      input.action === "list" ||
      input.action === "read" ||
      input.action === "pending" ||
      input.action === "receipt",
    McpToolAccess.reads((input) =>
      Effect.gen(function* () {
        if (input.action === "receipt") {
          const messageId = yield* required(input.messageId, "messageId");
          const { threads, projection } = yield* readThread(input.threadId, ["runs", "messages"], {
            messageIds: [messageId],
            messageRoles: ["user"],
            runForMessageId: messageId,
          });
          return yield* messageDeliveryReceipt(threads, projection, messageId).pipe(
            Effect.mapError(unavailable),
          );
        }
        const { threads, projection: queued } = yield* readThread(input.threadId, ["runs"], {
          runStatuses: ["queued"],
          ...(input.action === "pending"
            ? { pendingDeliveryPage: { fromOrdinal: input.cursor ?? 0, limit: input.limit ?? 20 } }
            : { inboxRuns: "hide" as const }),
        });
        if (input.action === "pending") {
          return pendingDeliveryPage(
            queued.thread.id,
            queued.runs,
            yield* DateTime.now,
            input.cursor,
            input.limit,
          );
        }
        const messages = yield* threads
          .getMessagesById(
            queued.thread.id,
            queued.runs.map((run) => run.userMessageId),
          )
          .pipe(Effect.mapError(unavailable));
        const projection = { runs: queued.runs, messages: [...messages.values()] };
        if (input.action === "list") {
          const runs = queuedRunsInDeliveryOrder(projection);
          const cursor = input.cursor ?? 0;
          const end = cursor + (input.limit ?? 20);
          return {
            items: runs.slice(cursor, end).flatMap((run) => {
              const entry = queueEntry(projection, run.id, 1000);
              return entry === undefined ? [] : [entry];
            }),
            nextCursor: end < runs.length ? end : null,
          };
        }
        const queuedRunId = yield* required(input.queuedRunId, "queuedRunId");
        return (
          queueEntry(projection, queuedRunId, 16000) ??
          (yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "The queued message was not found.",
          }))
        );
      }),
    ),
    writesThread((input) =>
      Effect.gen(function* () {
        const runId = yield* required(input.queuedRunId, "queuedRunId");
        switch (input.action) {
          case "edit": {
            const text = yield* required(input.text, "text");
            const { threads, projection } = yield* readThread(input.threadId);
            // An agent must not turn a person's queued message into a provider sign-out.
            const command = yield* ThreadMessageIntake.withQueuedAttachmentsOnSignOutText({
              type: "queued-run.edit",
              commandId: yield* newCommandId(),
              threadId: projection.thread.id,
              runId,
              text,
              requestedBy: "agent",
            }).pipe(
              Effect.mapError((error) =>
                error._tag === "EnvironmentAuthorizationError"
                  ? new OrchestratorMcpFailure({
                      code: "invalid_request",
                      message: "A queued message cannot be edited into a provider sign-out.",
                    })
                  : dispatchFailure(error),
              ),
            );
            const result = yield* threads.dispatch(command).pipe(Effect.mapError(dispatchFailure));
            return { sequence: result.sequence };
          }
          case "reorder": {
            const beforeRunId = yield* required(input.beforeRunId, "beforeRunId");
            return yield* dispatch(input.threadId, (common) => ({
              ...common,
              type: "queued-run.reorder",
              runId,
              beforeRunId,
            }));
          }
          case "start": {
            // Some prerequisites keep the message queued even when the command succeeds.
            const { scope, threads, projection } = yield* readThread(input.threadId);
            const threadId = projection.thread.id;
            const result = yield* threads
              .dispatch({
                type: "queued-run.start",
                commandId: yield* newCommandId(),
                threadId,
                runId,
                requestedBy: "agent",
              })
              .pipe(Effect.mapError(dispatchFailure));
            const observed = yield* observeRunReceipt(threads, { threadId, runId });
            const startOutcome = startupOutcomeInEnvironment(
              observed?.startOutcome,
              scope.client?.linked === true ? scope.environmentId : undefined,
            );
            return {
              sequence: result.sequence,
              queuedRunId: runId,
              status: runReceiptStatus(observed?.status ?? "queued", startOutcome),
              ...(startOutcome === undefined ? {} : { startOutcome }),
            };
          }
          case "promote_to_steer": {
            const targetRunId = yield* required(input.targetRunId, "targetRunId");
            return yield* dispatch(input.threadId, (common) => ({
              ...common,
              type: "queued-message.promote-to-steer",
              queuedRunId: runId,
              targetRunId,
              requestedBy: "agent",
            }));
          }
          default:
            return yield* dispatch(input.threadId, (common) => ({
              ...common,
              type: "queued-run.cancel",
              runId,
            }));
        }
      }),
    ),
  ),
  t3_thread_organize: writesThread((input) =>
    Effect.gen(function* () {
      if (input.resetWindow !== undefined && input.action !== "snooze_until_reset") {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "resetWindow only applies to snooze_until_reset.",
        });
      }
      const { threads, projection, caller } = yield* readThread(input.threadId);
      const common = { commandId: yield* newCommandId(), threadId: projection.thread.id };
      const byOwnAgent = caller?.id === projection.thread.id;
      if (input.action === "settle" || (input.action === "archive" && byOwnAgent)) {
        return yield* threads
          .closeThread({ ...common, action: input.action, byOwnAgent })
          .pipe(Effect.mapError(dispatchFailure));
      }
      let command: OrchestrationV2Command;
      switch (input.action) {
        case "snooze":
          command = {
            ...common,
            type: "thread.snooze",
            snoozedUntil: input.snoozedUntil ?? INDEFINITE_SNOOZE_UNTIL,
          };
          break;
        case "snooze_until_reset": {
          const { resetsAt } = yield* (yield* ThreadAccountService.ThreadAccounts).usageResetAt(
            projection.thread.id,
            input.resetWindow,
          );
          const result = yield* threads
            .dispatch({ ...common, type: "thread.snooze", snoozedUntil: resetsAt })
            .pipe(Effect.mapError(dispatchFailure));
          return { sequence: result.sequence, snoozedUntil: resetsAt };
        }
        case "unsnooze":
        case "unsettle":
          command = { ...common, type: `thread.${input.action}`, reason: "user" };
          break;
        case "mark_unread":
          command = { ...common, type: "thread.mark-unread" };
          break;
        case "pin": {
          // Always send a key, as the client does: the reducer ignores it for a
          // thread that is already pinned, and a projection read before this
          // command can be stale if an unpin commits in between.
          const orderKey = yield* topOfPinnedRunKey(threads);
          command = { ...common, type: "thread.pin", ...(orderKey ? { orderKey } : {}) };
          break;
        }
        default:
          command = { ...common, type: `thread.${input.action}` };
      }
      const result = yield* threads.dispatch(command).pipe(Effect.mapError(dispatchFailure));
      return { sequence: result.sequence };
    }),
  ),
  t3_thread_group: writesThread((input) =>
    Effect.gen(function* () {
      yield* threadGroupsOn;
      const { threads, projection } = yield* readThread(input.threadId);
      const common = { commandId: yield* newCommandId(), threadId: projection.thread.id };
      const current = projection.thread.group ?? null;
      if (input.action === "group" && !input.group) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "group requires `group` with an id and name.",
        });
      }
      // Repeating a call, or renaming the thread's own group, is safe. Moving is the user's call.
      if (input.action === "group" && current !== null && current.id !== input.group?.id) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `Thread is already in the group "${current.name}" (${current.id}). Use ungroup first to move it.`,
        });
      }
      const icon =
        input.group?.icon ?? (current?.id === input.group?.id ? current?.icon : undefined);
      const result = yield* threads
        .dispatch(
          input.action === "group" && input.group
            ? {
                ...common,
                type: "thread.group.set",
                group: { ...input.group, ...(icon ? { icon } : {}) },
                expectedGroup: current,
              }
            : { ...common, type: "thread.group.set", group: null },
        )
        .pipe(Effect.mapError(dispatchFailure));
      return { sequence: result.sequence };
    }),
  ),
});
