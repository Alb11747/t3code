import { offerFor, refuseVariant, switchKey } from "../SwitchOffer.fork.ts";
import * as CodexSampleUsage from "../../usage/CodexSampleUsage.ts";
import { codexRouteKey } from "../../usage/CodexRouteAdmission.fork.ts";
import {
  recordCodexSteers,
  type CodexSteerState,
  type CodexSteerUpdate,
} from "./CodexSteerReceipts.ts";
import * as DocumentText from "../../provider/DocumentText.ts";
import { brokenRuntimeError } from "../../provider/providerCompatibility.ts";
import {
  revertCodexThread,
  revertCodexThreadAfterTurn,
  revertCodexThreadFromKnownTurns,
} from "../../provider/CodexThreadRevert.ts";
import { historyResponseItems } from "@t3tools/provider-core/server/handoffBudget";
import { makeProviderTextDeltaCoalescer } from "./ProviderTextDeltaCoalescer.ts";
import {
  clampToProviderRetryWindow,
  providerRetryWindowExpired,
} from "./ProviderRetryWindow.fork.ts";
import {
  canSuggestPrompt,
  offerablePromptSuggestion,
  promptSuggestionSource,
  PROMPT_SUGGESTION_INSTRUCTION,
} from "@t3tools/provider-core/server/promptSuggestion";
import {
  mcpToolPresentation,
  type McpToolPresentation,
} from "../../provider/CodexToolPresentation.ts";
import {
  makeCodexTurnTokenUsageState,
  getCodexTurnAccumulator,
  accumulateCodexTurnTokenUsage,
  completeCodexTurnTokenUsage,
  type CodexTurnTokenUsageState,
} from "../../provider/CodexTurnTokenUsage.ts";
import type { ManagedServerProvider } from "@t3tools/provider-core/server/snapshot";
import type { CodexEffectiveRuntime } from "../../provider/CodexManagedRuntime.ts";
import { classifyCodexManagedError } from "../../provider/CodexManagedErrors.ts";
import {
  buildCodexInitializeParams,
  codexAppServerEnvironment,
  codexDefaultReasoningEffortOverride,
  makeCodexPluginSkillsReady,
  resolveCodexAppServerArgs,
} from "../../provider/CodexProvider.ts";
import {
  codexRateLimitsToUpdate,
  mergeCodexRateLimits,
  codexUsageLimitResetAt,
  codexMessageResetAt,
  codexTimeZone,
  type CodexRateLimitSnapshot,
} from "../../provider/codexUsageLimits.ts";
import { mcpServerVariableRecord, type ResolvedMcpServer } from "@t3tools/contracts/agentTools";
import {
  ThreadId,
  type TurnItemId,
  type ProviderThreadId,
  type ProviderTurnId,
} from "@t3tools/contracts/baseSchemas";
import type { ChatAttachment } from "@t3tools/contracts/chatAttachment";
import { DEFAULT_COMPACTION_REMINDER_TOKENS } from "@t3tools/contracts/compactionLimits.fork";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  isOrchestrationV2WorkActive,
  OrchestrationV2ProviderGoal,
  parseGoalCommand,
  type OrchestrationV2GoalCommand,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2ExecutionNode,
  type OrchestrationV2PlanArtifact,
  type OrchestrationV2ProviderFailure,
  type OrchestrationV2ProviderRetry,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2PlanStep,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2Subagent,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderMcpSignInError } from "@t3tools/contracts/provider";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type {
  ProviderUserInputAnswers,
  ProviderApprovalDecision,
  ProviderApprovalOption,
  ProviderApprovalPushHooks,
  ProviderRequestKind,
  RuntimeMode,
} from "@t3tools/contracts/providerPolicy";
import { ProviderSetupError } from "@t3tools/contracts/providerSetup";
import type {
  ServerProviderAuth,
  ServerProviderCompatibilityAdvisory,
  ServerProviderModel,
} from "@t3tools/contracts/server";
import {
  type AgentFeedbackMode,
  type CodexMcpToolApproval,
  codexMcpToolApprovalKey,
  CodexSettings,
  codexCreditBlockDisabledOf,
} from "@t3tools/contracts/settings";
import { imageMimeTypeFromBytes } from "@t3tools/shared/image";
import {
  expandAssistantCitationsForProvider,
  userTextOfExpandedCitations,
} from "@t3tools/shared/assistantCitations";
import { SKILL_MENTION_PATTERN } from "@t3tools/shared/composerInlineTokens";
import { trackAgentProcess, AgentScope } from "@t3tools/shared/AgentScope";
import * as HostProcess from "@t3tools/shared/HostProcess";
import {
  COMPUTER_USE_TOOL_SOURCE,
  dynamicToolSurface,
  dynamicToolTitle,
} from "@t3tools/shared/toolActivity";
import { getModelSelectionStringOptionValue, modelSelectionsEqual } from "@t3tools/shared/model";
import {
  appendGeneratedImageEmbeds,
  generatedMediaEmbed,
} from "@t3tools/shared/generatedImageMarkdown";
import { parseSemver } from "@t3tools/shared/semver";
import { quoteGitPatchPath } from "@t3tools/shared/gitPatchPath";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import { mcpToolResultOutput } from "@t3tools/shared/toolOutput";
import { terminalOutputPlainText } from "@t3tools/shared/terminalOutput";
import { oauthCallbackUrl } from "@t3tools/shared/oauthCallback";
import * as CodexClient from "effect-codex-app-server/client";
import * as CodexErrors from "effect-codex-app-server/errors";
import * as CodexSchema from "effect-codex-app-server/schema";
import * as Cause from "effect/Cause";
import * as Digest from "effect/crypto/Digest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Function from "effect/Function";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as FeatureFlags from "@t3tools/shared/FeatureFlags";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import {
  attachmentFileExtension,
  resolveAttachmentPath,
  resolveAttachmentPathById,
} from "../../attachmentStore.ts";
import * as PortScanner from "../../preview/PortScanner.ts";
import * as WindowsProcessEnvironment from "../../process/windowsProcessEnvironment.ts";
import { getCodexServiceTierOptionValue } from "../../codexModelOptions.ts";
import { ServerConfig } from "../../config.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { ServerSettingsService } from "../../serverSettings.ts";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import {
  codexSoundDeliveryFailure,
  codexSoundResult,
  codexSoundText,
  isCodexSoundTool,
  saveCodexSound,
  type CodexSoundClip,
} from "../../provider/CodexSound.ts";
import {
  codexAudioExtensions,
  codexDecodedAudioBudget,
  codexDecodedAudioBytes,
  isCodexAudio,
} from "../../provider/CodexAudio.ts";
import {
  buildCodexAdditionalContext,
  buildCodexAttachedTextContext,
  CODEX_ATTACHED_TEXT_MAX_BYTES,
} from "../../provider/CodexDeveloperInstructions.ts";
import {
  describeMcpElicitation,
  persistableCodexMcpTool,
  toMcpElicitationResponse,
} from "../../provider/CodexMcpElicitation.ts";
import {
  codexComposerPredictionSetting,
  isDirectUserPrompt,
  makeCodexComposerPredictor,
} from "../../provider/CodexComposerPredictions.fork.ts";
import {
  codexKeyAllowsCredits,
  codexKeysDifferOnlyInMarks,
  codexRouterHeaderKey,
  codexRouterHeaderKeyFromConfig,
  codexThreadRoute,
  type CodexRouterHeaderKey,
} from "../../provider/CodexRouterHeaders.fork.ts";
import {
  codexHomeLaunchArgs,
  materializeCodexShadowHome,
  resolveCodexHomeLayout,
  withCodexSqliteHome,
} from "../../provider/Drivers/CodexHomeLayout.ts";
import {
  boundProviderEventForLogging,
  shouldPersistProviderEvent,
} from "../../provider/EventNdjsonLogger.ts";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import { resolveCodexLaunchArgs } from "../../provider/codexLaunchArgs.ts";
import * as HubModelAliases from "../../provider/HubModelAliases.fork.ts";
import {
  mergeProviderInstanceEnvironment,
  withVendorCliInstallPath,
} from "@t3tools/provider-core/server/instanceEnvironment";
import * as McpProviderSession from "@t3tools/provider-core/server/mcpSession";
import { resolveT3McpToolId } from "@t3tools/shared/t3McpToolPresentation";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import {
  MCP_APP_EXTENSION_ID,
  MCP_APP_MIME_TYPE,
  MCP_APP_OUTPUT_KEY,
  MCP_APP_RESOURCE_SCHEME,
} from "@t3tools/shared/mcpApp";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import { snapshotMcpApp } from "../../mcpApps/McpAppSnapshot.ts";
import {
  ProviderAdapterDriverCreateError,
  type ProviderAdapterDriverCreateInput,
} from "@t3tools/provider-core/server/adapterDriver";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { backgroundWorkNotification } from "@t3tools/provider-core/server/notification";
import {
  makeProviderFailure,
  makeProviderFailureTurnItem,
  makeProviderRetryTurnItem,
  PROVIDER_RETRY_BUDGET_MS,
} from "@t3tools/provider-core/server/failure";
import { turnScopedSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";
import {
  isProviderNativeImageAttachment,
  providerMessageTextWithAttachmentPaths,
} from "@t3tools/provider-core/server/attachmentPrompt";
import {
  makeSubagentChildThread,
  makeSubagentConversationArtifacts,
  subagentThreadTitle,
} from "@t3tools/provider-core/server/subagentProjection";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { buildWorkspaceInstructions } from "@t3tools/provider-core/server/runtimeInstructions";

import {
  CODEX_DRIVER_KIND,
  CodexAppServerClientFactory,
  codexViewedIdlePolicy,
  CodexProviderCapabilities,
  type CodexAppServerClientFactoryShape,
  type CodexAppServerClientOpenInput,
  enabledSkillNames,
} from "./CodexAdapterSupport.ts";
import * as CompactionLoop from "./CodexCompactionLoop.fork.ts";
import { makeMcpReconnect } from "./CodexMcpReconnect.fork.ts";
import {
  CodexAdmissionConfigUnavailableError,
  makeCodexWorkspaceFunding,
} from "./CodexWorkspaceFunding.fork.ts";
import { codexFailureRetryable, codexOverloadRetryDelayMs } from "./CodexRetryPolicy.fork.ts";
import { claudeGatewayQuotaFailure as gatewayQuotaFailure } from "./claudeGatewayQuota.fork.ts";
import { providerLow } from "../ProviderLow.fork.ts";
import { prepareCompactionNotice } from "./compactionReminder.fork.ts";

const CODEX_PROVIDER = CODEX_DRIVER_KIND;
// Settle the native turn before the session manager stops the entire run at 15 minutes.
const CODEX_CAPACITY_RETRY_BUDGET_MS = 14 * 60_000;
// How long Stop waits for Codex to end the turn before the user is offered Force stop.
const CODEX_STOP_CONFIRM_TIMEOUT_MS = 10_000;

type CodexFileChangeKinds = Readonly<Record<string, CodexSchema.V2PatchChangeKind>>;

// Codex cannot edit a goal; setting "edit <text>" would replace the current one.
function parseCodexGoalCommand(
  message: Parameters<typeof parseGoalCommand>[0],
): OrchestrationV2GoalCommand | null {
  const command = parseGoalCommand(message);
  return command?.type === "set" && /^edit\s/iu.test(command.objective)
    ? { type: "show" }
    : command;
}

// Always quoted, so whitespace in a path stays inside its token.
function quotedPatchPath(path: string): string {
  const quoted = quoteGitPatchPath(path);
  return quoted.startsWith('"') ? quoted : `"${quoted}"`;
}

// Diff parsers split at Git headers once one exists, so each file of a multi-file patch needs its own.
function codexFileChangePatch(changes: ReadonlyArray<CodexSchema.V2FileUpdateChange>): string {
  return changes
    .map(({ path, kind, diff }) => {
      const oldPath = path;
      const newPath = (kind.type === "update" && kind.move_path) || path;
      // Without Git's rename headers, Pierre shows a move as an edit of the new path.
      const rename =
        newPath === oldPath
          ? ""
          : `similarity index ${/^@@/m.test(diff) ? 0 : 100}%\nrename from ${quoteGitPatchPath(oldPath)}\nrename to ${quoteGitPatchPath(newPath)}\n`;
      const git = `diff --git ${quotedPatchPath(`a/${oldPath}`)} ${quotedPatchPath(`b/${newPath}`)}\n${rename}`;
      if (kind.type === "update" && diff.startsWith("diff --git ")) return diff;
      if (kind.type === "update" && diff.startsWith("--- ")) return `${git}${diff}`;
      let hunks = diff;
      // Codex records added and deleted files as their raw contents; Git gives an empty one no hunk.
      if (kind.type !== "update" && diff.length > 0) {
        const lines = diff.split("\n");
        const hasFinalNewline = diff.endsWith("\n");
        if (hasFinalNewline) lines.pop();
        const added = kind.type === "add";
        const range = `1,${lines.length}`;
        hunks = `@@ -${added ? "0,0" : range} +${added ? range : "0,0"} @@\n${lines.map((line) => `${added ? "+" : "-"}${line}`).join("\n")}\n${hasFinalNewline ? "" : "\\ No newline at end of file\n"}`;
      }
      const before = kind.type === "add" ? "/dev/null" : quotedPatchPath(`a/${oldPath}`);
      const after = kind.type === "delete" ? "/dev/null" : quotedPatchPath(`b/${newPath}`);
      const mode =
        kind.type === "update"
          ? ""
          : `${kind.type === "add" ? "new" : "deleted"} file mode 100644\n`;
      return `${git}${mode}--- ${before}\n+++ ${after}\n${hunks}`;
    })
    .map((section) => (section.endsWith("\n") ? section : `${section}\n`))
    .join("");
}

// The prompt states the operation being approved; Codex's `reason` goes to the item's `reason`.
function codexFileChangeApprovalPrompt(input: {
  readonly grantRoot?: string | null;
  readonly fileChanges?: CodexFileChangeKinds;
}): string | undefined {
  const entries = Object.entries(input.fileChanges ?? {}).toSorted(([left], [right]) =>
    left.localeCompare(right),
  );
  // The card scrolls, so every path is listed.
  const described = entries.map(([path, change]) => {
    const movePath = change.type === "update" ? change.move_path : undefined;
    return movePath ? `${change.type} ${path} -> ${movePath}` : `${change.type} ${path}`;
  });
  const grantRoot = input.grantRoot?.trim();
  return [...described, ...(grantRoot ? [`write ${grantRoot}`] : [])].join("\n") || undefined;
}

function codexCommandApprovalPrompt(
  input: Pick<
    CodexSchema.CommandExecutionRequestApprovalParams,
    "command" | "cwd" | "networkApprovalContext"
  >,
): string | undefined {
  const network = input.networkApprovalContext;
  return (
    [
      ...(input.command?.trim() ? [input.command] : []),
      ...(input.cwd?.trim() ? [`cwd ${input.cwd}`] : []),
      ...(network ? [`network ${network.protocol} ${network.host}`] : []),
    ].join("\n") || undefined
  );
}

function codexFileSystemPathLabel(path: CodexSchema.V2FileSystemPath): string {
  if (path.type === "path") return path.path;
  if (path.type === "glob_pattern") return path.pattern;
  const special = path.value;
  switch (special.kind) {
    case "root":
      return "/ (entire filesystem)";
    case "slash_tmp":
      return "/tmp";
    case "tmpdir":
      return "temporary directory";
    case "minimal":
      return "minimal system paths";
    case "project_roots":
      return ["project roots", special.subpath].filter(Boolean).join("/");
    case "unknown":
      return [special.path, special.subpath].filter(Boolean).join("/") || "unknown path";
  }
}

function codexPermissionsApprovalPrompt(
  permissions: CodexSchema.PermissionsRequestApprovalParams["permissions"],
): string | undefined {
  // Codex may list a path both in the legacy `read`/`write` lists and in `entries`.
  const lines = new Set<string>();
  for (const access of ["read", "write"] as const) {
    for (const path of permissions.fileSystem?.[access] ?? []) lines.add(`${access} ${path}`);
  }
  for (const entry of permissions.fileSystem?.entries ?? []) {
    lines.add(`${entry.access} ${codexFileSystemPathLabel(entry.path)}`);
  }
  if (permissions.network?.enabled) lines.add("network");
  return [...lines].join("\n") || undefined;
}

export function normalizeCodexThreadLoadModelSelection(selection: ModelSelection): ModelSelection {
  // Codex applies effort on turn/start; resume discards its pinned request effort.
  const { options, ...rest } = selection;
  const loadOptions = options?.filter((option) => option.id !== "reasoningEffort");
  return { ...rest, ...(loadOptions?.length ? { options: loadOptions } : {}) };
}

// Reasoning-effort changes preserve the tokenizer and context window; other changes need fresh telemetry.
function canReuseCodexContextUsage(previous: ModelSelection, next: ModelSelection): boolean {
  return modelSelectionsEqual(
    {
      ...previous,
      options: (previous.options ?? []).filter((option) => option.id !== "reasoningEffort"),
    },
    { ...next, options: (next.options ?? []).filter((option) => option.id !== "reasoningEffort") },
  );
}

export function codexProviderTurnTokenUsage(
  tokenUsage: CodexSchema.V2ThreadTokenUsageUpdatedNotification["tokenUsage"],
  updatedAt: string,
) {
  return {
    usedTokens: Math.max(0, tokenUsage.last.totalTokens),
    maxTokens: tokenUsage.modelContextWindow ?? null,
    inputTokens: Math.max(0, tokenUsage.last.inputTokens),
    cachedInputTokens: Math.max(0, tokenUsage.last.cachedInputTokens),
    outputTokens: Math.max(0, tokenUsage.last.outputTokens),
    reasoningOutputTokens: Math.max(0, tokenUsage.last.reasoningOutputTokens),
    updatedAt,
  };
}
const CODEX_ASSISTANT_DELTA_FLUSH_INTERVAL_MS = 50;
// Plan flushes store three copies; use the client's assistant-text cadence.
const CODEX_PLAN_DELTA_FLUSH_INTERVAL_MS = 400;
const CodexBackgroundTerminalTerminateResponse = Schema.Struct({
  terminated: Schema.Boolean,
});
const CodexBackgroundTerminalsListResponse = Schema.Struct({
  data: Schema.Array(
    Schema.Struct({
      processId: Schema.String,
    }),
  ),
  nextCursor: Schema.NullOr(Schema.String),
});
type CodexBackgroundTerminalsListPage = typeof CodexBackgroundTerminalsListResponse.Type;
const decodeCodexBackgroundTerminalTerminateResponse = Schema.decodeUnknownEffect(
  CodexBackgroundTerminalTerminateResponse,
);
const decodeCodexBackgroundTerminalsListResponse = Schema.decodeUnknownEffect(
  CodexBackgroundTerminalsListResponse,
);
// Initialize normally answers in under a second; leave room for a slow first launch.
const CODEX_INITIALIZE_TIMEOUT = "30 seconds";
const CodexThreadSampleResponse = Schema.Struct({ text: Schema.NullOr(Schema.String) });
const decodeCodexThreadSampleResponse = Schema.decodeUnknownEffect(CodexThreadSampleResponse);
const decodeCodexCatalogJson = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Unknown));
// Fork: the size a sample's request used; Codex 0.178 reports it on `thread/sample`.
const decodeCodexCompactionLoopSample = Schema.decodeUnknownEffect(
  Schema.Struct({
    sourceTurnId: Schema.String,
    inputTokens: Schema.optional(Schema.NullOr(Schema.Number)),
  }),
);
const CODEX_CLIENT_CAPABILITIES = {
  experimentalApi: true,
  optOutNotificationMethods: ["turn/diff/updated"],
  extensions: { [MCP_APP_EXTENSION_ID]: { mimeTypes: [MCP_APP_MIME_TYPE] } },
} as const;

function toProtocolError(
  detail: string,
  payload?: unknown,
): ProviderAdapter.ProviderAdapterProtocolError {
  return new ProviderAdapter.ProviderAdapterProtocolError({
    driver: CODEX_PROVIDER,
    detail,
    ...(payload === undefined ? {} : { payload }),
  });
}

const CODEX_THREAD_IN_USE_MESSAGE =
  "This conversation is open in another Codex client, such as the Codex app, the Codex CLI, or an IDE extension. Codex lets one client write to a conversation at a time. Quit that client, then send your message again.";

const isCodexAppServerRequestError = Schema.is(CodexErrors.CodexAppServerRequestError);

// Codex holds a per-thread writer lock for as long as a thread stays loaded in
// any app-server sharing the same CODEX_HOME, and reports a conflict this way.
function isCodexActiveWriterError(error: unknown): boolean {
  return (
    isCodexAppServerRequestError(error) &&
    error.code === -32600 &&
    error.errorMessage.includes("already has an active writer")
  );
}

// How a Codex without goals answers a goal request: the feature is off, or the method is unknown.
function isCodexGoalsUnsupportedError(error: unknown): boolean {
  return (
    isCodexAppServerRequestError(error) &&
    (error.code === -32601 ||
      (error.code === -32600 &&
        (error.errorMessage === "goals feature is disabled" ||
          error.errorMessage.startsWith("Invalid request: unknown variant"))))
  );
}

function isCodexThreadNotFoundError(error: unknown): boolean {
  return (
    isCodexAppServerRequestError(error) &&
    error.code === -32600 &&
    error.errorMessage.startsWith("thread not found:")
  );
}

function codexTimestamp(seconds: number | null | undefined): DateTime.Utc {
  return seconds === null || seconds === undefined
    ? DateTime.nowUnsafe()
    : DateTime.makeUnsafe(seconds * 1000);
}

function codexUserMessageText(content: ReadonlyArray<CodexSchema.V2UserInput>): string {
  return content
    .flatMap((item) => (item.type === "text" ? [item.text] : []))
    .join("\n")
    .trim();
}

function mapCodexTurnStatus(
  status: CodexSchema.V2TurnStatus,
): OrchestrationV2ProviderTurn["status"] {
  switch (status) {
    case "completed":
      return "completed";
    case "interrupted":
      return "interrupted";
    case "failed":
      return "failed";
    case "inProgress":
      return "running";
  }
}

function providerTurnStatusToTerminal(
  status: OrchestrationV2ProviderTurn["status"],
): Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }>["status"] {
  switch (status) {
    case "completed":
      return "completed";
    case "interrupted":
      return "interrupted";
    case "failed":
      return "failed";
    case "cancelled":
      return "cancelled";
    case "pending":
    case "running":
      return "failed";
  }
}

function codexItemStatus(status: "inProgress" | "completed" | "failed" | "declined"): {
  readonly node: OrchestrationV2ExecutionNode["status"];
  readonly turnItem: OrchestrationV2TurnItem["status"];
  readonly completed: boolean;
} {
  switch (status) {
    case "inProgress":
      return { node: "running", turnItem: "running", completed: false };
    case "completed":
      return {
        node: "completed",
        turnItem: "completed",
        completed: true,
      };
    case "failed":
      return { node: "failed", turnItem: "failed", completed: true };
    case "declined":
      return {
        node: "cancelled",
        turnItem: "cancelled",
        completed: true,
      };
  }
}

/**
 * The composers let a skill be typed with any currency sigil (`€review`), but
 * Codex only parses `$name` as a skill mention.
 */
function codexSkillMentionText(text: string): string {
  return text.replace(SKILL_MENTION_PATTERN, "$1$$$2");
}

function mentionsCodexSkill(text: string, skillNames: ReadonlySet<string>): boolean {
  return text.matchAll(SKILL_MENTION_PATTERN).some((match) => skillNames.has(match[2] ?? ""));
}

/** A skill named only in a quoted reply is not invoked. Quotes are removed only after a match. */
function steerInvokesCodexSkill(text: string, skillNames: ReadonlySet<string>): boolean {
  return (
    mentionsCodexSkill(text, skillNames) &&
    mentionsCodexSkill(userTextOfExpandedCitations(text), skillNames)
  );
}

const BACKGROUND_COMMAND_DETAIL_COMMAND_MAX_LENGTH = 200;
const BACKGROUND_COMMAND_DETAIL_OUTPUT_TAIL_MAX_LENGTH = 1_000;

function codexBackgroundCommandDetail(item: {
  readonly command: string;
  readonly exitCode?: number | null | undefined;
  readonly aggregatedOutput?: string | null | undefined;
}): string {
  // Codex rejects a turn/start with a lone surrogate and never answers it, so cut on code points.
  let commandEnd = BACKGROUND_COMMAND_DETAIL_COMMAND_MAX_LENGTH;
  const finalCommandUnit = item.command.charCodeAt(commandEnd - 1);
  if (finalCommandUnit >= 0xd800 && finalCommandUnit <= 0xdbff) commandEnd -= 1;
  const command =
    item.command.length > BACKGROUND_COMMAND_DETAIL_COMMAND_MAX_LENGTH
      ? `${item.command.slice(0, commandEnd)}...`
      : item.command;
  const exit =
    item.exitCode === null || item.exitCode === undefined ? "" : ` (exit ${item.exitCode})`;
  const output = (item.aggregatedOutput ?? "").trimEnd();
  let outputStart = output.length - BACKGROUND_COMMAND_DETAIL_OUTPUT_TAIL_MAX_LENGTH;
  const firstOutputUnit = output.charCodeAt(outputStart);
  if (firstOutputUnit >= 0xdc00 && firstOutputUnit <= 0xdfff) outputStart += 1;
  const outputTail = outputStart > 0 ? `...${output.slice(outputStart)}` : output;
  const header = `Background command completed${exit}: ${command}`;
  return outputTail.length === 0 ? header : `${header}\n\nOutput tail:\n${outputTail}`;
}

// Codex spawns can omit the prompt, which registers as an empty string.
function codexNativeSubagentLabel(task: OrchestrationV2Subagent): string | undefined {
  return task.title?.trim() || task.prompt.trim() || undefined;
}

function codexNativeSubagentDetail(task: OrchestrationV2Subagent): string {
  const header = `Subagent ${task.status}: ${codexNativeSubagentLabel(task) ?? task.id}`;
  return task.result == null || task.result.length === 0
    ? header
    : `${header}\n\nResult:\n${task.result}`;
}

export interface CodexDynamicToolProjection extends McpToolPresentation {
  readonly toolName: string;
  readonly title?: string;
  readonly input: unknown;
  readonly output?: unknown;
  readonly status: OrchestrationV2TurnItem["status"];
}

function codexMcpToolOutput(
  item: Extract<CodexDynamicToolItem, { readonly type: "mcpToolCall" }>,
): unknown | undefined {
  const resultOutput =
    item.result == null
      ? undefined
      : isCodexSoundTool(item)
        ? codexSoundText(item.result)
        : mcpToolResultOutput(item.result);

  if (item.error === null || item.error === undefined) {
    return resultOutput;
  }
  return resultOutput === undefined
    ? { error: item.error.message }
    : { error: item.error.message, result: resultOutput };
}

// A hung MCP resource read must not hold run ingestion open.
const MCP_APP_CAPTURE_TIMEOUT = "20 seconds";
// Session setup is bounded by one window. Public starts keep ownership across several checks.
const CODEX_APP_SERVER_REQUEST_DEADLINE = "2 minutes";
/** Admission's launch config read gets the same bound as a session's initialize plus request. */
export const CODEX_LAUNCH_READ_DEADLINE = "150 seconds";
const CODEX_START_CONFIRMATION_CHECKS = 3;

class CodexAppServerUnresponsiveError extends Schema.TaggedError<CodexAppServerUnresponsiveError>()(
  "CodexAppServerUnresponsiveError",
  { method: Schema.String, checks: Schema.optionalKey(Schema.Int) },
) {
  override get message() {
    if (this.checks !== undefined) {
      return "Codex did not confirm the turn start after three checks over six minutes. Check the thread for work that may have started before retrying.";
    }
    return `Codex app-server did not answer ${this.method} within ${CODEX_APP_SERVER_REQUEST_DEADLINE}.`;
  }
}

class CodexAppServerRetiredError extends Schema.TaggedError<CodexAppServerRetiredError>()(
  "CodexAppServerRetiredError",
  {},
) {
  override get message() {
    return "Codex app-server was retired and accepts no new work.";
  }
}

function codexMcpAppResourceUri(item: CodexDynamicToolItem): string | undefined {
  if (item.type !== "mcpToolCall") return undefined;
  const uri = item.mcpAppUi?.resourceUri ?? item.mcpAppResourceUri ?? item.appContext?.resourceUri;
  return typeof uri === "string" && uri.startsWith(MCP_APP_RESOURCE_SCHEME) ? uri : undefined;
}

const CODEX_IMAGE_DATA_URL = /^data:(image\/[a-z0-9.+-]+);base64,([A-Za-z0-9+/=]+)$/i;

function codexDynamicToolOutput(
  item: Extract<CodexDynamicToolItem, { readonly type: "dynamicToolCall" }>,
): unknown | undefined {
  if (item.contentItems !== null && item.contentItems !== undefined) {
    return item.contentItems.map((content) => {
      if (content.type !== "inputImage") return content;
      const match = CODEX_IMAGE_DATA_URL.exec(content.imageUrl);
      return match?.[1] && match[2]
        ? { type: "image", mimeType: match[1].toLowerCase(), data: match[2] }
        : content;
    });
  }
  return item.success === false ? { success: false } : undefined;
}

const projectCodexDynamicToolItem = Effect.fn("CodexAdapter.projectDynamicToolItem")(function* (
  item: CodexDynamicToolItem,
): Effect.fn.Return<CodexDynamicToolProjection, never, Digest.Digest> {
  const output =
    item.type === "mcpToolCall" ? codexMcpToolOutput(item) : codexDynamicToolOutput(item);
  const toolName =
    item.type === "mcpToolCall"
      ? `${item.server}.${item.tool}`
      : [trimText(item.namespace), item.tool].filter(Boolean).join(".");
  const presentation: McpToolPresentation =
    item.type === "mcpToolCall" ? yield* mcpToolPresentation(item) : {};
  const title =
    dynamicToolTitle(toolName, item.arguments, presentation.title) ?? presentation.title;
  const toolSurface = presentation.toolSurface ?? dynamicToolSurface(toolName, item.arguments);
  const toolSource =
    toolSurface === "computer" && presentation.toolSource?.kind !== "computer"
      ? COMPUTER_USE_TOOL_SOURCE
      : presentation.toolSource;
  const projection: CodexDynamicToolProjection = {
    ...presentation,
    ...(toolSurface ? { toolSurface } : {}),
    ...(toolSource ? { toolSource } : {}),
    toolName,
    ...(title ? { title } : {}),
    input: item.arguments,
    status: codexItemStatus(item.status).turnItem,
  };
  return output === undefined ? projection : { ...projection, output };
});

function codexNativeItemRef(nativeItemId: string) {
  return {
    driver: CODEX_PROVIDER,
    nativeId: nativeItemId,
    strength: "strong" as const,
  };
}

function trimText(value: string | null | undefined): string | undefined {
  const trimmed = value?.trim();
  return trimmed && trimmed.length > 0 ? trimmed : undefined;
}

function nonEmptyText(value: string | null | undefined, fallback: string): string {
  return trimText(value) ?? fallback;
}

function codexPlanStepStatus(
  status: CodexSchema.V2TurnPlanStepStatus,
): OrchestrationV2PlanStep["status"] {
  switch (status) {
    case "completed":
      return "completed";
    case "inProgress":
      return "running";
    case "pending":
      return "pending";
  }
}

function approvalDecisionToLegacyReviewDecision(
  decision: ProviderApprovalDecision,
): CodexSchema.ReviewDecision {
  switch (decision) {
    case "accept":
      return "approved";
    case "acceptForSession":
    case "acceptAlways":
      return "approved_for_session";
    case "decline":
      return { denied: { rejection: "User declined the request." } };
    case "cancel":
      return "abort";
  }
}

function providerRequestKindFromPermissions(
  permissions: CodexSchema.PermissionsRequestApprovalParams["permissions"],
): ProviderRequestKind {
  // Codex leaves the legacy `read`/`write` lists out when a path is a glob or
  // special path, and is replacing them with `entries`.
  const requests = (access: "read" | "write") =>
    (permissions.fileSystem?.[access]?.length ?? 0) > 0 ||
    permissions.fileSystem?.entries?.some((entry) => entry.access === access);
  if (requests("write")) {
    return "file-change";
  }
  if (requests("read")) {
    return "file-read";
  }
  return "command";
}

function permissionsResponseFromDecision(input: {
  readonly decision: ProviderApprovalDecision;
  readonly permissions: CodexSchema.PermissionsRequestApprovalParams["permissions"];
}): CodexSchema.PermissionsRequestApprovalResponse {
  if (input.decision !== "accept" && input.decision !== "acceptForSession") {
    return { permissions: {}, scope: "turn" };
  }

  return {
    permissions: input.permissions,
    scope: input.decision === "acceptForSession" ? "session" : "turn",
  };
}

function answerValueToStrings(value: unknown): ReadonlyArray<string> {
  if (Array.isArray(value)) {
    return value.map((item) => String(item));
  }
  if (typeof value === "string") {
    return [value];
  }
  if (value === null || value === undefined) {
    return [];
  }
  if (typeof value === "number" || typeof value === "boolean") {
    return [String(value)];
  }
  return [JSON.stringify(value)];
}

function toCodexUserInputAnswers(
  answers: ProviderUserInputAnswers,
  nativeQuestionIds: ReadonlyMap<string, string>,
): CodexSchema.ToolRequestUserInputResponse["answers"] {
  return Object.fromEntries(
    Object.entries(answers).flatMap(([questionId, value]) => {
      const nativeId = nativeQuestionIds.get(questionId);
      return nativeId === undefined
        ? []
        : [[nativeId, { answers: [...answerValueToStrings(value)] }]];
    }),
  );
}

function compactStrings(values: ReadonlyArray<string | null | undefined>): ReadonlyArray<string> {
  // Codex derives the item's `query` from its action, so it often repeats an action value.
  return [
    ...new Set(
      values.flatMap((value) => {
        const trimmed = trimText(value);
        return trimmed === undefined ? [] : [trimmed];
      }),
    ),
  ];
}

function webSearchPatterns(item: CodexWebSearchItem): ReadonlyArray<string> {
  if (item.action === null || item.action === undefined) {
    return compactStrings([item.query]);
  }

  switch (item.action.type) {
    case "search":
      return compactStrings([...(item.action.queries ?? []), item.action.query, item.query]);
    case "openPage":
      return compactStrings([item.action.url, item.query]);
    case "findInPage":
      return compactStrings([item.action.pattern, item.action.url, item.query]);
    case "other":
      return compactStrings([item.query]);
  }
}

const decodeTurnApprovalPolicy = Schema.decodeUnknownEffect(
  Schema.Union([CodexSchema.V2AskForApproval, Schema.Null]),
);
const decodeTurnSandboxPolicy = Schema.decodeUnknownEffect(
  Schema.Union([CodexSchema.V2SandboxPolicy, Schema.Null]),
);
const decodeTurnReasoningEffort = Schema.decodeUnknownEffect(
  Schema.Union([CodexSchema.V2ReasoningEffort, Schema.Null]),
);

type CodexTurnStartParams = typeof CodexClient.V2TurnStartParams.Type;
const decodeCodexTurnStartParams = Schema.decodeUnknownEffect(CodexClient.V2TurnStartParams);
const isProviderAdapterSteerDeclinedError = Schema.is(
  ProviderAdapter.ProviderAdapterSteerDeclinedError,
);
const isProviderMcpSignInError = Schema.is(ProviderMcpSignInError);
const isProviderAdapterRuntimeRequestResponseError = Schema.is(
  ProviderAdapter.ProviderAdapterRuntimeRequestResponseError,
);

function codexRuntimeModeTurnDefaults(runtimeMode: RuntimeMode): {
  readonly approvalPolicy: CodexSchema.V2AskForApproval;
  readonly approvalsReviewer: CodexSchema.V2ApprovalsReviewer;
  readonly sandboxPolicy: CodexSchema.V2SandboxPolicy;
} {
  switch (runtimeMode) {
    case "approval-required":
      return {
        approvalPolicy: "untrusted",
        approvalsReviewer: "user",
        sandboxPolicy: {
          type: "readOnly",
        },
      };
    case "auto-accept-edits":
      return {
        approvalPolicy: "on-request",
        approvalsReviewer: "user",
        sandboxPolicy: {
          type: "workspaceWrite",
        },
      };
    case "auto":
      return {
        approvalPolicy: "on-request",
        approvalsReviewer: "auto_review",
        sandboxPolicy: {
          type: "workspaceWrite",
        },
      };
    case "full-access":
      return {
        // `never` also rejects browser and app access prompts before the client sees them.
        approvalPolicy: {
          granular: {
            mcp_elicitations: true,
            request_permissions: false,
            rules: false,
            sandbox_approval: false,
            skill_approval: false,
          },
        },
        approvalsReviewer: "user",
        sandboxPolicy: {
          type: "dangerFullAccess",
        },
      };
  }
}

const isCodexReasoningSummary = Schema.is(CodexSchema.V2ReasoningSummary);

const codexTurnPermissions = Effect.fnUntraced(function* (
  runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy,
) {
  const runtimeModeDefaults = codexRuntimeModeTurnDefaults(runtimePolicy.runtimeMode);
  const approvalPolicy =
    runtimePolicy.approvalPolicy === undefined
      ? runtimeModeDefaults.approvalPolicy
      : yield* decodeTurnApprovalPolicy(runtimePolicy.approvalPolicy);
  const baseSandboxPolicy =
    runtimePolicy.sandboxPolicy === undefined
      ? runtimeModeDefaults.sandboxPolicy
      : yield* decodeTurnSandboxPolicy(runtimePolicy.sandboxPolicy);
  const extraRoots = runtimePolicy.workspace?.extraRoots ?? [];
  const sandboxPolicy =
    baseSandboxPolicy?.type === "workspaceWrite" && extraRoots.length > 0
      ? {
          ...baseSandboxPolicy,
          writableRoots: [...new Set([...(baseSandboxPolicy.writableRoots ?? []), ...extraRoots])],
        }
      : baseSandboxPolicy;
  return {
    approvalPolicy,
    approvalsReviewer: runtimeModeDefaults.approvalsReviewer,
    sandboxPolicy,
  };
});

/**
 * A run's permissions as `thread/resume` takes them. Codex continues an active goal on load with
 * the thread's last permissions, before the run's turn can set them. A load takes a sandbox mode
 * only, and a mode reads its details from the user's config, so any sandbox but full access
 * loads read-only: the turn Codex starts must never get more than the run's turn gets.
 */
const codexLoadPermissions = Effect.fnUntraced(function* (
  runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy,
) {
  const { approvalPolicy, approvalsReviewer, sandboxPolicy } =
    yield* codexTurnPermissions(runtimePolicy);
  return {
    approvalsReviewer,
    // A null policy leaves the choice to Codex, on a turn and on a load alike.
    ...(approvalPolicy == null ? {} : { approvalPolicy }),
    ...(sandboxPolicy == null
      ? {}
      : {
          sandbox: sandboxPolicy.type === "dangerFullAccess" ? "danger-full-access" : "read-only",
        }),
  };
});

const isCodexCyberAccessProgram = Schema.is(CodexSchema.V2CyberAccessProgram);

function codexCyberAccess(
  models: ReadonlyArray<ServerProviderModel>,
  model: string,
): { readonly defaultProgram: string | undefined } | undefined {
  const descriptor = models
    .find((candidate) => candidate.slug === model)
    ?.capabilities?.optionDescriptors?.find((candidate) => candidate.id === "cyberAccessProgram");
  return descriptor?.type === "select" ? { defaultProgram: descriptor.currentValue } : undefined;
}

// Without an explicit effort Codex falls back to config.toml, which may name one the model rejects.
function codexReasoningEffort(
  models: ReadonlyArray<ServerProviderModel>,
  modelSelection: ModelSelection,
): string | undefined {
  const descriptor = models
    .find((candidate) => candidate.slug === modelSelection.model)
    ?.capabilities?.optionDescriptors?.find((candidate) => candidate.id === "reasoningEffort");
  return (
    getModelSelectionStringOptionValue(modelSelection, "reasoningEffort") ??
    (descriptor?.type === "select" ? descriptor.currentValue : undefined) ??
    codexDefaultReasoningEffortOverride(modelSelection.model)
  );
}

const withCodexTurnNotices = (
  input: ReadonlyArray<CodexSchema.V2UserInput>,
  text: string | undefined,
) =>
  text === undefined
    ? input
    : [
        ...input,
        { type: "text" as const, text: `<t3_code_turn_notices>\n${text}\n</t3_code_turn_notices>` },
      ];

// Retries and resumes can reuse the original message without a new submission.
function codexTurnTrigger(
  turn: ProviderAdapter.ProviderAdapterTurnInput,
): "user" | "automation" | "agent" | undefined {
  if (turn.resume === true || turn.restartContinuationOfRunId !== undefined) return undefined;
  const { createdBy, creationSource, scheduledTaskId, senderThreadId } = turn.message;
  // A task inherits its author's identity, including on manual and webhook runs.
  if (scheduledTaskId !== undefined) return "automation";
  if (createdBy === "agent" && (senderThreadId !== undefined || creationSource === "mcp")) {
    return "agent";
  }
  // T3's own notifications, such as pull request watch updates and delegated task results.
  if (createdBy === "agent" && creationSource === "server") return "automation";
  if (createdBy === "user" && (creationSource === "web" || creationSource === "mobile")) {
    return "user";
  }
  return undefined;
}

export const buildCodexTurnStartParams = Effect.fn("CodexAdapter.buildCodexTurnStartParams")(
  function* (input: {
    readonly nativeThreadId: string;
    readonly codexInput: ReadonlyArray<CodexSchema.V2UserInput>;
    readonly runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy;
    readonly modelSelection: ModelSelection;
    readonly models?: ReadonlyArray<ServerProviderModel>;
    readonly hasT3Mcp?: boolean;
    readonly agentFeedback?: AgentFeedbackMode;
    readonly browserToolsAvailable?: boolean;
    readonly deviceToolsAvailable?: boolean;
    readonly homeWidgetsAvailable?: boolean;
    readonly subscriptionSharing?: boolean;
    readonly appContext?: ProviderAdapter.ProviderAdapterTurnInput["appContext"];
    /** Set only for a model that offers Cyber Access; custom models never do. */
    readonly cyberAccess?: { readonly defaultProgram: string | undefined } | undefined;
    /** The user's `model_reasoning_summary` from the Codex config, when set. */
    readonly configuredReasoningSummary?: CodexSchema.V2ReasoningSummary;
  }) {
    const { approvalPolicy, approvalsReviewer, sandboxPolicy } = yield* codexTurnPermissions(
      input.runtimePolicy,
    );
    const selectedEffort = codexReasoningEffort(input.models ?? [], input.modelSelection);
    const effort =
      selectedEffort === undefined ? undefined : yield* decodeTurnReasoningEffort(selectedEffort);
    // ChatGPT subscription sharing rejects service tiers.
    const serviceTier =
      input.subscriptionSharing === true
        ? undefined
        : getCodexServiceTierOptionValue(input.modelSelection);
    // A chosen program goes as is, even one the model lacks, so Codex rejects it visibly.
    const cyberAccessProgram =
      input.cyberAccess === undefined
        ? undefined
        : [
            getModelSelectionStringOptionValue(input.modelSelection, "cyberAccessProgram"),
            input.cyberAccess.defaultProgram,
          ].find(isCodexCyberAccessProgram);
    // MCP-written app context must be quoted user input, not developer instructions.
    const appContext = Object.fromEntries(
      (input.appContext ?? []).map((entry) => [
        entry.key,
        { kind: "untrusted" as const, value: entry.text },
      ]),
    );
    const t3Context =
      input.hasT3Mcp === true
        ? buildCodexAdditionalContext(
            {
              model: input.modelSelection.model,
              reasoningEffort: effort ?? undefined,
              agentFeedback: input.agentFeedback ?? "off",
            },
            {
              browser: input.browserToolsAvailable ?? true,
              device: input.deviceToolsAvailable ?? false,
              nativeSubagents: input.subscriptionSharing !== true,
              homeWidgets: input.homeWidgetsAvailable === true,
            },
          )
        : undefined;
    // Its own entry, so the folder list reaches the model without T3 Code's MCP tools too.
    const workspaceInstructions = buildWorkspaceInstructions(input.runtimePolicy);
    const workspaceContext =
      workspaceInstructions === ""
        ? undefined
        : { t3_code_workspace: { kind: "application" as const, value: workspaceInstructions } };
    const additionalContext =
      t3Context === undefined &&
      workspaceContext === undefined &&
      Object.keys(appContext).length === 0
        ? undefined
        : { ...t3Context, ...workspaceContext, ...appContext };
    return yield* decodeCodexTurnStartParams({
      threadId: input.nativeThreadId,
      input: input.codexInput,
      ...(additionalContext ? { additionalContext } : {}),
      cwd: input.runtimePolicy.cwd,
      model: input.modelSelection.model,
      // Catalogues can default summaries to "none", and turn/start overrides the user's config,
      // so pass theirs through or `auto`: some providers (Amazon Bedrock) reject `detailed`.
      summary: input.configuredReasoningSummary ?? "auto",
      // Omitting the reviewer on resume preserves the previous Auto reviewer.
      approvalsReviewer,
      ...(approvalPolicy === undefined ? {} : { approvalPolicy }),
      ...(sandboxPolicy === undefined ? {} : { sandboxPolicy }),
      ...(effort === undefined ? {} : { effort }),
      ...(serviceTier === undefined ? {} : { serviceTier }),
      // Codex keeps no per-thread choice for this, so every turn must carry it.
      ...(cyberAccessProgram === undefined ? {} : { cyberAccessProgram }),
      // Codex supplies its own mode instructions; send both modes to clear Plan on exit.
      collaborationMode: {
        mode: input.runtimePolicy.interactionMode,
        settings: {
          model: input.modelSelection.model,
          ...(effort === undefined ? {} : { reasoning_effort: effort }),
        },
      },
    });
  },
);

function providerSession(input: {
  readonly providerSessionId: OrchestrationV2ProviderSession["id"];
  readonly providerInstanceId: ProviderInstanceId;
  readonly cwd: string | null;
  readonly model: string;
  readonly now: DateTime.Utc;
}): OrchestrationV2ProviderSession {
  return {
    id: input.providerSessionId,
    driver: CODEX_PROVIDER,
    providerInstanceId: input.providerInstanceId,
    status: "ready",
    cwd: input.cwd ?? process.cwd(),
    model: input.model,
    capabilities: CodexProviderCapabilities,
    createdAt: input.now,
    updatedAt: input.now,
    lastError: null,
  };
}

/** Codex names an expired sign-in, but a missing one only in text that says to run `codex mcp login`. */
const codexMcpStartupNeedsSignIn = (payload: {
  readonly failureReason?: string | null;
  readonly error?: string | null;
}) =>
  payload.failureReason === "reauthenticationRequired" ||
  (payload.error ?? "").includes("mcp login");

/** A sign-in Codex started, waiting for its callback page on this machine to be opened. */
interface CodexMcpSignIn {
  readonly redirectUri: string;
  readonly state: string;
  readonly succeeded: Deferred.Deferred<boolean>;
}

const LOOPBACK_HOSTNAMES = new Set(["127.0.0.1", "localhost", "[::1]"]);

const getNativeThreadId = Effect.fn("CodexAdapter.getNativeThreadId")(function* (
  providerThread: OrchestrationV2ProviderThread,
) {
  const nativeThreadId = providerThread.nativeThreadRef?.nativeId;
  if (nativeThreadId === undefined || nativeThreadId === null) {
    return yield* toProtocolError(
      `Provider thread ${providerThread.id} is missing a native Codex thread id.`,
    );
  }
  return nativeThreadId;
});

function providerThreadFromCodexThread(input: {
  readonly appThreadId: ThreadId | null;
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly ownerNodeId: OrchestrationV2ProviderThread["ownerNodeId"];
  readonly providerSessionId: OrchestrationV2ProviderThread["providerSessionId"];
  readonly providerInstanceId: ProviderInstanceId;
  readonly thread: {
    readonly createdAt: number;
    readonly forkedFromId?: string | null;
    readonly id: string;
    readonly updatedAt: number;
  };
  readonly forkedFrom?: OrchestrationV2ProviderThread["forkedFrom"];
}): OrchestrationV2ProviderThread {
  return {
    id: input.idAllocator.derive.providerThread({
      driver: CODEX_PROVIDER,
      nativeThreadId: input.thread.id,
    }),
    driver: CODEX_PROVIDER,
    providerInstanceId: input.providerInstanceId,
    providerSessionId: input.providerSessionId,
    appThreadId: input.appThreadId,
    ownerNodeId: input.ownerNodeId,
    nativeThreadRef: {
      driver: CODEX_PROVIDER,
      nativeId: input.thread.id,
      strength: "strong" as const,
    },
    nativeConversationHeadRef: null,
    status: "idle",
    firstRunOrdinal: null,
    lastRunOrdinal: null,
    handoffIds: [],
    forkedFrom: input.forkedFrom ?? null,
    createdAt: codexTimestamp(input.thread.createdAt),
    updatedAt: codexTimestamp(input.thread.updatedAt),
  };
}

// /goal control turns never reach Codex and must not count toward native rollback.
const isTerminalProviderTurn = (turn: OrchestrationV2ProviderTurn): boolean =>
  turn.nativeTurnRef !== null &&
  (turn.status === "completed" ||
    turn.status === "interrupted" ||
    turn.status === "failed" ||
    turn.status === "cancelled");

class CodexGoalObjectiveTooLongError extends Schema.TaggedError<CodexGoalObjectiveTooLongError>()(
  "CodexGoalObjectiveTooLongError",
  { length: Schema.Number, limit: Schema.Number },
) {
  override get message() {
    return `The goal objective is ${this.length} characters; Codex supports at most ${this.limit}. Shorten it and send /goal again. The current goal was not changed.`;
  }
}

function validateCodexGoalObjective(objective: string) {
  let length = 0;
  for (const _ of objective) length++;
  return length > CodexSchema.MAX_THREAD_GOAL_OBJECTIVE_CHARS
    ? Effect.fail(
        new CodexGoalObjectiveTooLongError({
          length,
          limit: CodexSchema.MAX_THREAD_GOAL_OBJECTIVE_CHARS,
        }),
      )
    : Effect.void;
}

type CodexThreadGoal = CodexSchema.V2ThreadGoalUpdatedNotification["goal"];

const CODEX_GOAL_STATUSES = {
  active: "active",
  paused: "paused",
  blocked: "blocked",
  usageLimited: "usage_limited",
  budgetLimited: "budget_limited",
  complete: "complete",
} as const satisfies Record<CodexThreadGoal["status"], OrchestrationV2ProviderGoal["status"]>;

function providerGoalFromCodex(goal: CodexThreadGoal): OrchestrationV2ProviderGoal | null {
  const objective = goal.objective.trim();
  if (objective.length === 0) return null;
  return {
    objective,
    status: CODEX_GOAL_STATUSES[goal.status],
    startedAt: DateTime.formatIso(DateTime.makeUnsafe(goal.createdAt * 1_000)),
    tokensUsed: Math.max(0, goal.tokensUsed),
    tokenBudget: goal.tokenBudget ?? null,
    timeUsedSeconds: Math.max(0, goal.timeUsedSeconds),
  };
}

const providerGoalsEqual = Schema.toEquivalence(Schema.NullOr(OrchestrationV2ProviderGoal));

function describeCodexGoal(goal: OrchestrationV2ProviderGoal): string {
  return `Goal ${goal.status.replace("_", " ")}: ${goal.objective}`;
}

/**
 * The message for the turn that continues a goal after a restart. Codex records the stopped turns
 * as interrupted on purpose, so an empty turn reads to the agent as a request to stop the goal.
 */
function withRestartGoalContext(
  message: ProviderAdapter.ProviderAdapterTurnMessage,
  goal: OrchestrationV2ProviderGoal,
) {
  const context = `This thread's goal was not paused or changed, and it is still active. Do not call create_goal. For context, the goal is: ${goal.objective}`;
  return {
    ...message,
    text: message.text === "" ? context : `${message.text}\n\n${context}`,
  };
}

// Codex starts the next goal turn milliseconds after the last one completes.
const CODEX_GOAL_CONTINUATION_GRACE = "5 seconds";

const providerTurnsForThread = (
  providerTurns: ReadonlyArray<OrchestrationV2ProviderTurn>,
  providerThread: OrchestrationV2ProviderThread,
): ReadonlyArray<OrchestrationV2ProviderTurn> =>
  providerTurns.filter((turn) => turn.providerThreadId === providerThread.id);

const terminalTurnsAfterBoundary = (
  providerTurns: ReadonlyArray<OrchestrationV2ProviderTurn>,
  providerTurnId: ProviderTurnId,
): ReadonlyArray<OrchestrationV2ProviderTurn> | null => {
  const boundaryTurn = providerTurns.find((turn) => turn.id === providerTurnId);
  if (boundaryTurn === undefined) {
    return null;
  }

  return providerTurns.filter(
    (turn) => turn.ordinal > boundaryTurn.ordinal && isTerminalProviderTurn(turn),
  );
};

const resolveCodexForkRollbackTurnCount = Effect.fn("CodexAdapter.resolveForkRollbackTurnCount")(
  function* (input: ProviderAdapter.ProviderAdapterForkThreadInput) {
    if (input.providerTurnId === undefined || input.sourceProviderTurns === undefined) {
      return 0;
    }

    const rollbackTurns = terminalTurnsAfterBoundary(
      providerTurnsForThread(input.sourceProviderTurns, input.sourceProviderThread),
      input.providerTurnId,
    );
    if (rollbackTurns === null) {
      return yield* new ProviderAdapter.ProviderAdapterForkThreadError({
        driver: CODEX_PROVIDER,
        providerThreadId: input.sourceProviderThread.id,
        cause: `Cannot fork Codex thread from provider turn ${input.providerTurnId}: source turn was not found in provider thread ${input.sourceProviderThread.id}.`,
      });
    }

    return rollbackTurns.length;
  },
);

/** Codex lastTurnId is inclusive, atomically omitting later turns even in paginated threads. */
export const resolveCodexForkBoundary = Effect.fn("CodexAdapter.resolveForkBoundary")(function* (
  input: ProviderAdapter.ProviderAdapterForkThreadInput,
) {
  const rollbackTurnCount = yield* resolveCodexForkRollbackTurnCount(input);
  if (input.providerTurnId === undefined || input.sourceProviderTurns === undefined) {
    return { lastTurnId: undefined, rollbackTurnCount };
  }

  const boundaryTurn = providerTurnsForThread(
    input.sourceProviderTurns,
    input.sourceProviderThread,
  ).find((turn) => turn.id === input.providerTurnId);
  const nativeTurnId = boundaryTurn?.nativeTurnRef?.nativeId;
  if (nativeTurnId === null || nativeTurnId === undefined) {
    return { lastTurnId: undefined, rollbackTurnCount };
  }

  return { lastTurnId: nativeTurnId, rollbackTurnCount: 0 };
});

const isCodexThreadList = Schema.is(
  Schema.Struct({ data: Schema.Array(Schema.Struct({ id: Schema.String })) }),
);

// The generated thread/list params omit includedThreadIds. Older servers can ignore
// the filter, so only a matching ID confirms an archive from a previous session.
const wasArchivedByCodex = Effect.fn("CodexAdapter.wasArchivedByCodex")(function* (
  raw: Pick<CodexClient.CodexAppServerClient["Service"]["raw"], "request">,
  threadId: string,
) {
  const result = yield* raw
    .request("thread/list", {
      archived: true,
      includedThreadIds: [threadId],
      modelProviders: [],
      useStateDbOnly: true,
      limit: 1,
    })
    .pipe(
      Effect.timeout("1 second"),
      Effect.orElseSucceed(() => null),
    );
  return isCodexThreadList(result) && result.data.some((thread) => thread.id === threadId);
});

/** Generated thread/read schemas omit historyMode; probe through the raw request channel. */
const CodexThreadHistoryMetadata = Schema.Struct({
  thread: Schema.Struct({
    historyMode: Schema.optionalKey(Schema.Literals(["legacy", "paginated"])),
    status: Schema.optionalKey(Schema.Struct({ type: Schema.String })),
    cwd: Schema.optionalKey(Schema.String),
  }),
});
const decodeCodexThreadHistoryMetadata = Schema.decodeUnknownEffect(CodexThreadHistoryMetadata);

const readCodexThreadHistoryMetadata = Effect.fn("CodexAdapter.readThreadHistoryMetadata")(
  function* (
    raw: Pick<CodexClient.CodexAppServerClient["Service"]["raw"], "request">,
    threadId: string,
  ) {
    const response = yield* raw.request("thread/read", { threadId, includeTurns: false });
    const metadata = yield* decodeCodexThreadHistoryMetadata(response).pipe(
      Effect.mapError((error) =>
        CodexErrors.CodexAppServerRequestError.invalidPayload(
          "thread/read",
          "decode-payload",
          error,
        ),
      ),
    );
    return {
      historyMode: metadata.thread.historyMode,
      loaded: metadata.thread.status?.type !== "notLoaded",
      cwd: metadata.thread.cwd,
    };
  },
);

const resolveCodexRollbackTurns = Effect.fn("CodexAdapter.resolveRollbackTurns")(function* (
  input: ProviderAdapter.ProviderAdapterRollbackThreadInput,
) {
  const providerTurns = input.providerThreadTurns;
  switch (input.target.type) {
    case "thread_start":
      return providerTurns.filter(isTerminalProviderTurn);
    case "provider_turn": {
      if (input.target.providerTurn.providerThreadId !== input.providerThread.id) {
        return yield* new ProviderAdapter.ProviderAdapterRollbackThreadError({
          driver: CODEX_PROVIDER,
          providerThreadId: input.providerThread.id,
          cause: `Cannot roll back Codex thread ${input.providerThread.id} to provider turn ${input.target.providerTurn.id}: target turn belongs to provider thread ${input.target.providerTurn.providerThreadId}.`,
        });
      }

      const rollbackTurns = terminalTurnsAfterBoundary(providerTurns, input.target.providerTurn.id);
      if (rollbackTurns === null) {
        return yield* new ProviderAdapter.ProviderAdapterRollbackThreadError({
          driver: CODEX_PROVIDER,
          providerThreadId: input.providerThread.id,
          cause: `Cannot roll back Codex thread ${input.providerThread.id} to provider turn ${input.target.providerTurn.id}: target turn was not found in durable provider turn history.`,
        });
      }

      return rollbackTurns;
    }
  }
});

export const resolveCodexRollbackTurnCount = Effect.fn("CodexAdapter.resolveRollbackTurnCount")(
  (input: ProviderAdapter.ProviderAdapterRollbackThreadInput) =>
    resolveCodexRollbackTurns(input).pipe(Effect.map((turns) => turns.length)),
);

function parseCodexRetryProgress(
  message: string,
): Pick<OrchestrationV2ProviderRetry, "attempt" | "maxAttempts"> | null {
  const match = /\b(\d+)\s*\/\s*(\d+)\b/u.exec(message);
  if (match?.[1] === undefined || match[2] === undefined) {
    return null;
  }
  const attempt = Number.parseInt(match[1], 10);
  const maxAttempts = Number.parseInt(match[2], 10);
  if (attempt < 1 || maxAttempts < 1) {
    return null;
  }
  return { attempt, maxAttempts };
}

// A proxy can reject an interrupt after its response ended. Codex reads that
// error on the next request, after recording the steer in the thread.
const decodeLateInterrupt = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      type: Schema.Literal("error"),
      status: Schema.Literal(400),
      error: Schema.Struct({
        type: Schema.Literal("invalid_request_error"),
        message: Schema.Literal("no active upstream websocket for response.interrupt"),
      }),
    }),
  ),
);

function codexErrorInfoCode(value: unknown): string | null {
  if (typeof value === "string") {
    return value;
  }
  if (typeof value !== "object" || value === null) {
    return null;
  }
  return Object.keys(value)[0] ?? null;
}

type CodexErrorInfo = CodexSchema.V2CodexErrorInfo;

/**
 * Only an exhausted allowance waits for a reset. Throttling (`rateLimitExceeded`
 * or retries exhausted on HTTP 429) clears on its own and is retried, and a
 * reset time from a stale quota snapshot would schedule false resumes.
 */
function codexUsageLimitError(code: string | null): boolean {
  return code === "usageLimitExceeded";
}

function codexExhaustionHttpStatus(errorInfo: CodexErrorInfo | null | undefined): number | null {
  return typeof errorInfo === "object" &&
    errorInfo !== null &&
    "responseTooManyFailedAttempts" in errorInfo
    ? (errorInfo.responseTooManyFailedAttempts.httpStatusCode ?? null)
    : null;
}

function codexErrorHttpStatus(errorInfo: CodexErrorInfo | null | undefined): number | null {
  const detail =
    typeof errorInfo === "object" && errorInfo !== null ? Object.values(errorInfo)[0] : undefined;
  return typeof detail === "object" &&
    detail !== null &&
    "httpStatusCode" in detail &&
    typeof detail.httpStatusCode === "number"
    ? detail.httpStatusCode
    : null;
}

function codexTerminalFailureClass(
  errorInfo: CodexErrorInfo | null | undefined,
  code: string | null,
) {
  if (codexUsageLimitError(code)) return "usage_limit";
  if (typeof errorInfo === "object" && errorInfo !== null) {
    const transport =
      "responseStreamDisconnected" in errorInfo
        ? errorInfo.responseStreamDisconnected
        : "responseStreamConnectionFailed" in errorInfo
          ? errorInfo.responseStreamConnectionFailed
          : "httpConnectionFailed" in errorInfo
            ? errorInfo.httpConnectionFailed
            : undefined;
    if (transport !== undefined && transport.httpStatusCode == null) return "transport_error";
  }
  return "provider_error";
}

function codexTerminalErrorNeedsEvidence(
  errorInfo: CodexErrorInfo | null | undefined,
  code: string | null,
) {
  return (
    code === "other" ||
    (code === "responseTooManyFailedAttempts" && codexExhaustionHttpStatus(errorInfo) === null)
  );
}

function codexGatewayQuotaFailure(message: string, now: number) {
  const tagged = gatewayQuotaFailure(message, now);
  if (tagged !== null) return tagged;
  // The deployed router emits a native usage_limit_reached envelope with this message.
  const hint = /Usage limit reached[^"\r\n]*CLIProxyQuotaRouter refused the request:[^"\r\n]*/.exec(
    message,
  );
  return hint ? gatewayQuotaFailure(`quota_admission_limited: ${hint[0]}`, now) : null;
}

/**
 * Codex wraps structured service failures in generic turn errors. Preserve the
 * inner code and safe message; sharing allowance limits also change the class.
 */
function withCodexManagedFailure(
  failure: OrchestrationV2ProviderFailure,
  nativeError: unknown,
): OrchestrationV2ProviderFailure {
  const quota = gatewayQuotaFailure(failure.message.split(", url:")[0] ?? failure.message, 0);
  if (quota !== null)
    return makeProviderFailure({
      class: "usage_limit",
      code: "quota_admission_limited",
      retryable: true,
      ...quota,
    });
  const managed = classifyCodexManagedError(nativeError);
  return managed === undefined
    ? failure
    : {
        ...failure,
        message: managed.message,
        code: managed.code,
        ...(managed.usageLimit ? { class: "usage_limit" } : {}),
      };
}

function failureResetAt(
  failure: OrchestrationV2ProviderFailure,
  text: { readonly failedAt: DateTime.Utc; readonly zone: DateTime.TimeZone },
  /** From the session's allowance; only a direct login's, because a router's can be another account's. */
  directResetAt: string | null = null,
) {
  if (failure.code === "quota_admission_limited") return failure.resetAt ?? null;
  if (!codexUsageLimitError(failure.code)) return null;
  return directResetAt ?? codexMessageResetAt(failure.message, text.failedAt, text.zone);
}

/** Whether admission found this turn spends its own Codex login, with no router in between. */
const spendsDirectLogin = (input: {
  readonly runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy;
}) => input.runtimePolicy.codexAdmission?.nativeRoute === true;

interface ActiveCodexTurnContext extends CodexSteerState {
  retrySteerIds?: readonly string[];
  promptPending?: boolean;
  hookStopReason?: string;
  appliedServiceTier?: string;
  /** The thread's selection changed while this turn ran; a T3 overload retry starts with it. */
  appliedModelSelection?: ModelSelection;
  closedCommandItemIds?: ReadonlySet<string>;
  /** Auto-review rationale by the command it denied; the declined item arrives after it. */
  autoReviewDenials?: Map<string, string>;
  recoveredProviderRetries?: number;
  retriedFinalAnswers?: Map<string, "awaiting-replacement" | "superseded">;
  /** Fork: a compaction loop stops this turn once no side-effecting item is running. */
  compactionLoopStop?: { readonly message: string; sent: boolean };
  /** The latest non-async reply to show text or complete; earlier unfinished ones are dropped. */
  latestAgentMessageId?: string;
  latestProviderFailure?: {
    readonly needsQuotaCheck?: boolean;
    readonly nativeMessage: string;
    readonly nativeCode: string | null;
    readonly errorInfo?: CodexErrorInfo | null;
    readonly failure: OrchestrationV2ProviderFailure;
  };
  readonly nativeStartReady?: Deferred.Deferred<void>;
  readonly input: ProviderAdapter.ProviderAdapterTurnInput;
  readonly projectionAppThread: OrchestrationV2AppThread;
  readonly projectionThreadId: ThreadId;
  readonly projectionRunId: ProviderAdapter.ProviderAdapterTurnInput["runId"] | null;
  readonly nativeTurnId: string;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly providerTurnId: ProviderTurnId;
  readonly providerTurnOrdinal: number;
  readonly providerNodeId: OrchestrationV2ExecutionNode["id"];
  readonly providerNodeStartedAt: DateTime.Utc | null;
  readonly itemParentNodeId: OrchestrationV2ExecutionNode["id"];
  readonly rootNodeId: OrchestrationV2ExecutionNode["id"];
  readonly subagent: CodexSubagentThreadContext | null;
  readonly startedAt: DateTime.Utc;
  latestContextTokenCount?: number;
  readonly runningCompactions: Map<
    string,
    {
      readonly startedAtMs: number;
      readonly beforeTokenCount: number | undefined;
      afterTokenCount?: number;
    }
  >;
  readonly assistantMessagePhases: Map<
    string,
    "commentary" | "partial_answer" | "pending_final_answer" | "final_answer"
  >;
  readonly runningWebSearchItems: Map<string, CodexWebSearchItem>;
  readonly runningFileChangeItems: Map<
    string,
    Extract<CodexSchema.V2ThreadItem, { type: "fileChange" }>
  >;
  // Modern approval requests omit paths; keep the kinds without retaining patch bodies.
  readonly fileChangeKindsByItem: Map<string, CodexFileChangeKinds>;
  readonly asyncMessageIds: Set<string>;
  offeredCommandIds?: Set<string>;
  pendingCommandWakes?: Array<{
    readonly id: string;
    readonly processId: string | undefined;
    readonly wake: Effect.Effect<void>;
  }>;
  readonly finalAnswerItemIds: Set<string>;
  readonly completedFinalAnswerTexts: Set<string>;
  readonly itemPositions: Map<
    string,
    { readonly ordinal: number; readonly startedAt: DateTime.Utc }
  >;
}

function isDuplicateFinalAnswer(context: ActiveCodexTurnContext, itemId: string, text: string) {
  const completed = context.completedFinalAnswerTexts;
  // Non-OpenAI models can leave every message untagged, including intentional repeats.
  return (
    completed.size > 0 &&
    (text.length === 0 ||
      (context.assistantMessagePhases.get(itemId) === "final_answer" && completed.has(text)))
  );
}

interface ActiveCodexProviderRetry {
  readonly context?: ActiveCodexTurnContext;
  readonly nativeMessage: string;
  readonly nativeCode: string | null;
  readonly nativeDetails?: string;
  readonly errorInfo?: CodexErrorInfo | null;
  readonly retry: OrchestrationV2ProviderRetry;
  readonly failure: OrchestrationV2ProviderFailure;
  // Null during a native capacity wait. Keep startedAt for the retry row.
  readonly ordinaryRetryStartedAt: DateTime.Utc | null;
  readonly startedAt: DateTime.Utc;
  readonly itemOrdinal: number;
  readonly id: TurnItemId | undefined;
  /** The earlier turn whose row this retry updates, when it spans overload retries. */
  readonly itemProviderTurnId?: ProviderTurnId;
}

function retryRemainingMs(state: ActiveCodexProviderRetry, now: DateTime.Utc) {
  if (state.ordinaryRetryStartedAt === null) return CODEX_CAPACITY_RETRY_BUDGET_MS;
  return Math.max(
    0,
    DateTime.toEpochMillis(state.ordinaryRetryStartedAt) +
      PROVIDER_RETRY_BUDGET_MS -
      DateTime.toEpochMillis(now),
  );
}

// Each retry episode after a recovery gets its own row, placed after the turn's progress so far.
function codexFailureItemKey(context: ActiveCodexTurnContext): string {
  const key = `terminal-failure:${context.providerTurnId}`;
  return context.recoveredProviderRetries === undefined
    ? key
    : `${key}:${context.recoveredProviderRetries}`;
}

function codexFailureItemId(context: ActiveCodexTurnContext): TurnItemId | undefined {
  return context.recoveredProviderRetries === undefined
    ? undefined
    : IdAllocator.derive.turnItemFromProviderItem({
        driver: CODEX_PROVIDER,
        nativeItemId: codexFailureItemKey(context),
      });
}

function codexRetryTurnItem(
  activeContext: ActiveCodexTurnContext,
  state: ActiveCodexProviderRetry,
  status: Parameters<typeof makeProviderRetryTurnItem>[0]["status"],
  updatedAt: DateTime.Utc,
) {
  // A continuation keeps the retry row attached to the native turn that failed.
  const context = state.context ?? activeContext;
  return makeProviderRetryTurnItem({
    ...(state.id === undefined ? {} : { id: state.id }),
    driver: CODEX_PROVIDER,
    threadId: context.projectionThreadId,
    runId: context.projectionRunId,
    nodeId: context.providerNodeId,
    providerThreadId: context.providerThread.id,
    providerTurnId: state.itemProviderTurnId ?? context.providerTurnId,
    itemOrdinal: state.itemOrdinal,
    failure: state.failure,
    retry: state.retry,
    status,
    startedAt: state.startedAt,
    updatedAt,
  });
}

interface TrackedRunningCommandItem {
  readonly id: string;
  readonly command: string;
  readonly aggregatedOutput?: string;
  readonly processId?: string;
  readonly awaited?: { readonly taskId: string; readonly needsUserAction: boolean };
}

function isPersistentCodexDynamicTool(item: CodexDynamicToolItem): boolean {
  const input = item.arguments;
  if (input === null || typeof input !== "object" || Array.isArray(input)) {
    return false;
  }
  return Reflect.get(input, "persistent") === true;
}

type CodexRootTerminalEvent = Extract<
  ProviderAdapter.ProviderAdapterEvent,
  { readonly type: "turn.terminal" }
>;

interface CodexGoalHold {
  readonly context: ActiveCodexTurnContext;
  readonly event: Extract<CodexRootTerminalEvent, { readonly failure: null }>;
  readonly completedTurn: OrchestrationV2ProviderTurn;
  readonly next: Deferred.Deferred<ActiveCodexTurnContext | undefined>;
  /**
   * Set when T3, not Codex, starts the next turn to retry an overloaded one:
   * the retry row, and the failure to settle with if the retry cannot start.
   */
  readonly overloadRetry?: {
    state: ActiveCodexProviderRetry;
    readonly failed: Extract<CodexRootTerminalEvent, { readonly status: "failed" }>;
  };
}

interface DeferredCodexRootTerminal {
  readonly context: ActiveCodexTurnContext;
  readonly event: CodexRootTerminalEvent;
  /**
   * An overloaded turn's retry, waiting for its subagents to finish. Stop sets
   * `stopped` so the run settles with its failure instead.
   */
  readonly overloadRetry?: {
    readonly attempt: number;
    readonly failedTurn: OrchestrationV2ProviderTurn;
    readonly providerRetry?: ActiveCodexProviderRetry;
    readonly stopped: boolean;
  };
}

interface CodexSubagentThreadContext {
  parentContext: ActiveCodexTurnContext;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly childThread: OrchestrationV2AppThread;
  readonly subagentNodeId: OrchestrationV2ExecutionNode["id"];
  readonly childRootNodeId: OrchestrationV2ExecutionNode["id"];
  readonly childThreadId: ThreadId;
  readonly nativeTurnIds: Set<string>;
  startedAt: DateTime.Utc;
  readonly turnItemId: OrchestrationV2TurnItem["id"];
  readonly turnItemOrdinal: number;
  task: OrchestrationV2Subagent;
}

const rootCodexTurn = (
  context: ActiveCodexTurnContext,
): {
  readonly owner: ActiveCodexTurnContext;
  readonly subagent: CodexSubagentThreadContext | null;
} => {
  let owner = context;
  let subagent: CodexSubagentThreadContext | null = null;
  while (owner.subagent !== null) {
    subagent = owner.subagent;
    owner = owner.subagent.parentContext;
  }
  return { owner, subagent };
};

const isDescendantCodexTurn = (
  candidate: ActiveCodexTurnContext,
  ancestor: ActiveCodexTurnContext,
): boolean => {
  let parent = candidate.subagent?.parentContext;
  while (parent !== undefined) {
    if (parent === ancestor) {
      return true;
    }
    parent = parent.subagent?.parentContext;
  }
  return false;
};

const isSubagentOfProviderThread = (
  candidate: ActiveCodexTurnContext,
  providerThreadId: string,
): boolean => {
  let parent = candidate.subagent?.parentContext;
  while (parent !== undefined) {
    if (parent.providerThread.id === providerThreadId) return true;
    parent = parent.subagent?.parentContext;
  }
  return false;
};

interface PendingCodexSubagentTurnStarted {
  readonly nativeTurnId: string;
  readonly startedAt: DateTime.Utc;
}

type PendingCodexRuntimeRequest =
  | {
      readonly type: "approval";
      readonly requestKind: ProviderRequestKind;
      readonly decision: Deferred.Deferred<ProviderApprovalDecision, never>;
    }
  | {
      readonly type: "user_input";
      readonly answers: Deferred.Deferred<ProviderUserInputAnswers, never>;
    };

type CodexWebSearchItem = {
  readonly id: string;
  readonly type: "webSearch";
  readonly query?: string | null;
  readonly action?: CodexSchema.V2WebSearchAction | null;
};

export type CodexDynamicToolItem = Extract<
  CodexSchema.V2ThreadItem,
  { readonly type: "mcpToolCall" | "dynamicToolCall" }
>;

type CodexCollabAgentToolCallItem = Extract<
  CodexSchema.V2ThreadItem,
  { readonly type: "collabAgentToolCall" }
>;

type CodexSubAgentActivityItem = Extract<
  CodexSchema.V2ThreadItem,
  { readonly type: "subAgentActivity" }
>;

/** MCP startup grace in milliseconds; the 1 s default excludes cold npx/uvx servers from the first model request. */
export const CODEX_THREAD_CONFIG = {
  "tools.update_plan.enabled": true,
  mcp_optional_startup_grace_ms: 10_000,
  // Tool calls stop waiting on the detailed reasoning summary. Codex applies it only to its
  // built-in OpenAI provider and sends each summary section whole, not as token deltas.
  "features.concurrent_reasoning_summaries": true,
  // Leave context-limit compaction to the turn that needs it. A finished thread may never resume.
  "features.async_compaction": false,
  model_post_turn_compact_threshold_percent: 0,
} as const;

// Without this feature Codex ignores tools/list_changed, so a thread keeps the MCP tools it started
// with. It is under development, so Codex would warn about it on every thread.
const CODEX_MCP_TOOL_REFRESH_CONFIG = {
  "features.mcp_tool_list_changed": true,
  suppress_unstable_features_warning: true,
} as const;

// Codex compacts beside the turn and swaps the result in at a step boundary, keeping what came
// after its cut. It decides when to start and drops a result the thread has moved past. The
// feature is under development, so Codex would warn about it on every thread.
const CODEX_BACKGROUND_COMPACTION_CONFIG = {
  "features.async_compaction": true,
  suppress_unstable_features_warning: true,
} as const;

// Codex starts compacting at 65% of the context window and has to stop the turn for it at 90%.
// Starting at 85% compacts about as rarely as the 90% limit and still finishes beside the turn;
// at 90% it would never run in the background. Codex 0.162 and the first 0.163 prereleases fail
// to load a thread whose feature is a table.
const CODEX_LATE_BACKGROUND_COMPACTION_CONFIG = {
  ...CODEX_BACKGROUND_COMPACTION_CONFIG,
  "features.async_compaction": { enabled: true, model_async_compact_threshold_percent: 85 },
} as const;

// Fork: CODEX_THREAD_CONFIG always sends the feature (as false), so its presence says nothing.
const codexConfigEnablesAsyncCompaction = (config: Readonly<Record<string, Schema.Json>>) => {
  const feature = config["features.async_compaction"];
  return (
    feature === true ||
    (typeof feature === "object" &&
      feature !== null &&
      "enabled" in feature &&
      feature.enabled === true)
  );
};

// request_secret can wait an hour; keep Codex's MCP timeout above that.
const CODEX_T3_MCP_TOOL_TIMEOUT_SEC = 65 * 60;
const CODEX_T3_MCP_SERVER = "t3-code";
// Holds T3 tools Codex must call directly, never from Code Mode. Calls arrive as
// `t3-code-direct.<tool>`; t3McpToolPresentation.ts must keep resolving that form.
const CODEX_T3_DIRECT_MCP_SERVER = "t3-code-direct";
// The names this adapter registers T3's MCP server under, and so the ones Codex gives for it.
const CODEX_T3_MCP_SERVERS: ReadonlySet<string> = new Set([
  CODEX_T3_MCP_SERVER,
  CODEX_T3_DIRECT_MCP_SERVER,
]);
const CODEX_DIRECT_ONLY_T3_TOOLS = [...McpProviderSession.CODEX_DIRECT_ONLY_T3_TOOLS];

/**
 * A command and its arguments, one per line, where a package runner starts the Playwright or Chrome
 * DevTools MCP server itself: only flags without a value stand before the package. A gateway that
 * gets the package as an argument, or as the value of an option, is another server.
 */
const BROWSER_MCP_START =
  /^(?:.*[\\/])?(?:npx|bunx|(?:pnpm|yarn)\ndlx|npm\nexec)\n(?:(?:-y|--yes|-q|--quiet|--bun|--)\n)*(?:@playwright\/mcp|chrome-devtools-mcp)(?:@[\w.^~-]+)?(?:\n|$)/;
/**
 * Codex saves a server's tool list under its env and then starts it only when an agent calls it,
 * but a thread's id in the env hides that list from every other thread. These two never read the
 * id. All others keep it: servers made for T3 Code read it, and it ties a dev server that one of
 * them starts to its thread.
 */
const isBrowserMcpServer = (server: { readonly command?: unknown; readonly args?: unknown }) =>
  Array.isArray(server.args) &&
  BROWSER_MCP_START.test(
    [String(server.command).replace(/\.(?:cmd|exe)$/, ""), ...server.args].join("\n"),
  );

/** One number per thread. Entries are never removed, so no number is given twice. */
const browserThreads = new Map<ThreadId, number>();
/**
 * Keeps a browser server private to its thread, as the id does for the others. Codex shares a
 * server that speaks MCP 2026-07-28 between threads with equal settings for it. The start limit
 * counts for that, but not for the saved list, so each thread adds its number in microseconds to
 * the limit its config sets, or to Codex's 30 seconds.
 */
const ownStartLimit = (threadId: ThreadId, seconds = 30) => {
  const number = browserThreads.get(threadId) ?? browserThreads.size + 1;
  browserThreads.set(threadId, number);
  return seconds + number / 1e6;
};

interface CodexMcpServerNames {
  /** The stdio servers, the ones Codex starts per thread. */
  readonly stdio: ReadonlyArray<string>;
  /** The browser servers, with the start limit in seconds that their config sets. */
  readonly browsers?: ReadonlyMap<string, number | undefined>;
  /** Every server, the ones a per-name override can reach. */
  readonly all: ReadonlyArray<string>;
  /**
   * The config was read and leaves `model_auto_compact_token_limit` unset. Codex stops the turn
   * to compact at that limit, so a background start above it would never run.
   */
  readonly defaultCompactLimit: boolean;
}

const NO_CODEX_MCP_SERVER_NAMES: CodexMcpServerNames = {
  stdio: [],
  all: [],
  defaultCompactLimit: false,
};

/** Names of the MCP servers in a `config/read` config. */
function codexMcpServerNames(config: {
  readonly mcp_servers?: unknown;
  readonly model_auto_compact_token_limit?: number | null;
}): CodexMcpServerNames {
  const defaultCompactLimit = config.model_auto_compact_token_limit == null;
  const mcpServers = config.mcp_servers;
  if (mcpServers === null || typeof mcpServers !== "object")
    return { ...NO_CODEX_MCP_SERVER_NAMES, defaultCompactLimit };
  // Codex splits config override keys on every dot.
  const entries = Object.entries(mcpServers).filter(
    ([name, server]) => !name.includes(".") && server !== null && typeof server === "object",
  );
  return {
    stdio: entries
      .filter(([, server]) => typeof Reflect.get(server, "command") === "string")
      .map(([name]) => name),
    browsers: new Map(
      entries
        .filter(([, server]) => isBrowserMcpServer(server))
        .map(([name, server]) => [
          name,
          Reflect.get(server, "startup_timeout_sec") ??
            (Reflect.get(server, "startup_timeout_ms") / 1000 || undefined),
        ]),
    ),
    all: entries.map(([name]) => name),
    defaultCompactLimit,
  };
}

/** Fork: absent leaves Codex's configured or model default in place. */
const codexNativeCompactLimit = (
  policy: ProviderAdapter.ProviderAdapterRuntimePolicy | undefined,
): number | undefined => {
  const limit = policy?.compactionLimits?.provider;
  return limit === "off" ? undefined : limit;
};

/** Fork: the native auto-compact limit a thread config sends; null when it leaves Codex's own. */
export function nativeCompactLimitFromConfig(config: unknown): number | null {
  if (typeof config !== "object" || config === null) return null;
  const limit = (config as Record<string, unknown>).model_auto_compact_token_limit;
  return typeof limit === "number" ? limit : null;
}

export function codexThreadRuntimeParams(input: {
  readonly restrictNative?: boolean;
  readonly threadId: ThreadId | null;
  readonly mcpSession: McpProviderSession.McpProviderSessionConfig | undefined;
  readonly mcpServerNames?: CodexMcpServerNames;
  readonly modelSelection?: { readonly model: string };
  readonly runtimePolicy?: ProviderAdapter.ProviderAdapterRuntimePolicy;
  readonly planOnlyConfig?: Readonly<Record<string, Schema.Json>> | undefined;
  readonly reasoningEffort?: string | undefined;
  readonly backgroundCompaction: boolean;
  readonly lateBackgroundCompaction: boolean;
  readonly mcpToolRefresh: boolean;
}): {
  readonly cwd?: string;
  readonly model?: string;
  readonly config: Readonly<Record<string, Schema.Json>>;
} {
  const { mcpSession, threadId } = input;
  const t3Server =
    mcpSession === undefined
      ? undefined
      : {
          url: mcpSession.endpoint,
          tool_timeout_sec: CODEX_T3_MCP_TOOL_TIMEOUT_SEC,
          http_headers: { Authorization: mcpSession.authorizationHeader },
        };
  const tools = mcpSession?.tools ?? McpProviderSession.EMPTY_MCP_PROVIDER_SESSION_TOOLS;
  const mcpServerConfig: Record<string, Schema.Json> =
    t3Server === undefined
      ? {}
      : {
          // Override only T3's servers so launch-argument MCP servers survive;
          // the user's servers go in the same way, one key each.
          ...codexUserMcpServers(tools.servers, threadId, input.mcpServerNames),
          [`mcp_servers.${CODEX_T3_MCP_SERVER}`]: {
            ...t3Server,
            disabled_tools: CODEX_DIRECT_ONLY_T3_TOOLS,
          },
          // Code Mode runs a blocking wait or delegate wait as a nested call, and the model
          // keeps polling it. A second, direct-only registration makes it a plain tool call.
          [`mcp_servers.${CODEX_T3_DIRECT_MCP_SERVER}`]: {
            ...t3Server,
            http_headers: {
              ...t3Server.http_headers,
              [McpProviderSession.MCP_DIRECT_TOOLS_HEADER]: "1",
            },
            enabled_tools: CODEX_DIRECT_ONLY_T3_TOOLS,
            omit_tools_from: ["code_mode", "deferred"],
          },
        };
  const nativeCompactLimit = codexNativeCompactLimit(input.runtimePolicy);
  return {
    ...(input.runtimePolicy?.cwd == null ? {} : { cwd: input.runtimePolicy.cwd }),
    ...(input.modelSelection === undefined ? {} : { model: input.modelSelection.model }),
    config: {
      ...CODEX_THREAD_CONFIG,
      // Both generations exist on the supported Codex CLI. Never force either on at clear.
      ...(input.restrictNative
        ? { "features.multi_agent": false, "features.multi_agent_v2": false }
        : {}),
      ...(input.mcpToolRefresh ? CODEX_MCP_TOOL_REFRESH_CONFIG : {}),
      ...input.planOnlyConfig,
      ...(!input.backgroundCompaction
        ? {}
        : input.lateBackgroundCompaction &&
            input.mcpServerNames?.defaultCompactLimit === true &&
            // Fork: a provider limit replaces the default the late start relies on. A high one would
            // still allow 85%, but T3 does not know the model's window, and 65% only starts sooner.
            nativeCompactLimit === undefined
          ? CODEX_LATE_BACKGROUND_COMPACTION_CONFIG
          : CODEX_BACKGROUND_COMPACTION_CONFIG),
      ...(input.reasoningEffort === undefined
        ? {}
        : { model_reasoning_effort: input.reasoningEffort }),
      // Fork: Codex reads it only when it loads the thread; the adapter reloads an idle thread
      // whose loaded value differs. Without one, Codex's config or model default applies.
      ...(nativeCompactLimit === undefined
        ? {}
        : { model_auto_compact_token_limit: nativeCompactLimit }),
      // One app-server serves many threads, so the id goes in per-thread shell config, not its env.
      ...(threadId === null
        ? {}
        : {
            [`shell_environment_policy.set.${PortScanner.AGENT_THREAD_ENV}`]: threadId,
            // The workspace's own variables, such as the GitHub login for its repository. Protocol
            // logging redacts keys that end in a secret's name, as `GH_TOKEN` does.
            ...Object.fromEntries(
              Object.entries(ProviderAdapter.runtimePolicyEnvironment(input.runtimePolicy)).map(
                ([name, value]) => [`shell_environment_policy.set.${name}`, value],
              ),
            ),
            // Codex starts the user's stdio MCP servers per thread, outside the shell policy.
            ...Object.fromEntries(
              (input.mcpServerNames?.stdio ?? [])
                // Codex can apply overlapping parent and child overrides in either order.
                .filter((name) => !Object.hasOwn(mcpServerConfig, `mcp_servers.${name}`))
                .flatMap((name) => [
                  input.mcpServerNames?.browsers?.has(name)
                    ? [
                        `mcp_servers.${name}.startup_timeout_sec`,
                        ownStartLimit(threadId, input.mcpServerNames.browsers.get(name)),
                      ]
                    : [`mcp_servers.${name}.env.${PortScanner.AGENT_THREAD_ENV}`, threadId],
                  // Codex gives each one a process group of its own; this tells its ports apart.
                  [`mcp_servers.${name}.env.${PortScanner.AGENT_MCP_SERVER_ENV}`, "1"],
                ]),
            ),
          }),
      ...mcpServerConfig,
      // A partial entry for a server Codex has no definition of fails the thread, so only the
      // names its config defines are switched off.
      ...Object.fromEntries(
        (tools.disabledAgentMcpServers ?? [])
          .filter(
            (name) =>
              (input.mcpServerNames?.all ?? []).includes(name) &&
              !Object.hasOwn(mcpServerConfig, `mcp_servers.${name}`),
          )
          .map((name) => [`mcp_servers.${name}.enabled`, false]),
      ),
      // Thread config is Codex's session-flags layer, which its skill rules
      // read alongside the user's config.toml; a later name rule wins.
      ...(tools.disabledSkills.length === 0
        ? {}
        : {
            skills: {
              config: tools.disabledSkills.map((name) => ({ name, enabled: false })),
            },
          }),
    },
  };
}

// What Codex passes on to a command server; it keeps the rest of its environment to itself.
// https://github.com/openai/codex/blob/main/codex-rs/rmcp-client/src/utils.rs
const CODEX_MCP_SERVER_VARIABLES =
  /^(?:HOME|LOGNAME|PATH|SHELL|USER|__CF_USER_TEXT_ENCODING|LANG|LC_ALL|TERM|TMPDIR|TZ|PATHEXT|COMSPEC|SYSTEMROOT|SYSTEMDRIVE|USERNAME|USERDOMAIN|USERPROFILE|HOMEDRIVE|HOMEPATH|PROGRAMFILES|PROGRAMFILES\(X86\)|PROGRAMW6432|PROGRAMDATA|LOCALAPPDATA|APPDATA|TEMP|TMP|POWERSHELL|PWSH)$/i;
const codexMcpServerEnvironment = (environment: NodeJS.ProcessEnv): NodeJS.ProcessEnv =>
  Object.fromEntries(
    Object.entries(environment).filter(([name]) => CODEX_MCP_SERVER_VARIABLES.test(name)),
  );

/** The user's MCP servers as `mcp_servers.<name>` keys, which leave other servers alone. */
function codexUserMcpServers(
  servers: ReadonlyArray<ResolvedMcpServer>,
  threadId: ThreadId | null,
  codexServers: CodexMcpServerNames | undefined,
): Record<string, Schema.Json> {
  // Codex refuses a command and a URL merged under one name, so its own entry wins there.
  const mergeable = servers.filter(
    ({ name, transport }) =>
      !codexServers?.all.includes(name) ||
      codexServers.stdio.includes(name) === (transport.type === "stdio"),
  );
  return Object.fromEntries(
    mergeable.map((server) => [
      `mcp_servers.${server.name}`,
      server.transport.type === "stdio"
        ? {
            command: server.transport.command,
            args: [...server.transport.args],
            env: {
              ...mcpServerVariableRecord(server.transport.env),
              ...(threadId === null
                ? {}
                : {
                    ...(isBrowserMcpServer(server.transport) && !server.eager
                      ? {}
                      : { [PortScanner.AGENT_THREAD_ENV]: threadId }),
                    [PortScanner.AGENT_MCP_SERVER_ENV]: "1",
                  }),
            },
            ...(threadId !== null && isBrowserMcpServer(server.transport) && !server.eager
              ? { startup_timeout_sec: ownStartLimit(threadId) }
              : {}),
          }
        : {
            url: server.transport.url,
            http_headers: mcpServerVariableRecord(server.transport.headers),
            ...(server.transport.oauth === undefined
              ? {}
              : {
                  oauth: {
                    client_id: server.transport.oauth.clientId,
                    ...(server.transport.oauth.clientSecret?.value
                      ? { client_secret: server.transport.oauth.clientSecret.value }
                      : {}),
                  },
                }),
          },
    ]),
  );
}

const decodeCodexResumeMetadata = Schema.decodeUnknownEffect(
  Schema.Struct({ thread: Schema.Struct({ id: Schema.String, updatedAt: Schema.Number }) }),
);

const CodexChildSelection = Schema.Struct({
  thread: Schema.Struct({ id: Schema.String }),
  model: Schema.NullOr(Schema.String),
  reasoningEffort: Schema.optional(Schema.NullOr(Schema.String)),
  serviceTier: Schema.optional(Schema.NullOr(Schema.String)),
});
const decodeCodexChildModel = Schema.decodeUnknownEffect(CodexChildSelection);

const decodeCodexChildThread = Schema.decodeUnknownEffect(
  Schema.Struct({
    thread: Schema.Struct({
      id: Schema.String,
      model: Schema.optional(Schema.NullOr(Schema.String)),
      reasoningEffort: Schema.optional(Schema.NullOr(Schema.String)),
    }),
  }),
);

// Without a deadline the spawner waits indefinitely for a process that ignores SIGTERM.
const CODEX_APP_SERVER_FORCE_KILL_AFTER = "2 seconds";

export const makeCodexAppServerSpawnCommand = Effect.fn(
  "CodexAdapter.makeCodexAppServerSpawnCommand",
)(function* (input: {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  readonly cwd?: string | undefined;
  readonly env?: NodeJS.ProcessEnv | undefined;
  readonly extendEnv?: boolean | undefined;
  readonly threadId?: string | undefined;
}) {
  const launch = yield* (yield* AgentScope).wrap({
    command: input.command,
    args: input.args,
    name: "codex",
    threadId: input.threadId,
    env: input.env,
    shared: true,
  });
  const spawnCommand = yield* resolveSpawnCommand(launch.command, launch.args, {
    ...(input.env === undefined ? {} : { env: input.env }),
    ...(input.extendEnv === undefined ? {} : { extendEnv: input.extendEnv }),
  });
  const command = ChildProcess.make(spawnCommand.command, spawnCommand.args, {
    ...(input.cwd === undefined ? {} : { cwd: input.cwd }),
    ...(input.env === undefined ? {} : { env: input.env }),
    ...(input.extendEnv === undefined ? {} : { extendEnv: input.extendEnv }),
    shell: spawnCommand.shell,
    forceKillAfter: CODEX_APP_SERVER_FORCE_KILL_AFTER,
  });
  return { command, unit: launch.unit };
});

function readCodexProtocolPath(value: unknown, ...path: ReadonlyArray<string>): unknown {
  let current = value;
  for (const key of path) {
    if (current === null || typeof current !== "object") return undefined;
    current = Reflect.get(current, key);
  }
  return current;
}

/** Codex sets this on every command it starts, to that command's item id. */
const CODEX_COMMAND_ITEM_ENV = "CODEX_TOOL_CALL_ID";
const CODEX_THREAD_ENV_CONFIG_KEY = `shell_environment_policy.set.${PortScanner.AGENT_THREAD_ENV}`;

/**
 * One app-server serves every Codex thread on an instance, so each frame is routed to the
 * T3 thread it belongs to. Frames tied to no thread, such as `initialize`, go to the global log.
 */
function makeCodexProtocolThreadRouter() {
  const threadIdsByNativeId = new Map<string, ThreadId>();
  const threadIdsByRequest = new Map<string, ThreadId>();
  return (direction: "incoming" | "outgoing", frame: unknown): ThreadId | null => {
    const id = readCodexProtocolPath(frame, "id");
    const method = readCodexProtocolPath(frame, "method");
    const isRequest = typeof method === "string";
    const requestKey =
      typeof id === "string" || typeof id === "number"
        ? `${isRequest === (direction === "outgoing") ? "client" : "server"}:${id}`
        : undefined;
    if (!isRequest) {
      if (requestKey === undefined) return null;
      const threadId = threadIdsByRequest.get(requestKey);
      threadIdsByRequest.delete(requestKey);
      const nativeThreadId = readCodexProtocolPath(frame, "result", "thread", "id");
      if (threadId !== undefined && typeof nativeThreadId === "string") {
        threadIdsByNativeId.set(nativeThreadId, threadId);
      }
      return threadId ?? null;
    }

    const params = readCodexProtocolPath(frame, "params");
    const configuredThreadId = readCodexProtocolPath(params, "config", CODEX_THREAD_ENV_CONFIG_KEY);
    const nativeThreadId =
      readCodexProtocolPath(params, "threadId") ?? readCodexProtocolPath(params, "thread", "id");
    let threadId =
      typeof configuredThreadId === "string"
        ? ThreadId.make(configuredThreadId)
        : typeof nativeThreadId === "string"
          ? threadIdsByNativeId.get(nativeThreadId)
          : undefined;
    if (threadId === undefined && typeof nativeThreadId === "string") {
      const parentNativeThreadId = readCodexProtocolPath(
        params,
        "thread",
        "source",
        "subAgent",
        "thread_spawn",
        "parent_thread_id",
      );
      threadId =
        typeof parentNativeThreadId === "string"
          ? threadIdsByNativeId.get(parentNativeThreadId)
          : undefined;
      if (threadId !== undefined) threadIdsByNativeId.set(nativeThreadId, threadId);
    }
    if (threadId !== undefined && requestKey !== undefined) {
      threadIdsByRequest.set(requestKey, threadId);
    }
    return threadId ?? null;
  };
}

export function makeCodexAppServerProtocolLogger(input: {
  readonly nativeEventLogger: ProviderEventLoggers.EventNdjsonLogger | undefined;
  readonly providerSessionId: OrchestrationV2ProviderSession["id"];
}): CodexClient.CodexAppServerClientOptions["logger"] | undefined {
  const { nativeEventLogger } = input;
  if (nativeEventLogger === undefined) {
    return undefined;
  }

  const routeThread = makeCodexProtocolThreadRouter();
  return (event) => {
    if (!shouldPersistProviderEvent("native", event)) return Effect.void;
    const threadId = event.stage === "decoded" ? routeThread(event.direction, event.payload) : null;
    return nativeEventLogger
      .write(
        {
          provider: CODEX_PROVIDER,
          protocol: "codex.app-server",
          kind: "protocol",
          providerSessionId: input.providerSessionId,
          event: redactCodexProtocolValue(boundProviderEventForLogging(event)),
        },
        threadId,
      )
      .pipe(Effect.ignore);
  };
}

function redactCodexProtocolValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(redactCodexProtocolValue);
  }
  if (value === null || typeof value !== "object") {
    if (typeof value !== "string") {
      return value;
    }
    if (/^Bearer\s+/i.test(value)) {
      return "[REDACTED]";
    }
    const trimmed = value.trim();
    if (!(
      (trimmed.startsWith("{") && trimmed.endsWith("}")) ||
      (trimmed.startsWith("[") && trimmed.endsWith("]"))
    )) {
      return value;
    }
    try {
      return Function.pipe(
        JSON.parse(trimmed) as unknown,
        boundProviderEventForLogging,
        redactCodexProtocolValue,
        JSON.stringify,
      );
    } catch {
      return value;
    }
  }
  return Object.fromEntries(
    Object.entries(value).map(([key, nested]) => [
      key,
      isSensitiveCodexProtocolKey(key)
        ? "[REDACTED]"
        : isVariableMap(key, nested)
          ? Object.fromEntries(Object.keys(nested).map((name) => [name, "[REDACTED]"]))
          : redactCodexProtocolValue(nested),
    ]),
  );
}

// Any value in an MCP server's env or headers may be a secret, whatever its name.
function isVariableMap(key: string, value: unknown): value is Record<string, unknown> {
  return (
    (key === "env" || key === "http_headers") &&
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value)
  );
}

function isSensitiveCodexProtocolKey(key: string): boolean {
  const normalized = key.replace(/[^a-z0-9]/gi, "").toLowerCase();
  return (
    key === "openai/downloadUrl" ||
    normalized.endsWith("authorization") ||
    normalized.endsWith("apikey") ||
    normalized.endsWith("token") ||
    normalized.endsWith("password") ||
    normalized.endsWith("secret")
  );
}

/** The native Codex behind `pid`: a launcher becomes it or, like npm's, runs it as a child. */
const findCodexProgram = Effect.fn("CodexAdapter.findCodexProgram")(function* (
  pid: number,
  fileSystem: FileSystem.FileSystem,
  spawner: ChildProcessSpawner.ChildProcessSpawner["Service"],
) {
  const platform = yield* HostProcess.Platform;
  const programs: Array<string> = [];
  if (platform === "linux") {
    const children = yield* fileSystem
      .readFileString(`/proc/${pid}/task/${pid}/children`)
      .pipe(Effect.orElseSucceed(() => ""));
    for (const candidate of [pid, ...children.split(" ").filter(Boolean)]) {
      const link = yield* fileSystem
        .readLink(`/proc/${candidate}/exe`)
        .pipe(Effect.orElseSucceed(() => ""));
      programs.push(link);
    }
  } else if (platform === "darwin") {
    // Codex leads its own process group. `ps` can show a bare "codex" where lsof has the path.
    // The limit is for lsof, which closes every possible fd. The locale keeps non-ASCII paths readable.
    const files = yield* spawner
      .string(
        ChildProcess.make("/bin/sh", [
          "-c",
          'ulimit -n 256 2>/dev/null; LC_ALL=en_US.UTF-8 exec /usr/sbin/lsof "$@"',
          "lsof",
          "-nP",
          "-w",
          "-a",
          "-g",
          String(pid),
          "-d",
          "txt",
          "-Fn",
        ]),
      )
      .pipe(
        Effect.timeout("5 seconds"),
        Effect.orElseSucceed(() => ""),
      );
    for (const line of files.split("\n")) if (line.startsWith("n")) programs.push(line.slice(1));
  }
  const program = programs.find((path) =>
    /^\/(?:.*\/)?codex(?:-[^/]*)?(?: \(deleted\))?$/.test(path),
  );
  if (program === undefined) return undefined;
  return yield* fileSystem.realPath(program).pipe(Effect.orElseSucceed(() => program));
});

const watchCodexProgram = Effect.fn("CodexAdapter.watchCodexProgram")(function* (
  pid: number,
  fileSystem: FileSystem.FileSystem,
  spawner: ChildProcessSpawner.ChildProcessSpawner["Service"],
) {
  const program = yield* findCodexProgram(pid, fileSystem, spawner);
  if (program === undefined) return Effect.succeed(false);
  const identify = fileSystem.stat(program).pipe(
    Effect.map(
      ({ ino, size, mtime }) =>
        `${Option.getOrUndefined(ino)}:${size}:${Option.getOrUndefined(mtime)?.getTime()}`,
    ),
    Effect.catch((error) => Effect.succeed(error.reason._tag === "NotFound" ? "gone" : undefined)),
  );
  const launched = yield* identify;
  const onLinux = (yield* HostProcess.Platform) === "linux";
  // Linux marks a deleted program. Asked last, or `launched` could already be the new program.
  if (onLinux && (yield* findCodexProgram(pid, fileSystem, spawner))?.endsWith(" (deleted)")) {
    return Effect.succeed(true);
  }
  // A path missing without that mark is inside a container.
  if (launched === "gone") return Effect.succeed(!onLinux);
  return identify.pipe(
    Effect.map(
      (current) => current !== undefined && launched !== undefined && current !== launched,
    ),
  );
});

export const openCodexAppServerClient: (
  input: CodexAppServerClientOpenInput,
) => Effect.Effect<
  Effect.Success<ReturnType<CodexAppServerClientFactoryShape["open"]>>,
  ProviderAdapter.ProviderAdapterOpenSessionError,
  | Scope.Scope
  | ChildProcessSpawner.ChildProcessSpawner
  | FileSystem.FileSystem
  | PortScanner.PortDiscovery
  | ProviderEventLoggers.ProviderEventLoggers
> = Effect.fn("CodexAdapter.open")(function* (input: CodexAppServerClientOpenInput) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const fileSystem = yield* FileSystem.FileSystem;
  const { native: nativeEventLogger } = yield* ProviderEventLoggers.ProviderEventLoggers;
  const agentScope = yield* AgentScope;
  const portDiscovery = yield* PortScanner.PortDiscovery;
  const scope = yield* Scope.Scope;
  const environment = {
    ...codexAppServerEnvironment(input.environment),
    ...(input.settings.homePath ? { CODEX_HOME: input.settings.homePath } : {}),
  };
  const binaryPath = input.settings.binaryPath || "codex";
  const args = yield* resolveCodexAppServerArgs({
    binaryPath,
    launchArgs: resolveCodexLaunchArgs(input.settings.launchArgs, input.environment),
    cwd: yield* HostProcess.WorkingDirectory,
    environment,
  }).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
  const { command, unit } = yield* makeCodexAppServerSpawnCommand({
    command: binaryPath,
    args,
    env: environment,
    threadId: input.threadId,
  }).pipe(Effect.provideService(AgentScope, agentScope));
  // Finalizers run in reverse order: reap detached work after terminating the app-server.
  if (unit !== undefined) yield* Scope.addFinalizer(scope, agentScope.stop(unit));
  const handle = yield* spawner.spawn(command).pipe(
    Effect.provideService(Scope.Scope, scope),
    Effect.mapError(
      (cause) =>
        new ProviderAdapter.ProviderAdapterOpenSessionError({
          driver: CODEX_PROVIDER,
          providerSessionId: input.providerSessionId,
          cause,
        }),
    ),
  );
  yield* trackAgentProcess(agentScope, scope, handle.pid, "codex");
  if (unit !== undefined) yield* agentScope.hold(unit, handle.pid);
  // Its shells carry each thread's T3CODE_THREAD_ID, so port discovery reads listeners' threads.
  yield* Effect.acquireRelease(Effect.sync(portDiscovery.trackAgent), (release) =>
    Effect.sync(release),
  );
  const protocolLogger = makeCodexAppServerProtocolLogger({
    nativeEventLogger,
    providerSessionId: input.providerSessionId,
  });
  const clientOptions: CodexClient.CodexAppServerClientOptions =
    protocolLogger === undefined
      ? {}
      : {
          logIncoming: true,
          logOutgoing: true,
          logger: protocolLogger,
        };
  const context = yield* Layer.build(CodexClient.layerChildProcess(handle, clientOptions));
  const client = {
    ...(yield* Effect.service(CodexClient.CodexAppServerClient).pipe(Effect.provide(context))),
    watchProgram: watchCodexProgram(handle.pid, fileSystem, spawner),
  };
  const jobPids = agentScope.windowsJobPids;
  if (unit === undefined || jobPids === undefined) return client;
  return {
    ...client,
    windowsShellThreads: Effect.gen(function* () {
      const binding = yield* WindowsProcessEnvironment.NativeBinding;
      if (binding === null) return [];
      // MCP servers also inherit T3CODE_THREAD_ID. Codex stamps CODEX_THREAD_ID on its shells.
      const processes = WindowsProcessEnvironment.readNativeWindowsProcessEnvironments(
        binding,
        jobPids(unit),
        "CODEX_THREAD_ID",
      );
      if (!processes) return [];
      return [...processes.values()].flatMap(({ value }) => (value ? [value] : []));
    }),
  };
});

export const createCodexAdapter = Effect.fn("CodexAdapter.createCodexAdapter")(function* (
  {
    instanceId,
    environment,
    enabled,
    config,
    viewedIdlePolicy,
  }: ProviderAdapterDriverCreateInput<CodexSettings> &
    Pick<CodexAdapterOptions, "viewedIdlePolicy">,
  hooks: Pick<
    CodexAdapterOptions,
    | "onUsageLimits"
    | "usageLogin"
    | "resolveRuntime"
    | "compatibility"
    | "models"
    | "skillNamesByCwd"
  > = {},
) {
  const clientFactory = yield* CodexAppServerClientFactory;
  const continuationRequests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
  const digest = yield* Digest.Digest;
  const fileSystem = yield* FileSystem.FileSystem;
  const hostEnvironment = yield* HostProcess.Environment;
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const portDiscovery = yield* PortScanner.PortDiscovery;
  const serverConfig = yield* ServerConfig;
  const homeLayout = yield* resolveCodexHomeLayout(config);

  yield* materializeCodexShadowHome(homeLayout).pipe(
    Effect.mapError(
      (cause) =>
        new ProviderAdapterDriverCreateError({
          driver: CODEX_DRIVER_KIND,
          instanceId,
          detail: "Failed to materialize the Codex shadow home.",
          cause,
        }),
    ),
  );

  const settings = {
    ...config,
    enabled,
    binaryPath: expandHomePath(config.binaryPath, yield* HostProcess.HomeDirectory),
    homePath: homeLayout.effectiveHomePath ?? "",
    launchArgs: codexHomeLaunchArgs(yield* Path.Path, homeLayout, config.launchArgs),
  } satisfies CodexSettings;

  const mergedEnvironment = withCodexSqliteHome(
    homeLayout,
    yield* mergeProviderInstanceEnvironment(environment, hostEnvironment),
  );
  return yield* makeCodexAdapter({
    instanceId,
    settings,
    // Managed setup runs its private runtime, so only an existing Codex looks on the vendor PATH.
    environment:
      config.setupMode === "managed"
        ? mergedEnvironment
        : yield* withVendorCliInstallPath(mergedEnvironment),
    clientFactory,
    digest,
    fileSystem,
    idAllocator,
    serverConfig,
    sampleUsage: yield* CodexSampleUsage.CodexSampleUsage,
    continuationRequests,
    watchCommandStops: portDiscovery.watchAgentCommandStops,
    ...hooks,
    ...(viewedIdlePolicy ? { viewedIdlePolicy } : {}),
  });
}, Effect.provide(CodexSampleUsage.layer));

export interface CodexAdapterOptions {
  readonly sampleUsage: CodexSampleUsage.CodexSampleUsage["Service"];
  readonly viewedIdlePolicy?: () => ProviderAdapter.ViewedIdlePolicy;
  readonly instanceId: ProviderInstanceId;
  readonly settings: CodexSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly clientFactory: CodexAppServerClientFactoryShape;
  readonly onUsageLimits?: ManagedServerProvider["applyUsageLimits"];
  readonly usageLogin?: () => { readonly account: string };
  /** The provider's published models, read per turn for catalog defaults. */
  readonly models?: Effect.Effect<ReadonlyArray<ServerProviderModel>>;
  /** Enabled skills per workspace, shared with the driver's scan for the composer. */
  readonly skillNamesByCwd?: Map<string, ReadonlySet<string>>;
  readonly resolveRuntime?: Effect.Effect<CodexEffectiveRuntime, ProviderSetupError, Scope.Scope>;
  readonly compatibility?: (
    version: string,
  ) => Effect.Effect<ServerProviderCompatibilityAdvisory | undefined>;
  readonly digest: Digest.Digest["Service"];
  readonly fileSystem: FileSystem.FileSystem;
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly serverConfig: ServerConfig["Service"];
  /** Omitting this leaves late completions projection-only. */
  readonly continuationRequests?: {
    readonly offer: (
      request: ProviderContinuationRequests.ProviderContinuationRequest,
    ) => Effect.Effect<void>;
  };
  /** Omitting this reports a command the user stopped as one that finished by itself. */
  readonly watchCommandStops?: PortScanner.PortDiscovery["Service"]["watchAgentCommandStops"];
}

export const makeCodexAdapter = Effect.fn("makeCodexAdapter")(function* (
  adapterOptions: CodexAdapterOptions,
) {
  const settings = Option.getOrUndefined(yield* Effect.serviceOption(ServerSettingsService));
  const codexPaused =
    settings?.getSettings.pipe(
      Effect.map((value) => value.codexPaused),
      Effect.orElseSucceed(() => true),
    ) ?? Effect.succeed(false);
  const codexCreditBlockDisabled =
    settings?.getSettings.pipe(
      Effect.map(codexCreditBlockDisabledOf),
      Effect.orElseSucceed(() => false),
    ) ?? Effect.succeed(false);
  const awaitCodexResume =
    settings === undefined
      ? Effect.void
      : Effect.gen(function* () {
          const changes = yield* settings.subscribeChanges;
          if (yield* codexPaused) {
            yield* changes.pipe(
              Stream.filter((value) => !value.codexPaused),
              Stream.runHead,
            );
          }
        }).pipe(Effect.scoped);
  const pausedSubmission = new ProviderAdapter.ProviderAdapterProtocolError({
    driver: CODEX_PROVIDER,
    detail: "Codex is paused.",
  });
  const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  // Fork: the free composer prediction replaces thread/sample while its setting is on.
  const composerPredictions = yield* makeCodexComposerPredictor;
  const composerPredictionEnabled = codexComposerPredictionSetting(
    settings,
    adapterOptions.instanceId,
    adapterOptions.settings.promptSuggestions,
  );
  const hubModelAliases = yield* HubModelAliases.HubModelAliases;
  // The elicitation handler shows T3 Code's own requests and passes on the person's answer to each.
  yield* mcpSessions.showsApprovalRequests(adapterOptions.instanceId);
  const gatewaySignInRequired = (threadId: ThreadId, server: string) =>
    mcpSessions
      .read(threadId, adapterOptions.instanceId)
      .pipe(
        Effect.flatMap((session) =>
          session?.gatewaySignInRequired === undefined
            ? Effect.succeed(false)
            : session.gatewaySignInRequired(server),
        ),
      );
  const readMcpSession = (threadId: ThreadId | null) =>
    threadId === null ? Effect.undefined : mcpSessions.read(threadId, adapterOptions.instanceId);
  const { clientFactory, digest, fileSystem, idAllocator, serverConfig } = adapterOptions;
  const lowMode = yield* providerLow(fileSystem);
  const continuationRequests = adapterOptions.continuationRequests;
  const skillNamesByCwd = adapterOptions.skillNamesByCwd ?? new Map<string, ReadonlySet<string>>();
  // Lets promotion find a loaded thread's skills without I/O.
  const threadCwds = new Map<ProviderThreadId, string>();
  return ProviderAdapter.ProviderAdapter.of({
    instanceId: adapterOptions.instanceId,
    driver: CODEX_PROVIDER,
    checksVersionAtHandshake: adapterOptions.compatibility !== undefined,
    requiresInstallationWhileRunning: true,
    viewedIdlePolicy: adapterOptions.viewedIdlePolicy ?? codexViewedIdlePolicy,
    getCapabilities: Effect.fn("CodexAdapter.getCapabilities")(function () {
      return Effect.succeed(CodexProviderCapabilities);
    }),
    planSelectionTransition: Effect.fn("CodexAdapter.planSelectionTransition")(function () {
      return Effect.succeed(turnScopedSelectionTransition());
    }),
    needsOwnTurn: Effect.fn("CodexAdapter.needsOwnTurn")(function ({ text, providerThreadId }) {
      const skillNames = skillNamesByCwd.get(threadCwds.get(providerThreadId) ?? "");
      // `text` still holds citations as links; `steerTurn` gets them expanded.
      return Effect.succeed(
        skillNames !== undefined &&
          steerInvokesCodexSkill(expandAssistantCitationsForProvider(text), skillNames),
      );
    }),
    openSession: Effect.fn("CodexAdapter.openSession")(
      function* (input) {
        const usageLogin = adapterOptions.usageLogin?.();
        const isUsageLoginCurrent = (retryLogin?: ServerProviderAuth) => {
          const current = adapterOptions.usageLogin?.();
          // A sibling can confirm a new login before this alias finishes probing.
          const confirmed =
            retryLogin?.email && retryLogin.workspaceId
              ? `${retryLogin.email}\0${retryLogin.workspaceId}`
              : undefined;
          if (confirmed && usageLogin?.account && usageLogin.account !== confirmed) return false;
          if (usageLogin === current) return true;
          if (!usageLogin?.account) return false;
          // During credential renewal a timed retry still belongs to the last
          // confirmed login. Never use that fallback for terminal or usage data.
          if (current?.account) return usageLogin.account === current.account;
          return usageLogin.account === confirmed;
        };
        const scope = yield* Scope.Scope;
        const resolvedRuntime =
          adapterOptions.resolveRuntime === undefined
            ? undefined
            : yield* adapterOptions.resolveRuntime.pipe(
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterOpenSessionError({
                      driver: CODEX_PROVIDER,
                      providerSessionId: input.providerSessionId,
                      cause,
                    }),
                ),
              );
        const client = yield* clientFactory.open({
          instanceId: adapterOptions.instanceId,
          threadId: input.threadId,
          providerSessionId: input.providerSessionId,
          runtimePolicy: input.runtimePolicy,
          settings: resolvedRuntime?.config ?? adapterOptions.settings,
          environment: resolvedRuntime?.environment ?? adapterOptions.environment,
        });
        const pluginSkillsReady = yield* makeCodexPluginSkillsReady(client);
        const backgroundCompactionEnabled = input.backgroundCompaction ?? Effect.succeed(false);
        const codexZone = codexTimeZone(resolvedRuntime?.environment ?? adapterOptions.environment);
        const additionalContextByThread = yield* Ref.make(
          new Map<string, NonNullable<CodexTurnStartParams["additionalContext"]>>(),
        );
        const threadsAwaitingContextRestore = yield* Ref.make(new Set<string>());
        // Fork: reloads outside a turn (MCP apps, rollback) use the thread's latest turn inputs,
        // not this shared session's, so they keep its current auto-compact limit.
        const latestThreadInputs = new Map<
          string,
          {
            readonly modelSelection: ModelSelection;
            readonly runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy;
          }
        >();
        const recordThreadInputs = (
          threadId: string | null,
          modelSelection: ModelSelection | undefined,
          runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy | undefined,
        ) => {
          if (threadId !== null && modelSelection !== undefined && runtimePolicy !== undefined) {
            // Admission is per turn; a reload outside a turn reads its own config.
            const { codexAdmission: _admission, ...saved } = runtimePolicy;
            latestThreadInputs.set(threadId, { modelSelection, runtimePolicy: saved });
          }
        };
        const threadInputsFor = (threadId: string | null) =>
          (threadId === null ? undefined : latestThreadInputs.get(threadId)) ??
          (threadId !== null && threadId === input.threadId
            ? {
                modelSelection: input.modelSelection,
                runtimePolicy: (({ codexAdmission: _admission, ...policy }) => policy)(
                  input.runtimePolicy,
                ),
              }
            : undefined);
        // Codex 0.171 began keeping additionalContext in the compacted history; restoring it there duplicates it.
        let compactionKeepsAdditionalContext = false;
        // Codex before 0.173 can keep the prompt and lose the text attached to it, such as when
        // compacting before the turn fails.
        let supportsAttachedTexts = false;
        let supportsRestartSteerReceipts = false;
        // Fork: where this app-server keeps its catalog cache, and its version for that cache.
        let initializedCodexHome: string | undefined;
        let initializedVersion: string | undefined;
        let supportsCompactionThreshold = false;
        let supportsMcpToolRefresh = false;
        // Older Codex drops client developer messages during compaction but only resends additionalContext
        // when it changes. Restore after turn/completed: items injected mid-turn make the turn sample again.
        const restoreAdditionalContext = Effect.fn("CodexAdapter.restoreAdditionalContext")(
          function* (threadId: string) {
            const context = (yield* Ref.get(additionalContextByThread)).get(threadId);
            if (!context) return;
            yield* client.request("thread/inject_items", {
              threadId,
              items: Object.entries(context).map(([key, entry]) =>
                entry.kind === "untrusted"
                  ? {
                      type: "message",
                      role: "user",
                      content: [
                        {
                          type: "input_text",
                          text: `<external_${key}>${entry.value}</external_${key}>`,
                        },
                      ],
                    }
                  : {
                      type: "message",
                      role: "developer",
                      content: [{ type: "input_text", text: `<${key}>${entry.value}</${key}>` }],
                    },
              ),
            });
          },
          Effect.timeout("10 seconds"),
          Effect.catch((cause) =>
            Effect.logWarning("Failed to restore Codex additional context after compaction.", {
              cause,
            }),
          ),
        );
        const events = yield* Queue.unbounded<
          ProviderAdapter.ProviderAdapterEvent,
          ProviderAdapter.ProviderAdapterEventStreamError
        >();
        const initialized = yield* Ref.make(false);
        // After a timeout the session is retiring; waiters must not re-send to the hung app-server.
        const initializeTimeout = yield* Ref.make<
          ProviderAdapter.ProviderAdapterEventStreamError | undefined
        >(undefined);
        // Codex rejects a second initialize on the shared app-server.
        const initializePermit = yield* Semaphore.make(1);
        let programReplaced = Effect.succeed(false);
        const ensureInitialized = initializePermit.withPermit(
          Effect.gen(function* () {
            const alreadyInitialized = yield* Ref.get(initialized);
            if (alreadyInitialized) {
              return;
            }
            const timedOut = yield* Ref.get(initializeTimeout);
            if (timedOut !== undefined) return yield* timedOut;

            const userAgent = yield* client
              .request("initialize", {
                clientInfo: buildCodexInitializeParams().clientInfo,
                capabilities: CODEX_CLIENT_CAPABILITIES,
              })
              .pipe(
                Effect.map((response) => {
                  initializedCodexHome = response.codexHome;
                  return response.userAgent;
                }),
                Effect.catchTags({
                  // Interruption can leave Codex initialized before the local flag is set.
                  CodexAppServerRequestError: (error) =>
                    error.code === -32600 && error.errorMessage === "Already initialized"
                      ? Effect.succeed(null)
                      : Effect.fail(error),
                }),
                // A hung app-server never answers, and every thread on this shared
                // session waits behind the permit. Failing the event stream retires
                // the session, so the next turn spawns a fresh app-server.
                Effect.timeoutOrElse({
                  duration: CODEX_INITIALIZE_TIMEOUT,
                  orElse: () => {
                    const error = new ProviderAdapter.ProviderAdapterEventStreamError({
                      driver: CODEX_PROVIDER,
                      providerSessionId: input.providerSessionId,
                      cause: `Codex app-server did not answer initialize within ${CODEX_INITIALIZE_TIMEOUT}.`,
                    });
                    return Ref.set(initializeTimeout, error).pipe(
                      Effect.andThen(Queue.fail(events, error)),
                      Effect.andThen(Effect.fail(error)),
                    );
                  },
                }),
              );
            const version = userAgent && /\/(\S+)/u.exec(userAgent)?.[1];
            initializedVersion = version || undefined;
            const parsedVersion = version ? parseSemver(version) : null;
            if (parsedVersion) {
              compactionKeepsAdditionalContext =
                parsedVersion.major > 0 || parsedVersion.minor >= 171;
              supportsAttachedTexts =
                parsedVersion.major > 0 ||
                parsedVersion.minor > 173 ||
                (parsedVersion.minor === 173 && parsedVersion.prerelease.length === 0);
              supportsRestartSteerReceipts = parsedVersion.major > 0 || parsedVersion.minor >= 166;
              // The first 0.163 prereleases still take only a boolean.
              supportsCompactionThreshold =
                parsedVersion.major > 0 ||
                parsedVersion.minor > 163 ||
                (parsedVersion.minor === 163 && parsedVersion.prerelease.length === 0);
              // Older Codex warns about the unknown feature, or fails the thread under --strict-config.
              supportsMcpToolRefresh =
                parsedVersion.major > 0 ||
                parsedVersion.minor > 164 ||
                (parsedVersion.minor === 164 && parsedVersion.prerelease.length === 0);
            }
            const advisory =
              version && adapterOptions.compatibility
                ? yield* adapterOptions.compatibility(version)
                : undefined;
            const refused =
              version &&
              brokenRuntimeError({
                instanceId: adapterOptions.instanceId,
                name: "Codex",
                version,
                advisory,
              });
            if (refused) return yield* refused;
            yield* client.notify("initialized", undefined);
            // Nothing waits for this lookup. Until it ends, the program counts as not replaced.
            if (client.watchProgram !== undefined) {
              yield* client.watchProgram.pipe(
                Effect.map((check) => {
                  programReplaced = check;
                }),
                Effect.forkIn(scope),
              );
            }
            yield* Ref.set(initialized, true);
          }),
        );
        // A failed open is discarded, so the next turn spawns the updated binary. The first prompt
        // is also built before its thread loads, from what this version supports.
        yield* ensureInitialized;
        // Failing the event stream makes the session manager release this app-server.
        // Queue.fail lets readers take items already buffered before they see the failure.
        // Buffered events drain before the session manager drops this runtime; refuse work meanwhile.
        let retired = false;
        const retireAppServer = (cause: unknown) =>
          Effect.suspend(() => {
            retired = true;
            return Queue.fail(
              events,
              new ProviderAdapter.ProviderAdapterEventStreamError({
                driver: CODEX_PROVIDER,
                providerSessionId: input.providerSessionId,
                cause,
              }),
            );
          });
        const rejectIfRetired = Effect.suspend(() =>
          retired ? Effect.fail(new CodexAppServerRetiredError()) : Effect.void,
        );
        yield* client.awaitTermination.pipe(Effect.catch(retireAppServer), Effect.forkScoped);
        // The outcome of an unanswered request is unknown, so it fails rather than retries.
        const withAppServerDeadline =
          (method: string) =>
          <A, E, R>(effect: Effect.Effect<A, E, R>) =>
            effect.pipe(
              Effect.timeoutOrElse({
                duration: CODEX_APP_SERVER_REQUEST_DEADLINE,
                orElse: () => {
                  const error = new CodexAppServerUnresponsiveError({ method });
                  return retireAppServer(error).pipe(Effect.andThen(Effect.fail(error)));
                },
              }),
            );
        // Fork: funding and T3's router work marks share one header key per loaded thread.
        const requestedFunding = codexRouterHeaderKey;
        const { verifiedFunding, workspaceConfig } = makeCodexWorkspaceFunding({
          client,
          settings,
        });
        // The effective workspace config sets both thread-local MCP servers and proxy funding.
        const readThreadConfig = Effect.fn("CodexAdapter.readThreadConfig")(function* (
          cwd: string | null | undefined,
          policy: ProviderAdapter.ProviderAdapterRuntimePolicy | undefined,
        ) {
          const requiredFunding = yield* verifiedFunding(policy, policy?.codexAdmission?.config);
          return yield* ensureInitialized.pipe(
            Effect.andThen(workspaceConfig(cwd, policy?.codexAdmission)),
            Effect.flatMap((config) =>
              verifiedFunding(policy, config).pipe(
                Effect.map((funding) => ({
                  mcpServerNames: codexMcpServerNames(config),
                  providerRoute: codexThreadRoute(config, funding),
                })),
              ),
            ),
            Effect.catch((cause) =>
              requiredFunding !== null
                ? Effect.fail(cause)
                : Effect.logDebug("Codex config read failed.").pipe(
                    Effect.as({
                      mcpServerNames: NO_CODEX_MCP_SERVER_NAMES,
                      providerRoute: codexThreadRoute({}, null),
                    }),
                  ),
            ),
            withAppServerDeadline("config/read"),
          );
        });
        const loadedFunding = new Map<string, CodexRouterHeaderKey>();
        const fundingFromConfig = codexRouterHeaderKeyFromConfig;
        // Fork: the native auto-compact limit each loaded thread was loaded with (null: none sent).
        const loadedNativeCompactLimit = new Map<string, number | null>();
        // Fork: closings a turn-start reload created and alone holds. Codex 0.177 reports the
        // thread notLoaded within milliseconds and sends no thread/closed once the reload resumes
        // it, so the reload retires its own entry; a later unsubscribe that joins it keeps it.
        const reloadClosings = new WeakSet<Deferred.Deferred<void>>();
        // An administrator can allow servers by command, which Codex sees only if it starts them.
        const unmanaged = yield* Effect.cached(
          ensureInitialized.pipe(
            Effect.andThen(client.request("configRequirements/read", undefined)),
            Effect.map(({ requirements }) => requirements == null),
            Effect.timeout("5 seconds"),
            Effect.orElseSucceed(() => false),
          ),
        );
        /** The session as Codex gets it. Only what builds a thread's config needs this one. */
        const readThreadMcpSession = Effect.fnUntraced(function* (
          threadId: ThreadId | null,
          cwd: string | null | undefined,
          codexServers: CodexMcpServerNames,
        ) {
          if (threadId === null) return undefined;
          const session = yield* readMcpSession(threadId);
          // Codex merges our entry into its own of that name, and one with both a command and a URL
          // fails the thread. Without its config, any name could clash.
          const clashes = (name: string) =>
            codexServers === NO_CODEX_MCP_SERVER_NAMES || codexServers.all.includes(name);
          const servers = session?.tools?.servers.map((server) =>
            clashes(server.name) ? { ...server, eager: true } : server,
          );
          const hasCommands = servers?.some(
            ({ transport, eager }) => transport.type === "stdio" && !eager,
          );
          if (!session?.tools || !servers || !session.relayCommands || !hasCommands) return session;
          if (!(yield* unmanaged)) return session;
          const relayed = { ...session, tools: { ...session.tools, servers } };
          return yield* McpProviderSession.withCommandsOnFirstUse(relayed, {
            agent: "codex",
            cwd: cwd ?? process.cwd(),
            environment: codexMcpServerEnvironment(adapterOptions.environment),
          });
        });
        const waitForMentionedPlugin = (text: string) =>
          text.includes(":") &&
          text.matchAll(SKILL_MENTION_PATTERN).some((match) => match[2]?.includes(":"))
            ? pluginSkillsReady
            : Effect.void;
        const readSkillNames = Effect.fn("CodexAdapter.readSkillNames")(
          function* (cwd: string | null, text: string) {
            yield* waitForMentionedPlugin(text);
            const response = yield* client
              .request("skills/list", { cwds: cwd === null ? [] : [cwd] })
              .pipe(Effect.timeout("5 seconds"));
            const skillNames = enabledSkillNames(response.data.flatMap((entry) => entry.skills));
            if (cwd !== null) skillNamesByCwd.set(cwd, skillNames);
            return skillNames;
          },
          // A lookup that fails must not lose the steer.
          Effect.catch(() =>
            Effect.logDebug("Codex skills read failed.").pipe(Effect.as(new Set<string>())),
          ),
        );
        const now = yield* DateTime.now;
        const sessionThreadId = input.threadId;
        const session = providerSession({
          providerSessionId: input.providerSessionId,
          providerInstanceId: adapterOptions.instanceId,
          cwd: input.runtimePolicy.cwd,
          model: input.modelSelection.model,
          now,
        });
        const rateLimitSnapshot = yield* Ref.make<CodexRateLimitSnapshot | undefined>(undefined);
        const limitedTurnItems = yield* Ref.make(
          new Map<ProviderThreadId, Extract<OrchestrationV2TurnItem, { type: "error" }>>(),
        );
        const activeTurns = yield* Ref.make(new Map<string, ActiveCodexTurnContext>());
        if (lowMode.enabled) {
          // Native steer requires the exact active turn. Never queue or restart on a race.
          const notifyRunning = Effect.gen(function* () {
            const live = yield* Ref.get(activeTurns);
            if (!live.size) return;
            const status = yield* lowMode.status;
            for (const context of live.values()) {
              if (context.promptPending || context.runningCompactions.size) continue;
              const threadId = context.providerThread.nativeThreadRef?.nativeId;
              if (!threadId || (yield* Ref.get(activeTurns)).get(context.nativeTurnId) !== context)
                continue;
              const notice = lowMode.announce(
                threadId,
                context.subagent === null ? context.input.attemptId : context.nativeTurnId,
                status,
              );
              if (!notice) continue;
              // An ambiguous acknowledgement must not repeat a steer.
              yield* client
                .request("turn/steer", {
                  threadId,
                  expectedTurnId: context.nativeTurnId,
                  input: [
                    {
                      type: "text",
                      text: "<t3_code_turn_notices>\n" + notice + "\n</t3_code_turn_notices>",
                    },
                  ],
                })
                .pipe(
                  Effect.timeout("5 seconds"),
                  Effect.catchCause(() =>
                    Effect.logWarning("Low usage reminder delivery unconfirmed"),
                  ),
                );
            }
          });
          yield* notifyRunning.pipe(
            Effect.andThen(Effect.sleep("15 seconds")),
            Effect.forever,
            Effect.forkIn(scope),
          );
        }
        // Codex reports MCP startup on thread start, usually before the turn context exists.
        const pendingMcpStartup = new Map<string, Map<string, boolean | null>>();
        // By server name: the shared app-server signs a server in for every thread at once.
        const mcpSignIns = new Map<string, CodexMcpSignIn>();
        const turnTokenUsageByThread = new Map<string, CodexTurnTokenUsageState>();
        const usageStateForThread = (nativeThreadId: string) => {
          let state = turnTokenUsageByThread.get(nativeThreadId);
          if (!state) {
            state = makeCodexTurnTokenUsageState();
            turnTokenUsageByThread.set(nativeThreadId, state);
          }
          return state;
        };
        const beginTurnTokenUsage = (context: ActiveCodexTurnContext) => {
          const nativeThreadId = context.providerThread.nativeThreadRef?.nativeId;
          if (!nativeThreadId) return;
          const state = usageStateForThread(nativeThreadId);
          if (state.activeTurnId !== context.nativeTurnId) {
            state.byTurnId.clear();
            state.activeTurnId = context.nativeTurnId;
            getCodexTurnAccumulator(state, context.nativeTurnId);
          }
        };
        const markSubagentUsage = (context: ActiveCodexTurnContext) => {
          const nativeThreadId = context.providerThread.nativeThreadRef?.nativeId;
          if (!nativeThreadId) return;
          getCodexTurnAccumulator(
            usageStateForThread(nativeThreadId),
            context.nativeTurnId,
          ).hasSubagents = true;
        };
        const acceptanceLock = yield* KeyedLock.make<string>();
        type NativeTurnAcceptanceError =
          | CodexAppServerUnresponsiveError
          | CodexAppServerRetiredError
          | CodexErrors.CodexAppServerError
          | ProviderAdapter.ProviderAdapterProtocolError
          | ProviderAdapter.ProviderAdapterTurnStartError
          | Cause.TimeoutError
          | Schema.SchemaError
          | CodexAdmissionConfigUnavailableError;
        interface NativeTurnAcceptance {
          readonly hasPrompt: boolean;
          readonly input: ProviderAdapter.ProviderAdapterTurnInput;
          readonly accepted: Deferred.Deferred<void, NativeTurnAcceptanceError>;
          readonly completed: Deferred.Deferred<void>;
          readonly callerDone: Deferred.Deferred<void>;
          readonly hold?: CodexGoalHold;
          abandoned: boolean;
          submitted: boolean;
          requestSent?: true;
          markTurnNoticesSubmitted?: Effect.Effect<void>;
          promptSubmission?: Deferred.Deferred<void>;
          startNotice?: Extract<OrchestrationV2TurnItem, { type: "system_notice" }>;
          nativeTurnId?: string;
          nativeStarted: boolean;
        }
        // Only the current lane owner may claim an otherwise unidentifiable
        // turn/started. Its RPC stays alive when the public caller times out.
        const nativeTurnAcceptances = new Map<string, NativeTurnAcceptance>();
        const stopAbandonedTurn = (nativeThreadId: string, nativeTurnId: string) =>
          Effect.logWarning("orchestration-v2.codex-abandoned-turn-started", {
            nativeThreadId,
            nativeTurnId,
          }).pipe(
            Effect.andThen(
              client.request("turn/interrupt", { threadId: nativeThreadId, turnId: nativeTurnId }),
            ),
            Effect.catch((cause) =>
              Effect.logWarning("orchestration-v2.codex-abandoned-turn-stop-failed", { cause }),
            ),
            Effect.forkIn(scope),
            Effect.asVoid,
          );
        const turnWaiters = yield* Ref.make(new Map<string, Deferred.Deferred<void, never>>());
        const subagentThreads = yield* Ref.make(new Map<string, CodexSubagentThreadContext>());
        const subagentSelections = new Map<string, Omit<ModelSelection, "instanceId">>();
        // A reroute names one turn; until new settings arrive, the thread's model is unknown.
        const reroutedTurnModels = new Map<string, string>();
        const reroutedThreads = new Set<string>();
        const reportedTurnModel = (nativeThreadId: string, nativeTurnId: string) => {
          const rerouted = reroutedTurnModels.get(nativeTurnId);
          reroutedTurnModels.delete(nativeTurnId);
          if (rerouted !== undefined) return rerouted;
          return reroutedThreads.has(nativeThreadId)
            ? undefined
            : subagentSelections.get(nativeThreadId)?.model;
        };
        const pendingSubagentTurns = yield* Ref.make(
          new Map<string, ReadonlyArray<PendingCodexSubagentTurnStarted>>(),
        );
        // Children messaged on a session that did not start them; most never run another turn.
        const messagedSubagents = new Map<
          string,
          { readonly context: ActiveCodexTurnContext; readonly item: CodexSubAgentActivityItem }
        >();
        const nextProviderTurnOrdinals = yield* Ref.make(new Map<string, number>());
        const providerRetries = yield* Ref.make(
          new Map<ProviderTurnId, ActiveCodexProviderRetry>(),
        );
        const planIds = yield* Ref.make(new Map<string, OrchestrationV2PlanArtifact["id"]>());
        const pendingRuntimeRequests = yield* Ref.make(
          new Map<string, PendingCodexRuntimeRequest>(),
        );
        /** Completed by thread/closed after this connection unsubscribes from the native thread. */
        const threadClosings = new Map<string, Deferred.Deferred<void>>();
        // Codex keeps a loaded thread's config overrides across an in-place thread/resume, and
        // fails every turn once one names a stdio MCP server the config no longer defines.
        const restrictNative = lowMode.restriction.pipe(
          Effect.map((notice) => notice !== undefined),
        );
        const loadedConfig = new Map<
          string,
          {
            servers: ReadonlySet<string>;
            backgroundCompaction: boolean;
            restrictNative: boolean;
            hasT3Mcp: boolean;
            route: ReturnType<typeof codexThreadRoute>;
          }
        >();
        // Codex answers thread/archive for an archived thread with "no rollout found".
        const archivedThreads = new Set<string>();
        const recordLoad = (
          id: string,
          names: CodexMcpServerNames,
          backgroundCompaction: boolean,
          restricted: boolean,
          hasT3Mcp: boolean,
          route: ReturnType<typeof codexThreadRoute>,
        ) => {
          const previous = loadedConfig.get(id);
          loadedConfig.set(id, {
            servers: new Set([...(previous?.servers ?? []), ...names.all]),
            // An in-place resume cannot change async compaction.
            backgroundCompaction: previous?.backgroundCompaction ?? backgroundCompaction,
            restrictNative: previous?.restrictNative ?? restricted,
            hasT3Mcp: previous?.hasT3Mcp ?? hasT3Mcp,
            route: previous?.route ?? route,
          });
        };
        /** Codex acceptForSession covers only the exact command or patch, not future commands. */
        const sessionApprovals = new Map<
          string,
          { readonly runtimeMode: RuntimeMode; readonly kinds: Set<ProviderRequestKind> }
        >();
        // `codex resume` and the Codex app list the native name. A failed rename, including on a
        // Codex without thread/name/set, is forgotten so the next turn sends it again.
        const appliedThreadNames = new Map<string, string>();
        // thread/name/set waits for every in-flight thread/resume on the app-server, and Codex
        // queues the thread's later requests, like turn/start, behind it. It cannot be cancelled,
        // so a rename waits here until the last resume ends; the latest name per thread wins.
        let nativeResumesInFlight = 0;
        const deferredThreadNames = new Map<string, string>();
        const applyThreadName = Effect.fn("CodexAdapter.applyThreadName")(function* (
          threadId: string,
          name: string,
        ) {
          deferredThreadNames.delete(threadId);
          if (appliedThreadNames.get(threadId) === name) return;
          if (nativeResumesInFlight > 0) {
            appliedThreadNames.delete(threadId);
            deferredThreadNames.set(threadId, name);
            return;
          }
          const renamed = yield* client
            .request("thread/name/set", { threadId, name })
            .pipe(Effect.timeout("10 seconds"), Effect.isSuccess);
          if (renamed) appliedThreadNames.set(threadId, name);
          else appliedThreadNames.delete(threadId);
        });
        /** Bind answers to the request's approval set so mode changes invalidate late answers. */
        const endSessionApprovalsOnModeChange = (context: ActiveCodexTurnContext) => {
          const nativeThreadId = context.providerThread.nativeThreadRef?.nativeId;
          if (
            nativeThreadId != null &&
            sessionApprovals.get(nativeThreadId)?.runtimeMode !==
              context.input.runtimePolicy.runtimeMode
          ) {
            sessionApprovals.delete(nativeThreadId);
          }
        };
        const sessionAllowance = (
          nativeThreadId: string,
          context: ActiveCodexTurnContext,
        ): Set<ProviderRequestKind> => {
          const runtimeMode = context.input.runtimePolicy.runtimeMode;
          const allowed = sessionApprovals.get(nativeThreadId);
          if (allowed?.runtimeMode === runtimeMode) return allowed.kinds;
          if (allowed !== undefined) return new Set();
          const kinds = new Set<ProviderRequestKind>();
          sessionApprovals.set(nativeThreadId, { runtimeMode, kinds });
          return kinds;
        };
        /** Retain settled contexts while background commands run so late item events still project. */
        const settledTurns = yield* Ref.make(new Map<string, ActiveCodexTurnContext>());
        const runningCommandItemsByTurn = yield* Ref.make(
          new Map<string, Map<string, TrackedRunningCommandItem>>(),
        );
        const runningDynamicToolsByTurn = yield* Ref.make(
          new Map<string, Map<string, CodexDynamicToolItem>>(),
        );
        const interruptingNativeTurns = yield* Ref.make(new Set<string>());
        // Fork: compaction-loop detection per native thread and the items that delay its stop.
        const compactionLoops = CompactionLoop.makeCompactionLoopTracker();
        const sideEffectItemsByTurn = new Map<string, Set<string>>();
        // A turn start always wins over a recovery check of the same native thread.
        const compactionLoopChecks = new Map<string, Fiber.Fiber<unknown, unknown>>();
        const compactionLoopUnloads = new Set<string>();
        const preemptCompactionLoopCheck = (nativeThreadId: string) => {
          const check = compactionLoopChecks.get(nativeThreadId);
          return check === undefined ? Effect.void : Fiber.interrupt(check).pipe(Effect.asVoid);
        };
        // Running commands the user is stopping outside a turn interrupt; their exit wakes nobody.
        const userStoppedCommandItemIds = yield* Ref.make(new Set<string>());
        if (adapterOptions.watchCommandStops !== undefined) {
          yield* adapterOptions.watchCommandStops({
            variable: CODEX_COMMAND_ITEM_ENV,
            onStop: Effect.fn("CodexAdapter.onCommandStop")(function* (itemId) {
              const running = yield* Ref.get(runningCommandItemsByTurn);
              if (![...running.values()].some((items) => items.has(itemId))) return;
              yield* Ref.update(userStoppedCommandItemIds, (current) =>
                new Set(current).add(itemId),
              );
            }),
            onStopAbandoned: (itemId) =>
              Ref.update(userStoppedCommandItemIds, (current) => {
                const updated = new Set(current);
                updated.delete(itemId);
                return updated;
              }),
          });
        }
        // Commands settled as cancelled, by turn, while their item/completed may still arrive.
        const unknownOutcomeCommandItemsByTurn = yield* Ref.make(new Map<string, Set<string>>());
        const terminalizedNonCompletedNativeTurns = yield* Ref.make(new Set<string>());
        // Keep the stream open until descendants settle to avoid stranding child projections.
        const deferredRootTerminals = yield* Ref.make(new Map<string, DeferredCodexRootTerminal>());
        const imageTurns = new Map<
          string,
          {
            readonly running: Map<
              string,
              {
                readonly revisedPrompt: string | null;
                readonly transparentBackground: boolean | null;
              }
            >;
            readonly saved: Map<string, string>;
            pending: boolean;
            answer?: { readonly id: string; readonly text: string; readonly interrupted?: boolean };
          }
        >();
        const imageTurn = (nativeTurnId: string) => {
          let state = imageTurns.get(nativeTurnId);
          if (state === undefined) {
            state = { running: new Map(), saved: new Map(), pending: false };
            imageTurns.set(nativeTurnId, state);
          }
          return state;
        };
        // Serialize native completion and interrupt timeout so only one publishes terminal events.
        const turnTerminalizationPermit = yield* Semaphore.make(1);
        const goalsByNativeThread = new Map<string, OrchestrationV2ProviderGoal | null>();
        const rootProviderThreads = new Map<string, OrchestrationV2ProviderThread>();
        yield* Scope.addFinalizer(
          scope,
          Effect.sync(() => {
            for (const thread of rootProviderThreads.values()) threadCwds.delete(thread.id);
          }),
        );
        const goalHolds = new Map<string, CodexGoalHold>();
        const continuedRuns = new Map<ProviderTurnId, Array<ActiveCodexTurnContext>>();
        const goalActivations = new Map<
          string,
          { stopped: boolean; wakeObjective: string | undefined }
        >();
        // Held runs must not complete while Stop resolves its target.
        const goalStops = new Map<string, number>();
        // Overload retries since the run last made progress, by native thread. A new run resets it.
        const overloadRetryAttempts = new Map<string, number>();
        // Goals paused because a delegated task will wake the thread; the next ordinary turn resumes them.
        const goalsPausedForWake = new Set<string>();
        // Threads loaded to continue a run a server restart cut off, until that run's turn starts.
        // Codex continues an active goal on load in a turn no run owns. T3 stops that turn and keeps
        // the goal active for the run's turn. Until Codex accepts the load, another writer can own
        // the thread, so a load that ends before then pauses the goal once such a turn shows up.
        const restartLoads = new Map<
          string,
          {
            readonly runId: ProviderAdapter.ProviderAdapterTurnInput["runId"];
            loaded: boolean;
            ended?: true;
          }
        >();
        // The turn no run owns on each thread, until Codex reports its end. Codex adds a turn start
        // to a turn that still runs, and it answers an interrupt before that turn ends.
        const orphanTurns = new Map<
          string,
          {
            readonly nativeTurnId: string;
            readonly ended: Deferred.Deferred<void>;
            readonly retryContext?: ActiveCodexTurnContext;
            onStart?: Effect.Effect<void>;
          }
        >();
        const endOrphanTurn = (nativeThreadId: string, nativeTurnId?: string) =>
          Effect.suspend(() => {
            const orphan = orphanTurns.get(nativeThreadId);
            if (orphan === undefined) return Effect.void;
            if (nativeTurnId !== undefined && orphan.nativeTurnId !== nativeTurnId) {
              return Effect.void;
            }
            orphanTurns.delete(nativeThreadId);
            return Effect.asVoid(Deferred.succeed(orphan.ended, undefined));
          });
        const recordNativeGoal = (
          nativeThreadId: string,
          goal: OrchestrationV2ProviderGoal | null,
          previous = rootProviderThreads.get(nativeThreadId)?.goal,
        ) => {
          const activation = goalActivations.get(nativeThreadId);
          if (
            activation !== undefined &&
            (goal === null ||
              goal.objective !== activation.wakeObjective ||
              goal.status === "active" ||
              goal.status === "complete")
          ) {
            activation.wakeObjective = undefined;
          }
          if (goal?.status !== "paused") {
            goalsPausedForWake.delete(nativeThreadId);
          } else if (
            !goalsByNativeThread.has(nativeThreadId) &&
            previous?.status === "paused" &&
            previous.resumeOnWake === true &&
            previous.objective === goal.objective
          ) {
            goalsPausedForWake.add(nativeThreadId);
          }
          goalsByNativeThread.set(nativeThreadId, goal);
        };
        const latestRunTurnId = (providerTurnId: ProviderTurnId) =>
          continuedRuns.get(providerTurnId)?.at(-1)?.providerTurnId ?? providerTurnId;
        const isContinuedRunDescendant = (
          candidate: ActiveCodexTurnContext,
          context: ActiveCodexTurnContext,
        ) =>
          (continuedRuns.get(context.providerTurnId) ?? [context]).some((ancestor) =>
            isDescendantCodexTurn(candidate, ancestor),
          );

        const emitProviderEvent = (event: ProviderAdapter.ProviderAdapterEvent) =>
          Queue.offer(events, event).pipe(Effect.asVoid);

        // Every Codex thread shares this session, so a phase names the one thread it describes.
        // Once a turn opens Codex may answer without its servers, so only a thread still
        // starting counts its MCP servers.
        const appThreadByNativeThread = new Map<string, ThreadId>();
        // A resume of an already loaded Codex thread keeps its configured MCP servers.
        const mcpSessionByNativeThread = new Map<string, string | undefined>();
        const startingMcpServers = new Map<string, Set<string>>();
        const resumingThreads = new Set<ThreadId>();
        let reportedStartupPhase:
          | { readonly phase: string; readonly threadId: ThreadId }
          | undefined;
        const currentStartupPhase = () => {
          const resuming = [...resumingThreads].at(-1);
          if (resuming !== undefined) return { phase: "resume", threadId: resuming };
          for (const nativeThreadId of [...startingMcpServers.keys()].reverse()) {
            const threadId = appThreadByNativeThread.get(nativeThreadId);
            if (threadId !== undefined) return { phase: "mcp", threadId };
          }
          return undefined;
        };
        const withStartupPhase = (record: OrchestrationV2ProviderSession) =>
          reportedStartupPhase === undefined
            ? record
            : {
                ...record,
                startupPhase: reportedStartupPhase.phase,
                startupPhaseThreadId: reportedStartupPhase.threadId,
              };
        const reportStartupPhase = Effect.fn("CodexAdapter.reportStartupPhase")(function* () {
          const next = currentStartupPhase();
          if (
            next?.phase === reportedStartupPhase?.phase &&
            next?.threadId === reportedStartupPhase?.threadId
          ) {
            return;
          }
          reportedStartupPhase = next;
          yield* emitProviderEvent({
            type: "provider_session.updated",
            driver: CODEX_PROVIDER,
            providerSession: withStartupPhase({ ...session, updatedAt: yield* DateTime.now }),
          });
        });
        const reportingResume = <A, E, R>(threadId: ThreadId, resume: Effect.Effect<A, E, R>) =>
          Effect.sync(() => {
            resumingThreads.add(threadId);
          }).pipe(
            Effect.andThen(reportStartupPhase()),
            Effect.andThen(resume),
            Effect.ensuring(
              Effect.suspend(() => {
                resumingThreads.delete(threadId);
                return reportStartupPhase();
              }),
            ),
          );

        const promptSuggestionsEnabled = input.promptSuggestions ?? Effect.succeed(false);
        // Best effort: older Codex lacks thread/sample, and a sample fails once the user sends again.
        // Delegated threads share this session but have no one typing, so they never sample.
        const samplePromptSuggestion = Effect.fn("CodexAdapter.samplePromptSuggestion")(
          function* (
            context: ActiveCodexTurnContext,
            nativeThreadId: string,
            nativeTurnId: string,
          ) {
            const source = promptSuggestionSource(context.input, context.lastRecordedSteer);
            const composerPrediction = yield* composerPredictionEnabled;
            // Fork: the free prediction keeps its own direct-prompt check, so a wider upstream gate
            // cannot widen it.
            if (
              !canSuggestPrompt(source) ||
              (composerPrediction
                ? !isDirectUserPrompt(source.message)
                : !(yield* promptSuggestionsEnabled))
            ) {
              return;
            }
            let rawSuggestion: string;
            if (composerPrediction) {
              rawSuggestion =
                (yield* composerPredictions.predict({
                  client,
                  environment: resolvedRuntime?.environment ?? adapterOptions.environment,
                  allowCredits: yield* codexCreditBlockDisabled,
                  nativeThreadId,
                  model: context.input.modelSelection.model,
                })) ?? "";
            } else {
              const response = yield* client.raw.request("thread/sample", {
                threadId: nativeThreadId,
                expectedTurnId: nativeTurnId,
                turnTrigger: "automation",
                prompt: PROMPT_SUGGESTION_INSTRUCTION,
                effort: "low",
              });
              yield* adapterOptions.sampleUsage
                .record({
                  instanceId: adapterOptions.instanceId,
                  nativeThreadId,
                  nativeTurnId,
                  model: context.input.modelSelection.model,
                  serviceTier:
                    context.appliedServiceTier ??
                    getCodexServiceTierOptionValue(context.input.modelSelection),
                  response,
                })
                .pipe(
                  Effect.catchTags({
                    CodexSampleUsageWriteError: (error) =>
                      Effect.logWarning("orchestration-v2.codex-sample-usage-write-failed", {
                        error,
                      }),
                  }),
                );
              rawSuggestion = (yield* decodeCodexThreadSampleResponse(response)).text ?? "";
            }
            const suggestion = offerablePromptSuggestion(source, rawSuggestion);
            if (suggestion === null) return;
            yield* emitProviderEvent({
              type: "prompt_suggestion.updated",
              driver: CODEX_PROVIDER,
              threadId: context.projectionThreadId,
              runId: context.input.runId,
              text: suggestion,
            });
          },
          Effect.catchCause((cause) =>
            Effect.logDebug("orchestration-v2.codex-prompt-suggestion-failed", { cause }),
          ),
        );

        const emitImageWorkState =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (context: ActiveCodexTurnContext, pending: boolean) {
            const state = imageTurns.get(context.nativeTurnId);
            if (state === undefined || state.pending === pending) return;
            state.pending = pending;
            yield* emitProviderEvent({
              type: "background_work.updated",
              driver: CODEX_PROVIDER,
              providerTurnId: context.providerTurnId,
              pending,
            });
          });

        const clearImageWork = Effect.fn("CodexAdapter.clearImageWork")(function* (
          context: ActiveCodexTurnContext,
        ) {
          for (const [id, input] of imageTurns.get(context.nativeTurnId)?.running ?? []) {
            yield* emitImageGenerationItem(
              context,
              {
                type: "imageGeneration",
                id,
                ...input,
                status: "cancelled",
                result: "",
              },
              true,
            );
          }
          yield* emitImageWorkState(context, false);
          imageTurns.delete(context.nativeTurnId);
        });

        // Setting a goal passes through cleared and paused states; publish only the result.
        const goalUpdatesHeld = new Set<string>();
        const emitGoalUpdate = Effect.fnUntraced(function* (
          nativeThreadId: string,
          sessionScoped = false,
        ) {
          const providerThread = rootProviderThreads.get(nativeThreadId);
          if (
            providerThread === undefined ||
            !goalsByNativeThread.has(nativeThreadId) ||
            goalUpdatesHeld.has(nativeThreadId)
          ) {
            return;
          }
          const nativeGoal = goalsByNativeThread.get(nativeThreadId) ?? null;
          const goal =
            nativeGoal?.status === "paused" && goalsPausedForWake.has(nativeThreadId)
              ? { ...nativeGoal, resumeOnWake: true as const }
              : nativeGoal;
          if (providerGoalsEqual(providerThread.goal ?? null, goal)) return;
          const updated = { ...providerThread, goal, updatedAt: yield* DateTime.now };
          rootProviderThreads.set(nativeThreadId, updated);
          yield* emitProviderEvent({
            type: "provider_thread.updated",
            driver: CODEX_PROVIDER,
            providerThread: updated,
            ...(sessionScoped ? { sessionScoped: true } : {}),
          });
        });

        const rememberRootProviderThread = Effect.fnUntraced(function* (
          providerThread: OrchestrationV2ProviderThread,
        ) {
          const nativeThreadId = providerThread.nativeThreadRef?.nativeId;
          if (nativeThreadId == null) return;
          rootProviderThreads.set(nativeThreadId, providerThread);
          yield* emitGoalUpdate(nativeThreadId);
        });

        const emitOverloadRetryRow = Effect.fnUntraced(function* (
          context: ActiveCodexTurnContext,
          state: ActiveCodexProviderRetry,
          status: "running" | "failed" | "interrupted",
        ) {
          yield* emitProviderEvent({
            type: "turn_item.updated",
            driver: CODEX_PROVIDER,
            turnItem: makeProviderRetryTurnItem({
              ...(state.id === undefined ? {} : { id: state.id }),
              driver: CODEX_PROVIDER,
              threadId: context.projectionThreadId,
              runId: context.projectionRunId,
              nodeId: context.providerNodeId,
              providerThreadId: context.providerThread.id,
              providerTurnId: state.itemProviderTurnId ?? context.providerTurnId,
              itemOrdinal: state.itemOrdinal,
              failure: state.failure,
              retry: state.retry,
              status,
              startedAt: state.startedAt,
              updatedAt: yield* DateTime.now,
            }),
          });
        });
        const reportMcpStartup = Effect.fn("CodexAdapter.reportMcpStartup")(function* (
          nativeThreadId: string,
          context?: ActiveCodexTurnContext,
        ) {
          const failures = pendingMcpStartup.get(nativeThreadId);
          if (failures === undefined) return;
          // Native children share their owning turn's MCP session and sign-in.
          const root = context
            ? rootCodexTurn(context).owner.providerThread
            : rootProviderThreads.get(nativeThreadId);
          const threadId = root?.appThreadId ?? appThreadByNativeThread.get(nativeThreadId);
          if (threadId === undefined) return;
          pendingMcpStartup.delete(nativeThreadId);
          for (const [name, needsAuth] of failures) {
            if (needsAuth === null) {
              yield* mcpSessions.reportStartup(threadId, adapterOptions.instanceId, name, null);
              continue;
            }
            const signIn = needsAuth || (yield* gatewaySignInRequired(threadId, name));
            const providerThreadId =
              root?.id ??
              idAllocator.derive.providerThread({ driver: CODEX_PROVIDER, nativeThreadId });
            yield* mcpSessions.reportStartup(
              threadId,
              adapterOptions.instanceId,
              name,
              {
                // Codex splits config override keys on every dot.
                canDisable: !name.includes("."),
                ...(signIn ? { signIn: { threadId, providerThreadId } } : {}),
              },
              yield* serverSettings.getSettings.pipe(Effect.orElseSucceed(() => undefined)),
            );
          }
        });

        const releaseGoalUpdates = (nativeThreadId: string) =>
          Effect.suspend(() => {
            goalUpdatesHeld.delete(nativeThreadId);
            return emitGoalUpdate(nativeThreadId);
          });

        // Only new model output proves recovery; local item/completed can arrive during upstream retries.
        // Runs on every model output frame and is almost always a no-op; only a pending retry gets a span.
        const completeProviderRetry = Effect.fnUntraced(function* (
          context: ActiveCodexTurnContext,
          updatedAt: DateTime.Utc,
        ) {
          const providerRetry = yield* Ref.modify(providerRetries, (current) => {
            const retry = current.get(context.providerTurnId);
            if (retry === undefined) {
              return [undefined, current] as const;
            }
            const updated = new Map(current);
            updated.delete(context.providerTurnId);
            return [retry, updated] as const;
          });
          if (providerRetry === undefined) {
            return;
          }
          context.recoveredProviderRetries = (context.recoveredProviderRetries ?? 0) + 1;
          const nativeThreadId = context.providerThread.nativeThreadRef?.nativeId;
          if (context.subagent === null && nativeThreadId != null) {
            overloadRetryAttempts.delete(nativeThreadId);
          }
          yield* emitProviderEvent({
            type: "turn_item.updated",
            driver: CODEX_PROVIDER,
            turnItem: codexRetryTurnItem(context, providerRetry, "completed", updatedAt),
          }).pipe(Effect.withSpan("CodexAdapter.completeProviderRetry"));
        });

        const registerRootTurn = Effect.fn("CodexAdapter.registerRootTurn")(function* (
          input: {
            readonly hasPrompt?: boolean;
            readonly turnInput: ProviderAdapter.ProviderAdapterTurnInput;
            readonly nativeTurnId: string;
            readonly startedAt: DateTime.Utc;
            readonly waitForNativeStart?: boolean;
          },
          isAbandoned = () => false,
        ) {
          const existing = (yield* Ref.get(activeTurns)).get(input.nativeTurnId);
          if (existing !== undefined) {
            return existing;
          }
          const openingNativeThreadId = input.turnInput.providerThread.nativeThreadRef?.nativeId;
          if (openingNativeThreadId != null && startingMcpServers.delete(openingNativeThreadId)) {
            yield* reportStartupPhase();
          }
          const providerTurnId = idAllocator.derive.providerTurn({
            driver: CODEX_PROVIDER,
            nativeTurnId: input.nativeTurnId,
          });
          const context: ActiveCodexTurnContext = {
            ...(input.waitForNativeStart ? { nativeStartReady: yield* Deferred.make<void>() } : {}),
            ...(input.hasPrompt ? { promptPending: true } : {}),
            input: input.turnInput,
            projectionAppThread: input.turnInput.appThread,
            projectionThreadId: input.turnInput.threadId,
            projectionRunId: input.turnInput.runId,
            nativeTurnId: input.nativeTurnId,
            providerThread: input.turnInput.providerThread,
            providerTurnId,
            providerTurnOrdinal: input.turnInput.providerTurnOrdinal,
            providerNodeId: input.turnInput.rootNodeId,
            providerNodeStartedAt: input.startedAt,
            itemParentNodeId: input.turnInput.rootNodeId,
            rootNodeId: input.turnInput.rootNodeId,
            subagent: null,
            startedAt: input.startedAt,
            itemPositions: new Map(),
            assistantMessagePhases: new Map(),
            fileChangeKindsByItem: new Map(),
            asyncMessageIds: new Set(),
            runningCompactions: new Map(),
            finalAnswerItemIds: new Set(),
            completedFinalAnswerTexts: new Set(),
            runningWebSearchItems: new Map(),
            runningFileChangeItems: new Map(),
          };
          if (isAbandoned()) return context;
          yield* Ref.update(limitedTurnItems, (current) => {
            const next = new Map(current);
            next.delete(context.providerThread.id);
            return next;
          });
          beginTurnTokenUsage(context);
          endSessionApprovalsOnModeChange(context);
          yield* Ref.update(activeTurns, (current) => {
            const updated = new Map(current);
            updated.set(input.nativeTurnId, context);
            return updated;
          });
          yield* emitProviderEvent({
            type: "provider_turn.updated",
            driver: CODEX_PROVIDER,
            threadId: input.turnInput.threadId,
            providerTurn: {
              id: providerTurnId,
              providerThreadId: input.turnInput.providerThread.id,
              nodeId: input.turnInput.rootNodeId,
              runAttemptId: input.turnInput.attemptId,
              nativeTurnRef: {
                driver: CODEX_PROVIDER,
                nativeId: input.nativeTurnId,
                strength: "strong",
              },
              ordinal: input.turnInput.providerTurnOrdinal,
              status: "running",
              startedAt: input.startedAt,
              completedAt: null,
            },
          });
          yield* rememberRootProviderThread(input.turnInput.providerThread);
          if (input.turnInput.runtimePolicy.cwd !== null) {
            threadCwds.set(input.turnInput.providerThread.id, input.turnInput.runtimePolicy.cwd);
          }
          if (openingNativeThreadId != null)
            yield* reportMcpStartup(openingNativeThreadId, context);
          return context;
        });

        /** Called with the terminalization permit for a held run's next native turn. */
        const registerHeldTurn = Effect.fn("CodexAdapter.registerHeldTurn")(function* (
          nativeThreadId: string,
          hold: CodexGoalHold,
          turn: {
            readonly id: string;
            readonly startedAt: DateTime.Utc;
            readonly queued?: boolean;
          },
          turnInput = hold.context.input,
          isAbandoned = () => false,
        ) {
          yield* emitProviderEvent({
            type: "provider_turn.updated",
            driver: CODEX_PROVIDER,
            threadId: hold.context.projectionThreadId,
            providerTurn: hold.completedTurn,
          });
          const next = yield* registerRootTurn(
            {
              turnInput: {
                ...turnInput,
                providerTurnOrdinal: hold.context.providerTurnOrdinal + 1,
              },
              nativeTurnId: turn.id,
              startedAt: turn.startedAt,
              ...(turn.queued === undefined ? {} : { waitForNativeStart: turn.queued }),
            },
            () => isAbandoned() || goalHolds.get(nativeThreadId) !== hold,
          );
          if (isAbandoned() || goalHolds.get(nativeThreadId) !== hold) return next;
          const selection = hold.context.appliedModelSelection;
          if (selection !== undefined) next.appliedModelSelection ??= selection;
          const appliedServiceTier = hold.context.appliedServiceTier;
          if (appliedServiceTier !== undefined) next.appliedServiceTier ??= appliedServiceTier;
          goalHolds.delete(nativeThreadId);
          const goalRun = continuedRuns.get(hold.context.providerTurnId) ?? [hold.context];
          goalRun.push(next);
          continuedRuns.set(hold.context.providerTurnId, goalRun);
          continuedRuns.set(next.providerTurnId, goalRun);
          if (hold.overloadRetry !== undefined) {
            const state: ActiveCodexProviderRetry = {
              ...hold.overloadRetry.state,
              retry: { ...hold.overloadRetry.state.retry, retryDelayMs: null },
            };
            yield* Ref.update(providerRetries, (current) =>
              new Map(current).set(next.providerTurnId, state),
            );
            if (state.ordinaryRetryStartedAt === null) yield* watchProviderRetry(next, state);
            if (hold.context.pendingSteers?.size) {
              next.pendingSteers = hold.context.pendingSteers;
              next.retrySteerIds = [...next.pendingSteers.keys()];
            }
            yield* emitOverloadRetryRow(next, state, "running");
          }
          yield* Deferred.succeed(hold.next, next);
          return next;
        });

        const acceptNativeTurn = Effect.fn("CodexAdapter.acceptNativeTurn")(function* (
          nativeThreadId: string,
          acceptance: NativeTurnAcceptance,
          turn: {
            readonly id: string;
            readonly startedAt: DateTime.Utc;
            readonly queued?: boolean;
          },
        ) {
          // A notification may have already accepted and completed this turn
          // while the request was waiting for its reply. Never register it twice.
          if (acceptance.nativeTurnId !== undefined) return;
          acceptance.nativeTurnId = turn.id;
          acceptance.nativeStarted = !turn.queued;
          if (acceptance.hold !== undefined && goalHolds.get(nativeThreadId) !== acceptance.hold) {
            acceptance.abandoned = true;
          }
          if (acceptance.abandoned) {
            if (acceptance.nativeStarted) yield* stopAbandonedTurn(nativeThreadId, turn.id);
          } else {
            const context = yield* acceptance.hold === undefined
              ? registerRootTurn(
                  {
                    hasPrompt: acceptance.hasPrompt,
                    turnInput: acceptance.input,
                    nativeTurnId: turn.id,
                    startedAt: turn.startedAt,
                    ...(turn.queued === undefined ? {} : { waitForNativeStart: turn.queued }),
                  },
                  () => acceptance.abandoned,
                )
              : registerHeldTurn(
                  nativeThreadId,
                  acceptance.hold,
                  turn,
                  acceptance.input,
                  () => acceptance.abandoned,
                );
            // turn/started can arrive while registration is publishing the
            // context, before that handler can see nativeStartReady itself.
            yield* acceptance.markTurnNoticesSubmitted ?? Effect.void;
            if (acceptance.nativeStarted && context.nativeStartReady !== undefined) {
              yield* Deferred.succeed(context.nativeStartReady, undefined);
            }
            if (acceptance.startNotice !== undefined) {
              const now = yield* DateTime.now;
              yield* emitProviderEvent({
                type: "turn_item.updated",
                driver: CODEX_PROVIDER,
                turnItem: {
                  ...acceptance.startNotice,
                  level: "info",
                  title: "Codex confirmed startup",
                  message: "Codex accepted the turn start.",
                  completedAt: now,
                  updatedAt: now,
                },
              });
            }
          }
          yield* Deferred.succeed(acceptance.accepted, undefined);
        });

        const emitStartWaiting = Effect.fnUntraced(function* (
          acceptance: NativeTurnAcceptance,
          message: string,
        ) {
          if (acceptance.abandoned || acceptance.nativeTurnId !== undefined) return;
          const { input } = acceptance;
          const now = yield* DateTime.now;
          const turnItem = {
            id: idAllocator.derive.runSignalTurnItem({
              runId: input.runId,
              signal: "codex-start-confirmation",
            }),
            threadId: input.threadId,
            runId: input.runId,
            nodeId: input.rootNodeId,
            providerThreadId: input.providerThread.id,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: input.providerTurnOrdinal * 100,
            type: "system_notice",
            status: "completed",
            level: "warning",
            title: "Waiting for Codex to confirm startup",
            message,
            startedAt: acceptance.startNotice?.startedAt ?? now,
            completedAt: now,
            updatedAt: now,
          } satisfies NonNullable<NativeTurnAcceptance["startNotice"]>;
          acceptance.startNotice = turnItem;
          yield* emitProviderEvent({
            type: "turn_item.updated",
            driver: CODEX_PROVIDER,
            turnItem,
          });
        }, turnTerminalizationPermit.withPermits(1));

        const awaitTurnStart = Effect.fn("CodexAdapter.awaitTurnStart")(function* (
          acceptance: NativeTurnAcceptance,
        ) {
          // While delivery is uncertain, retry confirmation of the owned request. Resending can duplicate work.
          for (let check = 1; check <= CODEX_START_CONFIRMATION_CHECKS; check++) {
            const confirmed = yield* Deferred.await(acceptance.accepted).pipe(
              Effect.timeoutOption(CODEX_APP_SERVER_REQUEST_DEADLINE),
            );
            if (Option.isSome(confirmed)) return;
            if (check < CODEX_START_CONFIRMATION_CHECKS) {
              yield* emitStartWaiting(
                acceptance,
                "Codex is still starting. T3 will check again for its response.",
              );
            }
          }
          const error = new CodexAppServerUnresponsiveError({
            method: "turn/start",
            checks: CODEX_START_CONFIRMATION_CHECKS,
          });
          yield* retireAppServer(error);
          return yield* error;
        });

        /** Holds ownership of pending starts after the caller leaves, until Codex answers or the app-server is retired. */
        const submitNativeTurn = (
          turnInput: ProviderAdapter.ProviderAdapterTurnInput,
          method: "turn/start" | "thread/compact/start",
          request: Effect.Effect<
            | { readonly id: string; readonly startedAt: DateTime.Utc; readonly queued?: boolean }
            | undefined,
            NativeTurnAcceptanceError
          >,
          options?: { readonly hasPrompt?: boolean; readonly hold?: CodexGoalHold },
        ) =>
          Effect.uninterruptibleMask((restore) =>
            Effect.gen(function* () {
              const threadId = yield* getNativeThreadId(turnInput.providerThread);
              yield* preemptCompactionLoopCheck(threadId);
              const hold = options?.hold;
              const acceptance: NativeTurnAcceptance = {
                hasPrompt: options?.hasPrompt ?? false,
                input: turnInput,
                accepted: yield* Deferred.make<void, NativeTurnAcceptanceError>(),
                completed: yield* Deferred.make<void>(),
                callerDone: yield* Deferred.make<void>(),
                abandoned: false,
                submitted: false,
                nativeStarted: false,
                ...(hold === undefined ? {} : { hold }),
              };
              const lane = yield* acceptanceLock
                .withLock(
                  threadId,
                  Effect.gen(function* () {
                    yield* rejectIfRetired;
                    if (hold !== undefined && goalHolds.get(threadId) !== hold) {
                      yield* Deferred.succeed(acceptance.accepted, undefined);
                      return;
                    }
                    if (method === "turn/start" && turnInput.claimStartDeadline?.() === false) {
                      return yield* new ProviderAdapter.ProviderAdapterProtocolError({
                        driver: CODEX_PROVIDER,
                        detail: "The turn start expired before Codex could receive it.",
                      });
                    }
                    acceptance.submitted = true;
                    nativeTurnAcceptances.set(threadId, acceptance);
                    yield* request.pipe(
                      Effect.flatMap((turn) =>
                        turn === undefined
                          ? Effect.void
                          : acceptNativeTurn(threadId, acceptance, turn).pipe(
                              turnTerminalizationPermit.withPermits(1),
                            ),
                      ),
                      Effect.catchCause((cause) =>
                        Cause.hasInterruptsOnly(cause)
                          ? Effect.void
                          : acceptance.nativeTurnId === undefined
                            ? Deferred.failCause(acceptance.accepted, cause).pipe(Effect.asVoid)
                            : Effect.logWarning(
                                "orchestration-v2.codex-accepted-turn-response-failed",
                                {
                                  nativeThreadId: threadId,
                                  nativeTurnId: acceptance.nativeTurnId,
                                  cause,
                                },
                              ),
                      ),
                      Effect.interruptible,
                      Effect.forkIn(scope),
                    );
                    const accepted = Deferred.await(acceptance.accepted);
                    const startResponse =
                      hold !== undefined
                        ? accepted
                        : method === "turn/start"
                          ? awaitTurnStart(acceptance)
                          : accepted.pipe(withAppServerDeadline(method));
                    yield* Effect.raceFirst(
                      startResponse.pipe(Effect.andThen(Effect.never)),
                      Effect.gen(function* () {
                        yield* Deferred.await(acceptance.callerDone);
                        if (!acceptance.abandoned) return;
                        // A late start or interrupt acknowledgement doesn't prove the turn stopped.
                        yield* accepted.pipe(
                          Effect.andThen(Deferred.await(acceptance.completed)),
                          withAppServerDeadline("turn/completed"),
                        );
                      }),
                    );
                  }).pipe(
                    Effect.ensuring(
                      Effect.sync(() => {
                        if (nativeTurnAcceptances.get(threadId) === acceptance) {
                          nativeTurnAcceptances.delete(threadId);
                        }
                      }),
                    ),
                    Effect.catchCause((cause) =>
                      Cause.hasInterruptsOnly(cause)
                        ? Effect.void
                        : Deferred.isDone(acceptance.accepted).pipe(
                            Effect.flatMap((accepted) =>
                              accepted
                                ? Effect.logWarning(
                                    "orchestration-v2.codex-turn-acceptance-failed",
                                    {
                                      nativeThreadId: threadId,
                                      cause,
                                    },
                                  )
                                : Deferred.failCause(acceptance.accepted, cause).pipe(
                                    Effect.asVoid,
                                  ),
                            ),
                          ),
                    ),
                  ),
                )
                .pipe(Effect.interruptible, Effect.forkIn(scope));
              yield* restore(Deferred.await(acceptance.accepted)).pipe(
                Effect.onInterrupt(() =>
                  Effect.gen(function* () {
                    // A queued report claim and local RPC enqueue settle together before abandonment.
                    if (acceptance.promptSubmission !== undefined) {
                      yield* Deferred.await(acceptance.promptSubmission);
                    }
                    acceptance.abandoned = true;
                    if (!acceptance.submitted) {
                      yield* Fiber.interrupt(lane);
                      return;
                    }
                    if (
                      acceptance.nativeTurnId !== undefined &&
                      !(yield* Deferred.isDone(acceptance.completed))
                    ) {
                      const nativeTurnId = acceptance.nativeTurnId;
                      yield* Ref.update(activeTurns, (current) => {
                        const next = new Map(current);
                        next.delete(nativeTurnId);
                        return next;
                      });
                      if (acceptance.nativeStarted) {
                        yield* stopAbandonedTurn(threadId, acceptance.nativeTurnId);
                      }
                    }
                  }),
                ),
                Effect.ensuring(Deferred.succeed(acceptance.callerDone, undefined)),
              );
            }),
          );

        const findActiveTurnByNativeThreadId =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (nativeThreadId: string) {
            const turns = Array.from((yield* Ref.get(activeTurns)).values());
            return turns.find(
              (context) => context.providerThread.nativeThreadRef?.nativeId === nativeThreadId,
            );
          });

        // Native events can arrive before their turn registers, so lookups retry briefly.
        const awaitRegisteredTurn = Effect.fnUntraced(function* (
          lookup: Effect.Effect<ActiveCodexTurnContext | undefined>,
          attemptsRemaining = 1_000,
        ): Effect.fn.Return<ActiveCodexTurnContext | undefined> {
          const context = yield* lookup;
          if (context !== undefined || attemptsRemaining <= 0) {
            return context;
          }
          yield* Effect.yieldNow;
          return yield* awaitRegisteredTurn(lookup, attemptsRemaining - 1);
        });

        // Streaming updates repeatedly await this context; avoid a span for each update.
        const awaitActiveTurn = (nativeTurnId: string) =>
          awaitRegisteredTurn(
            Ref.get(activeTurns).pipe(Effect.map((turns) => turns.get(nativeTurnId))),
          );

        const resolveItemEventContext =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (nativeTurnId: string) {
            const settled = (yield* Ref.get(settledTurns)).get(nativeTurnId);
            if (settled !== undefined) {
              return { context: settled, settled: true } as const;
            }
            const context = yield* awaitActiveTurn(nativeTurnId);
            return context === undefined ? undefined : ({ context, settled: false } as const);
          });

        const trackRunningCommandItem = (nativeTurnId: string, item: TrackedRunningCommandItem) =>
          Ref.update(runningCommandItemsByTurn, (current) => {
            const updated = new Map(current);
            const items = new Map(updated.get(nativeTurnId) ?? []);
            items.set(item.id, item);
            updated.set(nativeTurnId, items);
            return updated;
          });

        const backgroundRosterPermit = yield* Semaphore.make(1);
        const commandTurnsFor = Effect.fnUntraced(function* (
          providerThread: OrchestrationV2ProviderThread,
        ) {
          // Settlement inserts into the settled map before deleting from the active one.
          const active = yield* Ref.get(activeTurns);
          const settled = yield* Ref.get(settledTurns);
          return [...new Map([...settled, ...active])].filter(
            ([, turn]) => turn.providerThread.id === providerThread.id,
          );
        });

        const publishBackgroundWait = Effect.fnUntraced(function* (
          providerThread: OrchestrationV2ProviderThread,
        ) {
          const nativeThreadId = providerThread.nativeThreadRef?.nativeId;
          if (nativeThreadId == null) return;
          const current = rootProviderThreads.get(nativeThreadId);
          if (current === undefined || current.id !== providerThread.id) return;
          const turns = yield* commandTurnsFor(providerThread);
          const running = yield* Ref.get(runningCommandItemsByTurn);
          const pendingBackgroundTasks = turns.flatMap(([turnId, turn]) =>
            [...(running.get(turnId)?.values() ?? [])].flatMap((item) =>
              item.awaited === undefined
                ? []
                : [
                    {
                      taskId: item.awaited.taskId,
                      kind: "command" as const,
                      command: item.command,
                      awaited: true as const,
                      ...(item.awaited.needsUserAction ? { needsUserAction: true as const } : {}),
                      runId: turn.input.runId,
                      itemId: idAllocator.derive.turnItemFromProviderItem({
                        driver: CODEX_PROVIDER,
                        nativeItemId: item.id,
                      }),
                      sourceThreadId: turn.projectionThreadId,
                    },
                  ],
            ),
          );
          const previous = current.pendingBackgroundTasks ?? [];
          if (
            previous.length === pendingBackgroundTasks.length &&
            previous.every((task, index) => {
              const next = pendingBackgroundTasks[index];
              return (
                task.taskId === next?.taskId &&
                task.runId === next.runId &&
                task.needsUserAction === next.needsUserAction
              );
            })
          )
            return;
          const updated = { ...current, pendingBackgroundTasks, updatedAt: yield* DateTime.now };
          rootProviderThreads.set(nativeThreadId, updated);
          yield* emitProviderEvent({
            type: "provider_thread.updated",
            driver: CODEX_PROVIDER,
            providerThread: updated,
          });
        });
        const syncBackgroundWait = (providerThread: OrchestrationV2ProviderThread) =>
          backgroundRosterPermit.withPermits(1)(publishBackgroundWait(providerThread));

        interface ToolCompletion {
          readonly node: OrchestrationV2ExecutionNode;
          readonly turnItem: OrchestrationV2TurnItem;
          readonly sessionScoped?: boolean;
        }
        // A run checks pending work as soon as its final event arrives, but the process
        // must stay alive through delivery. Late results can reuse a settled item's id.
        const undeliveredResults = new Set<OrchestrationV2TurnItem>();
        const queueToolCompletion = ({ node, turnItem, sessionScoped }: ToolCompletion) => {
          const rejected = Queue.offerAllUnsafe(events, [
            { type: "node.updated", driver: CODEX_PROVIDER, node },
            {
              type: "turn_item.updated",
              driver: CODEX_PROVIDER,
              turnItem,
              ...(sessionScoped ? { sessionScoped: true } : {}),
            },
          ]);
          if (rejected.length === 0) undeliveredResults.add(turnItem);
        };

        const clearRunningCommandItem = (
          nativeTurnId: string,
          nativeItemId: string,
          completion?: ToolCompletion,
        ) =>
          Ref.modify(runningCommandItemsByTurn, (current) => {
            if (completion) queueToolCompletion(completion);
            const items = current.get(nativeTurnId);
            if (items === undefined || !items.has(nativeItemId)) {
              return [{ turnDrained: !items?.size, tracked: undefined }, current] as const;
            }
            const remaining = new Map(items);
            remaining.delete(nativeItemId);
            const updated = new Map(current);
            if (remaining.size === 0) {
              updated.delete(nativeTurnId);
            } else {
              updated.set(nativeTurnId, remaining);
            }
            const tracked = items.get(nativeItemId);
            return [{ turnDrained: remaining.size === 0, tracked }, updated] as const;
          });

        interface PendingMcpCapture {
          readonly item: Extract<CodexDynamicToolItem, { readonly type: "mcpToolCall" }>;
          readonly fiber: Fiber.Fiber<void>;
        }
        const pendingMcpCaptures = yield* Ref.make(
          new Map<string, ReadonlyMap<string, PendingMcpCapture>>(),
        );
        const takePendingMcpCapture = (
          nativeTurnId: string,
          nativeItemId: string,
          completion?: ToolCompletion,
          clip?: Effect.Success<ReturnType<typeof buildAgentMessageArtifacts>>,
        ) =>
          Ref.modify(pendingMcpCaptures, (current) => {
            const captures = current.get(nativeTurnId);
            if (captures === undefined || !captures.has(nativeItemId)) {
              return [false, current] as const;
            }
            if (clip) {
              Queue.offerAllUnsafe(events, [
                { type: "node.updated", driver: CODEX_PROVIDER, node: clip.node },
                { type: "message.updated", driver: CODEX_PROVIDER, message: clip.message },
                { type: "turn_item.updated", driver: CODEX_PROVIDER, turnItem: clip.turnItem },
              ]);
            }
            if (completion) queueToolCompletion(completion);
            const remaining = new Map(captures);
            remaining.delete(nativeItemId);
            const updated = new Map(current);
            if (remaining.size === 0) updated.delete(nativeTurnId);
            else updated.set(nativeTurnId, remaining);
            return [true, updated] as const;
          });

        const trackRunningDynamicTool = (nativeTurnId: string, item: CodexDynamicToolItem) =>
          Ref.update(runningDynamicToolsByTurn, (current) => {
            const updated = new Map(current);
            const items = new Map(updated.get(nativeTurnId) ?? []);
            items.set(item.id, item);
            updated.set(nativeTurnId, items);
            return updated;
          });

        const clearRunningDynamicTool = (
          nativeTurnId: string,
          nativeItemId: string,
          completion?: ToolCompletion,
        ) =>
          Ref.update(runningDynamicToolsByTurn, (current) => {
            if (completion) queueToolCompletion(completion);
            const items = current.get(nativeTurnId);
            if (items === undefined || !items.has(nativeItemId)) {
              return current;
            }
            const remaining = new Map(items);
            remaining.delete(nativeItemId);
            const updated = new Map(current);
            if (remaining.size === 0) {
              updated.delete(nativeTurnId);
            } else {
              updated.set(nativeTurnId, remaining);
            }
            return updated;
          });

        const turnHasRetainedBackgroundWork =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (nativeTurnId: string) {
            const commands = (yield* Ref.get(runningCommandItemsByTurn)).get(nativeTurnId);
            if (commands !== undefined && commands.size > 0) {
              return true;
            }
            const tools = (yield* Ref.get(runningDynamicToolsByTurn)).get(nativeTurnId);
            if ((yield* Ref.get(pendingMcpCaptures)).has(nativeTurnId)) {
              return true;
            }
            const images = imageTurns.get(nativeTurnId);
            if (images !== undefined && (images.running.size > 0 || images.saved.size > 0)) {
              return true;
            }
            if (tools === undefined) {
              return false;
            }
            for (const item of tools.values()) {
              if (isPersistentCodexDynamicTool(item)) {
                return true;
              }
            }
            return false;
          });

        const releaseSettledTurnIfIdle =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (nativeTurnId: string) {
            if (yield* turnHasRetainedBackgroundWork(nativeTurnId)) {
              return;
            }
            // Not pending work, but a late item/completed still needs this context to route.
            if ((yield* Ref.get(unknownOutcomeCommandItemsByTurn)).has(nativeTurnId)) return;
            yield* Ref.update(settledTurns, (current) => {
              if (!current.has(nativeTurnId)) {
                return current;
              }
              const updated = new Map(current);
              updated.delete(nativeTurnId);
              return updated;
            });
            imageTurns.delete(nativeTurnId);
          });

        /**
         * When a turn is interrupted or failed, Codex often leaves commandExecution
         * items mid-flight (no item/completed). Emit terminal turn items before
         * turn.terminal so the projection never keeps a forever-running command card.
         */
        const terminalizeRunningCommandItems = Effect.fn(
          "CodexAdapter.terminalizeRunningCommandItems",
        )(function* (
          context: ActiveCodexTurnContext,
          nativeTurnId: string,
          status: "interrupted" | "failed" | "cancelled",
          completedAt: DateTime.Utc,
          only?: ReadonlySet<string>,
        ) {
          const items = (yield* Ref.get(runningCommandItemsByTurn)).get(nativeTurnId);
          if (items === undefined || items.size === 0) {
            return;
          }
          for (const tracked of items.values()) {
            if (only !== undefined && !only.has(tracked.id)) continue;
            const nodeId = idAllocator.derive.nodeFromProviderItem({
              driver: CODEX_PROVIDER,
              nativeItemId: tracked.id,
            });
            const turnItemId = idAllocator.derive.turnItemFromProviderItem({
              driver: CODEX_PROVIDER,
              nativeItemId: tracked.id,
            });
            const { ordinal, startedAt } = yield* resolveItemPosition(context, tracked.id);
            const node: OrchestrationV2ExecutionNode = {
              id: nodeId,
              threadId: context.projectionThreadId,
              runId: context.projectionRunId,
              parentNodeId: context.itemParentNodeId,
              rootNodeId: context.rootNodeId,
              kind: "tool_call",
              status,
              countsForRun: false,
              providerThreadId: context.providerThread.id,
              providerTurnId: context.providerTurnId,
              nativeItemRef: codexNativeItemRef(tracked.id),
              runtimeRequestId: null,
              checkpointScopeId: null,
              startedAt,
              completedAt,
            };
            const turnItem: OrchestrationV2TurnItem = {
              id: turnItemId,
              threadId: context.projectionThreadId,
              runId: context.projectionRunId,
              nodeId,
              providerThreadId: context.providerThread.id,
              providerTurnId: context.providerTurnId,
              nativeItemRef: codexNativeItemRef(tracked.id),
              parentItemId: null,
              ordinal,
              status,
              title: null,
              startedAt,
              completedAt,
              updatedAt: completedAt,
              type: "command_execution",
              input: tracked.command,
              ...(tracked.aggregatedOutput === undefined
                ? {}
                : { output: tracked.aggregatedOutput }),
            };
            yield* emitProviderEvent({
              type: "node.updated",
              driver: CODEX_PROVIDER,
              node,
            });
            yield* emitProviderEvent({
              type: "turn_item.updated",
              driver: CODEX_PROVIDER,
              turnItem,
            });
          }
        });

        const terminateBackgroundTerminal = Effect.fn("CodexAdapter.terminateBackgroundTerminal")(
          function* (nativeThreadId: string, processId: string) {
            const response = yield* client.raw
              .request("thread/backgroundTerminals/terminate", {
                threadId: nativeThreadId,
                processId,
              })
              .pipe(
                Effect.catchTags({
                  CodexAppServerProcessExitedError: () => Effect.succeed({ terminated: true }),
                  CodexAppServerInputStreamEndedError: () => Effect.succeed({ terminated: true }),
                  // Unloading kills terminals, so "thread not found" means nothing remains to stop.
                  CodexAppServerRequestError: (error) =>
                    isCodexThreadNotFoundError(error)
                      ? Effect.succeed({ terminated: true })
                      : Effect.fail(error),
                }),
              );
            const result = yield* decodeCodexBackgroundTerminalTerminateResponse(response);
            if (result.terminated) return;
            let cursor: string | null = null;
            while (true) {
              const response: unknown = yield* client.raw.request(
                "thread/backgroundTerminals/list",
                {
                  threadId: nativeThreadId,
                  ...(cursor === null ? {} : { cursor }),
                },
              );
              const page: CodexBackgroundTerminalsListPage =
                yield* decodeCodexBackgroundTerminalsListResponse(response);
              if (page.data.some((terminal) => terminal.processId === processId)) {
                return yield* toProtocolError(
                  `Codex background terminal ${processId} remained active after termination.`,
                );
              }
              if (page.nextCursor === null) return;
              cursor = page.nextCursor;
            }
          },
          Effect.timeout("10 seconds"),
        );

        /**
         * Codex can end a turn without item/completed for a command whose shell already
         * exited (openai/codex#53488). Only a live background terminal keeps a command
         * running past its turn; the rest settle as cancelled since their result is unknown.
         */
        const settleExitedCommandItems = Effect.fn("CodexAdapter.settleExitedCommandItems")(
          function* (nativeThreadId: string, nativeTurnId: string) {
            const liveProcessIds = new Set<string>();
            let cursor: string | null = null;
            while (true) {
              const response: unknown = yield* client.raw.request(
                "thread/backgroundTerminals/list",
                {
                  threadId: nativeThreadId,
                  ...(cursor === null ? {} : { cursor }),
                },
              );
              const page: CodexBackgroundTerminalsListPage =
                yield* decodeCodexBackgroundTerminalsListResponse(response);
              for (const terminal of page.data) liveProcessIds.add(terminal.processId);
              if (page.nextCursor === null) break;
              cursor = page.nextCursor;
            }
            yield* turnTerminalizationPermit.withPermits(1)(
              Effect.gen(function* () {
                const context = (yield* Ref.get(settledTurns)).get(nativeTurnId);
                const items = (yield* Ref.get(runningCommandItemsByTurn)).get(nativeTurnId);
                if (context === undefined || items === undefined) return;
                if ((yield* Ref.get(interruptingNativeTurns)).has(nativeTurnId)) return;
                // A command whose process id Codex never sent may own any terminal no tracked command claims.
                const claimed = new Set<string>();
                for (const tracked of (yield* Ref.get(runningCommandItemsByTurn)).values()) {
                  for (const item of tracked.values()) {
                    if (item.processId !== undefined) claimed.add(item.processId);
                  }
                }
                const unclaimedLive = [...liveProcessIds].some((id) => !claimed.has(id));
                const exited = new Set<string>();
                for (const item of items.values()) {
                  if (
                    item.processId === undefined
                      ? !unclaimedLive
                      : !liveProcessIds.has(item.processId)
                  ) {
                    exited.add(item.id);
                  }
                }
                if (exited.size === 0) return;
                yield* terminalizeRunningCommandItems(
                  context,
                  nativeTurnId,
                  "cancelled",
                  yield* DateTime.now,
                  exited,
                );
                // Keep the settled context: a late item/completed still routes its result and wake.
                for (const itemId of exited) yield* clearRunningCommandItem(nativeTurnId, itemId);
                yield* syncBackgroundWait(context.providerThread);
                yield* Ref.update(unknownOutcomeCommandItemsByTurn, (current) =>
                  new Map(current).set(
                    nativeTurnId,
                    new Set([...(current.get(nativeTurnId) ?? []), ...exited]),
                  ),
                );
              }),
            );
          },
          Effect.timeout("10 seconds"),
          // Older Codex builds lack the list method; their commands keep today's behaviour.
          Effect.catch((cause) =>
            Effect.logWarning("orchestration-v2.codex-exited-command-settle-failed", { cause }),
          ),
        );

        /**
         * Yielded exec cells can start MCP / dynamic tools that never receive
         * item/completed when functions.wait terminates the cell. Persistent tools
         * can outlive the root turn and must stay running.
         */
        const terminalizeRunningDynamicTools = Effect.fn(
          "CodexAdapter.terminalizeRunningDynamicTools",
        )(function* (
          context: ActiveCodexTurnContext,
          nativeTurnId: string,
          status: "cancelled" | "interrupted" | "failed",
          completedAt: DateTime.Utc,
          includePersistent: boolean,
        ) {
          const items = (yield* Ref.get(runningDynamicToolsByTurn)).get(nativeTurnId);
          if (items === undefined || items.size === 0) {
            return;
          }
          for (const tracked of items.values()) {
            if (!includePersistent && isPersistentCodexDynamicTool(tracked)) {
              continue;
            }
            const artifacts = yield* buildDynamicToolArtifacts(context, tracked);
            yield* emitProviderEvent({
              type: "node.updated",
              driver: CODEX_PROVIDER,
              node: {
                ...artifacts.node,
                status,
                completedAt,
              },
            });
            yield* emitProviderEvent({
              type: "turn_item.updated",
              driver: CODEX_PROVIDER,
              turnItem: {
                ...artifacts.turnItem,
                status,
                completedAt,
                updatedAt: completedAt,
              },
            });
          }
          yield* Ref.update(runningDynamicToolsByTurn, (current) => {
            if (!current.has(nativeTurnId)) {
              return current;
            }
            const remaining = new Map(current.get(nativeTurnId) ?? []);
            for (const tracked of remaining.values()) {
              if (includePersistent || !isPersistentCodexDynamicTool(tracked)) {
                remaining.delete(tracked.id);
              }
            }
            const updated = new Map(current);
            if (remaining.size === 0) {
              updated.delete(nativeTurnId);
            } else {
              updated.set(nativeTurnId, remaining);
            }
            return updated;
          });
        });

        const resolveItemPosition =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (
            context: ActiveCodexTurnContext,
            nativeItemId: string,
            startedAt?: DateTime.Utc,
          ) {
            // Read the clock first so the lookup and the insert run without yielding.
            const now = startedAt ?? (yield* DateTime.now);
            const existing = context.itemPositions.get(nativeItemId);
            if (existing !== undefined) {
              return existing;
            }
            const position = {
              ordinal: context.providerTurnOrdinal * 100 + context.itemPositions.size + 1,
              startedAt: now,
            };
            context.itemPositions.set(nativeItemId, position);
            return position;
          });

        const emitSystemNotice = Effect.fn("CodexAdapter.emitSystemNotice")(function* (
          context: ActiveCodexTurnContext,
          nativeItemId: string,
          title: string,
          message: string,
          level?: "warning",
        ) {
          const { ordinal, startedAt } = yield* resolveItemPosition(context, nativeItemId);
          yield* emitProviderEvent({
            type: "turn_item.updated",
            driver: CODEX_PROVIDER,
            turnItem: {
              id: idAllocator.derive.turnItemFromProviderItem({
                driver: CODEX_PROVIDER,
                nativeItemId,
              }),
              threadId: context.projectionThreadId,
              runId: context.projectionRunId,
              nodeId: context.providerNodeId,
              providerThreadId: context.providerThread.id,
              providerTurnId: context.providerTurnId,
              nativeItemRef: { ...codexNativeItemRef(nativeItemId), strength: "weak" },
              parentItemId: null,
              ordinal,
              type: "system_notice",
              status: "completed",
              title,
              message,
              ...(level === undefined ? {} : { level }),
              startedAt,
              completedAt: startedAt,
              updatedAt: startedAt,
            },
          });
        });

        const resolveItemOrdinal = (context: ActiveCodexTurnContext, nativeItemId: string) =>
          resolveItemPosition(context, nativeItemId).pipe(
            Effect.map((position) => position.ordinal),
          );

        const nextProviderTurnOrdinal = (
          providerThreadId: OrchestrationV2ProviderThread["id"],
          minimum: number,
        ) =>
          Ref.modify(nextProviderTurnOrdinals, (current) => {
            const previous = current.get(String(providerThreadId));
            const next = previous === undefined ? minimum : Math.max(previous + 1, minimum);
            const updated = new Map(current);
            updated.set(String(providerThreadId), next);
            return [next, updated];
          });

        const emitSubagentTaskUpdate =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (input: {
            readonly subagent: CodexSubagentThreadContext;
            readonly status: OrchestrationV2Subagent["status"];
            readonly result?: string | null;
            readonly completedAt?: DateTime.Utc | null;
            readonly startedAt?: DateTime.Utc;
            readonly reopen?: boolean;
            readonly progress?: string;
          }) {
            const now = yield* DateTime.now;
            const prior = input.reopen
              ? (({ progress: _staleProgress, ...rest }) => rest)(input.subagent.task)
              : input.subagent.task;
            const settled = !isOrchestrationV2WorkActive(prior.status);
            // Late snapshots must not reopen completed children; only new turns may.
            if (settled && isOrchestrationV2WorkActive(input.status) && !input.reopen) return;
            const status = settled && !input.reopen ? prior.status : input.status;
            const completedAt = isOrchestrationV2WorkActive(status)
              ? null
              : (prior.completedAt ?? input.completedAt ?? now);
            const task = {
              ...prior,
              status,
              ...(input.reopen
                ? {
                    runId: input.subagent.parentContext.projectionRunId,
                    parentNodeId: input.subagent.parentContext.itemParentNodeId,
                  }
                : {}),
              startedAt: input.startedAt ?? prior.startedAt,
              ...(input.progress === undefined ? {} : { progress: input.progress }),
              result: input.result === undefined ? input.subagent.task.result : input.result,
              completedAt,
              updatedAt: now,
            } satisfies OrchestrationV2Subagent;
            input.subagent.task = task;
            if (input.startedAt !== undefined) input.subagent.startedAt = input.startedAt;

            yield* emitProviderEvent({
              type: "subagent.updated",
              driver: CODEX_PROVIDER,
              subagent: task,
            });
            yield* emitProviderEvent({
              type: "turn_item.updated",
              driver: CODEX_PROVIDER,
              turnItem: {
                id: input.subagent.turnItemId,
                threadId: task.threadId,
                runId: task.runId,
                nodeId: task.id,
                providerThreadId: task.providerThreadId,
                providerTurnId: input.subagent.parentContext.providerTurnId,
                nativeItemRef: task.nativeTaskRef,
                parentItemId: null,
                ordinal: input.subagent.turnItemOrdinal,
                status: task.status,
                title: task.title,
                startedAt: task.startedAt,
                completedAt: task.completedAt,
                updatedAt: task.updatedAt,
                type: "subagent",
                subagentId: task.id,
                origin: task.origin,
                driver: task.driver,
                providerInstanceId: task.providerInstanceId,
                childThreadId: task.childThreadId,
                prompt: task.prompt,
                ...(task.progress === undefined ? {} : { progress: task.progress }),
                result: task.result,
              },
            });
          });

        // A native child's running item is the line its parent's subagent row shows.
        const reportSubagentProgress =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (context: ActiveCodexTurnContext, progress: string | null) {
            const subagent = context.subagent;
            const line = progress?.trim();
            if (subagent === null || !line) return;
            if (!isOrchestrationV2WorkActive(subagent.task.status)) return;
            if (subagent.task.progress === line) return;
            yield* emitSubagentTaskUpdate({
              subagent,
              status: subagent.task.status,
              progress: line,
            });
          });

        // A child turn that starts after its parent was stopped must not run.
        const interruptTurnOfStoppedLineage =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (
            parent: ActiveCodexTurnContext,
            nativeThreadId: string,
            nativeTurnId: string,
          ) {
            const terminalizedNativeTurns = yield* Ref.get(terminalizedNonCompletedNativeTurns);
            let ancestor: ActiveCodexTurnContext | undefined = parent;
            while (ancestor !== undefined) {
              if (terminalizedNativeTurns.has(ancestor.nativeTurnId)) {
                // Fork requests off the notification reader so it can read their responses.
                yield* client
                  .request("turn/interrupt", {
                    threadId: nativeThreadId,
                    turnId: nativeTurnId,
                  })
                  .pipe(
                    Effect.catch((cause) =>
                      Effect.logWarning("orchestration-v2.codex-late-subagent-interrupt-failed", {
                        nativeThreadId,
                        nativeTurnId,
                        cause,
                      }),
                    ),
                    Effect.timeoutOrElse({
                      duration: "10 seconds",
                      orElse: () =>
                        Effect.logWarning(
                          "orchestration-v2.codex-late-subagent-interrupt-timeout",
                          {
                            nativeThreadId,
                            nativeTurnId,
                          },
                        ),
                    }),
                    Effect.forkIn(scope),
                  );
                return true;
              }
              ancestor = ancestor.subagent?.parentContext;
            }
            return false;
          });

        const emitSubagentProviderTurnStarted =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (
            subagent: CodexSubagentThreadContext,
            turn: PendingCodexSubagentTurnStarted,
          ) {
            if (subagent.nativeTurnIds.has(turn.nativeTurnId)) return;
            subagent.nativeTurnIds.add(turn.nativeTurnId);
            const parentNativeThreadId = yield* getNativeThreadId(
              subagent.parentContext.providerThread,
            );
            const currentParent = yield* findActiveTurnByNativeThreadId(parentNativeThreadId);
            if (currentParent !== undefined) subagent.parentContext = currentParent;
            const nativeThreadId = yield* getNativeThreadId(subagent.providerThread);
            if (
              yield* interruptTurnOfStoppedLineage(
                subagent.parentContext,
                nativeThreadId,
                turn.nativeTurnId,
              )
            )
              return;
            const providerTurnId = idAllocator.derive.providerTurn({
              driver: CODEX_PROVIDER,
              nativeTurnId: turn.nativeTurnId,
            });
            const providerTurnOrdinal = yield* nextProviderTurnOrdinal(
              subagent.providerThread.id,
              1,
            );
            const providerNodeId =
              providerTurnOrdinal === 1
                ? subagent.childRootNodeId
                : idAllocator.derive.nodeFromProviderItem({
                    driver: CODEX_PROVIDER,
                    nativeItemId: `${turn.nativeTurnId}:thread-root`,
                  });
            const activeContext: ActiveCodexTurnContext = {
              input: subagent.parentContext.input,
              projectionAppThread: subagent.childThread,
              projectionThreadId: subagent.childThreadId,
              projectionRunId: null,
              nativeTurnId: turn.nativeTurnId,
              providerThread: subagent.providerThread,
              providerTurnId,
              providerTurnOrdinal,
              providerNodeId,
              providerNodeStartedAt: turn.startedAt,
              itemParentNodeId: providerNodeId,
              rootNodeId: providerNodeId,
              subagent,
              startedAt: turn.startedAt,
              itemPositions: new Map(),
              assistantMessagePhases: new Map(),
              fileChangeKindsByItem: new Map(),
              asyncMessageIds: new Set(),
              runningCompactions: new Map(),
              finalAnswerItemIds: new Set(),
              completedFinalAnswerTexts: new Set(),
              runningWebSearchItems: new Map(),
              runningFileChangeItems: new Map(),
            };
            beginTurnTokenUsage(activeContext);
            endSessionApprovalsOnModeChange(activeContext);
            yield* Ref.update(activeTurns, (current) => {
              const updated = new Map(current);
              updated.set(turn.nativeTurnId, activeContext);
              return updated;
            });
            yield* emitSubagentTaskUpdate({
              subagent,
              status: "running",
              startedAt: turn.startedAt,
              ...(providerTurnOrdinal > 1 ? { reopen: true, result: null } : {}),
            });
            const now = yield* DateTime.now;
            yield* emitProviderEvent({
              type: "provider_thread.updated",
              driver: CODEX_PROVIDER,
              providerThread: {
                ...subagent.providerThread,
                status: "active",
                updatedAt: now,
              },
            });
            yield* emitProviderEvent({
              type: "provider_turn.updated",
              driver: CODEX_PROVIDER,
              threadId: subagent.childThreadId,
              providerTurn: {
                id: providerTurnId,
                providerThreadId: subagent.providerThread.id,
                nodeId: providerNodeId,
                runAttemptId: null,
                nativeTurnRef: {
                  driver: CODEX_PROVIDER,
                  nativeId: turn.nativeTurnId,
                  strength: "strong",
                },
                ordinal: activeContext.providerTurnOrdinal,
                status: "running",
                startedAt: turn.startedAt,
                completedAt: null,
              },
            });
            yield* emitProviderEvent({
              type: "node.updated",
              driver: CODEX_PROVIDER,
              node: {
                id: providerNodeId,
                threadId: subagent.childThreadId,
                runId: null,
                parentNodeId: null,
                rootNodeId: providerNodeId,
                kind: "root_turn",
                status: "running",
                countsForRun: false,
                providerThreadId: subagent.providerThread.id,
                providerTurnId,
                nativeItemRef: subagent.task.nativeTaskRef,
                runtimeRequestId: null,
                checkpointScopeId: null,
                startedAt: turn.startedAt,
                completedAt: null,
              },
            });
          });

        const rememberSubagentTurnStarted =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (input: {
            readonly nativeThreadId: string;
            readonly nativeTurnId: string;
            readonly startedAt: DateTime.Utc;
          }) {
            const subagent = (yield* Ref.get(subagentThreads)).get(input.nativeThreadId);
            if (subagent !== undefined) {
              yield* emitSubagentProviderTurnStarted(subagent, input);
              return;
            }
            let messaged = messagedSubagents.get(input.nativeThreadId);
            if (messaged !== undefined) {
              const parentNativeThreadId = yield* getNativeThreadId(
                messaged.context.providerThread,
              );
              const context =
                (yield* findActiveTurnByNativeThreadId(parentNativeThreadId)) ?? messaged.context;
              if (
                yield* interruptTurnOfStoppedLineage(
                  context,
                  input.nativeThreadId,
                  input.nativeTurnId,
                )
              )
                return;
              messaged = { ...messaged, context };
            }
            yield* Ref.update(pendingSubagentTurns, (current) => {
              const updated = new Map(current);
              updated.set(input.nativeThreadId, [
                ...(updated.get(input.nativeThreadId) ?? []),
                { nativeTurnId: input.nativeTurnId, startedAt: input.startedAt },
              ]);
              return updated;
            });
            if (messaged !== undefined) {
              messagedSubagents.delete(input.nativeThreadId);
              yield* registerSubagentActivity(messaged);
            }
          });

        const updateSubagentSelection = Effect.fnUntraced(function* (
          nativeThreadId: string,
          value: string | null,
          effort?: string | null,
          tier?: string | null,
        ) {
          const model = value?.trim();
          if (!model) return;
          const previous = subagentSelections.get(nativeThreadId);
          const previousOptions = previous?.options;
          const options =
            effort === undefined && tier === undefined
              ? previousOptions
              : [
                  ...(previousOptions ?? []).filter(({ id }) =>
                    id === "reasoningEffort"
                      ? effort === undefined
                      : id === "serviceTier" && tier === undefined,
                  ),
                  ...[
                    { id: "reasoningEffort", value: effort },
                    { id: "serviceTier", value: tier },
                  ].flatMap(({ id, value }) =>
                    value?.trim() ? [{ id, value: value.trim() }] : [],
                  ),
                ];
          const selection = {
            model,
            ...(options === undefined ? {} : { options }),
          };
          subagentSelections.set(nativeThreadId, selection);
          const subagent = (yield* Ref.get(subagentThreads)).get(nativeThreadId);
          if (subagent === undefined) return;
          const modelSelection = { instanceId: subagent.task.providerInstanceId, ...selection };
          if (
            subagent.task.modelSelection &&
            modelSelectionsEqual(subagent.task.modelSelection, modelSelection)
          )
            return;
          subagent.task = {
            ...subagent.task,
            model,
            modelSelection,
            updatedAt: yield* DateTime.now,
          };
          yield* emitProviderEvent({
            type: "subagent.updated",
            driver: CODEX_PROVIDER,
            subagent: subagent.task,
          });
        });

        const registerSubagentThread =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (input: {
            readonly context: ActiveCodexTurnContext;
            readonly nativeThreadId: string;
            readonly nativeItemId: string;
            readonly nativeToolCallId: string;
            readonly prompt: string;
            readonly title: string | null;
            readonly model: string | null;
            readonly reasoningEffort?: string | null | undefined;
            readonly ordinal: number;
            readonly emitInitialPrompt: boolean;
            readonly resumed?: boolean;
          }) {
            const registeredSubagents = yield* Ref.get(subagentThreads);
            if (input.model && !subagentSelections.has(input.nativeThreadId)) {
              yield* updateSubagentSelection(
                input.nativeThreadId,
                input.model,
                input.reasoningEffort,
              );
            }
            if (registeredSubagents.has(input.nativeThreadId)) {
              return;
            }

            const now = yield* DateTime.now;
            const subagentNodeId = idAllocator.derive.nodeFromProviderItem({
              driver: CODEX_PROVIDER,
              nativeItemId: input.nativeItemId,
            });
            const childRootNodeId = idAllocator.derive.nodeFromProviderItem({
              driver: CODEX_PROVIDER,
              nativeItemId: `${input.nativeItemId}:thread-root`,
            });
            const childThreadId = idAllocator.derive.subagentThread({
              driver: CODEX_PROVIDER,
              nativeThreadId: input.nativeThreadId,
            });
            const turnItemOrdinal = yield* resolveItemOrdinal(input.context, input.nativeItemId);
            const providerThread = {
              id: idAllocator.derive.providerThread({
                driver: CODEX_PROVIDER,
                nativeThreadId: input.nativeThreadId,
              }),
              driver: CODEX_PROVIDER,
              providerInstanceId: input.context.input.modelSelection.instanceId,
              providerSessionId: input.context.providerThread.providerSessionId,
              appThreadId: childThreadId,
              ownerNodeId: null,
              nativeThreadRef: {
                driver: CODEX_PROVIDER,
                nativeId: input.nativeThreadId,
                strength: "strong" as const,
              },
              nativeConversationHeadRef: null,
              status: "idle" as const,
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: {
                providerThreadId: input.context.providerThread.id,
                providerTurnId: input.context.providerTurnId,
              },
              createdAt: now,
              updatedAt: now,
            } satisfies OrchestrationV2ProviderThread;
            const reportedSelection = subagentSelections.get(input.nativeThreadId);
            const task = {
              id: subagentNodeId,
              threadId: input.context.projectionThreadId,
              runId: input.context.projectionRunId,
              parentNodeId: input.context.itemParentNodeId,
              origin: "provider_native",
              createdBy: "agent",
              driver: CODEX_PROVIDER,
              providerInstanceId: input.context.input.modelSelection.instanceId,
              providerThreadId: providerThread.id,
              childThreadId,
              nativeTaskRef: codexNativeItemRef(input.nativeItemId),
              prompt: input.prompt,
              title: input.title,
              model: reportedSelection?.model ?? input.model,
              modelSelection: reportedSelection
                ? {
                    instanceId: input.context.input.modelSelection.instanceId,
                    ...reportedSelection,
                  }
                : undefined,
              status: "running",
              result: null,
              startedAt: now,
              completedAt: null,
              updatedAt: now,
            } satisfies OrchestrationV2Subagent;
            const childThread = makeSubagentChildThread({
              parentThread: input.context.projectionAppThread,
              childThreadId,
              parentNodeId: subagentNodeId,
              activeProviderThreadId: providerThread.id,
              providerInstanceId: input.context.input.modelSelection.instanceId,
              // A child's effort can differ from the parent's. Until Codex reports it, show none.
              modelSelection: task.modelSelection ?? {
                ...input.context.input.modelSelection,
                model: task.model ?? input.context.input.modelSelection.model,
                options: (input.context.input.modelSelection.options ?? []).filter(
                  ({ id }) => id !== "reasoningEffort",
                ),
              },
              title: subagentThreadTitle({
                parentTitle: input.context.projectionAppThread.title,
                prompt: task.prompt,
                title: task.title,
                ordinal: input.ordinal,
              }),
              now,
              createdBy: "agent",
              creationSource: "provider",
            });
            const subagent = {
              parentContext: input.context,
              providerThread,
              childThread,
              subagentNodeId,
              childRootNodeId,
              childThreadId,
              nativeTurnIds: new Set<string>(),
              startedAt: now,
              turnItemId: idAllocator.derive.turnItemFromProviderItem({
                driver: CODEX_PROVIDER,
                nativeItemId: input.nativeItemId,
              }),
              turnItemOrdinal,
              task,
            } satisfies CodexSubagentThreadContext;

            if (input.resumed === true) {
              // Continue after the turns stored before this session; ordinals are unique per thread.
              const latest = yield* (
                input.context.input.readLatestProviderTurnOrdinal?.({
                  threadId: childThreadId,
                  providerThreadId: providerThread.id,
                }) ?? Effect.succeed(0)
              );
              yield* Ref.update(nextProviderTurnOrdinals, (current) =>
                new Map(current).set(
                  String(providerThread.id),
                  Math.max(current.get(String(providerThread.id)) ?? 0, latest),
                ),
              );
            }
            yield* Ref.update(subagentThreads, (current) => {
              const updated = new Map(current);
              updated.set(input.nativeThreadId, subagent);
              return updated;
            });
            // Startup can arrive before Codex identifies the thread as a child.
            startingMcpServers.delete(input.nativeThreadId);
            pendingMcpStartup.delete(input.nativeThreadId);
            yield* emitProviderEvent({
              type: "app_thread.created",
              driver: CODEX_PROVIDER,
              appThread: childThread,
              ...(input.resumed === true ? { createOnly: true } : {}),
            });
            yield* emitProviderEvent({
              type: "node.updated",
              driver: CODEX_PROVIDER,
              node: {
                id: subagentNodeId,
                threadId: input.context.projectionThreadId,
                runId: input.context.projectionRunId,
                parentNodeId: input.context.itemParentNodeId,
                rootNodeId: input.context.rootNodeId,
                kind: "subagent",
                status: "running",
                countsForRun: false,
                providerThreadId: providerThread.id,
                providerTurnId: input.context.providerTurnId,
                nativeItemRef: codexNativeItemRef(input.nativeToolCallId),
                runtimeRequestId: null,
                checkpointScopeId: null,
                startedAt: now,
                completedAt: null,
              },
            });
            // A resumed child's next turn gets its own root node.
            if (input.resumed !== true)
              yield* emitProviderEvent({
                type: "node.updated",
                driver: CODEX_PROVIDER,
                node: {
                  id: childRootNodeId,
                  threadId: childThreadId,
                  runId: null,
                  parentNodeId: null,
                  rootNodeId: childRootNodeId,
                  kind: "root_turn",
                  status: "running",
                  countsForRun: false,
                  providerThreadId: providerThread.id,
                  providerTurnId: null,
                  nativeItemRef: codexNativeItemRef(input.nativeItemId),
                  runtimeRequestId: null,
                  checkpointScopeId: null,
                  startedAt: now,
                  completedAt: null,
                },
              });
            yield* emitProviderEvent({
              type: "provider_thread.updated",
              driver: CODEX_PROVIDER,
              providerThread,
            });
            if (input.emitInitialPrompt && input.prompt.length > 0) {
              const promptNativeItemId = `${input.nativeItemId}:prompt`;
              const promptArtifacts = makeSubagentConversationArtifacts({
                senderThreadId: input.context.projectionThreadId,
                messageId: idAllocator.derive.messageFromProviderItem({
                  driver: CODEX_PROVIDER,
                  nativeItemId: promptNativeItemId,
                }),
                turnItemId: idAllocator.derive.turnItemFromProviderItem({
                  driver: CODEX_PROVIDER,
                  nativeItemId: promptNativeItemId,
                }),
                threadId: childThreadId,
                rootNodeId: childRootNodeId,
                providerThreadId: providerThread.id,
                providerTurnId: null,
                nativeItemRef: codexNativeItemRef(promptNativeItemId),
                role: "user",
                text: input.prompt,
                ordinal: 100,
                now,
              });
              yield* emitProviderEvent({
                type: "message.updated",
                driver: CODEX_PROVIDER,
                message: promptArtifacts.message,
              });
              yield* emitProviderEvent({
                type: "turn_item.updated",
                driver: CODEX_PROVIDER,
                turnItem: promptArtifacts.turnItem,
              });
            }
            yield* emitSubagentTaskUpdate({
              subagent,
              status: "running",
            });

            const pendingTurns = yield* Ref.modify(pendingSubagentTurns, (current) => {
              const pending = current.get(input.nativeThreadId) ?? [];
              const updated = new Map(current);
              updated.delete(input.nativeThreadId);
              return [pending, updated];
            });
            for (const pendingTurn of pendingTurns) {
              yield* emitSubagentProviderTurnStarted(subagent, pendingTurn);
            }
            if (task.model === null) {
              // Native children inherit their root's loaded route, even after a workspace edit.
              const rootId = input.context.input.providerThread.nativeThreadRef?.nativeId;
              const childRoute = rootId ? loadedConfig.get(rootId)?.route : undefined;
              yield* client.raw
                .request("thread/read", { threadId: input.nativeThreadId, includeTurns: false })
                .pipe(
                  Effect.flatMap(decodeCodexChildThread),
                  Effect.map((response): typeof CodexChildSelection.Type | null =>
                    response.thread.id === input.nativeThreadId && response.thread.model?.trim()
                      ? {
                          thread: response.thread,
                          model: response.thread.model,
                          reasoningEffort: response.thread.reasoningEffort,
                        }
                      : null,
                  ),
                  Effect.orElseSucceed(() => null),
                  Effect.filterOrElse(
                    (response) => !(response === null),
                    (_response) =>
                      client.raw
                        .request("thread/resume", {
                          threadId: input.nativeThreadId,
                          excludeTurns: true,
                          ...childRoute?.providerOverride,
                          ...(childRoute?.planOnlyConfig && { config: childRoute.planOnlyConfig }),
                        })
                        .pipe(Effect.flatMap(decodeCodexChildModel)),
                  ),
                  Effect.timeout("5 seconds"),
                  Effect.flatMap((response) =>
                    response.thread.id === input.nativeThreadId &&
                    !subagentSelections.has(input.nativeThreadId)
                      ? updateSubagentSelection(
                          input.nativeThreadId,
                          response.model,
                          response.reasoningEffort,
                          response.serviceTier,
                        )
                      : Effect.void,
                  ),
                  Effect.ignore,
                  Effect.forkIn(scope),
                );
            }
          });

        const registerSubagentThreads =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (input: {
            readonly context: ActiveCodexTurnContext;
            readonly item: CodexCollabAgentToolCallItem;
          }) {
            if (input.item.tool !== "spawnAgent" || input.item.receiverThreadIds.length === 0) {
              return;
            }

            for (const [index, nativeThreadId] of input.item.receiverThreadIds.entries()) {
              const model =
                typeof input.item.model === "string" && input.item.model.length > 0
                  ? input.item.model
                  : null;
              yield* registerSubagentThread({
                context: input.context,
                nativeThreadId,
                nativeItemId: `${input.item.id}:${nativeThreadId}`,
                nativeToolCallId: input.item.id,
                prompt: input.item.prompt ?? "",
                title: null,
                model,
                reasoningEffort: input.item.reasoningEffort,
                ordinal: index + 1,
                emitInitialPrompt: true,
              });
            }
          });

        const registerSubagentActivity =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (input: {
            readonly context?: ActiveCodexTurnContext;
            readonly item: CodexSubAgentActivityItem;
          }) {
            const registeredSubagents = yield* Ref.get(subagentThreads);
            // A fresh session (server restart, idle release) sees an existing child only as interacted.
            const resumed =
              input.item.kind === "interacted" &&
              !registeredSubagents.has(input.item.agentThreadId);
            if (input.item.kind === "started" || resumed) {
              const context = input.context;
              if (context === undefined) return;
              // A child can message its root, which is never one of its subagents.
              if (
                resumed &&
                context.input.providerThread.nativeThreadRef?.nativeId === input.item.agentThreadId
              )
                return;
              // A message alone does not wake a finished child, so record it once a turn starts.
              if (
                resumed &&
                !(yield* Ref.get(pendingSubagentTurns)).has(input.item.agentThreadId)
              ) {
                messagedSubagents.set(input.item.agentThreadId, { context, item: input.item });
                startingMcpServers.delete(input.item.agentThreadId);
                pendingMcpStartup.delete(input.item.agentThreadId);
                return;
              }
              const ordinal =
                Array.from(registeredSubagents.values()).filter(
                  (subagent) => subagent.parentContext.rootNodeId === context.rootNodeId,
                ).length + 1;
              yield* registerSubagentThread({
                context,
                nativeThreadId: input.item.agentThreadId,
                nativeItemId: `${input.item.id}:${input.item.agentThreadId}`,
                nativeToolCallId: input.item.id,
                prompt: "",
                title: input.item.agentPath,
                model: null,
                ordinal,
                emitInitialPrompt: false,
                resumed,
              });
              return;
            }

            const subagent = registeredSubagents.get(input.item.agentThreadId);
            if (subagent === undefined) {
              return;
            }

            if (input.item.kind === "interrupted" || input.item.kind === "completed") {
              yield* emitSubagentTaskUpdate({
                subagent,
                status: input.item.kind,
              });
            }
          });

        const updateSubagentStates =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (input: { readonly item: CodexCollabAgentToolCallItem }) {
            const subagents = yield* Ref.get(subagentThreads);
            for (const [nativeThreadId, state] of Object.entries(input.item.agentsStates)) {
              const subagent = subagents.get(nativeThreadId);
              if (subagent === undefined) {
                continue;
              }
              const statuses = {
                pendingInit: "pending",
                running: "running",
                interrupted: "interrupted",
                completed: "completed",
                errored: "failed",
                shutdown: "cancelled",
                notFound: "failed",
              } as const satisfies Record<
                CodexSchema.V2CollabAgentStatus,
                OrchestrationV2Subagent["status"]
              >;
              const status = statuses[state.status];
              yield* emitSubagentTaskUpdate({
                subagent,
                status,
                ...(state.message === null ? {} : { result: state.message }),
              });
            }
          });

        const resolvePlanId =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (context: ActiveCodexTurnContext, planKey: string) {
            const existing = (yield* Ref.get(planIds)).get(planKey);
            if (existing !== undefined) {
              return existing;
            }
            const planId = yield* idAllocator.allocate.plan({
              threadId: context.projectionThreadId,
              ...(context.projectionRunId === null ? {} : { runId: context.projectionRunId }),
              driver: CODEX_PROVIDER,
            });
            yield* Ref.update(planIds, (current) => {
              const updated = new Map(current);
              updated.set(planKey, planId);
              return updated;
            });
            return planId;
          });

        const resolveCodexAttachment = Effect.fn("CodexAdapter.resolveCodexAttachment")(function* (
          attachment: ChatAttachment,
        ) {
          const attachmentPath = resolveAttachmentPath({
            attachmentsDir: serverConfig.attachmentsDir,
            attachment,
          });
          if (attachmentPath === null) {
            return yield* toProtocolError(`Invalid attachment id '${attachment.id}'`);
          }
          const bytes = yield* fileSystem.readFile(attachmentPath).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterProtocolError({
                  driver: CODEX_PROVIDER,
                  detail: `Failed to read attachment '${attachment.id}'.`,
                  reason: "attachment_unreadable",
                  payload: cause,
                }),
            ),
          );
          return {
            type: "image" as const,
            url: `data:${imageMimeTypeFromBytes(bytes) ?? attachment.mimeType};base64,${Buffer.from(bytes).toString("base64")}`,
          } satisfies CodexSchema.V2UserInput;
        });

        const codexEncodedAudioBudget = 50 * 1024 * 1024;
        // Codex caps each audio data URL at 50 MiB, `data:audio/wav;base64,` prefix included. Base64 comes
        // in 4-character blocks, so reserving 24 gives the exact boundary for any 21-24 character prefix.
        const codexAudioFileBudget = ((codexEncodedAudioBudget - 24) / 4) * 3;

        // A queued message can outlive the original file size.
        const nativeAudioBytes = Effect.fn("CodexAdapter.nativeAudioBytes")(
          function* (path: string, extension: string, remainingEncodedBytes: number) {
            const file = yield* fileSystem.open(path);
            const size = Number((yield* file.stat).size);
            if (!(yield* isCodexAudio(file, extension, size))) return undefined;
            return {
              size,
              decoded:
                size > remainingEncodedBytes
                  ? size
                  : yield* codexDecodedAudioBytes(file, extension, size),
            };
          },
          Effect.scoped,
          Effect.orElseSucceed(() => undefined),
        );

        const toCodexInput = Effect.fn("CodexAdapter.toCodexInput")(function* (
          message: ProviderAdapter.ProviderAdapterTurnMessage,
          model: string,
        ) {
          yield* waitForMentionedPlugin(message.text);
          const inputItems: Array<CodexSchema.V2UserInput> = [];
          const { text: prompt, literalTextFrom, literalTextBefore = 0 } = message;
          const text = yield* providerMessageTextWithAttachmentPaths({
            text:
              prompt.slice(0, literalTextBefore) +
              codexSkillMentionText(prompt.slice(literalTextBefore, literalTextFrom)) +
              (literalTextFrom === undefined ? "" : prompt.slice(literalTextFrom)),
            attachments: message.attachments,
            resolveExtractedTextPath: (path) =>
              DocumentText.resolveExtractedTextPath(path).pipe(
                Effect.provideService(FileSystem.FileSystem, fileSystem),
              ),
            resolveAttachmentPath: (attachment) =>
              resolveAttachmentPath({ attachmentsDir: serverConfig.attachmentsDir, attachment }),
          });
          if (text.length > 0) {
            inputItems.push({
              type: "text",
              text,
            });
          }
          let sendAudio: boolean | undefined;
          let audioBytes = 0;
          let decodedAudioBytes = 0;
          let oversizedAudio = false;
          for (const attachment of message.attachments) {
            if (isProviderNativeImageAttachment(attachment)) {
              inputItems.push(yield* resolveCodexAttachment(attachment));
              continue;
            }
            if (attachment.type !== "file") continue;
            const extension = attachmentFileExtension(attachment.name);
            if (!codexAudioExtensions.has(extension)) continue;
            sendAudio ??=
              adapterOptions.resolveRuntime === undefined &&
              adapterOptions.models !== undefined &&
              (yield* adapterOptions.models).some(
                (candidate) => candidate.slug === model && candidate.supportsAudioInput,
              );
            if (!sendAudio) continue;
            const path = resolveAttachmentPath({
              attachmentsDir: serverConfig.attachmentsDir,
              attachment,
            });
            if (path === null) continue;
            if (
              oversizedAudio ||
              audioBytes > codexEncodedAudioBudget ||
              decodedAudioBytes > codexDecodedAudioBudget
            ) {
              continue;
            }
            const audio = yield* nativeAudioBytes(
              path,
              extension,
              codexEncodedAudioBudget - audioBytes,
            );
            if (audio === undefined) continue;
            oversizedAudio ||= audio.size > codexAudioFileBudget;
            audioBytes += audio.size;
            decodedAudioBytes += audio.decoded;
            inputItems.push({ type: "localAudio", path });
          }
          // Send audio natively only when every clip and the request as a whole fit Codex's limits.
          if (
            oversizedAudio ||
            audioBytes > codexEncodedAudioBudget ||
            decodedAudioBytes > codexDecodedAudioBudget
          ) {
            return inputItems.filter((item) => item.type !== "localAudio");
          }
          if (inputItems.length === 0) {
            return yield* toProtocolError("Turn requires non-empty text or attachments.");
          }
          return inputItems;
        });

        // Reasoning and assistant-text coalescers build these artifacts on every streamed update.
        const buildAgentMessageArtifacts = Effect.fnUntraced(function* (
          context: ActiveCodexTurnContext,
          item: {
            readonly id: string;
            readonly text: string;
            readonly attachments?: ReadonlyArray<ChatAttachment>;
            readonly interrupted?: boolean;
            readonly discarded?: boolean;
          },
          completed: boolean,
        ) {
          const updatedAt = yield* DateTime.now;
          const completedAt = completed ? updatedAt : null;
          const status = item.discarded
            ? "cancelled"
            : item.interrupted
              ? "interrupted"
              : completed
                ? "completed"
                : "running";
          const nodeId = idAllocator.derive.nodeFromProviderItem({
            driver: CODEX_PROVIDER,
            nativeItemId: item.id,
          });
          const { ordinal, startedAt } = yield* resolveItemPosition(context, item.id);
          const messageId = idAllocator.derive.messageFromProviderItem({
            driver: CODEX_PROVIDER,
            nativeItemId: item.id,
          });
          const turnItemId = idAllocator.derive.turnItemFromProviderItem({
            driver: CODEX_PROVIDER,
            nativeItemId: item.id,
          });
          const node: OrchestrationV2ExecutionNode = {
            id: nodeId,
            threadId: context.projectionThreadId,
            runId: context.projectionRunId,
            parentNodeId: context.itemParentNodeId,
            rootNodeId: context.rootNodeId,
            kind: "assistant_message",
            status,
            countsForRun: false,
            providerThreadId: context.providerThread.id,
            providerTurnId: context.providerTurnId,
            nativeItemRef: codexNativeItemRef(item.id),
            runtimeRequestId: null,
            checkpointScopeId: null,
            startedAt,
            completedAt,
          };
          const message: OrchestrationV2ConversationMessage = {
            createdBy: "agent",
            creationSource: "provider",
            id: messageId,
            threadId: context.projectionThreadId,
            runId: context.projectionRunId,
            nodeId,
            role: "assistant",
            text: item.text,
            // The stored message owns the file for cleanup. The feed renders the turn item's embed.
            attachments: item.attachments ?? [],
            streaming: !completed,
            createdAt: startedAt,
            updatedAt,
          };
          const phase = context.assistantMessagePhases.get(item.id);
          const turnItem: OrchestrationV2TurnItem = {
            id: turnItemId,
            threadId: context.projectionThreadId,
            runId: context.projectionRunId,
            nodeId,
            providerThreadId: context.providerThread.id,
            providerTurnId: context.providerTurnId,
            nativeItemRef: codexNativeItemRef(item.id),
            parentItemId: null,
            ordinal,
            status,
            title: null,
            startedAt,
            completedAt,
            updatedAt,
            type: "assistant_message",
            phase:
              phase === "pending_final_answer"
                ? completed
                  ? "partial_answer"
                  : "final_answer"
                : phase,
            ...(context.asyncMessageIds.has(item.id) ? { delivery: "async" as const } : {}),
            messageId,
            text: item.text,
            streaming: !completed,
          };
          return { node, message, turnItem };
        });

        // Coalesce token bursts to avoid a database write per token.
        const reasoningParts = new Map<
          string,
          { turnId: string; nativeItemId: string; stream: "summary" | "content"; index: number }
        >();
        const reasoningDeltas = yield* makeProviderTextDeltaCoalescer({
          flushIntervalMs: CODEX_ASSISTANT_DELTA_FLUSH_INTERVAL_MS,
          emit:
            /* Provider events include streaming deltas; avoid a span for each update. */
            Effect.fnUntraced(function* (update) {
              const part = reasoningParts.get(update.itemId);
              if (part === undefined) return;
              const context = yield* awaitActiveTurn(update.turnId);
              if (context === undefined) return;
              const artifacts = yield* buildAgentMessageArtifacts(
                context,
                { id: update.itemId, text: update.text },
                update.completed,
              );
              const interrupted = (yield* Ref.get(terminalizedNonCompletedNativeTurns)).has(
                update.turnId,
              );
              const { messageId: _messageId, ...item } = artifacts.turnItem;
              const nativeItemRef = codexNativeItemRef(part.nativeItemId);
              yield* emitProviderEvent({
                type: "node.updated",
                driver: CODEX_PROVIDER,
                node: {
                  ...artifacts.node,
                  kind: "reasoning",
                  nativeItemRef,
                  ...(interrupted ? { status: "interrupted" as const } : {}),
                },
              });
              yield* emitProviderEvent({
                type: "turn_item.updated",
                driver: CODEX_PROVIDER,
                turnItem: {
                  ...item,
                  type: "reasoning",
                  nativeItemRef,
                  ...(interrupted ? { status: "interrupted" as const } : {}),
                },
              });
            }),
        });
        const reasoningPartKey = (
          turnId: string,
          nativeItemId: string,
          stream: "summary" | "content",
          index: number,
        ) => {
          const key = JSON.stringify([turnId, nativeItemId, stream, index]);
          reasoningParts.set(key, { turnId, nativeItemId, stream, index });
          return key;
        };
        const appendReasoning = Effect.fn("CodexAdapter.appendReasoning")(function* (
          payload: { turnId: string; itemId: string; delta: string },
          stream: "summary" | "content",
          index: number,
        ) {
          const context = yield* awaitActiveTurn(payload.turnId);
          if (context === undefined || payload.delta.length === 0) return;
          yield* completeProviderRetry(context, yield* DateTime.now);
          const itemId = reasoningPartKey(payload.turnId, payload.itemId, stream, index);
          // Reserve positions before delayed flushes so later tools stay after them.
          yield* resolveItemOrdinal(context, itemId);
          yield* reasoningDeltas.append({ turnId: payload.turnId, itemId, delta: payload.delta });
        });
        const completeReasoning = Effect.fn("CodexAdapter.completeReasoning")(function* (
          turnId: string,
          item: { id: string; summary?: ReadonlyArray<string>; content?: ReadonlyArray<string> },
        ) {
          for (const stream of ["summary", "content"] as const) {
            for (const [index] of (item[stream] ?? []).entries()) {
              reasoningPartKey(turnId, item.id, stream, index);
            }
          }
          for (const [key, part] of reasoningParts) {
            if (part.turnId !== turnId || part.nativeItemId !== item.id) continue;
            const finalText = item[part.stream]?.[part.index];
            yield* reasoningDeltas.complete({
              turnId,
              itemId: key,
              ...(finalText ? { finalText } : {}),
              emitEmpty: false,
            });
            reasoningParts.delete(key);
          }
        });

        const agentMessageDeltas = yield* makeProviderTextDeltaCoalescer({
          flushIntervalMs: CODEX_ASSISTANT_DELTA_FLUSH_INTERVAL_MS,
          emit:
            /* Provider events include streaming deltas; avoid a span for each update. */
            Effect.fnUntraced(function* (update) {
              const context = update.completed
                ? (yield* resolveItemEventContext(update.turnId))?.context
                : yield* awaitActiveTurn(update.turnId);
              if (context === undefined) {
                return;
              }
              const tracksAnswer = context.finalAnswerItemIds.has(update.itemId);
              const pendingAnswer =
                context.assistantMessagePhases.get(update.itemId) === "pending_final_answer";
              // A steer preserves the provider phase with interrupted status. A turn cleanup
              // without item/completed still leaves an unconfirmed answer partial.
              if (update.interrupted && pendingAnswer) {
                context.assistantMessagePhases.set(update.itemId, "final_answer");
              }
              const finalAnswerItem =
                tracksAnswer && !update.interrupted && (!update.completed || !pendingAnswer);
              if (finalAnswerItem && !update.discarded) {
                if (update.completed) {
                  if (isDuplicateFinalAnswer(context, update.itemId, update.text)) return;
                } else if (
                  pendingAnswer &&
                  (context.completedFinalAnswerTexts.size > 0 ||
                    context.finalAnswerItemIds.values().next().value !== update.itemId)
                ) {
                  return;
                }
              }
              const message = {
                id: update.itemId,
                text: update.text,
                ...(update.discarded ? { discarded: true } : {}),
                interrupted:
                  update.interrupted ||
                  (update.completed &&
                    (yield* Ref.get(terminalizedNonCompletedNativeTurns)).has(update.turnId)),
              };
              const artifacts = yield* buildAgentMessageArtifacts(
                context,
                message,
                update.completed,
              );
              yield* emitProviderEvent({
                type: "node.updated",
                driver: CODEX_PROVIDER,
                node: artifacts.node,
              });
              if (update.completed && !update.discarded) {
                yield* emitProviderEvent({
                  type: "message.updated",
                  driver: CODEX_PROVIDER,
                  message: artifacts.message,
                });
              }
              yield* emitProviderEvent({
                type: "turn_item.updated",
                driver: CODEX_PROVIDER,
                turnItem: artifacts.turnItem,
              });
              if (tracksAnswer && update.completed && !update.discarded && !update.interrupted) {
                if (finalAnswerItem || message.interrupted)
                  imageTurn(update.turnId).answer = message;
                if (finalAnswerItem) context.completedFinalAnswerTexts.add(update.text);
              }
            }),
        });

        const markSteerRecorded = Effect.fn("CodexAdapter.markSteerRecorded")(function* (
          context: ActiveCodexTurnContext,
          clientId: string | null | undefined,
        ) {
          // A replacement starts with one native prompt for all unread steers.
          const batch = context.retrySteerIds;
          const updates =
            batch && clientId === batch[0]
              ? batch.flatMap((id) => recordCodexSteers(context, id))
              : recordCodexSteers(context, clientId);
          if (updates.some((update) => update.atPromptStart)) {
            // Codex can start the next prompt without completing the streamed answer. Close it
            // before placing the steer, and only deduplicate retries within the same prompt.
            yield* agentMessageDeltas.flushTurn(context.nativeTurnId, (id) => {
              if (context.asyncMessageIds.has(id)) return "skip";
              return id === context.latestAgentMessageId ? "interrupt" : "discard";
            });
            delete context.latestAgentMessageId;
            context.finalAnswerItemIds.clear();
            context.completedFinalAnswerTexts.clear();
          }
          yield* Effect.forEach(updates, emitProviderEvent, { discard: true });
        });

        // Codex can acknowledge a steer after we request an interrupt but before turn/completed.
        const lateSteerContext = (threadId: string, turnId: string) => {
          const context = orphanTurns.get(threadId)?.retryContext;
          return context?.nativeTurnId === turnId ? context : undefined;
        };

        const emitSubagentUserMessage =
          /* Provider events include streaming deltas; avoid a span for each update. */
          Effect.fnUntraced(function* (
            context: ActiveCodexTurnContext,
            item: Extract<CodexSchema.V2ThreadItem, { type: "userMessage" }>,
            nativeStartedAt?: DateTime.Utc,
          ) {
            if (context.subagent === null || context.providerTurnOrdinal === 1) {
              return false;
            }
            const text = codexUserMessageText(item.content);
            if (text.length === 0) {
              return false;
            }
            const { ordinal, startedAt } = yield* resolveItemPosition(
              context,
              item.id,
              nativeStartedAt,
            );
            const artifacts = makeSubagentConversationArtifacts({
              senderThreadId: context.subagent.parentContext.projectionThreadId,
              messageId: idAllocator.derive.messageFromProviderItem({
                driver: CODEX_PROVIDER,
                nativeItemId: item.id,
              }),
              turnItemId: idAllocator.derive.turnItemFromProviderItem({
                driver: CODEX_PROVIDER,
                nativeItemId: item.id,
              }),
              threadId: context.projectionThreadId,
              rootNodeId: context.rootNodeId,
              providerThreadId: context.providerThread.id,
              providerTurnId: context.providerTurnId,
              nativeItemRef: codexNativeItemRef(item.id),
              role: "user",
              text,
              ordinal,
              now: startedAt,
            });
            yield* emitProviderEvent({
              type: "message.updated",
              driver: CODEX_PROVIDER,
              message: artifacts.message,
            });
            yield* emitProviderEvent({
              type: "turn_item.updated",
              driver: CODEX_PROVIDER,
              turnItem: artifacts.turnItem,
            });
            return true;
          });

        const buildCommandExecutionArtifacts = Effect.fn(
          "CodexAdapter.buildCommandExecutionArtifacts",
        )(function* (
          context: ActiveCodexTurnContext,
          item: Extract<CodexSchema.V2ThreadItem, { type: "commandExecution" }>,
        ) {
          const updatedAt = yield* DateTime.now;
          const status = codexItemStatus(item.status);
          const completedAt = status.completed ? updatedAt : null;
          const nodeId = idAllocator.derive.nodeFromProviderItem({
            driver: CODEX_PROVIDER,
            nativeItemId: item.id,
          });
          const turnItemId = idAllocator.derive.turnItemFromProviderItem({
            driver: CODEX_PROVIDER,
            nativeItemId: item.id,
          });
          const { ordinal, startedAt } = yield* resolveItemPosition(context, item.id);
          const node: OrchestrationV2ExecutionNode = {
            id: nodeId,
            threadId: context.projectionThreadId,
            runId: context.projectionRunId,
            parentNodeId: context.itemParentNodeId,
            rootNodeId: context.rootNodeId,
            kind: "tool_call",
            status: status.node,
            countsForRun: false,
            providerThreadId: context.providerThread.id,
            providerTurnId: context.providerTurnId,
            nativeItemRef: codexNativeItemRef(item.id),
            runtimeRequestId: null,
            checkpointScopeId: null,
            startedAt,
            completedAt,
          };
          const declined = item.status === "declined";
          const autoReviewDenial = declined ? context.autoReviewDenials?.get(item.id) : undefined;
          if (declined) context.autoReviewDenials?.delete(item.id);
          const output =
            autoReviewDenial !== undefined && !item.aggregatedOutput
              ? autoReviewDenial
              : item.aggregatedOutput;
          const turnItem: OrchestrationV2TurnItem = {
            id: turnItemId,
            threadId: context.projectionThreadId,
            runId: context.projectionRunId,
            nodeId,
            providerThreadId: context.providerThread.id,
            providerTurnId: context.providerTurnId,
            nativeItemRef: codexNativeItemRef(item.id),
            parentItemId: null,
            ordinal,
            status: status.turnItem,
            title: null,
            startedAt,
            completedAt,
            updatedAt,
            ...(declined ? { toolNonExecutionKind: "declined" } : {}),
            type: "command_execution",
            input: item.command,
            ...(output === null || output === undefined ? {} : { output }),
            ...(item.exitCode === null || item.exitCode === undefined
              ? {}
              : { exitCode: item.exitCode }),
            // Matches the continuation offered when it completes after the turn.
            ...(context.subagent === null && continuationRequests !== undefined
              ? { completionWake: "always" as const }
              : {}),
          };
          return { node, turnItem };
        });

        const buildFileChangeArtifacts = Effect.fn("CodexAdapter.buildFileChangeArtifacts")(
          function* (
            context: ActiveCodexTurnContext,
            item: Extract<CodexSchema.V2ThreadItem, { type: "fileChange" }>,
            override?: {
              readonly status: "cancelled" | "interrupted" | "failed";
              readonly updatedAt: DateTime.Utc;
            },
          ) {
            const firstChange = item.changes[0];
            if (firstChange === undefined) {
              return null;
            }

            const updatedAt = override?.updatedAt ?? (yield* DateTime.now);
            const status =
              override !== undefined
                ? {
                    completed: true,
                    node: override.status,
                    turnItem: override.status,
                  }
                : codexItemStatus(item.status);
            const completedAt = status.completed ? updatedAt : null;
            const nodeId = idAllocator.derive.nodeFromProviderItem({
              driver: CODEX_PROVIDER,
              nativeItemId: item.id,
            });
            const turnItemId = idAllocator.derive.turnItemFromProviderItem({
              driver: CODEX_PROVIDER,
              nativeItemId: item.id,
            });
            const { ordinal, startedAt } = yield* resolveItemPosition(context, item.id);
            const node: OrchestrationV2ExecutionNode = {
              id: nodeId,
              threadId: context.projectionThreadId,
              runId: context.projectionRunId,
              parentNodeId: context.itemParentNodeId,
              rootNodeId: context.rootNodeId,
              kind: "tool_call",
              status: status.node,
              countsForRun: false,
              providerThreadId: context.providerThread.id,
              providerTurnId: context.providerTurnId,
              nativeItemRef: codexNativeItemRef(item.id),
              runtimeRequestId: null,
              checkpointScopeId: null,
              startedAt,
              completedAt,
            };
            const turnItem: OrchestrationV2TurnItem = {
              id: turnItemId,
              threadId: context.projectionThreadId,
              runId: context.projectionRunId,
              nodeId,
              providerThreadId: context.providerThread.id,
              providerTurnId: context.providerTurnId,
              nativeItemRef: codexNativeItemRef(item.id),
              parentItemId: null,
              ordinal,
              status: status.turnItem,
              title: null,
              startedAt,
              completedAt,
              updatedAt,
              ...(item.status === "declined" ? { toolNonExecutionKind: "declined" } : {}),
              type: "file_change",
              fileName: firstChange.path,
              // A lone added or deleted file's contents can themselves look like a patch.
              diffStr:
                item.changes.length > 1 ||
                (firstChange.kind.type !== "update" && firstChange.diff.length > 0) ||
                (firstChange.kind.type === "update" && Boolean(firstChange.kind.move_path))
                  ? codexFileChangePatch(item.changes)
                  : firstChange.diff,
              changes: item.changes.map((change) => {
                const movePath = change.kind.type === "update" ? change.kind.move_path : undefined;
                return movePath
                  ? { operation: change.kind.type, path: movePath, oldPath: change.path }
                  : { operation: change.kind.type, path: change.path };
              }),
            };
            return { node, turnItem };
          },
        );

        const emitFileChangeArtifacts = Effect.fnUntraced(function* (
          context: ActiveCodexTurnContext,
          item: Extract<CodexSchema.V2ThreadItem, { type: "fileChange" }>,
          override?: {
            readonly status: "cancelled" | "interrupted" | "failed";
            readonly updatedAt: DateTime.Utc;
          },
        ) {
          const artifacts = yield* buildFileChangeArtifacts(context, item, override);
          if (artifacts === null) return;
          yield* emitProviderEvent({
            type: "node.updated",
            driver: CODEX_PROVIDER,
            node: artifacts.node,
          });
          yield* emitProviderEvent({
            type: "turn_item.updated",
            driver: CODEX_PROVIDER,
            turnItem: artifacts.turnItem,
          });
        });

        const buildWebSearchArtifacts = Effect.fn("CodexAdapter.buildWebSearchArtifacts")(
          function* (input: {
            readonly context: ActiveCodexTurnContext;
            readonly item: CodexWebSearchItem;
            readonly status: "running" | "completed" | "cancelled" | "failed" | "interrupted";
            readonly updatedAt?: DateTime.Utc;
          }) {
            const updatedAt = input.updatedAt ?? (yield* DateTime.now);
            const completedAt = input.status === "running" ? null : updatedAt;
            const nodeId = idAllocator.derive.nodeFromProviderItem({
              driver: CODEX_PROVIDER,
              nativeItemId: input.item.id,
            });
            const turnItemId = idAllocator.derive.turnItemFromProviderItem({
              driver: CODEX_PROVIDER,
              nativeItemId: input.item.id,
            });
            const { ordinal, startedAt } = yield* resolveItemPosition(input.context, input.item.id);
            const patterns = webSearchPatterns(input.item);
            const { status } = input;
            const node: OrchestrationV2ExecutionNode = {
              id: nodeId,
              threadId: input.context.projectionThreadId,
              runId: input.context.projectionRunId,
              parentNodeId: input.context.itemParentNodeId,
              rootNodeId: input.context.rootNodeId,
              kind: "tool_call",
              status,
              countsForRun: false,
              providerThreadId: input.context.providerThread.id,
              providerTurnId: input.context.providerTurnId,
              nativeItemRef: codexNativeItemRef(input.item.id),
              runtimeRequestId: null,
              checkpointScopeId: null,
              startedAt,
              completedAt,
            };
            const turnItem: OrchestrationV2TurnItem = {
              id: turnItemId,
              threadId: input.context.projectionThreadId,
              runId: input.context.projectionRunId,
              nodeId,
              providerThreadId: input.context.providerThread.id,
              providerTurnId: input.context.providerTurnId,
              nativeItemRef: codexNativeItemRef(input.item.id),
              parentItemId: null,
              ordinal,
              status,
              title: null,
              startedAt,
              completedAt,
              updatedAt,
              type: "web_search",
              ...(patterns.length === 0 ? {} : { patterns: [...patterns] }),
            };
            return { node, turnItem };
          },
        );

        const buildDynamicToolArtifacts = Effect.fn("CodexAdapter.buildDynamicToolArtifacts")(
          function* (context: ActiveCodexTurnContext, item: CodexDynamicToolItem) {
            const updatedAt = yield* DateTime.now;
            const status = codexItemStatus(item.status);
            const completedAt = status.completed ? updatedAt : null;
            const nodeId = idAllocator.derive.nodeFromProviderItem({
              driver: CODEX_PROVIDER,
              nativeItemId: item.id,
            });
            const turnItemId = idAllocator.derive.turnItemFromProviderItem({
              driver: CODEX_PROVIDER,
              nativeItemId: item.id,
            });
            const { ordinal, startedAt } = yield* resolveItemPosition(context, item.id);
            const projection = yield* projectCodexDynamicToolItem(item).pipe(
              Effect.provideService(Digest.Digest, digest),
            );
            const node: OrchestrationV2ExecutionNode = {
              id: nodeId,
              threadId: context.projectionThreadId,
              runId: context.projectionRunId,
              parentNodeId: context.itemParentNodeId,
              rootNodeId: context.rootNodeId,
              kind: "tool_call",
              status: status.node,
              countsForRun: false,
              providerThreadId: context.providerThread.id,
              providerTurnId: context.providerTurnId,
              nativeItemRef: codexNativeItemRef(item.id),
              runtimeRequestId: null,
              checkpointScopeId: null,
              startedAt,
              completedAt,
            };
            const turnItem: OrchestrationV2TurnItem = {
              id: turnItemId,
              threadId: context.projectionThreadId,
              runId: context.projectionRunId,
              nodeId,
              providerThreadId: context.providerThread.id,
              providerTurnId: context.providerTurnId,
              nativeItemRef: codexNativeItemRef(item.id),
              parentItemId: null,
              ordinal,
              title: projection.title ?? null,
              startedAt,
              completedAt,
              updatedAt,
              type: "dynamic_tool",
              ...projection,
            };
            return { node, turnItem };
          },
        );

        const emitImageGenerationItem = Effect.fn("CodexAdapter.emitImageGenerationItem")(
          function* (
            context: ActiveCodexTurnContext,
            item: Extract<CodexSchema.V2ThreadItem, { type: "imageGeneration" }>,
            completed: boolean,
          ) {
            const cancelled = completed && item.status === "cancelled";
            const failed = item.status === "failed" || item.failure != null;
            const artifacts = yield* buildDynamicToolArtifacts(context, {
              type: "dynamicToolCall",
              id: item.id,
              namespace: "image_gen",
              tool: "imagegen",
              status: completed ? (failed ? "failed" : "completed") : "inProgress",
              arguments: {
                ...(item.revisedPrompt == null ? {} : { prompt: item.revisedPrompt }),
                ...(item.transparentBackground == null
                  ? {}
                  : { transparent_background: item.transparentBackground }),
              },
            });
            yield* emitProviderEvent({
              type: "node.updated",
              driver: CODEX_PROVIDER,
              node: { ...artifacts.node, ...(cancelled ? { status: "cancelled" } : {}) },
            });
            yield* emitProviderEvent({
              type: "turn_item.updated",
              driver: CODEX_PROVIDER,
              turnItem: {
                ...artifacts.turnItem,
                title: "Generate image",
                ...(cancelled ? { status: "cancelled" } : {}),
                ...(completed
                  ? {
                      output: {
                        status: item.status,
                        ...(item.savedPath == null ? {} : { savedPath: item.savedPath }),
                        ...(item.failure == null ? {} : { failure: item.failure }),
                      },
                    }
                  : {}),
              },
            });
          },
        );

        /**
         * The item stays running until then, which keeps the run's event
         * ingestion open past turn/completed; it runs off the notification
         * reader so a slow server cannot stall other events.
         */
        const captureMcpResult = Effect.fn("CodexAdapter.captureMcpResult")(function* (
          context: ActiveCodexTurnContext,
          nativeTurnId: string,
          item: Extract<CodexDynamicToolItem, { readonly type: "mcpToolCall" }>,
          resource: string | CodexSoundClip,
        ) {
          // Registered before it can run, so a turn ending right away sees it.
          const started = yield* Deferred.make<void>();
          const fiber = yield* Deferred.await(started).pipe(
            Effect.andThen(captureMcpResultItem(context, nativeTurnId, item, resource)),
            Effect.onError(() => takePendingMcpCapture(nativeTurnId, item.id)),
            Effect.forkIn(scope, { startImmediately: true }),
          );
          yield* Ref.update(pendingMcpCaptures, (current) => {
            const updated = new Map(current);
            updated.set(
              nativeTurnId,
              new Map(current.get(nativeTurnId) ?? []).set(item.id, { item, fiber }),
            );
            return updated;
          });
          yield* clearRunningDynamicTool(nativeTurnId, item.id);
          yield* Deferred.succeed(started, undefined);
        });

        const captureMcpResultItem = (
          context: ActiveCodexTurnContext,
          nativeTurnId: string,
          item: Extract<CodexDynamicToolItem, { readonly type: "mcpToolCall" }>,
          resource: string | CodexSoundClip,
        ) =>
          // Only reads and storage are cancellable; remove partial writes. Once stored, attach the file or delete it if the item settled.
          Effect.uninterruptibleMask((restore) =>
            Effect.gen(function* () {
              const audio =
                typeof resource === "string"
                  ? undefined
                  : yield* restore(
                      saveCodexSound(
                        resource,
                        serverConfig.attachmentsDir,
                        context.projectionThreadId,
                      ).pipe(
                        Effect.provideService(FileSystem.FileSystem, fileSystem),
                        Effect.provide(FetchHttpClient.layer),
                      ),
                    );
              const reference =
                typeof resource === "string" && item.result != null && item.error == null
                  ? yield* restore(
                      getNativeThreadId(context.providerThread).pipe(
                        Effect.flatMap((threadId) =>
                          client.request("mcpServer/resource/read", {
                            threadId,
                            server: item.server,
                            uri: resource,
                          }),
                        ),
                        Effect.timeout(MCP_APP_CAPTURE_TIMEOUT),
                        Effect.flatMap((response) =>
                          snapshotMcpApp({
                            attachmentsDir: serverConfig.attachmentsDir,
                            threadId: context.projectionThreadId,
                            server: item.server,
                            tool: item.tool,
                            resourceUri: resource,
                            contents: response.contents,
                          }),
                        ),
                        Effect.provideService(FileSystem.FileSystem, fileSystem),
                        // Convert failures and defects to plain tool rows; only interruption ends the capture fiber.
                        Effect.catchCauseIf(
                          (cause) => !Cause.hasInterruptsOnly(cause),
                          (cause) =>
                            Effect.logWarning(
                              "Failed to capture an MCP app; showing a plain tool row.",
                              {
                                server: item.server,
                                tool: item.tool,
                                resourceUri: resource,
                                cause,
                              },
                            ).pipe(Effect.as(undefined)),
                        ),
                        Effect.orDie,
                      ),
                    )
                  : undefined;
              const artifacts = yield* buildDynamicToolArtifacts(
                context,
                typeof resource !== "string" && !audio
                  ? codexSoundDeliveryFailure(item, "save")
                  : item,
              );
              const turnItem =
                reference === undefined || artifacts.turnItem.type !== "dynamic_tool"
                  ? artifacts.turnItem
                  : {
                      ...artifacts.turnItem,
                      output: {
                        [MCP_APP_OUTPUT_KEY]: reference,
                        result:
                          item.status === "failed"
                            ? { ...item.result, isError: true }
                            : item.result,
                      },
                    };
              const clip =
                audio &&
                (yield* buildAgentMessageArtifacts(
                  context,
                  {
                    id: `generated-audio-message:${item.id}`,
                    text: generatedMediaEmbed(audio.path, audio.attachment.name),
                    attachments: [audio.attachment],
                  },
                  true,
                ));
              if (
                !(yield* takePendingMcpCapture(
                  nativeTurnId,
                  item.id,
                  {
                    node: artifacts.node,
                    turnItem,
                  },
                  clip,
                ))
              ) {
                const attachmentId = audio?.attachment.id ?? reference?.attachmentId;
                if (attachmentId !== undefined) {
                  const filePath = resolveAttachmentPathById({
                    attachmentsDir: serverConfig.attachmentsDir,
                    attachmentId,
                  });
                  if (filePath !== null) {
                    yield* fileSystem.remove(filePath, { force: true }).pipe(Effect.ignore);
                  }
                }
                return;
              }
              if ((yield* Ref.get(settledTurns)).has(nativeTurnId)) {
                yield* releaseSettledTurnIfIdle(nativeTurnId);
              }
            }),
          );

        const terminalizeMcpCaptures = Effect.fn("CodexAdapter.terminalizeMcpCaptures")(function* (
          context: ActiveCodexTurnContext,
          nativeTurnId: string,
        ) {
          const captures = (yield* Ref.get(pendingMcpCaptures)).get(nativeTurnId);
          if (captures === undefined) return;
          for (const { item, fiber } of captures.values()) {
            const artifacts = yield* buildDynamicToolArtifacts(
              context,
              isCodexSoundTool(item) ? codexSoundDeliveryFailure(item, "turn-ended") : item,
            );
            if (yield* takePendingMcpCapture(nativeTurnId, item.id, artifacts)) {
              yield* Fiber.interrupt(fiber);
            }
          }
        });

        // The plan coalescer builds these artifacts on every streamed update.
        const buildProposedPlanArtifacts = Effect.fnUntraced(function* (input: {
          readonly context: ActiveCodexTurnContext;
          readonly nativeItemId: string;
          readonly status: OrchestrationV2PlanArtifact["status"];
          readonly markdown: string;
          readonly completed?: boolean;
          readonly interrupted?: boolean;
        }) {
          const updatedAt = yield* DateTime.now;
          const ended = input.completed === true || input.interrupted === true;
          const lifecycle =
            input.interrupted === true ? "interrupted" : ended ? "completed" : "running";
          const completedAt = ended ? updatedAt : null;
          const planId = yield* resolvePlanId(input.context, input.nativeItemId);
          const nodeId = idAllocator.derive.nodeFromProviderItem({
            driver: CODEX_PROVIDER,
            nativeItemId: input.nativeItemId,
          });
          const turnItemId = idAllocator.derive.turnItemFromProviderItem({
            driver: CODEX_PROVIDER,
            nativeItemId: input.nativeItemId,
          });
          const { ordinal, startedAt } = yield* resolveItemPosition(
            input.context,
            input.nativeItemId,
          );
          const plan: OrchestrationV2PlanArtifact = {
            id: planId,
            threadId: input.context.projectionThreadId,
            runId: input.context.projectionRunId,
            nodeId,
            kind: "proposed_plan",
            status: input.status,
            markdown: input.markdown,
          };
          const node: OrchestrationV2ExecutionNode = {
            id: nodeId,
            threadId: input.context.projectionThreadId,
            runId: input.context.projectionRunId,
            parentNodeId: input.context.itemParentNodeId,
            rootNodeId: input.context.rootNodeId,
            kind: "plan",
            status: lifecycle,
            countsForRun: false,
            providerThreadId: input.context.providerThread.id,
            providerTurnId: input.context.providerTurnId,
            nativeItemRef: codexNativeItemRef(input.nativeItemId),
            runtimeRequestId: null,
            checkpointScopeId: null,
            startedAt,
            completedAt,
          };
          const turnItem: OrchestrationV2TurnItem = {
            id: turnItemId,
            threadId: input.context.projectionThreadId,
            runId: input.context.projectionRunId,
            nodeId,
            providerThreadId: input.context.providerThread.id,
            providerTurnId: input.context.providerTurnId,
            nativeItemRef: codexNativeItemRef(input.nativeItemId),
            parentItemId: null,
            ordinal,
            status: lifecycle,
            title: null,
            startedAt,
            completedAt,
            updatedAt,
            type: "proposed_plan",
            planId,
            markdown: input.markdown,
            streaming: !ended,
          };
          return { node, plan, turnItem };
        });

        const planDeltas = yield* makeProviderTextDeltaCoalescer({
          flushIntervalMs: CODEX_PLAN_DELTA_FLUSH_INTERVAL_MS,
          emit:
            /* Provider events include streaming deltas; avoid a span for each update. */
            Effect.fnUntraced(function* (update) {
              const resolved = yield* resolveItemEventContext(update.turnId);
              if (resolved === undefined) return;
              const interrupted = (yield* Ref.get(terminalizedNonCompletedNativeTurns)).has(
                update.turnId,
              );
              const artifacts = yield* buildProposedPlanArtifacts({
                context: resolved.context,
                nativeItemId: update.itemId,
                // A finished proposal stays active until Implement consumes it.
                status: "active",
                markdown: update.text,
                completed: update.completed && !interrupted,
                interrupted: update.completed && interrupted,
              });
              yield* emitProviderEvent({
                type: "node.updated",
                driver: CODEX_PROVIDER,
                node: artifacts.node,
              });
              yield* emitProviderEvent({
                type: "plan.updated",
                driver: CODEX_PROVIDER,
                plan: artifacts.plan,
              });
              yield* emitProviderEvent({
                type: "turn_item.updated",
                driver: CODEX_PROVIDER,
                turnItem: artifacts.turnItem,
              });
            }, Effect.orDie),
        });

        const buildTodoListArtifacts = Effect.fn("CodexAdapter.buildTodoListArtifacts")(
          function* (input: {
            readonly context: ActiveCodexTurnContext;
            readonly nativeItemId: string;
            readonly status: OrchestrationV2PlanArtifact["status"];
            readonly steps: ReadonlyArray<OrchestrationV2PlanStep>;
            readonly explanation?: string;
            readonly completed?: boolean;
          }) {
            const updatedAt = yield* DateTime.now;
            const completedAt = input.completed === true ? updatedAt : null;
            const planId = yield* resolvePlanId(input.context, input.nativeItemId);
            const nodeId = idAllocator.derive.nodeFromProviderItem({
              driver: CODEX_PROVIDER,
              nativeItemId: input.nativeItemId,
            });
            const turnItemId = idAllocator.derive.turnItemFromProviderItem({
              driver: CODEX_PROVIDER,
              nativeItemId: input.nativeItemId,
            });
            const { ordinal, startedAt } = yield* resolveItemPosition(
              input.context,
              input.nativeItemId,
            );
            const plan: OrchestrationV2PlanArtifact = {
              id: planId,
              threadId: input.context.projectionThreadId,
              runId: input.context.projectionRunId,
              nodeId,
              kind: "todo_list",
              status: input.status,
              steps: [...input.steps],
              ...(input.explanation === undefined ? {} : { explanation: input.explanation }),
            };
            const node: OrchestrationV2ExecutionNode = {
              id: nodeId,
              threadId: input.context.projectionThreadId,
              runId: input.context.projectionRunId,
              parentNodeId: input.context.itemParentNodeId,
              rootNodeId: input.context.rootNodeId,
              kind: "todo_list",
              status: input.completed === true ? "completed" : "running",
              countsForRun: false,
              providerThreadId: input.context.providerThread.id,
              providerTurnId: input.context.providerTurnId,
              nativeItemRef: codexNativeItemRef(input.nativeItemId),
              runtimeRequestId: null,
              checkpointScopeId: null,
              startedAt,
              completedAt,
            };
            const turnItem: OrchestrationV2TurnItem = {
              id: turnItemId,
              threadId: input.context.projectionThreadId,
              runId: input.context.projectionRunId,
              nodeId,
              providerThreadId: input.context.providerThread.id,
              providerTurnId: input.context.providerTurnId,
              nativeItemRef: codexNativeItemRef(input.nativeItemId),
              parentItemId: null,
              ordinal,
              status: input.completed === true ? "completed" : "running",
              title: null,
              startedAt,
              completedAt,
              updatedAt,
              type: "todo_list",
              planId,
              steps: [...input.steps],
              ...(input.explanation === undefined ? {} : { explanation: input.explanation }),
            };
            return { node, plan, turnItem };
          },
        );

        const buildApprovalRequestArtifacts = Effect.fn(
          "CodexAdapter.buildApprovalRequestArtifacts",
        )(function* (input: {
          readonly context: ActiveCodexTurnContext;
          readonly nativeItemId: string;
          readonly nativeRequestId: string;
          readonly requestKind: ProviderRequestKind;
          readonly prompt?: string | null;
          readonly reason?: string | null | undefined;
          readonly appName?: string;
          readonly pushHooks?: ProviderApprovalPushHooks | undefined;
          readonly options?: ReadonlyArray<ProviderApprovalOption>;
        }) {
          const createdAt = yield* DateTime.now;
          const reason = trimText(input.reason);
          const { owner, subagent } = rootCodexTurn(input.context);
          const parentNodeId =
            subagent?.subagentNodeId ??
            idAllocator.derive.nodeFromProviderItem({
              driver: CODEX_PROVIDER,
              nativeItemId: input.nativeItemId,
            });
          const ordinal = yield* resolveItemOrdinal(
            owner,
            `${input.nativeItemId}:approval:${input.nativeRequestId}`,
          );
          const requestId = yield* idAllocator.allocate.runtimeRequest({
            driver: CODEX_PROVIDER,
            providerTurnId: owner.providerTurnId,
            nativeRequestId: input.nativeRequestId,
          });
          const nodeId = idAllocator.derive.approvalNode({ requestId });
          const providerSessionId = owner.input.providerThread.providerSessionId;
          if (providerSessionId === null) {
            return yield* toProtocolError(
              `Provider thread ${owner.providerThread.id} is missing a provider session id.`,
            );
          }
          const node: OrchestrationV2ExecutionNode = {
            id: nodeId,
            threadId: owner.projectionThreadId,
            runId: owner.projectionRunId,
            parentNodeId,
            rootNodeId: owner.rootNodeId,
            kind: "approval_request",
            status: "waiting",
            countsForRun: false,
            providerThreadId: owner.providerThread.id,
            providerTurnId: owner.providerTurnId,
            nativeItemRef: codexNativeItemRef(input.nativeItemId),
            runtimeRequestId: requestId,
            checkpointScopeId: null,
            startedAt: createdAt,
            completedAt: null,
          };
          const request: OrchestrationV2RuntimeRequest = {
            id: requestId,
            nodeId,
            providerTurnId: owner.providerTurnId,
            nativeRequestRef: {
              driver: CODEX_PROVIDER,
              nativeId: input.nativeRequestId,
              strength: "strong",
            },
            kind: input.requestKind,
            status: "pending",
            responseCapability: {
              type: "live",
              providerSessionId,
            },
            createdAt,
            resolvedAt: null,
          };
          const turnItem: OrchestrationV2TurnItem = {
            id: idAllocator.derive.approvalTurnItem({ requestId }),
            threadId: owner.projectionThreadId,
            runId: owner.projectionRunId,
            nodeId,
            providerThreadId: owner.providerThread.id,
            providerTurnId: owner.providerTurnId,
            nativeItemRef: codexNativeItemRef(input.nativeItemId),
            parentItemId: null,
            ordinal,
            status: "waiting",
            title: null,
            startedAt: createdAt,
            completedAt: null,
            updatedAt: createdAt,
            type: "approval_request",
            requestId,
            requestKind: input.requestKind,
            ...(input.prompt === null || input.prompt === undefined
              ? {}
              : { prompt: input.prompt }),
            ...(reason === undefined ? {} : { reason }),
            ...(input.appName === undefined ? {} : { appName: input.appName }),
            ...(input.pushHooks === undefined ? {} : { pushHooks: input.pushHooks }),
            ...(input.options === undefined ? {} : { options: input.options }),
          };
          return { node, request, turnItem };
        });

        const awaitApproval = Effect.fn("CodexAdapter.awaitApproval")(function* (
          artifacts: Effect.Success<ReturnType<typeof buildApprovalRequestArtifacts>>,
          requestKind: ProviderRequestKind,
        ) {
          const id = String(artifacts.request.id);
          const wasWithdrawn = yield* CodexClient.WasServerRequestWithdrawn;
          const decision = yield* Deferred.make<ProviderApprovalDecision, never>();
          const publish = (request: OrchestrationV2RuntimeRequest, updates = artifacts) =>
            emitProviderEvent({
              type: "runtime_request.updated",
              driver: CODEX_PROVIDER,
              threadId: artifacts.node.threadId,
              runtimeRequest: request,
              artifacts: { node: updates.node, turnItem: updates.turnItem },
            });
          // serverRequest/resolved interrupts the callback, even after the turn has ended.
          return yield* Effect.uninterruptibleMask((restore) =>
            Effect.gen(function* () {
              yield* Ref.update(pendingRuntimeRequests, (current) =>
                new Map(current).set(id, { type: "approval", requestKind, decision }),
              );
              yield* publish(artifacts.request);
              return yield* restore(Deferred.await(decision)).pipe(
                Effect.onInterrupt(() =>
                  Effect.gen(function* () {
                    if (!(yield* wasWithdrawn) || (yield* Deferred.isDone(decision))) return;
                    const now = yield* DateTime.now;
                    yield* publish(
                      {
                        ...artifacts.request,
                        status: "cancelled",
                        resolvedAt: now,
                        responseCapability: {
                          type: "not_resumable",
                          reason: "Codex withdrew this approval.",
                        },
                      },
                      {
                        ...artifacts,
                        node: { ...artifacts.node, status: "cancelled", completedAt: now },
                        turnItem: {
                          ...artifacts.turnItem,
                          status: "cancelled",
                          completedAt: now,
                          updatedAt: now,
                        },
                      },
                    );
                  }),
                ),
              );
            }).pipe(
              Effect.ensuring(
                Ref.update(pendingRuntimeRequests, (current) => {
                  const updated = new Map(current);
                  updated.delete(id);
                  return updated;
                }),
              ),
            ),
          );
        });

        const buildUserInputRequestArtifacts = Effect.fn(
          "CodexAdapter.buildUserInputRequestArtifacts",
        )(function* (input: {
          readonly context: ActiveCodexTurnContext;
          readonly nativeItemId: string;
          readonly nativeRequestId: string;
          readonly questions: ReadonlyArray<CodexSchema.ToolRequestUserInputQuestion>;
          readonly responseMode?: "message";
        }) {
          const createdAt = yield* DateTime.now;
          const requestId = yield* idAllocator.allocate.runtimeRequest({
            driver: CODEX_PROVIDER,
            providerTurnId: input.context.providerTurnId,
            nativeRequestId: input.nativeRequestId,
          });
          const providerSessionId = input.context.input.providerThread.providerSessionId;
          if (providerSessionId === null) {
            return yield* toProtocolError(
              `Provider thread ${input.context.providerThread.id} is missing a provider session id.`,
            );
          }
          const nativeQuestionIds = new Map(
            input.questions.map((question, index) => [
              nonEmptyText(question.id, `question-${index + 1}`),
              question.id,
            ]),
          );
          const questions = input.questions.map((question, index) => ({
            id: nonEmptyText(question.id, `question-${index + 1}`),
            header: nonEmptyText(question.header, "Question"),
            question: nonEmptyText(question.question, "Choose an answer."),
            options:
              question.options?.map((option, optionIndex) => ({
                label: nonEmptyText(option.label, `Option ${optionIndex + 1}`),
                description: nonEmptyText(option.description, option.label),
              })) ?? [],
          }));
          const nodeId = idAllocator.derive.nodeFromProviderItem({
            driver: CODEX_PROVIDER,
            nativeItemId: input.nativeItemId,
          });
          const turnItemId = idAllocator.derive.turnItemFromProviderItem({
            driver: CODEX_PROVIDER,
            nativeItemId: input.nativeItemId,
          });
          const ordinal = yield* resolveItemOrdinal(input.context, input.nativeItemId);
          const node: OrchestrationV2ExecutionNode = {
            id: nodeId,
            threadId: input.context.projectionThreadId,
            runId: input.context.projectionRunId,
            parentNodeId: input.context.itemParentNodeId,
            rootNodeId: input.context.rootNodeId,
            kind: "user_input_request",
            status: "waiting",
            countsForRun: false,
            providerThreadId: input.context.providerThread.id,
            providerTurnId: input.context.providerTurnId,
            nativeItemRef: codexNativeItemRef(input.nativeItemId),
            runtimeRequestId: requestId,
            checkpointScopeId: null,
            startedAt: createdAt,
            completedAt: null,
          };
          const request: OrchestrationV2RuntimeRequest = {
            id: requestId,
            nodeId,
            providerTurnId: input.context.providerTurnId,
            nativeRequestRef: {
              driver: CODEX_PROVIDER,
              nativeId: input.nativeRequestId,
              strength: "strong",
            },
            kind: "user_input",
            status: "pending",
            responseCapability:
              input.responseMode === "message"
                ? { type: "message" }
                : { type: "live", providerSessionId },
            createdAt,
            resolvedAt: null,
          };
          const turnItem: OrchestrationV2TurnItem = {
            id: turnItemId,
            threadId: input.context.projectionThreadId,
            runId: input.context.projectionRunId,
            nodeId,
            providerThreadId: input.context.providerThread.id,
            providerTurnId: input.context.providerTurnId,
            nativeItemRef: codexNativeItemRef(input.nativeItemId),
            parentItemId: null,
            ordinal,
            status: "waiting",
            title: null,
            startedAt: createdAt,
            completedAt: null,
            updatedAt: createdAt,
            type: "user_input_request",
            requestId,
            questions,
            ...(input.responseMode === undefined ? {} : { responseMode: input.responseMode }),
          };
          return { node, request, turnItem, nativeQuestionIds };
        });

        yield* client.handleServerNotification("item/agentMessage/delta", (payload) =>
          Effect.gen(function* () {
            if (payload.delta.length === 0) return;
            const context = (yield* Ref.get(activeTurns)).get(payload.turnId);
            if (context !== undefined) {
              yield* completeProviderRetry(context, yield* DateTime.now);
              // Whitespace alone shows nothing, so it must not supersede a reply that showed text.
              if (!context.asyncMessageIds.has(payload.itemId) && payload.delta.trim().length > 0) {
                context.latestAgentMessageId = payload.itemId;
              }
            }
            yield* agentMessageDeltas.append({
              turnId: payload.turnId,
              itemId: payload.itemId,
              delta: payload.delta,
            });
          }),
        );

        yield* client.handleServerNotification("item/commandExecution/outputDelta", (payload) =>
          Effect.gen(function* () {
            // Background commands emit deltas after settlement; item/started already registered their turn.
            const context =
              (yield* Ref.get(activeTurns)).get(payload.turnId) ??
              (yield* Ref.get(settledTurns)).get(payload.turnId);
            if (context === undefined) return;
            yield* emitProviderEvent({
              type: "command_output.delta",
              driver: CODEX_PROVIDER,
              threadId: context.projectionThreadId,
              itemId: idAllocator.derive.turnItemFromProviderItem({
                driver: CODEX_PROVIDER,
                nativeItemId: payload.itemId,
              }),
              chunk: payload.delta,
            });
          }),
        );

        yield* client.handleServerNotification("item/reasoning/summaryTextDelta", (payload) =>
          appendReasoning(payload, "summary", payload.summaryIndex),
        );
        yield* client.handleServerNotification("item/reasoning/textDelta", (payload) =>
          appendReasoning(payload, "content", payload.contentIndex),
        );

        yield* client.handleServerNotification("item/plan/delta", (payload) =>
          Effect.gen(function* () {
            if (payload.delta.length === 0) return;
            const context = yield* awaitActiveTurn(payload.turnId);
            if (context === undefined) {
              return;
            }
            yield* completeProviderRetry(context, yield* DateTime.now);
            yield* planDeltas.append({
              turnId: payload.turnId,
              itemId: payload.itemId,
              delta: payload.delta,
            });
          }).pipe(Effect.orDie),
        );

        yield* client.handleServerNotification("turn/plan/updated", (payload) =>
          Effect.gen(function* () {
            const context = yield* awaitActiveTurn(payload.turnId);
            if (context === undefined) {
              return;
            }
            const explanation = trimText(payload.explanation);
            if (payload.plan.length > 0 || explanation !== undefined) {
              yield* completeProviderRetry(context, yield* DateTime.now);
            }
            const steps = payload.plan.map((step, index) => ({
              id: `step-${index + 1}`,
              text: nonEmptyText(step.step, `Step ${index + 1}`),
              status: codexPlanStepStatus(step.status),
            }));
            const artifacts = yield* buildTodoListArtifacts({
              context,
              nativeItemId: `turn-plan:${payload.turnId}`,
              status: "active",
              // Each update is a complete snapshot; nothing later completes the item.
              completed: true,
              ...(explanation === undefined ? {} : { explanation }),
              steps,
            });
            yield* emitProviderEvent({
              type: "node.updated",
              driver: CODEX_PROVIDER,
              node: artifacts.node,
            });
            yield* emitProviderEvent({
              type: "plan.updated",
              driver: CODEX_PROVIDER,
              plan: artifacts.plan,
            });
            yield* emitProviderEvent({
              type: "turn_item.updated",
              driver: CODEX_PROVIDER,
              turnItem: artifacts.turnItem,
            });
          }).pipe(Effect.orDie),
        );

        yield* client.handleServerNotification("account/rateLimits/updated", (payload) =>
          Effect.gen(function* () {
            const previous = yield* Ref.getAndUpdate(rateLimitSnapshot, (previous) =>
              mergeCodexRateLimits(previous, payload.rateLimits),
            );
            const snapshot = yield* Ref.get(rateLimitSnapshot);
            for (const item of (yield* Ref.get(limitedTurnItems)).values()) {
              const now = yield* DateTime.now;
              const resetAt = codexUsageLimitResetAt(snapshot, now);
              if (resetAt === null || item.failure.resetAt != null) continue;
              const updated = {
                ...item,
                updatedAt: now,
                failure: { ...item.failure, resetAt },
              };
              yield* Ref.update(limitedTurnItems, (current) =>
                new Map(current).set(item.providerThreadId!, updated),
              );
              yield* emitProviderEvent({
                type: "turn_item.updated",
                driver: CODEX_PROVIDER,
                turnItem: updated,
              });
            }
            const update = codexRateLimitsToUpdate(payload.rateLimits, previous);
            // A running app-server can still report the previous login's allowance.
            if (update && adapterOptions.onUsageLimits && isUsageLoginCurrent()) {
              const checkedAt = DateTime.formatIso(yield* DateTime.now);
              yield* adapterOptions.onUsageLimits({ ...update, checkedAt });
            }
          }).pipe(Effect.orDie),
        );

        // A run's first request can 429 before Codex pushes a codex snapshot.
        const readUsageLimitReset = Effect.gen(function* () {
          const sent = yield* Ref.get(rateLimitSnapshot);
          const response = yield* client
            .request("account/rateLimits/read", null)
            .pipe(Effect.timeout("10 seconds"));
          const read = response.rateLimitsByLimitId?.codex ?? response.rateLimits;
          // A notification that landed during the read is newer than it.
          yield* Ref.update(rateLimitSnapshot, (current) =>
            current === sent ? mergeCodexRateLimits(current, read) : current,
          );
        }).pipe(
          // The terminal waits on this read, so no failure may skip it; interruption ends both.
          Effect.catchCauseIf(
            (cause) => !Cause.hasInterrupts(cause),
            (cause) =>
              Effect.logWarning("orchestration-v2.codex-usage-limit-reset-read-failed", { cause }),
          ),
        );

        yield* client.handleServerNotification("thread/tokenUsage/updated", (payload) =>
          Effect.gen(function* () {
            accumulateCodexTurnTokenUsage(
              usageStateForThread(payload.threadId),
              payload.turnId,
              payload.tokenUsage,
            );
            const context = yield* awaitActiveTurn(payload.turnId);
            if (context === undefined) {
              return;
            }
            const now = yield* DateTime.now;
            const tokenUsage = codexProviderTurnTokenUsage(
              payload.tokenUsage,
              DateTime.formatIso(now),
            );
            context.latestContextTokenCount = tokenUsage.usedTokens;
            const compaction =
              context.runningCompactions.size === 1
                ? context.runningCompactions.values().next().value
                : undefined;
            const { last } = payload.tokenUsage;
            // Codex's post-compaction estimate carries a total without billed token categories.
            if (
              compaction !== undefined &&
              last.totalTokens > 0 &&
              last.inputTokens === 0 &&
              last.cachedInputTokens === 0 &&
              (last.cacheWriteInputTokens ?? 0) === 0 &&
              last.outputTokens === 0 &&
              last.reasoningOutputTokens === 0
            ) {
              compaction.afterTokenCount = last.totalTokens;
            }
            yield* emitProviderEvent({
              type: "provider_turn.updated",
              driver: CODEX_PROVIDER,
              threadId: context.projectionThreadId,
              providerTurn: {
                id: context.providerTurnId,
                providerThreadId: context.providerThread.id,
                nodeId: context.providerNodeId,
                runAttemptId: context.subagent === null ? context.input.attemptId : null,
                nativeTurnRef: {
                  driver: CODEX_PROVIDER,
                  nativeId: payload.turnId,
                  strength: "strong",
                },
                ordinal: context.providerTurnOrdinal,
                status: "running",
                startedAt: context.startedAt,
                completedAt: null,
                tokenUsage,
              },
            });
            const loop = compactionLoops.tokenUsage(
              payload.threadId,
              last.inputTokens,
              payload.tokenUsage.modelContextWindow,
            );
            if (loop.kind === "loop") yield* reportCompactionLoop(context, loop.evidence);
          }).pipe(Effect.orDie),
        );

        const reportCompactionLoop = Effect.fn("CodexAdapter.reportCompactionLoop")(function* (
          context: ActiveCodexTurnContext,
          evidence: CompactionLoop.CompactionLoopEvidence,
        ) {
          const message = CompactionLoop.compactionLoopFailureMessage(evidence);
          yield* Effect.logWarning("orchestration-v2.codex-compaction-loop", {
            threadId: context.projectionThreadId,
            nativeTurnId: context.nativeTurnId,
            subagent: context.subagent !== null,
            ...evidence,
          });
          if (context.subagent === null) {
            context.compactionLoopStop ??= { message, sent: false };
            // Item handlers hold the terminalization permit; the stop waits its turn.
            yield* stopCompactionLoop(context).pipe(Effect.forkIn(scope));
            return;
          }
          // A native child is its root turn's work: tell its owner and leave Stop to them.
          const nativeItemId = `compaction-loop:${context.providerTurnId}`;
          const { ordinal, startedAt } = yield* resolveItemPosition(context, nativeItemId);
          yield* emitProviderEvent({
            type: "turn_item.updated",
            driver: CODEX_PROVIDER,
            turnItem: {
              id: idAllocator.derive.turnItemFromProviderItem({
                driver: CODEX_PROVIDER,
                nativeItemId,
              }),
              threadId: context.projectionThreadId,
              runId: context.projectionRunId,
              nodeId: context.providerNodeId,
              providerThreadId: context.providerThread.id,
              providerTurnId: context.providerTurnId,
              nativeItemRef: { ...codexNativeItemRef(nativeItemId), strength: "weak" },
              parentItemId: null,
              ordinal,
              type: "system_notice",
              level: "warning",
              status: "completed",
              title: "Codex subagent is stuck in a compaction loop",
              message: `${message.split(". T3 Code")[0]}. Stop it from its parent thread.`,
              startedAt,
              completedAt: startedAt,
              updatedAt: startedAt,
            },
          });
        });

        yield* client.handleServerNotification("thread/settings/updated", (payload) =>
          Effect.sync(() => reroutedThreads.delete(payload.threadId)).pipe(
            Effect.andThen(
              updateSubagentSelection(
                payload.threadId,
                payload.threadSettings.model,
                payload.threadSettings.effort,
                payload.threadSettings.serviceTier,
              ),
            ),
          ),
        );
        yield* client.handleServerNotification("model/rerouted", (payload) =>
          Effect.sync(() => {
            reroutedTurnModels.set(payload.turnId, payload.toModel);
            reroutedThreads.add(payload.threadId);
          }).pipe(Effect.andThen(updateSubagentSelection(payload.threadId, payload.toModel))),
        );

        yield* client.handleServerNotification("mcpServer/startupStatus/updated", (payload) =>
          Effect.gen(function* () {
            if (payload.threadId == null) return;
            if (
              messagedSubagents.has(payload.threadId) ||
              (yield* Ref.get(subagentThreads)).has(payload.threadId)
            )
              return;
            const starting = startingMcpServers.get(payload.threadId) ?? new Set<string>();
            if (payload.status === "starting") starting.add(payload.name);
            else starting.delete(payload.name);
            const context = yield* findActiveTurnByNativeThreadId(payload.threadId);
            if (starting.size === 0 || context !== undefined)
              startingMcpServers.delete(payload.threadId);
            else startingMcpServers.set(payload.threadId, starting);
            yield* reportStartupPhase();
            if (CODEX_T3_MCP_SERVERS.has(payload.name)) return;
            const pending =
              pendingMcpStartup.get(payload.threadId) ?? new Map<string, boolean | null>();
            if (payload.status !== "failed" && payload.status !== "ready") {
              pending.delete(payload.name);
              if (!pending.size) pendingMcpStartup.delete(payload.threadId);
              return;
            }
            pending.set(
              payload.name,
              payload.status === "failed" ? codexMcpStartupNeedsSignIn(payload) : null,
            );
            pendingMcpStartup.set(payload.threadId, pending);
            yield* reportMcpStartup(payload.threadId);
          }),
        );

        yield* client.handleServerNotification("mcpServer/oauthLogin/completed", (payload) =>
          Effect.suspend(() => {
            const signIn = mcpSignIns.get(payload.name);
            return signIn === undefined
              ? Effect.void
              : Deferred.succeed(signIn.succeeded, payload.success).pipe(Effect.asVoid);
          }),
        );

        yield* client.handleServerNotification("hook/completed", (payload) =>
          Effect.gen(function* () {
            if (payload.turnId == null) return;
            const context = (yield* Ref.get(activeTurns)).get(payload.turnId);
            if (context?.providerThread.nativeThreadRef?.nativeId !== payload.threadId) return;
            const entryText = (kind: string) =>
              payload.run.entries
                .filter((entry) => entry.kind === kind)
                .map((entry) => terminalOutputPlainText(entry.text).trim())
                .filter(Boolean)
                .join("\n");
            const source = payload.run.source === undefined ? "" : ` (${payload.run.source})`;
            const hookLabel = `${payload.run.eventName} hook${source}`;
            const warning = entryText("warning");
            if (warning) {
              // run.id names the handler, not the run, so a hook firing twice in a turn needs its own item.
              const nativeItemId = `hook-warning:${context.providerTurnId}:${payload.run.id}:${context.itemPositions.size}`;
              yield* emitSystemNotice(context, nativeItemId, hookLabel, warning);
            }
            if (payload.run.status !== "stopped") return;
            const reason = entryText("stop");
            if (!reason) return;
            context.hookStopReason = `${hookLabel}: ${reason}`;
          }),
        );

        const pauseNativeGoal = (threadId: string) =>
          client.request("thread/goal/set", { threadId, status: "paused" }).pipe(
            Effect.timeout("10 seconds"),
            Effect.flatMap(({ goal }) => {
              goalsByNativeThread.set(threadId, providerGoalFromCodex(goal));
              if (goal.status === "paused") goalsPausedForWake.add(threadId);
              return emitGoalUpdate(threadId);
            }),
            Effect.catch((cause) =>
              Effect.logWarning("orchestration-v2.codex-goal-pause-failed", { cause }),
            ),
          );
        yield* client.handleServerNotification("turn/started", (payload) =>
          Effect.gen(function* () {
            const acceptance = nativeTurnAcceptances.get(payload.threadId);
            if (acceptance?.nativeTurnId === payload.turn.id && acceptance.abandoned) {
              if (!acceptance.nativeStarted) {
                acceptance.nativeStarted = true;
                yield* stopAbandonedTurn(payload.threadId, payload.turn.id);
              }
              return;
            }
            if (acceptance?.nativeTurnId === payload.turn.id) acceptance.nativeStarted = true;
            const context = (yield* Ref.get(activeTurns)).get(payload.turn.id);
            if (context !== undefined) {
              if (context.nativeStartReady !== undefined) {
                yield* Deferred.succeed(context.nativeStartReady, undefined);
              }
              return;
            }
            const orphan = orphanTurns.get(payload.threadId);
            if (orphan?.nativeTurnId === payload.turn.id && orphan.onStart !== undefined) {
              const interrupt = orphan.onStart;
              delete orphan.onStart;
              yield* interrupt.pipe(Effect.forkIn(scope));
              return;
            }
            const paused = yield* codexPaused;
            if (
              acceptance !== undefined &&
              acceptance.nativeTurnId === undefined &&
              (!paused || acceptance.requestSent)
            ) {
              yield* acceptNativeTurn(payload.threadId, acceptance, {
                id: payload.turn.id,
                startedAt: codexTimestamp(payload.turn.startedAt),
              });
              return;
            }
            if (acceptance?.nativeTurnId === payload.turn.id) {
              return;
            }
            const goalHold = goalHolds.get(payload.threadId);
            if (paused && rootProviderThreads.has(payload.threadId)) {
              const claimed =
                goalHold === undefined
                  ? undefined
                  : claimGoalHold(payload.threadId, goalHold.event);
              yield* Effect.all(
                [
                  claimed === undefined
                    ? pauseNativeGoal(payload.threadId)
                    : pauseClaimedGoal(payload.threadId, claimed, true),
                  stopAbandonedTurn(payload.threadId, payload.turn.id),
                ],
                { concurrency: 2, discard: true },
              ).pipe(Effect.forkIn(scope));
              return;
            }
            if (goalHold !== undefined) {
              yield* registerHeldTurn(payload.threadId, goalHold, {
                id: payload.turn.id,
                startedAt: codexTimestamp(payload.turn.startedAt),
              });
              return;
            }
            // Pause orphan goal turns so they cannot work without an owning run.
            if (
              rootProviderThreads.has(payload.threadId) &&
              (goalsByNativeThread.get(payload.threadId)?.status === "active" ||
                goalStops.has(payload.threadId))
            ) {
              yield* Effect.logWarning("orchestration-v2.codex-goal-turn-without-run", {
                nativeThreadId: payload.threadId,
                nativeTurnId: payload.turn.id,
              });
              // After a restart the cut-off run's turn continues the goal, so only a Stop pauses it.
              const load = restartLoads.get(payload.threadId);
              const endedLoad = load?.ended === true ? load : undefined;
              const keepsGoal =
                load !== undefined && endedLoad === undefined && !goalStops.has(payload.threadId);
              // This turn shows that Codex accepted a load whose run already ended.
              if (endedLoad !== undefined) endedLoad.loaded = true;
              // Codex runs one turn on a thread at a time, so an earlier orphan turn has ended.
              yield* endOrphanTurn(payload.threadId);
              orphanTurns.set(payload.threadId, {
                nativeTurnId: payload.turn.id,
                ended: yield* Deferred.make<void>(),
              });
              yield* (
                keepsGoal
                  ? Effect.void
                  : endedLoad !== undefined
                    ? endRestartLoad(payload.threadId, endedLoad, true)
                    : client
                        .request("thread/goal/set", {
                          threadId: payload.threadId,
                          status: "paused",
                        })
                        .pipe(
                          Effect.catch((cause) =>
                            Effect.logWarning("orchestration-v2.codex-goal-pause-failed", {
                              cause,
                            }),
                          ),
                        )
              ).pipe(
                Effect.andThen(
                  client.request("turn/interrupt", {
                    threadId: payload.threadId,
                    turnId: payload.turn.id,
                  }),
                ),
                Effect.catch((cause) =>
                  Effect.logWarning("orchestration-v2.codex-goal-turn-stop-failed", { cause }),
                ),
                Effect.forkIn(scope),
              );
              return;
            }
            yield* rememberSubagentTurnStarted({
              nativeThreadId: payload.threadId,
              nativeTurnId: payload.turn.id,
              startedAt: codexTimestamp(payload.turn.startedAt),
            });
          }).pipe(Effect.orDie, turnTerminalizationPermit.withPermits(1)),
        );

        yield* client.handleServerNotification("thread/goal/updated", (payload) =>
          Effect.gen(function* () {
            recordNativeGoal(payload.threadId, providerGoalFromCodex(payload.goal));
            yield* emitGoalUpdate(payload.threadId);
            if (payload.goal.status !== "active") yield* releaseGoalHold(payload.threadId);
          }).pipe(turnTerminalizationPermit.withPermits(1)),
        );
        yield* client.handleServerNotification("thread/goal/cleared", (payload) =>
          Effect.gen(function* () {
            recordNativeGoal(payload.threadId, null);
            yield* emitGoalUpdate(payload.threadId);
            yield* releaseGoalHold(payload.threadId);
          }).pipe(turnTerminalizationPermit.withPermits(1)),
        );

        yield* client.handleServerNotification("error", (payload) =>
          Effect.gen(function* () {
            const context = yield* awaitActiveTurn(payload.turnId);
            if (context === undefined) {
              return;
            }
            const notificationCode = codexErrorInfoCode(payload.error.codexErrorInfo);
            if (!payload.willRetry) {
              context.latestProviderFailure = {
                nativeMessage: payload.error.message,
                nativeCode: notificationCode,
                ...(payload.error.codexErrorInfo === undefined
                  ? {}
                  : { errorInfo: payload.error.codexErrorInfo }),
                failure: withCodexManagedFailure(
                  makeProviderFailure({
                    message: payload.error.additionalDetails?.trim() || payload.error.message,
                    code: notificationCode,
                    class: codexTerminalFailureClass(
                      payload.error.codexErrorInfo,
                      notificationCode,
                    ),
                  }),
                  payload.error,
                ),
              };
              return;
            }
            const updatedAt = yield* DateTime.now;
            const previous = (yield* Ref.get(providerRetries)).get(context.providerTurnId);
            const progress = parseCodexRetryProgress(payload.error.message);
            // Native reconnects inside a T3 overload retry keep its attempt count and unbounded identity.
            const retry: OrchestrationV2ProviderRetry =
              previous?.itemProviderTurnId !== undefined
                ? { ...previous.retry, retryDelayMs: null }
                : {
                    attempt: progress?.attempt ?? (previous?.retry.attempt ?? 0) + 1,
                    maxAttempts: progress?.maxAttempts ?? null,
                    retryDelayMs: null,
                  };
            const code = codexErrorInfoCode(payload.error.codexErrorInfo);
            const additionalDetails = payload.error.additionalDetails?.trim();
            const failure = withCodexManagedFailure(
              makeProviderFailure({
                message:
                  additionalDetails === undefined || additionalDetails.length === 0
                    ? payload.error.message
                    : additionalDetails,
                code,
                class: codexUsageLimitError(code)
                  ? "usage_limit"
                  : code?.startsWith("http") === true || code?.startsWith("responseStream") === true
                    ? "transport_error"
                    : "provider_error",
                retryable: true,
              }),
              payload.error,
            );
            const itemOrdinal =
              previous?.itemOrdinal ??
              (yield* resolveItemOrdinal(context, codexFailureItemKey(context)));
            const modelCapacity =
              code === "serverOverloaded" ||
              (code === "responseStreamDisconnected" &&
                additionalDetails?.startsWith("Selected model is at capacity") === true);
            const state: ActiveCodexProviderRetry = {
              id: previous === undefined ? codexFailureItemId(context) : previous.id,
              ...(previous?.context === undefined ? {} : { context: previous.context }),
              nativeMessage: payload.error.message,
              nativeCode: code,
              nativeDetails: additionalDetails
                ? (payload.error.additionalDetails ?? additionalDetails)
                : payload.error.message,
              ...(payload.error.codexErrorInfo === undefined
                ? {}
                : { errorInfo: payload.error.codexErrorInfo }),
              retry,
              failure,
              startedAt: previous?.startedAt ?? updatedAt,
              ordinaryRetryStartedAt: modelCapacity
                ? null
                : (previous?.ordinaryRetryStartedAt ?? updatedAt),
              itemOrdinal,
              ...(previous?.itemProviderTurnId === undefined
                ? {}
                : { itemProviderTurnId: previous.itemProviderTurnId }),
            };
            yield* Ref.update(providerRetries, (current) => {
              const updated = new Map(current);
              updated.set(context.providerTurnId, state);
              return updated;
            });
            yield* watchProviderRetry(context, state);
            yield* emitProviderEvent({
              type: "turn_item.updated",
              driver: CODEX_PROVIDER,
              turnItem: codexRetryTurnItem(context, state, "running", updatedAt),
              ...(codexErrorHttpStatus(state.errorInfo) === 429 ? { rateLimited: true } : {}),
            });
          }).pipe(Effect.orDie),
        );

        const emitCompactionItem = Effect.fn("CodexAdapter.emitCompactionItem")(function* (
          context: ActiveCodexTurnContext,
          nativeItemId: string,
          status: "running" | "completed" | "failed" | "interrupted" | "cancelled",
          updatedAt: DateTime.Utc,
        ) {
          const { ordinal, startedAt } = yield* resolveItemPosition(
            context,
            nativeItemId,
            updatedAt,
          );
          const counts = context.runningCompactions.get(nativeItemId);
          if (status !== "running") {
            context.runningCompactions.delete(nativeItemId);
          } else if (counts === undefined) {
            context.runningCompactions.set(nativeItemId, {
              startedAtMs: DateTime.toEpochMillis(updatedAt),
              beforeTokenCount:
                context.latestContextTokenCount ?? context.providerThread.contextUsage?.usedTokens,
            });
          }
          yield* emitProviderEvent({
            type: "turn_item.updated",
            driver: CODEX_PROVIDER,
            turnItem: {
              id: idAllocator.derive.turnItemFromProviderItem({
                driver: CODEX_PROVIDER,
                nativeItemId,
              }),
              threadId: context.projectionThreadId,
              runId: context.projectionRunId,
              nodeId: context.providerNodeId,
              providerThreadId: context.providerThread.id,
              providerTurnId: context.providerTurnId,
              nativeItemRef: codexNativeItemRef(nativeItemId),
              parentItemId: null,
              ordinal,
              type: "compaction",
              driver: CODEX_PROVIDER,
              status,
              title:
                status === "running"
                  ? "Compacting context"
                  : status === "completed"
                    ? "Context compacted"
                    : status === "failed"
                      ? "Context compaction failed"
                      : "Context compaction stopped",
              startedAt,
              completedAt: status === "running" ? null : updatedAt,
              updatedAt,
              ...(status === "completed" &&
              counts?.beforeTokenCount !== undefined &&
              counts.afterTokenCount !== undefined
                ? {
                    beforeTokenCount: counts.beforeTokenCount,
                    afterTokenCount: counts.afterTokenCount,
                  }
                : {}),
            },
          });
        });

        // Unloading an idle thread kills its terminals without completing
        // their command items, while the shared provider session stays alive.
        yield* client.handleServerNotification("thread/closed", (payload) =>
          Effect.gen(function* () {
            mcpSessionByNativeThread.delete(payload.threadId);
            loadedFunding.delete(payload.threadId);
            loadedNativeCompactLimit.delete(payload.threadId);
            compactionLoops.forget(payload.threadId);
            const closing = threadClosings.get(payload.threadId);
            threadClosings.delete(payload.threadId);
            loadedConfig.delete(payload.threadId);
            const closedThread = rootProviderThreads.get(payload.threadId);
            if (closedThread !== undefined) threadCwds.delete(closedThread.id);
            yield* endOrphanTurn(payload.threadId);
            if (closing !== undefined) yield* Deferred.succeed(closing, undefined);
          }).pipe(
            Effect.andThen(
              Effect.gen(function* () {
                const completedAt = yield* DateTime.now;
                for (const context of (yield* Ref.get(settledTurns)).values()) {
                  if (context.providerThread.nativeThreadRef?.nativeId !== payload.threadId)
                    continue;
                  const commands = (yield* Ref.get(runningCommandItemsByTurn)).get(
                    context.nativeTurnId,
                  );
                  if (commands !== undefined) {
                    context.closedCommandItemIds = new Set(commands.keys());
                  }
                  yield* terminalizeRunningCommandItems(
                    context,
                    context.nativeTurnId,
                    "interrupted",
                    completedAt,
                  );
                  yield* Ref.update(runningCommandItemsByTurn, (current) => {
                    const updated = new Map(current);
                    updated.delete(context.nativeTurnId);
                    return updated;
                  });
                  yield* syncBackgroundWait(context.providerThread);
                  yield* releaseSettledTurnIfIdle(context.nativeTurnId);
                }
              }).pipe(Effect.orDie, turnTerminalizationPermit.withPermits(1)),
            ),
          ),
        );

        yield* client.handleServerNotification("item/autoApprovalReview/completed", (payload) =>
          Effect.gen(function* () {
            const rationale = trimText(payload.review.rationale);
            if (payload.review.status !== "denied" || !payload.targetItemId || !rationale) return;
            const resolved = yield* resolveItemEventContext(payload.turnId);
            if (resolved === undefined) return;
            (resolved.context.autoReviewDenials ??= new Map()).set(
              payload.targetItemId,
              `Auto-review denied this command: ${rationale}`,
            );
          }),
        );

        yield* client.handleServerNotification("item/started", (payload) =>
          Effect.gen(function* () {
            if (payload.item.type === "userMessage") {
              const late = lateSteerContext(payload.threadId, payload.turnId);
              if (late) return yield* markSteerRecorded(late, payload.item.clientId);
            }
            const context = yield* awaitActiveTurn(payload.turnId);
            if (context === undefined) {
              return;
            }
            if (CompactionLoop.codexItemMayHaveSideEffects(payload.item.type)) {
              const running = sideEffectItemsByTurn.get(payload.turnId) ?? new Set<string>();
              sideEffectItemsByTurn.set(payload.turnId, running.add(payload.item.id));
            }

            if (payload.item.type === "contextCompaction") {
              yield* emitCompactionItem(
                context,
                payload.item.id,
                "running",
                DateTime.makeUnsafe(payload.startedAtMs),
              );
              return;
            }

            if (payload.item.type === "userMessage") {
              context.promptPending = false;
              yield* markSteerRecorded(context, payload.item.clientId);
              yield* emitSubagentUserMessage(
                context,
                payload.item,
                DateTime.makeUnsafe(payload.startedAtMs),
              );
              return;
            }

            if (payload.item.type === "subAgentActivity") {
              markSubagentUsage(context);
              yield* registerSubagentActivity({
                context,
                item: payload.item,
              });
              return;
            }

            // Codex opens text streams with an empty item before the first delta.
            const { item } = payload;
            if (
              item.type === "commandExecution" ||
              item.type === "fileChange" ||
              item.type === "mcpToolCall" ||
              item.type === "dynamicToolCall" ||
              item.type === "collabAgentToolCall" ||
              item.type === "webSearch" ||
              item.type === "imageView" ||
              item.type === "imageGeneration" ||
              item.type === "sleep" ||
              ((item.type === "agentMessage" || item.type === "plan") && item.text.length > 0) ||
              (item.type === "reasoning" &&
                (item.summary?.some(Boolean) || item.content?.some(Boolean)))
            ) {
              yield* completeProviderRetry(context, yield* DateTime.now);
            }
            if (payload.item.type !== "reasoning") {
              yield* resolveItemPosition(
                context,
                payload.item.id,
                DateTime.makeUnsafe(payload.startedAtMs),
              );
            }

            if (payload.item.type === "fileChange") {
              context.fileChangeKindsByItem.set(
                payload.item.id,
                Object.fromEntries(payload.item.changes.map(({ path, kind }) => [path, kind])),
              );
              if (!codexItemStatus(payload.item.status).completed) {
                context.runningFileChangeItems.set(payload.item.id, payload.item);
              }
              yield* emitFileChangeArtifacts(context, payload.item);
              return;
            }

            if (payload.item.type === "agentMessage") {
              if (payload.item.phase != null) {
                context.assistantMessagePhases.set(
                  payload.item.id,
                  payload.item.phase === "final_answer"
                    ? "pending_final_answer"
                    : payload.item.phase,
                );
              }
              if (payload.item.delivery === "async") context.asyncMessageIds.add(payload.item.id);
              if (payload.item.phase == null || payload.item.phase === "final_answer") {
                context.finalAnswerItemIds.add(payload.item.id);
              }
              return;
            }

            if (payload.item.type === "imageGeneration") {
              if (!(yield* Ref.get(interruptingNativeTurns)).has(payload.turnId)) {
                imageTurn(payload.turnId).running.set(payload.item.id, {
                  revisedPrompt: payload.item.revisedPrompt ?? null,
                  transparentBackground: payload.item.transparentBackground ?? null,
                });
                yield* emitImageGenerationItem(context, payload.item, false);
                yield* emitImageWorkState(context, true);
              }
              return;
            }

            if (payload.item.type === "commandExecution") {
              if (!codexItemStatus(payload.item.status).completed) {
                yield* trackRunningCommandItem(payload.turnId, {
                  id: payload.item.id,
                  command: payload.item.command,
                  ...(payload.item.aggregatedOutput === null ||
                  payload.item.aggregatedOutput === undefined
                    ? {}
                    : { aggregatedOutput: payload.item.aggregatedOutput }),
                  ...(typeof payload.item.processId === "string"
                    ? { processId: payload.item.processId }
                    : {}),
                });
              }
              const artifacts = yield* buildCommandExecutionArtifacts(context, payload.item);
              yield* emitProviderEvent({
                type: "node.updated",
                driver: CODEX_PROVIDER,
                node: artifacts.node,
              });
              yield* emitProviderEvent({
                type: "turn_item.updated",
                driver: CODEX_PROVIDER,
                turnItem: artifacts.turnItem,
              });
              yield* reportSubagentProgress(context, payload.item.command);
              return;
            }

            if (payload.item.type === "mcpToolCall" || payload.item.type === "dynamicToolCall") {
              if (!codexItemStatus(payload.item.status).completed) {
                yield* trackRunningDynamicTool(payload.turnId, payload.item);
              }
              const artifacts = yield* buildDynamicToolArtifacts(context, payload.item);
              yield* emitProviderEvent({
                type: "node.updated",
                driver: CODEX_PROVIDER,
                node: artifacts.node,
              });
              yield* emitProviderEvent({
                type: "turn_item.updated",
                driver: CODEX_PROVIDER,
                turnItem: artifacts.turnItem,
              });
              if (artifacts.turnItem.type === "dynamic_tool") {
                yield* reportSubagentProgress(
                  context,
                  artifacts.turnItem.title ?? artifacts.turnItem.toolName,
                );
              }
              return;
            }

            if (payload.item.type !== "webSearch") {
              return;
            }

            context.runningWebSearchItems.set(payload.item.id, payload.item);
            const artifacts = yield* buildWebSearchArtifacts({
              context,
              item: payload.item,
              status: "running",
            });
            yield* emitProviderEvent({
              type: "node.updated",
              driver: CODEX_PROVIDER,
              node: artifacts.node,
            });
            yield* emitProviderEvent({
              type: "turn_item.updated",
              driver: CODEX_PROVIDER,
              turnItem: artifacts.turnItem,
            });
          }).pipe(Effect.orDie, turnTerminalizationPermit.withPermits(1)),
        );

        const reconnectMcp = makeMcpReconnect(client, scope);
        yield* client.handleServerNotification("item/completed", (payload) =>
          Effect.gen(function* () {
            yield* reconnectMcp(payload.item);
            if (payload.item.type === "contextCompaction") {
              const turn = (yield* Ref.get(activeTurns)).get(payload.turnId);
              compactionLoops.compactionCompleted(
                payload.threadId,
                payload.item.id,
                payload.completedAtMs,
                turn?.runningCompactions.get(payload.item.id),
              );
              yield* Ref.update(threadsAwaitingContextRestore, (current) =>
                new Set(current).add(payload.threadId),
              );
            }
            const running = sideEffectItemsByTurn.get(payload.turnId);
            if (running?.delete(payload.item.id) === true && running.size === 0) {
              sideEffectItemsByTurn.delete(payload.turnId);
              const waiting = (yield* Ref.get(activeTurns)).get(payload.turnId);
              if (waiting?.compactionLoopStop !== undefined) {
                yield* stopCompactionLoop(waiting).pipe(Effect.forkIn(scope));
              }
            }
            if (
              (payload.item.type === "subAgentActivity" ||
                payload.item.type === "collabAgentToolCall") &&
              (yield* Ref.get(terminalizedNonCompletedNativeTurns)).has(payload.turnId)
            )
              return;
            // Child lifecycle notifications outlive the parent's turn context. An unknown
            // interacted child still needs it, to register on this session.
            if (
              payload.item.type === "subAgentActivity" &&
              payload.item.kind !== "started" &&
              (payload.item.kind !== "interacted" ||
                (yield* Ref.get(subagentThreads)).has(payload.item.agentThreadId))
            ) {
              yield* registerSubagentActivity({ item: payload.item });
              return;
            }
            if (payload.item.type === "collabAgentToolCall" && payload.item.tool !== "spawnAgent") {
              yield* updateSubagentStates({ item: payload.item });
              return;
            }
            if (payload.item.type === "userMessage") {
              const late = lateSteerContext(payload.threadId, payload.turnId);
              if (late) return yield* markSteerRecorded(late, payload.item.clientId);
            }
            const resolved = yield* resolveItemEventContext(payload.turnId);
            if (resolved === undefined) {
              return;
            }
            const { context, settled } = resolved;

            // A non-streaming reply may carry its first text only on completion.
            if (
              !settled &&
              (((payload.item.type === "agentMessage" || payload.item.type === "plan") &&
                payload.item.text.length > 0) ||
                (payload.item.type === "reasoning" &&
                  (payload.item.summary?.some(Boolean) || payload.item.content?.some(Boolean))))
            ) {
              yield* completeProviderRetry(context, yield* DateTime.now);
            }

            if (payload.item.type === "reasoning") {
              yield* completeReasoning(payload.turnId, payload.item);
              return;
            }

            if (payload.item.type === "contextCompaction") {
              yield* emitCompactionItem(
                context,
                payload.item.id,
                "completed",
                DateTime.makeUnsafe(payload.completedAtMs),
              );
              return;
            }

            if (payload.item.type === "userMessage") {
              context.promptPending = false;
              yield* markSteerRecorded(context, payload.item.clientId);
              if (yield* emitSubagentUserMessage(context, payload.item)) {
                return;
              }
            }

            if (payload.item.type === "commandExecution") {
              // Other tools can retain the context after thread closure.
              if (context.closedCommandItemIds?.has(payload.item.id)) return;
              const userStopped = yield* Ref.modify(userStoppedCommandItemIds, (current) => {
                const updated = new Set(current);
                return [updated.delete(payload.item.id), updated] as const;
              });
              // Its run stopped listening once the command settled, so the result is session-scoped.
              const settledUnknown = yield* Ref.modify(
                unknownOutcomeCommandItemsByTurn,
                (current) => {
                  const items = current.get(payload.turnId);
                  if (items === undefined || !items.has(payload.item.id)) {
                    return [false, current] as const;
                  }
                  const remaining = new Set(items);
                  remaining.delete(payload.item.id);
                  const updated = new Map(current);
                  if (remaining.size === 0) updated.delete(payload.turnId);
                  else updated.set(payload.turnId, remaining);
                  return [true, updated] as const;
                },
              );
              const artifacts = yield* buildCommandExecutionArtifacts(context, payload.item);
              const item = payload.item;
              // Untracking can let an update close this dispatch fiber. Hand the wake to
              // the server queue before accepting an interruption.
              yield* Effect.gen(function* () {
                const { turnDrained, tracked } = yield* clearRunningCommandItem(
                  payload.turnId,
                  item.id,
                  { ...artifacts, sessionScoped: settledUnknown },
                );
                // Codex can already be composing its final answer before the first item arrives.
                if (
                  (settled || tracked?.awaited !== undefined) &&
                  context.subagent === null &&
                  continuationRequests !== undefined &&
                  !userStopped &&
                  !(yield* Ref.get(interruptingNativeTurns)).has(payload.turnId)
                ) {
                  const offered = (context.offeredCommandIds ??= new Set());
                  if (!offered.has(item.id)) {
                    offered.add(item.id);
                    const wake = continuationRequests.offer({
                      threadId: context.projectionThreadId,
                      providerThreadId: context.providerThread.id,
                      driver: CODEX_PROVIDER,
                      // Codex starts a new turn from this text, so nothing is buffered.
                      delivery: "message_text",
                      detail: codexBackgroundCommandDetail(item),
                      notification: {
                        ...backgroundWorkNotification([
                          {
                            kind: "command",
                            label: item.command,
                            outcome:
                              item.exitCode === 0
                                ? "completed"
                                : item.exitCode == null
                                  ? "unknown"
                                  : "failed",
                            exitCode: item.exitCode ?? undefined,
                          },
                        ]),
                        detail: item.command,
                      },
                    });
                    if (settled) yield* wake;
                    else {
                      (context.pendingCommandWakes ??= []).push({
                        id: item.id,
                        processId: tracked?.processId,
                        wake,
                      });
                    }
                  }
                }
                yield* syncBackgroundWait(context.providerThread);
                if (settled && turnDrained) {
                  yield* releaseSettledTurnIfIdle(payload.turnId);
                }
              }).pipe(Effect.uninterruptible);
              return;
            }

            if (payload.item.type === "mcpToolCall" || payload.item.type === "dynamicToolCall") {
              const { item, resource } =
                payload.item.type === "mcpToolCall" && isCodexSoundTool(payload.item)
                  ? codexSoundResult(payload.item)
                  : { item: payload.item, resource: codexMcpAppResourceUri(payload.item) };
              if (resource !== undefined && item.type === "mcpToolCall") {
                yield* captureMcpResult(context, payload.turnId, item, resource).pipe(
                  Effect.uninterruptible,
                );
                return;
              }
              yield* buildDynamicToolArtifacts(context, item).pipe(
                Effect.onExit((exit) =>
                  clearRunningDynamicTool(
                    payload.turnId,
                    item.id,
                    Exit.isSuccess(exit) ? exit.value : undefined,
                  ),
                ),
              );
              if (settled) {
                yield* releaseSettledTurnIfIdle(payload.turnId);
              }
              return;
            }

            if (payload.item.type === "fileChange") {
              context.fileChangeKindsByItem.delete(payload.item.id);
              context.runningFileChangeItems.delete(payload.item.id);
              yield* emitFileChangeArtifacts(context, payload.item);
              return;
            }

            if (payload.item.type === "webSearch") {
              context.runningWebSearchItems.delete(payload.item.id);
              const artifacts = yield* buildWebSearchArtifacts({
                context,
                item: payload.item,
                status: "completed",
              });
              yield* emitProviderEvent({
                type: "node.updated",
                driver: CODEX_PROVIDER,
                node: artifacts.node,
              });
              yield* emitProviderEvent({
                type: "turn_item.updated",
                driver: CODEX_PROVIDER,
                turnItem: artifacts.turnItem,
              });
              return;
            }

            if (payload.item.type === "plan") {
              yield* planDeltas.complete({
                turnId: payload.turnId,
                itemId: payload.item.id,
                ...(payload.item.text.length > 0 ? { finalText: payload.item.text } : {}),
              });
              return;
            }

            if (payload.item.type === "collabAgentToolCall") {
              if (payload.item.tool === "spawnAgent") markSubagentUsage(context);
              yield* registerSubagentThreads({
                context,
                item: payload.item,
              });
              yield* updateSubagentStates({
                item: payload.item,
              });
              return;
            }

            if (payload.item.type === "subAgentActivity") {
              markSubagentUsage(context);
              yield* registerSubagentActivity({
                context,
                item: payload.item,
              });
              return;
            }

            if (payload.item.type === "imageGeneration") {
              if ((yield* Ref.get(interruptingNativeTurns)).has(payload.turnId)) return;
              yield* emitImageGenerationItem(context, payload.item, true);
              const { id, savedPath, status, failure } = payload.item;
              const state = imageTurn(payload.turnId);
              if (savedPath?.trim() && status === "completed" && failure == null) {
                state.saved.set(id, savedPath);
              }
              // Idle release runs concurrently, so keep this work pending through projection.
              if (settled) {
                yield* projectGeneratedImages(context, payload.turnId);
              }
              state.running.delete(id);
              yield* emitImageWorkState(context, state.running.size > 0 || state.saved.size > 0);
              if (settled) {
                yield* releaseSettledTurnIfIdle(payload.turnId);
              }
              return;
            }

            if (payload.item.type === "imageView") {
              const artifacts = yield* buildDynamicToolArtifacts(context, {
                type: "dynamicToolCall",
                id: payload.item.id,
                tool: "view_image",
                arguments: { path: payload.item.path },
                status: "completed",
              });
              yield* emitProviderEvent({
                type: "node.updated",
                driver: CODEX_PROVIDER,
                node: artifacts.node,
              });
              yield* emitProviderEvent({
                type: "turn_item.updated",
                driver: CODEX_PROVIDER,
                turnItem: { ...artifacts.turnItem, viewedImagePath: payload.item.path },
              });
              return;
            }

            if (payload.item.type !== "agentMessage") {
              return;
            }

            if (payload.item.delivery === "async" && payload.item.questions?.length) {
              const artifacts = yield* buildUserInputRequestArtifacts({
                context,
                nativeItemId: payload.item.id,
                nativeRequestId: `async:${payload.item.id}`,
                responseMode: "message",
                questions: payload.item.questions.map((question, index) => ({
                  id: String(index),
                  header: "Question",
                  question: question.title,
                  options: (question.options ?? []).map((label) => ({ label, description: "" })),
                })),
              });
              yield* emitProviderEvent({
                type: "node.updated",
                driver: CODEX_PROVIDER,
                node: artifacts.node,
              });
              yield* emitProviderEvent({
                type: "turn_item.updated",
                driver: CODEX_PROVIDER,
                turnItem: artifacts.turnItem,
              });
              yield* emitProviderEvent({
                type: "runtime_request.updated",
                driver: CODEX_PROVIDER,
                threadId: artifacts.node.threadId,
                runtimeRequest: artifacts.request,
              });
              context.finalAnswerItemIds.delete(payload.item.id);
              return;
            }

            if (payload.item.delivery === "async") context.asyncMessageIds.add(payload.item.id);
            // An empty completion replaces nothing, so it must not supersede a reply that showed text.
            else if (payload.item.text.trim().length > 0)
              context.latestAgentMessageId = payload.item.id;
            const finalAnswer = payload.item.phase == null || payload.item.phase === "final_answer";
            // Turn cleanup also flushes text, so only item/completed confirms an answer.
            if (
              payload.item.phase != null ||
              context.assistantMessagePhases.get(payload.item.id) === "pending_final_answer"
            ) {
              context.assistantMessagePhases.set(
                payload.item.id,
                payload.item.phase == null || payload.item.phase === "final_answer"
                  ? "final_answer"
                  : payload.item.phase,
              );
            }
            if (finalAnswer) context.finalAnswerItemIds.add(payload.item.id);
            const subagent = context.subagent;
            const reportResult =
              subagent !== null &&
              finalAnswer &&
              !isDuplicateFinalAnswer(context, payload.item.id, payload.item.text);
            const text = yield* agentMessageDeltas.complete({
              turnId: payload.turnId,
              itemId: payload.item.id,
              finalText: payload.item.text,
            });
            context.finalAnswerItemIds.delete(payload.item.id);
            if (reportResult) {
              yield* emitSubagentTaskUpdate({
                subagent,
                status: subagent.task.status,
                result: text,
              });
            }
          }).pipe(Effect.orDie, turnTerminalizationPermit.withPermits(1)),
        );

        yield* client.handleServerRequest("item/commandExecution/requestApproval", (payload) =>
          Effect.gen(function* () {
            const context = yield* awaitActiveTurn(payload.turnId);
            if (context === undefined) {
              return yield* toProtocolError(
                `No active Codex turn context for approval turn ${payload.turnId}.`,
                payload,
              );
            }
            const policy = context.input.runtimePolicy;
            // Granular defaults keep MCP consent reachable and still let Codex's command check ask.
            if (
              policy.runtimeMode === "full-access" &&
              policy.approvalPolicy === undefined &&
              policy.sandboxPolicy === undefined &&
              (payload.kind ?? "command") === "command" &&
              payload.networkApprovalContext == null &&
              payload.proposedExecpolicyAmendment == null &&
              (payload.proposedNetworkPolicyAmendments ?? []).length === 0
            ) {
              return {
                decision: "accept",
              } satisfies CodexSchema.CommandExecutionRequestApprovalResponse;
            }
            const allowance = sessionAllowance(payload.threadId, context);
            if (allowance.has("command")) {
              return {
                decision: "acceptForSession",
              } satisfies CodexSchema.CommandExecutionRequestApprovalResponse;
            }

            const nativeRequestId = payload.approvalId ?? payload.itemId;
            const artifacts = yield* buildApprovalRequestArtifacts({
              context,
              nativeItemId: payload.itemId,
              nativeRequestId,
              requestKind: "command",
              prompt: codexCommandApprovalPrompt(payload) ?? null,
              reason: payload.reason,
            });
            const resolved = yield* awaitApproval(artifacts, "command");
            if (resolved === "acceptForSession" || resolved === "acceptAlways") {
              allowance.add("command");
            }
            return {
              decision: resolved === "acceptAlways" ? "acceptForSession" : resolved,
            } satisfies CodexSchema.CommandExecutionRequestApprovalResponse;
          }).pipe(Effect.orDie),
        );

        yield* client.handleServerRequest("item/fileChange/requestApproval", (payload) =>
          Effect.gen(function* () {
            const context = yield* awaitActiveTurn(payload.turnId);
            if (context === undefined) {
              return yield* toProtocolError(
                `No active Codex turn context for file change approval turn ${payload.turnId}.`,
                payload,
              );
            }
            const allowance = sessionAllowance(payload.threadId, context);
            if (allowance.has("file-change")) {
              return {
                decision: "acceptForSession",
              } satisfies CodexSchema.FileChangeRequestApprovalResponse;
            }

            const artifacts = yield* buildApprovalRequestArtifacts({
              context,
              nativeItemId: payload.itemId,
              nativeRequestId: payload.itemId,
              requestKind: "file-change",
              prompt:
                codexFileChangeApprovalPrompt({
                  ...payload,
                  fileChanges: context.fileChangeKindsByItem.get(payload.itemId) ?? {},
                }) ?? null,
              reason: payload.reason,
            });
            const resolved = yield* awaitApproval(artifacts, "file-change");
            if (resolved === "acceptForSession" || resolved === "acceptAlways") {
              allowance.add("file-change");
            }
            return {
              decision: resolved === "acceptAlways" ? "acceptForSession" : resolved,
            } satisfies CodexSchema.FileChangeRequestApprovalResponse;
          }).pipe(Effect.orDie),
        );

        yield* client.handleServerRequest("item/permissions/requestApproval", (payload) =>
          Effect.gen(function* () {
            const context = yield* awaitActiveTurn(payload.turnId);
            if (context === undefined) {
              return yield* toProtocolError(
                `No active Codex turn context for permissions approval turn ${payload.turnId}.`,
                payload,
              );
            }

            const requestKind = providerRequestKindFromPermissions(payload.permissions);
            const artifacts = yield* buildApprovalRequestArtifacts({
              context,
              nativeItemId: payload.itemId,
              nativeRequestId: payload.itemId,
              requestKind,
              prompt: codexPermissionsApprovalPrompt(payload.permissions) ?? null,
              reason: payload.reason,
            });
            const resolved = yield* awaitApproval(artifacts, requestKind);
            return permissionsResponseFromDecision({
              decision: resolved,
              permissions: payload.permissions,
            });
          }).pipe(Effect.orDie),
        );

        yield* client.handleServerRequest("mcpServer/elicitation/request", (payload) =>
          Effect.gen(function* () {
            const acceptance = toMcpElicitationResponse(payload, "accept");
            if (acceptance.action !== "accept") {
              yield* Effect.logWarning("Cancelled an unsupported MCP elicitation.", {
                serverName: payload.serverName,
                mode: payload.mode,
              });
              return {
                action: "cancel",
              } satisfies CodexSchema.McpServerElicitationRequestResponse;
            }
            const context =
              payload.turnId === undefined || payload.turnId === null
                ? yield* awaitRegisteredTurn(findActiveTurnByNativeThreadId(payload.threadId))
                : yield* awaitActiveTurn(payload.turnId);
            if (context === undefined) {
              yield* Effect.logWarning(
                "Cancelled an MCP elicitation without an active Codex turn context.",
                { serverName: payload.serverName },
              );
              return {
                action: "cancel",
              } satisfies CodexSchema.McpServerElicitationRequestResponse;
            }

            // T3's own tools leave what they ask with the thread's MCP session while they wait.
            // A request is T3's when it is one of those, whatever a server calls itself.
            const { owner } = rootCodexTurn(context);
            const nativeThreadId = owner.providerThread.nativeThreadRef?.nativeId;
            const approvalSessionId =
              nativeThreadId == null ? undefined : mcpSessionByNativeThread.get(nativeThreadId);
            const ownRequest =
              CODEX_T3_MCP_SERVERS.has(payload.serverName) && approvalSessionId !== undefined
                ? yield* mcpSessions.findApprovalRequest(
                    context.input.threadId,
                    payload.message,
                    approvalSessionId,
                  )
                : undefined;
            // T3 Code asks only when a person has to answer, so its own request is never
            // answered here: a turn's runtime mode alone does not say the thread is in Full access.
            if (
              ownRequest === undefined &&
              context.input.runtimePolicy.runtimeMode === "full-access"
            ) {
              return acceptance;
            }

            const nativeRequestId =
              payload.mode === "url"
                ? payload.elicitationId
                : `mcp-elicitation:${payload.serverName}`;
            const described = describeMcpElicitation(payload);
            const tool = persistableCodexMcpTool(payload);
            const server = payload.serverName;
            const projectApproval: CodexMcpToolApproval | undefined =
              ownRequest === undefined &&
              loadedConfig.get(payload.threadId)?.hasT3Mcp === true &&
              (server === CODEX_T3_MCP_SERVER || server === CODEX_T3_DIRECT_MCP_SERVER) &&
              tool !== undefined &&
              resolveT3McpToolId(tool) === tool
                ? {
                    projectId: context.input.appThread.projectId,
                    instanceId: adapterOptions.instanceId,
                    server,
                    tool,
                  }
                : undefined;
            if (projectApproval !== undefined) {
              const key = codexMcpToolApprovalKey(projectApproval);
              const remembered = yield* serverSettings.getSettings.pipe(
                Effect.map((settings) =>
                  settings.codexMcpToolApprovals.some(
                    (approval) => codexMcpToolApprovalKey(approval) === key,
                  ),
                ),
                Effect.orElseSucceed(() => false),
              );
              if (remembered) return acceptance;
            }
            const artifacts = yield* buildApprovalRequestArtifacts({
              context,
              nativeItemId: nativeRequestId,
              nativeRequestId,
              requestKind: "mcp-elicitation",
              prompt: payload.message,
              // T3 Code asking is the app itself, so there is no other app to name.
              ...(ownRequest === undefined
                ? { appName: described.appName }
                : { pushHooks: ownRequest.pushHooks }),
              options: described.options.flatMap((option) =>
                option.decision !== "acceptAlways" || !CODEX_T3_MCP_SERVERS.has(server)
                  ? [option]
                  : projectApproval === undefined
                    ? []
                    : [{ ...option, label: "Always allow in this project", scope: "project" }],
              ),
            });
            const resolved = yield* awaitApproval(artifacts, "mcp-elicitation");
            if (resolved === "acceptAlways" && projectApproval !== undefined) {
              yield* serverSettings
                .updateSettings({ rememberCodexMcpToolApproval: projectApproval })
                .pipe(
                  Effect.catchTags({
                    ServerSettingsError: () =>
                      emitSystemNotice(
                        context,
                        `mcp-approval-save-failed:${artifacts.request.id}`,
                        "Tool approval not saved",
                        `Approved ${projectApproval.tool} for this call only. T3 Code couldn't save the project approval and will ask again next time.`,
                        "warning",
                      ),
                  }),
                );
            }
            // Built-in servers have no entry in Codex's config.toml. T3 checks its own grant
            // on every call so revoking one also takes effect in threads that are still open.
            const response =
              resolved === "acceptAlways" && CODEX_T3_MCP_SERVERS.has(server)
                ? acceptance
                : toMcpElicitationResponse(payload, resolved);
            // The person's answer in the app is what T3 Code's own request goes by, so it is
            // left with the request before Codex carries a reply back.
            if (ownRequest !== undefined) {
              yield* mcpSessions.answerApprovalRequests(
                context.input.threadId,
                payload.message,
                response.action === "accept",
                ownRequest.providerSessionId,
              );
            }
            return response;
          }).pipe(Effect.orDie),
        );

        yield* client.handleServerRequest("execCommandApproval", (payload) =>
          Effect.gen(function* () {
            const context = yield* findActiveTurnByNativeThreadId(payload.conversationId);
            if (context === undefined) {
              return yield* toProtocolError(
                `No active Codex turn context for exec approval thread ${payload.conversationId}.`,
                payload,
              );
            }
            const allowance = sessionAllowance(payload.conversationId, context);
            if (allowance.has("command")) {
              return {
                decision: "approved_for_session",
              } satisfies CodexSchema.ExecCommandApprovalResponse;
            }

            const nativeRequestId = payload.approvalId ?? payload.callId;
            const artifacts = yield* buildApprovalRequestArtifacts({
              context,
              nativeItemId: payload.callId,
              nativeRequestId,
              requestKind: "command",
              prompt:
                codexCommandApprovalPrompt({
                  command: payload.command.join(" "),
                  cwd: payload.cwd,
                }) ?? null,
              reason: payload.reason,
            });
            const resolved = yield* awaitApproval(artifacts, "command");
            if (resolved === "acceptForSession" || resolved === "acceptAlways") {
              allowance.add("command");
            }
            return {
              decision: approvalDecisionToLegacyReviewDecision(resolved),
            } satisfies CodexSchema.ExecCommandApprovalResponse;
          }).pipe(Effect.orDie),
        );

        yield* client.handleServerRequest("applyPatchApproval", (payload) =>
          Effect.gen(function* () {
            const context = yield* findActiveTurnByNativeThreadId(payload.conversationId);
            if (context === undefined) {
              return yield* toProtocolError(
                `No active Codex turn context for apply patch approval thread ${payload.conversationId}.`,
                payload,
              );
            }
            const allowance = sessionAllowance(payload.conversationId, context);
            if (allowance.has("file-change")) {
              return {
                decision: "approved_for_session",
              } satisfies CodexSchema.ApplyPatchApprovalResponse;
            }

            const artifacts = yield* buildApprovalRequestArtifacts({
              context,
              nativeItemId: payload.callId,
              nativeRequestId: payload.callId,
              requestKind: "file-change",
              prompt: codexFileChangeApprovalPrompt(payload) ?? null,
              reason: payload.reason,
            });
            const resolved = yield* awaitApproval(artifacts, "file-change");
            if (resolved === "acceptForSession" || resolved === "acceptAlways") {
              allowance.add("file-change");
            }
            return {
              decision: approvalDecisionToLegacyReviewDecision(resolved),
            } satisfies CodexSchema.ApplyPatchApprovalResponse;
          }).pipe(Effect.orDie),
        );

        yield* client.handleServerRequest("item/tool/requestUserInput", (payload) =>
          Effect.gen(function* () {
            const context = yield* awaitActiveTurn(payload.turnId);
            if (context === undefined) {
              return yield* toProtocolError(
                `No active Codex turn context for user input request turn ${payload.turnId}.`,
                payload,
              );
            }

            const artifacts = yield* buildUserInputRequestArtifacts({
              context,
              nativeItemId: payload.itemId,
              nativeRequestId: payload.itemId,
              questions: payload.questions,
            });
            const answers = yield* Deferred.make<ProviderUserInputAnswers, never>();
            yield* Ref.update(pendingRuntimeRequests, (current) => {
              const updated = new Map(current);
              updated.set(String(artifacts.request.id), {
                type: "user_input",
                answers,
              });
              return updated;
            });
            yield* emitProviderEvent({
              type: "node.updated",
              driver: CODEX_PROVIDER,
              node: artifacts.node,
            });
            yield* emitProviderEvent({
              type: "turn_item.updated",
              driver: CODEX_PROVIDER,
              turnItem: artifacts.turnItem,
            });
            yield* emitProviderEvent({
              type: "runtime_request.updated",
              driver: CODEX_PROVIDER,
              threadId: artifacts.node.threadId,
              runtimeRequest: artifacts.request,
            });

            const resolved = yield* Deferred.await(answers).pipe(
              Effect.ensuring(
                Ref.update(pendingRuntimeRequests, (current) => {
                  const updated = new Map(current);
                  updated.delete(String(artifacts.request.id));
                  return updated;
                }),
              ),
            );
            return {
              answers: toCodexUserInputAnswers(resolved, artifacts.nativeQuestionIds),
            } satisfies CodexSchema.ToolRequestUserInputResponse;
          }).pipe(Effect.orDie),
        );

        const resolveRootFailure = (input: {
          readonly context: ActiveCodexTurnContext;
          readonly failureMessage?: string;
          readonly failureErrorInfo?: CodexErrorInfo;
          readonly providerRetry?: ActiveCodexProviderRetry;
        }) => {
          const previousFailure = input.context.latestProviderFailure ?? input.providerRetry;
          const failureCode =
            input.failureErrorInfo === undefined
              ? undefined
              : codexErrorInfoCode(input.failureErrorInfo);
          const failureClass = codexTerminalFailureClass(
            input.failureErrorInfo,
            failureCode ?? null,
          );
          // Retry exhaustion without a status cannot replace the notification's evidence.
          const completionHasClass =
            failureCode != null &&
            !codexTerminalErrorNeedsEvidence(input.failureErrorInfo, failureCode);
          // Native evidence can carry richer quota or sharing details than the completion repeats.
          let failure =
            previousFailure !== undefined &&
            (input.failureMessage === undefined ||
              input.failureMessage === previousFailure.nativeMessage) &&
            (failureCode === undefined || failureCode === previousFailure.nativeCode) &&
            (!completionHasClass ||
              codexTerminalFailureClass(previousFailure.errorInfo, previousFailure.nativeCode) ===
                failureClass)
              ? previousFailure.failure
              : withCodexManagedFailure(
                  makeProviderFailure({
                    message: input.failureMessage,
                    code: failureCode,
                    class: failureClass,
                  }),
                  input.failureMessage,
                );
          const retry = input.providerRetry;
          const notification = input.context.latestProviderFailure;
          // Codex 0.164 reports an exhausted stream error as `other` with the same details.
          if (
            codexTerminalErrorNeedsEvidence(input.failureErrorInfo, failure.code) &&
            failure.class === "provider_error" &&
            (notification === undefined ||
              notification.failure.class === "transport_error" ||
              codexTerminalErrorNeedsEvidence(notification.errorInfo, notification.nativeCode)) &&
            ((retry !== undefined &&
              input.failureMessage !== undefined &&
              input.failureMessage === retry.nativeDetails &&
              codexTerminalFailureClass(retry.errorInfo, retry.nativeCode) === "transport_error") ||
              (notification?.failure.class === "transport_error" &&
                input.failureMessage === notification.nativeMessage))
          ) {
            failure = { ...failure, class: "transport_error" };
          }
          return failure;
        };

        const makeRootTerminalEvent = Effect.fn("CodexAdapter.makeRootTerminalEvent")(
          function* (input: {
            readonly context: ActiveCodexTurnContext;
            readonly status: OrchestrationV2ProviderTurn["status"];
            readonly completedAt: DateTime.Utc;
            readonly promptDropped?: true;
            readonly failureMessage?: string;
            readonly failureErrorInfo?: CodexErrorInfo;
            readonly providerRetry?: ActiveCodexProviderRetry;
          }): Effect.fn.Return<CodexRootTerminalEvent> {
            const terminalStatus = providerTurnStatusToTerminal(input.status);
            if (terminalStatus === "failed") {
              const failure = resolveRootFailure(input);
              const directLogin = spendsDirectLogin(input.context.input);
              const resetAt = failureResetAt(
                failure,
                { failedAt: input.completedAt, zone: codexZone },
                // The window can reset between the end of the turn and this event.
                directLogin
                  ? codexUsageLimitResetAt(yield* Ref.get(rateLimitSnapshot), yield* DateTime.now)
                  : null,
              );
              const failureItemId = codexFailureItemId(input.context);
              const previousFailure = input.context.latestProviderFailure ?? input.providerRetry;
              const failureCode =
                input.failureErrorInfo === undefined
                  ? undefined
                  : codexErrorInfoCode(input.failureErrorInfo);
              const completionHasClass =
                failureCode != null &&
                !codexTerminalErrorNeedsEvidence(input.failureErrorInfo, failureCode);
              const matchesNotification =
                previousFailure &&
                (failure === previousFailure.failure ||
                  (!completionHasClass &&
                    (input.failureMessage === previousFailure.nativeMessage ||
                      input.failureMessage === previousFailure.failure.message)));
              const httpStatus =
                codexErrorHttpStatus(input.failureErrorInfo) ??
                (matchesNotification ? codexErrorHttpStatus(previousFailure.errorInfo) : null);
              return {
                type: "turn.terminal",
                driver: CODEX_PROVIDER,
                providerThreadId: input.context.providerThread.id,
                providerTurnId: input.context.providerTurnId,
                runOrdinal: input.context.input.runOrdinal,
                failureItemOrdinal: yield* resolveItemOrdinal(
                  input.context,
                  codexFailureItemKey(input.context),
                ),
                ...(failureItemId === undefined ? {} : { failureItemId }),
                status: terminalStatus,
                submittedModel: input.context.input.modelSelection.model,
                ...(httpStatus === 429 ? { rateLimited: true } : {}),
                failure:
                  failure.class === "usage_limit"
                    ? {
                        ...failure,
                        resetAt,
                        ...(directLogin ? { directLogin } : {}),
                      }
                    : failure,
                ...(input.providerRetry === undefined
                  ? {}
                  : {
                      retry: input.providerRetry.retry,
                      retryStartedAt: input.providerRetry.startedAt,
                    }),
                threadDisposition: "reusable",
              };
            }
            return {
              type: "turn.terminal",
              driver: CODEX_PROVIDER,
              providerThreadId: input.context.providerThread.id,
              providerTurnId: input.context.providerTurnId,
              runOrdinal: input.context.input.runOrdinal,
              status: terminalStatus,
              failure: null,
              ...(input.promptDropped === true ? { promptDropped: true } : {}),
              ...(input.context.hookStopReason !== undefined
                ? { reason: input.context.hookStopReason }
                : {}),
              threadDisposition: "reusable",
            };
          },
        );

        const publishRootTerminal = Effect.fnUntraced(function* (
          context: ActiveCodexTurnContext,
          event: CodexRootTerminalEvent,
        ) {
          if (
            event.status !== "failed" ||
            !codexUsageLimitError(event.failure.code) ||
            !spendsDirectLogin(context.input)
          ) {
            yield* emitProviderEvent(event);
            return;
          }
          const failure = {
            ...event.failure,
            resetAt:
              event.failure.resetAt ??
              codexUsageLimitResetAt(yield* Ref.get(rateLimitSnapshot), yield* DateTime.now),
          };
          yield* emitProviderEvent({ ...event, failure });
          const item = makeProviderFailureTurnItem({
            ...(event.failureItemId === undefined ? {} : { id: event.failureItemId }),
            driver: CODEX_PROVIDER,
            threadId: context.input.threadId,
            runId: context.input.runId,
            nodeId: context.input.rootNodeId,
            providerThreadId: event.providerThreadId,
            providerTurnId: event.providerTurnId,
            itemOrdinal: event.failureItemOrdinal,
            failure,
            occurredAt: yield* DateTime.now,
          });
          yield* Ref.update(limitedTurnItems, (items) =>
            new Map(items).set(context.providerThread.id, item),
          );
        });

        const emitRootTerminal = Effect.fnUntraced(function* (
          context: ActiveCodexTurnContext,
          event: CodexRootTerminalEvent,
        ) {
          const awaitsReset =
            event.status === "failed" &&
            codexUsageLimitError(event.failure.code) &&
            event.failure.resetAt == null &&
            spendsDirectLogin(context.input) &&
            codexUsageLimitResetAt(yield* Ref.get(rateLimitSnapshot), yield* DateTime.now) === null;
          if (!awaitsReset) yield* publishRootTerminal(context, event);
          const continued = continuedRuns.get(context.providerTurnId) ?? [context];
          if (event.status !== "completed") {
            yield* Ref.update(
              terminalizedNonCompletedNativeTurns,
              (nativeTurns) =>
                new Set([...nativeTurns, ...continued.map((turn) => turn.nativeTurnId)]),
            );
          }
          for (const turn of continued) {
            continuedRuns.delete(turn.providerTurnId);
          }
          const nativeThreadId = context.providerThread.nativeThreadRef?.nativeId;
          const rootProviderThread =
            nativeThreadId == null ? undefined : rootProviderThreads.get(nativeThreadId);
          if (nativeThreadId != null && rootProviderThread !== undefined) {
            rootProviderThreads.set(nativeThreadId, { ...rootProviderThread, status: "idle" });
          }
          // Notification handlers block response routing, so the read and terminal get a fiber.
          if (awaitsReset) {
            yield* readUsageLimitReset.pipe(
              Effect.andThen(
                turnTerminalizationPermit.withPermits(1)(publishRootTerminal(context, event)),
              ),
              Effect.forkIn(scope, { startImmediately: true }),
            );
          }
        });

        /**
         * The retry attempt a root turn with a recoverable failure gets, or
         * undefined when its failure settles the run.
         */
        const overloadRetryAttempt = Effect.fnUntraced(function* (input: {
          readonly context: ActiveCodexTurnContext;
          readonly nativeTurnId: string;
          readonly status: OrchestrationV2ProviderTurn["status"];
          readonly failureMessage?: string;
          readonly failureErrorInfo?: CodexErrorInfo;
          readonly providerRetry?: ActiveCodexProviderRetry;
        }) {
          const nativeThreadId = input.context.providerThread.nativeThreadRef?.nativeId;
          if (
            nativeThreadId == null ||
            input.context.subagent !== null ||
            input.status !== "failed"
          )
            return undefined;
          const failure = resolveRootFailure(input);
          if (
            classifyCodexManagedError(failure.code)?.usageLimit === true ||
            // A direct login's limit ends the turn; limit recovery resumes it after the reset.
            (spendsDirectLogin(input.context.input) && codexUsageLimitError(failure.code))
          )
            return undefined;
          const previous = input.context.latestProviderFailure?.errorInfo;
          const notified =
            codexUsageLimitError(codexErrorInfoCode(previous)) &&
            !codexUsageLimitError(failure.code)
              ? undefined
              : previous;
          const modelCapacity =
            codexErrorInfoCode(input.failureErrorInfo ?? notified) === "serverOverloaded";
          const now = yield* DateTime.now;
          if (
            failure.code === "quota_admission_limited" &&
            failure.resetAt != null &&
            Date.parse(failure.resetAt) > DateTime.toEpochMillis(now)
          )
            return undefined;
          // A proxy's late interrupt rejection fails a turn whose prompt Codex already recorded.
          const lateInterrupt =
            input.context.promptPending === false &&
            (input.failureErrorInfo == null
              ? input.context.latestProviderFailure?.nativeCode
              : codexErrorInfoCode(input.failureErrorInfo)) === "other" &&
            Option.isSome(
              decodeLateInterrupt(
                input.failureMessage ?? input.context.latestProviderFailure?.nativeMessage,
              ),
            );
          const retryable =
            lateInterrupt ||
            codexFailureRetryable({
              errorInfo: input.failureErrorInfo ?? notified,
              notified,
              usageLimitResetAt: failureResetAt(failure, {
                failedAt: now,
                zone: codexZone,
              }),
              nowMs: DateTime.toEpochMillis(now),
            });
          if (
            !retryable ||
            (!modelCapacity &&
              input.providerRetry !== undefined &&
              providerRetryWindowExpired(input.providerRetry.startedAt, now)) ||
            (yield* Ref.get(interruptingNativeTurns)).has(input.nativeTurnId)
          ) {
            return undefined;
          }
          return (overloadRetryAttempts.get(nativeThreadId) ?? 0) + 1;
        });

        const overloadRetryDelay = Effect.fnUntraced(function* (
          failureCode: string | null,
          attempt: number,
          startedAt: DateTime.Utc,
          now: DateTime.Utc,
        ) {
          const modelCapacity = failureCode === "serverOverloaded";
          const delay = yield* codexOverloadRetryDelayMs(attempt, modelCapacity);
          return modelCapacity ? delay : clampToProviderRetryWindow(delay, startedAt, now);
        });

        /**
         * Keeps an overloaded run open as a goal hold that T3 continues after a
         * backoff. Stop settles it through the goal hold path.
         */
        const holdForOverloadRetry = Effect.fnUntraced(function* (input: {
          readonly context: ActiveCodexTurnContext;
          readonly event: Extract<CodexRootTerminalEvent, { readonly status: "failed" }>;
          readonly providerRetry?: ActiveCodexProviderRetry;
          readonly failedTurn: OrchestrationV2ProviderTurn;
          readonly attempt: number;
        }) {
          const { context, event, attempt } = input;
          const nativeThreadId = context.providerThread.nativeThreadRef?.nativeId;
          if (nativeThreadId == null) return;
          // Stop holds this flag across both its hold and active-turn lookups.
          // A capacity failure finalizing between them must settle, without
          // creating a retry neither of those lookups can claim.
          if (event.failure.code === "serverOverloaded" && goalStops.has(nativeThreadId)) {
            yield* emitProviderEvent({
              type: "provider_turn.updated",
              driver: CODEX_PROVIDER,
              threadId: context.projectionThreadId,
              providerTurn: input.failedTurn,
            });
            // The first turn's native retry row has no carried identity; it is keyed to this turn.
            if (input.providerRetry !== undefined) {
              yield* emitOverloadRetryRow(context, input.providerRetry, "interrupted");
            }
            yield* emitRootTerminal(context, { ...event, status: "interrupted", failure: null });
            return;
          }
          overloadRetryAttempts.set(nativeThreadId, attempt);
          const now = yield* DateTime.now;
          const startedAt = input.providerRetry?.startedAt ?? now;
          const state: ActiveCodexProviderRetry = {
            id: input.providerRetry === undefined ? event.failureItemId : input.providerRetry.id,
            nativeMessage: event.failure.message,
            nativeCode: event.failure.code,
            failure: { ...event.failure, retryable: true },
            retry: {
              attempt,
              maxAttempts: null,
              retryDelayMs: yield* overloadRetryDelay(event.failure.code, attempt, startedAt, now),
            },
            startedAt,
            ordinaryRetryStartedAt:
              event.failure.code === "serverOverloaded"
                ? null
                : (input.providerRetry?.ordinaryRetryStartedAt ?? now),
            itemOrdinal: input.providerRetry?.itemOrdinal ?? event.failureItemOrdinal,
            itemProviderTurnId: input.providerRetry?.itemProviderTurnId ?? context.providerTurnId,
          };
          const hold: CodexGoalHold = {
            context,
            // Only Stop settles the hold with this event.
            event: {
              type: "turn.terminal",
              driver: CODEX_PROVIDER,
              providerThreadId: event.providerThreadId,
              providerTurnId: event.providerTurnId,
              runOrdinal: event.runOrdinal,
              status: "interrupted",
              failure: null,
              threadDisposition: "reusable",
            },
            completedTurn: input.failedTurn,
            next: yield* Deferred.make<ActiveCodexTurnContext | undefined>(),
            overloadRetry: { state, failed: event },
          };
          goalHolds.set(nativeThreadId, hold);
          yield* emitOverloadRetryRow(context, state, "running");
          yield* retryOverloadedTurn(nativeThreadId, hold, state.retry.retryDelayMs ?? 0).pipe(
            Effect.forkIn(scope),
          );
        });

        /**
         * Starts the empty-input turn that continues a held overloaded run. The
         * turn/started handler joins it to the run through the hold.
         */
        const retryOverloadedTurn = Effect.fn("CodexAdapter.retryOverloadedTurn")(function* (
          nativeThreadId: string,
          hold: CodexGoalHold,
          delayMs: number,
        ): Effect.fn.Return<
          void,
          ProviderAdapter.ProviderAdapterProtocolError | Schema.SchemaError
        > {
          yield* Effect.sleep(delayMs);
          yield* awaitCodexResume;
          const stillHeld = () =>
            goalHolds.get(nativeThreadId) === hold && !goalStops.has(nativeThreadId);
          if (!(yield* turnTerminalizationPermit.withPermits(1)(Effect.sync(stillHeld)))) return;
          const { appliedServiceTier, appliedModelSelection } = hold.context;
          const input =
            appliedModelSelection === undefined
              ? hold.context.input
              : { ...hold.context.input, modelSelection: appliedModelSelection };
          const quota = yield* input.recheckCodexUsage?.(input.modelSelection) ?? Effect.undefined;
          if (!stillHeld()) return;
          if (quota?.kind === "hold") {
            const now = DateTime.toEpochMillis(yield* DateTime.now);
            yield* retryOverloadedTurn(
              nativeThreadId,
              hold,
              quota.reason === "paused" ? 0 : Math.max(0, Date.parse(quota.nextCheckAt) - now),
            ).pipe(Effect.forkIn(scope));
            return;
          }
          if (quota?.kind === "limit") {
            yield* turnTerminalizationPermit.withPermits(1)(
              Effect.gen(function* () {
                if (!stillHeld() || hold.overloadRetry === undefined) return;
                goalHolds.delete(nativeThreadId);
                yield* emitProviderEvent({
                  type: "provider_turn.updated",
                  driver: CODEX_PROVIDER,
                  threadId: hold.context.projectionThreadId,
                  providerTurn: hold.completedTurn,
                });
                yield* emitOverloadRetryRow(hold.context, hold.overloadRetry.state, "failed");
                yield* emitRootTerminal(hold.context, {
                  ...hold.overloadRetry.failed,
                  failure: makeProviderFailure({
                    class: "usage_limit",
                    message: "Usage limit reached.",
                    ...(quota.resetAt === null ? {} : { resetAt: quota.resetAt }),
                  }),
                });
                yield* Deferred.succeed(hold.next, undefined);
              }),
            );
            return;
          }
          const retryInput =
            quota === undefined
              ? input
              : {
                  ...input,
                  runtimePolicy: {
                    ...input.runtimePolicy,
                    planUsageOnly: quota.planUsageOnly,
                    allowCodexCredits: quota.allowCodexCredits ?? false,
                    codexAdmission: quota.codexAdmission,
                  },
                };
          // A retried turn was already accepted once; its refusals take the terminal path.
          const { parkCodexSubmission: _park, ...unparkedRetryInput } = retryInput;
          const turnInput =
            appliedServiceTier === undefined
              ? unparkedRetryInput
              : {
                  ...unparkedRetryInput,
                  modelSelection: {
                    ...unparkedRetryInput.modelSelection,
                    options: [
                      ...(unparkedRetryInput.modelSelection.options ?? []).filter(
                        (option) => option.id !== "serviceTier" && option.id !== "fastMode",
                      ),
                      { id: "serviceTier", value: appliedServiceTier },
                    ],
                  },
                };
          // Interrupt drops unread steers in Codex. Preserve their order and wait for
          // the replacement's userMessage receipt before confirming any of them.
          const submit = submitNativeTurn(
            turnInput,
            "turn/start",
            Effect.gen(function* () {
              const unread = Array.from(
                hold.context.pendingSteers?.values() ?? [],
                ({ message }) => message,
              );
              const parts = yield* Effect.forEach(unread, (message) =>
                toCodexInput(message, turnInput.modelSelection.model),
              );
              const params = yield* nativeTurnStartParams(turnInput, parts.flat());
              if (yield* codexPaused) return yield* pausedSubmission;
              const acceptance = nativeTurnAcceptances.get(nativeThreadId);
              if (acceptance !== undefined) acceptance.requestSent = true;
              const first = unread[0];
              const attached = buildCodexAttachedTextContext(
                unread.flatMap((message) => message.attachedTexts ?? []),
              );
              const { turn } = yield* client.request("turn/start", {
                ...params,
                ...(first ? { clientUserMessageId: first.messageId } : {}),
                ...(Object.keys(attached).length
                  ? { additionalContext: { ...params.additionalContext, ...attached } }
                  : {}),
              });
              return {
                id: turn.id,
                startedAt: codexTimestamp(turn.startedAt),
                queued: turn.startedAt === null,
              };
            }),
            { hold },
          );
          // The native request outlives its caller. Keep this wait in the cancellable
          // retry so Stop or timeout cannot leave a request waiting to send a steer.
          const orphan = orphanTurns.get(nativeThreadId);
          const retry =
            orphan?.retryContext === hold.context
              ? Deferred.await(orphan.ended).pipe(Effect.andThen(submit))
              : submit;
          yield* retry.pipe(
            // A running goal owns its retry separately from a public start.
            // Timing out abandons this start, so a late turn is stopped.
            Effect.timeout("2 minutes"),
            Effect.raceFirst(
              Deferred.await(hold.next).pipe(
                Effect.flatMap((next) => (next === undefined ? Effect.void : Effect.never)),
              ),
            ),
            Effect.catch((cause) =>
              turnTerminalizationPermit.withPermits(1)(
                Effect.gen(function* () {
                  if (cause === pausedSubmission && stillHeld()) {
                    yield* retryOverloadedTurn(nativeThreadId, hold, 0).pipe(Effect.forkIn(scope));
                    return;
                  }
                  yield* Effect.logWarning("orchestration-v2.codex-overload-retry-failed", {
                    cause,
                  });
                  if (!stillHeld() || hold.overloadRetry === undefined) return;
                  // Codex rejected the start before creating a turn, so the run keeps waiting.
                  const { state } = hold.overloadRetry;
                  const now = yield* DateTime.now;
                  if (
                    isCodexAppServerRequestError(cause) &&
                    cause.code === -32001 &&
                    (state.failure.code === "serverOverloaded" ||
                      !providerRetryWindowExpired(state.startedAt, now))
                  ) {
                    const attempt = (overloadRetryAttempts.get(nativeThreadId) ?? 0) + 1;
                    overloadRetryAttempts.set(nativeThreadId, attempt);
                    const retryDelayMs = yield* overloadRetryDelay(
                      state.failure.code,
                      attempt,
                      state.startedAt,
                      now,
                    );
                    hold.overloadRetry.state = {
                      ...state,
                      retry: { ...state.retry, attempt, retryDelayMs },
                    };
                    yield* emitOverloadRetryRow(hold.context, hold.overloadRetry.state, "running");
                    yield* retryOverloadedTurn(nativeThreadId, hold, retryDelayMs).pipe(
                      Effect.forkIn(scope),
                    );
                    return;
                  }
                  goalHolds.delete(nativeThreadId);
                  yield* emitProviderEvent({
                    type: "provider_turn.updated",
                    driver: CODEX_PROVIDER,
                    threadId: hold.context.projectionThreadId,
                    providerTurn: hold.completedTurn,
                  });
                  yield* emitOverloadRetryRow(hold.context, hold.overloadRetry.state, "failed");
                  yield* emitRootTerminal(hold.context, hold.overloadRetry.failed);
                  yield* Deferred.succeed(hold.next, undefined);
                }),
              ),
            ),
          );
        });

        const emitOrDeferRootTerminal = Effect.fn("CodexAdapter.emitOrDeferRootTerminal")(
          function* (input: {
            readonly context: ActiveCodexTurnContext;
            readonly nativeTurnId: string;
            readonly status: OrchestrationV2ProviderTurn["status"];
            readonly completedAt: DateTime.Utc;
            readonly promptDropped?: true;
            readonly failureMessage?: string;
            readonly failureErrorInfo?: CodexErrorInfo;
            readonly providerRetry?: ActiveCodexProviderRetry;
            readonly goalHoldTurn?: OrchestrationV2ProviderTurn;
            readonly overloadRetry?: {
              readonly attempt: number;
              readonly failedTurn: OrchestrationV2ProviderTurn;
            };
          }) {
            const event = yield* makeRootTerminalEvent(input);
            const hasActiveDescendants = Array.from((yield* Ref.get(activeTurns)).values()).some(
              (candidate) => isContinuedRunDescendant(candidate, input.context),
            );
            const overloadRetry = input.overloadRetry;
            if (overloadRetry !== undefined && event.status === "failed") {
              if (!hasActiveDescendants) {
                return yield* holdForOverloadRetry({ ...input, ...overloadRetry, event });
              }
              // The root has settled. Start one fresh stall window for the child,
              // without masking a child that never produces another event.
              if (input.providerRetry?.ordinaryRetryStartedAt === null)
                yield* emitOverloadRetryRow(input.context, input.providerRetry, "running");
              // Retrying now would orphan the turn's running subagents, so the
              // retry waits for them (see flushReadyRootTerminals).
              const nativeThreadId = input.context.providerThread.nativeThreadRef?.nativeId;
              const deferred: DeferredCodexRootTerminal = {
                context: input.context,
                event,
                overloadRetry: {
                  ...overloadRetry,
                  ...(input.providerRetry === undefined
                    ? {}
                    : { providerRetry: input.providerRetry }),
                  stopped:
                    event.failure.code === "serverOverloaded" &&
                    nativeThreadId != null &&
                    goalStops.has(nativeThreadId),
                },
              };
              yield* Ref.update(deferredRootTerminals, (current) =>
                new Map(current).set(input.nativeTurnId, deferred),
              );
              return;
            }
            // A retried run's failure ends the row an earlier turn started.
            const carriedRetry = input.providerRetry;
            if (event.status === "failed" && carriedRetry?.itemProviderTurnId !== undefined) {
              yield* emitOverloadRetryRow(input.context, carriedRetry, "failed");
            }
            // Native subagents run on their own threads, so a failed root leaves
            // them working. Holding the root until they finish would keep the
            // run open with no turn to steer. Stop interrupts the whole lineage,
            // so an interrupted root still waits for its descendants to settle.
            if (event.status === "failed" && hasActiveDescendants) {
              yield* emitRootTerminal(input.context, { ...event, childTurnsContinue: true });
              return;
            }
            if (event.status !== "completed" && hasActiveDescendants) {
              yield* Ref.update(deferredRootTerminals, (current) => {
                const updated = new Map(current);
                updated.set(input.nativeTurnId, { context: input.context, event });
                return updated;
              });
              return;
            }
            const nativeThreadId = input.context.providerThread.nativeThreadRef?.nativeId;
            if (
              input.goalHoldTurn !== undefined &&
              event.status === "completed" &&
              nativeThreadId != null
            ) {
              const hasPendingWake = (yield* mcpSessions.read(
                input.context.input.threadId,
                adapterOptions.instanceId,
              ))?.hasPendingWake;
              // Decided under the permit before the hold exists, so no continuation can adopt it first.
              const waitsForWake = hasPendingWake === undefined ? false : yield* hasPendingWake;
              goalHolds.set(nativeThreadId, {
                context: input.context,
                event,
                completedTurn: input.goalHoldTurn,
                next: yield* Deferred.make<ActiveCodexTurnContext | undefined>(),
              });
              // A continuation turn would only report that the awaited work is still running.
              const claimed = waitsForWake ? claimGoalHold(nativeThreadId, event) : undefined;
              if (claimed !== undefined) {
                yield* pauseClaimedGoal(nativeThreadId, claimed, true).pipe(Effect.forkIn(scope));
                return;
              }
              yield* Effect.sleep(CODEX_GOAL_CONTINUATION_GRACE).pipe(
                Effect.andThen(
                  Effect.suspend(() => {
                    const hold = claimGoalHold(nativeThreadId, event);
                    return hold === undefined
                      ? Effect.void
                      : pauseClaimedGoal(nativeThreadId, hold, false);
                  }),
                ),
                Effect.andThen(
                  turnTerminalizationPermit.withPermits(1)(releaseGoalHold(nativeThreadId, event)),
                ),
                // The grace window starts when the turn completes, not when the fiber is scheduled.
                Effect.forkIn(scope, { startImmediately: true }),
              );
              return;
            }
            yield* emitRootTerminal(input.context, event);
          },
        );

        // A goal must not read as active once its run ends. Claiming the hold first
        // makes a turn Codex starts during the pause an orphan, which is stopped.
        const claimGoalHold = (nativeThreadId: string, expected: CodexRootTerminalEvent) => {
          const hold = goalHolds.get(nativeThreadId);
          if (
            hold?.event !== expected ||
            goalStops.has(nativeThreadId) ||
            goalsByNativeThread.get(nativeThreadId)?.status !== "active"
          ) {
            return undefined;
          }
          goalHolds.delete(nativeThreadId);
          // Keeps a turn Codex starts before settlement an orphan once the goal reads paused.
          goalStops.set(nativeThreadId, (goalStops.get(nativeThreadId) ?? 0) + 1);
          return hold;
        };

        const pauseClaimedGoal = Effect.fnUntraced(function* (
          nativeThreadId: string,
          hold: CodexGoalHold,
          waitsForWake: boolean,
        ) {
          if (!waitsForWake) {
            yield* Effect.logWarning("orchestration-v2.codex-goal-continuation-expired", {
              nativeThreadId,
            });
          }
          yield* client
            .request("thread/goal/set", { threadId: nativeThreadId, status: "paused" })
            .pipe(
              // The hold is already claimed, so an unanswered pause must not keep the run open.
              Effect.timeout("10 seconds"),
              Effect.flatMap(({ goal }) => {
                goalsByNativeThread.set(nativeThreadId, providerGoalFromCodex(goal));
                if (waitsForWake && goal.status === "paused")
                  goalsPausedForWake.add(nativeThreadId);
                return emitGoalUpdate(nativeThreadId);
              }),
              Effect.catch((cause) =>
                Effect.logWarning("orchestration-v2.codex-goal-pause-failed", { cause }),
              ),
              Effect.ensuring(
                turnTerminalizationPermit.withPermits(1)(settleGoalHold(hold, "completed")),
              ),
              Effect.ensuring(
                Effect.sync(() => {
                  const stops = (goalStops.get(nativeThreadId) ?? 1) - 1;
                  if (stops > 0) goalStops.set(nativeThreadId, stops);
                  else goalStops.delete(nativeThreadId);
                }),
              ),
            );
        });

        /** Hold the terminalization permit and remove the goalHolds entry before calling. */
        const settleGoalHold = Effect.fnUntraced(function* (
          hold: CodexGoalHold,
          status: "completed" | "interrupted",
        ) {
          yield* emitProviderEvent({
            type: "provider_turn.updated",
            driver: CODEX_PROVIDER,
            threadId: hold.context.projectionThreadId,
            providerTurn: hold.completedTurn,
          });
          if (hold.overloadRetry !== undefined) {
            yield* emitOverloadRetryRow(hold.context, hold.overloadRetry.state, "interrupted");
          }
          yield* emitRootTerminal(hold.context, { ...hold.event, status });
          yield* Deferred.succeed(hold.next, undefined);
          const nativeThreadId = hold.context.providerThread.nativeThreadRef?.nativeId;
          if (status === "completed" && nativeThreadId != null) {
            yield* samplePromptSuggestion(
              hold.context,
              nativeThreadId,
              hold.context.nativeTurnId,
            ).pipe(Effect.forkIn(scope));
          }
        });

        const releaseGoalHold = Effect.fnUntraced(function* (
          nativeThreadId: string,
          expected?: CodexRootTerminalEvent,
        ) {
          const hold = goalHolds.get(nativeThreadId);
          // An overload retry hold settles only through its retry or Stop.
          if (
            hold === undefined ||
            hold.overloadRetry !== undefined ||
            goalStops.has(nativeThreadId)
          )
            return;
          if (expected !== undefined && hold.event !== expected) return;
          goalHolds.delete(nativeThreadId);
          yield* settleGoalHold(hold, "completed");
        });

        const flushReadyRootTerminals = Effect.fn("CodexAdapter.flushReadyRootTerminals")(
          function* () {
            const activeTurnContexts = Array.from((yield* Ref.get(activeTurns)).values());
            const readyEvents = yield* Ref.modify(deferredRootTerminals, (current) => {
              const updated = new Map(current);
              const ready: Array<DeferredCodexRootTerminal> = [];
              for (const [nativeTurnId, deferred] of current) {
                if (
                  !activeTurnContexts.some((candidate) =>
                    isContinuedRunDescendant(candidate, deferred.context),
                  )
                ) {
                  updated.delete(nativeTurnId);
                  ready.push(deferred);
                }
              }
              return [ready, updated] as const;
            });
            for (const ready of readyEvents) {
              const { overloadRetry, event } = ready;
              if (overloadRetry !== undefined && event.status === "failed") {
                if (!overloadRetry.stopped) {
                  yield* holdForOverloadRetry({
                    ...overloadRetry,
                    context: ready.context,
                    event,
                  });
                  continue;
                }
                yield* emitProviderEvent({
                  type: "provider_turn.updated",
                  driver: CODEX_PROVIDER,
                  threadId: ready.context.projectionThreadId,
                  providerTurn: overloadRetry.failedTurn,
                });
                if (overloadRetry.providerRetry?.ordinaryRetryStartedAt === null) {
                  yield* emitOverloadRetryRow(
                    ready.context,
                    overloadRetry.providerRetry,
                    "interrupted",
                  );
                  yield* emitRootTerminal(ready.context, {
                    ...event,
                    status: "interrupted",
                    failure: null,
                  });
                  continue;
                }
                if (overloadRetry.providerRetry !== undefined) {
                  yield* emitOverloadRetryRow(ready.context, overloadRetry.providerRetry, "failed");
                }
              }
              yield* emitRootTerminal(ready.context, event);
            }
          },
        );

        const projectGeneratedImages = Effect.fn("CodexAdapter.projectGeneratedImages")(function* (
          context: ActiveCodexTurnContext,
          nativeTurnId: string,
        ) {
          const state = imageTurns.get(nativeTurnId);
          const firstImageItemId = state?.saved.keys().next().value;
          if (state === undefined || firstImageItemId === undefined) return;
          const finalAnswer = state.answer;
          const text = appendGeneratedImageEmbeds(finalAnswer?.text ?? "", state.saved.values());
          if (text === (finalAnswer?.text ?? "")) {
            state.saved.clear();
            return;
          }
          const message = {
            id: finalAnswer?.id ?? `generated-image-message:${firstImageItemId}`,
            text,
            interrupted: finalAnswer?.interrupted === true,
          };
          state.answer = message;
          const artifacts = yield* buildAgentMessageArtifacts(context, message, true);
          yield* emitProviderEvent({
            type: "node.updated",
            driver: CODEX_PROVIDER,
            node: artifacts.node,
          });
          yield* emitProviderEvent({
            type: "message.updated",
            driver: CODEX_PROVIDER,
            message: artifacts.message,
          });
          yield* emitProviderEvent({
            type: "turn_item.updated",
            driver: CODEX_PROVIDER,
            turnItem: artifacts.turnItem,
          });
          state.saved.clear();
        });

        const interruptStalledRetry = Effect.fn("CodexAdapter.interruptStalledRetry")(function* (
          nativeThreadId: string,
          nativeTurnId: string,
        ) {
          yield* client
            .request("turn/interrupt", { threadId: nativeThreadId, turnId: nativeTurnId })
            .pipe(
              Effect.timeout("10 seconds"),
              Effect.catch((cause) =>
                Effect.logWarning("orchestration-v2.codex-stalled-retry-interrupt-failed", {
                  nativeThreadId,
                  nativeTurnId,
                  cause,
                }),
              ),
            );
        });

        const finalizeCodexTurn = (requested: {
          readonly context: ActiveCodexTurnContext;
          readonly nativeTurnId: string;
          readonly status: OrchestrationV2ProviderTurn["status"];
          readonly completedAt: DateTime.Utc;
          readonly promptDropped?: true;
          readonly failureMessage?: string;
          readonly failureErrorInfo?: CodexErrorInfo;
          readonly continueRun?: boolean;
          readonly reportedAgentItemIds?: ReadonlySet<string>;
          readonly stalledRetry?: {
            readonly state: ActiveCodexProviderRetry;
            readonly failure: NonNullable<ActiveCodexTurnContext["latestProviderFailure"]>;
          };
          /** Fork: fails the run for a compaction loop and stops its native turn after. */
          readonly compactionLoopFailure?: NonNullable<
            ActiveCodexTurnContext["latestProviderFailure"]
          >;
        }) =>
          turnTerminalizationPermit.withPermits(1)(
            Effect.gen(function* () {
              const current = (yield* Ref.get(activeTurns)).get(requested.nativeTurnId);
              if (current !== requested.context) {
                return;
              }
              const interrupting = (yield* Ref.get(interruptingNativeTurns)).has(
                requested.nativeTurnId,
              );
              const loopStop = requested.context.compactionLoopStop;
              if (
                requested.compactionLoopFailure !== undefined &&
                (sideEffectItemsByTurn.get(requested.nativeTurnId)?.size ?? 0) > 0
              ) {
                // A tool started before the permit; its completion stops the turn instead.
                if (loopStop !== undefined) loopStop.sent = false;
                return;
              }
              // Fork: a detected loop outranks the turn's own ending; only a person's Stop wins.
              const loopOutranksEnding =
                loopStop !== undefined &&
                requested.compactionLoopFailure === undefined &&
                requested.stalledRetry === undefined &&
                !interrupting;
              const { failureErrorInfo: _nativeErrorInfo, ...withoutNativeError } = requested;
              const input = loopOutranksEnding
                ? {
                    ...withoutNativeError,
                    status: "failed" as const,
                    failureMessage: loopStop.message,
                  }
                : requested;
              if (loopOutranksEnding) {
                input.context.latestProviderFailure = compactionLoopProviderFailure(
                  loopStop.message,
                );
              }
              const nativeThreadId = input.context.providerThread.nativeThreadRef?.nativeId;
              let interruptAfterFinalize: Effect.Effect<void> | undefined;
              if (input.stalledRetry !== undefined || input.compactionLoopFailure !== undefined) {
                // Checked under the permit so item/started cannot clear the retry mid-finalize.
                const retries = yield* Ref.get(providerRetries);
                if (
                  (input.stalledRetry !== undefined &&
                    retries.get(input.context.providerTurnId) !== input.stalledRetry.state) ||
                  (yield* Ref.get(interruptingNativeTurns)).has(input.nativeTurnId)
                )
                  return;
                if (nativeThreadId != null) {
                  const interrupt = interruptStalledRetry(nativeThreadId, input.nativeTurnId);
                  // The next prompt must wait for turn/completed, even when we can interrupt now.
                  const queued =
                    input.context.nativeStartReady !== undefined &&
                    !(yield* Deferred.isDone(input.context.nativeStartReady));
                  orphanTurns.set(nativeThreadId, {
                    nativeTurnId: input.nativeTurnId,
                    ...(input.stalledRetry && input.context.pendingSteers?.size
                      ? { retryContext: input.context }
                      : {}),
                    ended: yield* Deferred.make<void>(),
                    ...(queued ? { onStart: interrupt } : {}),
                  });
                  if (!queued) interruptAfterFinalize = interrupt;
                }
                if (input.compactionLoopFailure !== undefined) {
                  input.context.latestProviderFailure = input.compactionLoopFailure;
                } else if (input.stalledRetry !== undefined) {
                  input.context.latestProviderFailure ??= input.stalledRetry.failure;
                }
              }
              input.context.fileChangeKindsByItem.clear();
              const providerRetry = yield* Ref.modify(providerRetries, (current) => {
                const retry = current.get(input.context.providerTurnId);
                if (retry === undefined) {
                  return [undefined, current] as const;
                }
                const updated = new Map(current);
                updated.delete(input.context.providerTurnId);
                return [retry, updated] as const;
              });
              if (
                providerRetry !== undefined &&
                (providerRetry.context !== undefined ||
                  input.status !== "failed" ||
                  input.context.subagent !== null)
              ) {
                yield* emitProviderEvent({
                  type: "turn_item.updated",
                  driver: CODEX_PROVIDER,
                  turnItem: codexRetryTurnItem(
                    input.context,
                    providerRetry,
                    input.status === "failed" &&
                      providerRetry.context !== input.context &&
                      providerRetry.context !== undefined
                      ? "interrupted"
                      : providerTurnStatusToTerminal(input.status),
                    input.completedAt,
                  ),
                });
              }
              if (
                input.status !== "completed" &&
                (input.status !== "failed" || input.context.subagent !== null)
              ) {
                yield* Ref.update(terminalizedNonCompletedNativeTurns, (current) => {
                  const updated = new Set(current);
                  for (const turn of continuedRuns.get(input.context.providerTurnId) ?? [
                    input.context,
                  ])
                    updated.add(turn.nativeTurnId);
                  return updated;
                });
              }
              // Replies still buffered at turn end never completed; one a later reply superseded
              // (as after a silent stream retry) is dropped, while the latest and async ones stay.
              const latestReply = input.context.latestAgentMessageId;
              yield* agentMessageDeltas.flushTurn(input.nativeTurnId, (id) =>
                !input.reportedAgentItemIds?.has(id) &&
                latestReply !== undefined &&
                id !== latestReply &&
                !input.context.asyncMessageIds.has(id)
                  ? "discard"
                  : "complete",
              );
              yield* reasoningDeltas.flushTurn(input.nativeTurnId);
              yield* planDeltas.flushTurn(input.nativeTurnId);
              for (const [key, part] of reasoningParts) {
                if (part.turnId === input.nativeTurnId) reasoningParts.delete(key);
              }
              // Failed compaction can end the turn without item/completed.
              for (const nativeItemId of input.context.runningCompactions.keys()) {
                yield* emitCompactionItem(
                  input.context,
                  nativeItemId,
                  providerTurnStatusToTerminal(input.status),
                  input.completedAt,
                );
              }
              yield* projectGeneratedImages(input.context, input.nativeTurnId);
              if (input.status !== "completed") {
                yield* clearImageWork(input.context);
              } else {
                const images = imageTurns.get(input.nativeTurnId);
                if (images !== undefined) {
                  yield* emitImageWorkState(input.context, images.running.size > 0);
                }
              }
              const activation =
                nativeThreadId == null ? undefined : goalActivations.get(nativeThreadId);
              const holdsForGoal =
                input.context.subagent === null &&
                input.status === "completed" &&
                nativeThreadId != null &&
                (goalsByNativeThread.get(nativeThreadId)?.status === "active" ||
                  (activation !== undefined && !activation.stopped));
              const rerouted =
                reroutedTurnModels.has(input.nativeTurnId) ||
                reroutedThreads.has(nativeThreadId ?? "");
              const reportedModel = reportedTurnModel(nativeThreadId ?? "", input.nativeTurnId);
              // Fork: Codex reports a served model only through `openai-model` reroutes, so a model
              // a CLI Proxy hub aliases is taken from the hub's alias map at completion. After a
              // reroute the model is the reroute's, or unknown; the alias map says nothing then.
              const servedBy = rerouted
                ? undefined
                : HubModelAliases.servedByOf(
                    (yield* hubModelAliases.current).get(adapterOptions.instanceId),
                    reportedModel ??
                      (input.context.subagent === null
                        ? input.context.input.modelSelection.model
                        : undefined),
                  );
              const executedModel = servedBy ?? reportedModel;
              const completedTurn: OrchestrationV2ProviderTurn = {
                id: input.context.providerTurnId,
                providerThreadId: input.context.providerThread.id,
                nodeId: input.context.providerNodeId,
                runAttemptId:
                  input.context.subagent === null ? input.context.input.attemptId : null,
                nativeTurnRef: {
                  driver: CODEX_PROVIDER,
                  nativeId: input.nativeTurnId,
                  strength: "strong",
                },
                ordinal: input.context.providerTurnOrdinal,
                status: input.status,
                startedAt: input.context.startedAt,
                completedAt: input.completedAt,
                ...(input.promptDropped === true ? { promptDropped: true } : {}),
                turnTokenUsage: completeCodexTurnTokenUsage(
                  usageStateForThread(
                    input.context.providerThread.nativeThreadRef?.nativeId ??
                      String(input.context.providerThread.id),
                  ),
                  input.nativeTurnId,
                  input.status === "completed",
                  executedModel,
                ),
                ...(executedModel === undefined ? {} : { model: executedModel }),
              };
              // Like a goal hold, a retried turn reads as running so Stop reaches it.
              const overloadAttempt = yield* overloadRetryAttempt({
                ...input,
                ...(providerRetry === undefined ? {} : { providerRetry }),
              });
              if (!holdsForGoal && overloadAttempt === undefined) {
                yield* emitProviderEvent({
                  type: "provider_turn.updated",
                  driver: CODEX_PROVIDER,
                  threadId: input.context.projectionThreadId,
                  providerTurn: completedTurn,
                });
              }
              if (input.context.subagent !== null) {
                yield* emitProviderEvent({
                  type: "node.updated",
                  driver: CODEX_PROVIDER,
                  node: {
                    id: input.context.providerNodeId,
                    threadId: input.context.projectionThreadId,
                    runId: null,
                    parentNodeId: null,
                    rootNodeId: input.context.rootNodeId,
                    kind: "root_turn",
                    status: input.status,
                    countsForRun: false,
                    providerThreadId: input.context.providerThread.id,
                    providerTurnId: input.context.providerTurnId,
                    nativeItemRef: input.context.subagent.task.nativeTaskRef,
                    runtimeRequestId: null,
                    checkpointScopeId: null,
                    startedAt: input.context.providerNodeStartedAt,
                    completedAt: input.completedAt,
                  },
                });
                yield* emitProviderEvent({
                  type: "provider_thread.updated",
                  driver: CODEX_PROVIDER,
                  providerThread: {
                    ...input.context.providerThread,
                    status: "idle",
                    updatedAt: input.completedAt,
                  },
                });
                yield* emitProviderEvent({
                  type: "node.updated",
                  driver: CODEX_PROVIDER,
                  node: {
                    id: input.context.subagent.subagentNodeId,
                    threadId: input.context.subagent.parentContext.projectionThreadId,
                    runId: input.context.subagent.parentContext.projectionRunId,
                    parentNodeId: input.context.subagent.parentContext.itemParentNodeId,
                    rootNodeId: input.context.subagent.parentContext.rootNodeId,
                    kind: "subagent",
                    status: input.status,
                    countsForRun: false,
                    providerThreadId: input.context.providerThread.id,
                    providerTurnId: input.context.subagent.parentContext.providerTurnId,
                    nativeItemRef: input.context.subagent.task.nativeTaskRef,
                    runtimeRequestId: null,
                    checkpointScopeId: null,
                    startedAt: input.context.subagent.startedAt,
                    completedAt: input.completedAt,
                  },
                });
                yield* emitSubagentTaskUpdate({
                  subagent: input.context.subagent,
                  status: input.status,
                  completedAt: input.completedAt,
                });
                // Codex does not wake a completed parent turn, leaving child results unread.
                // Only direct children wake an idle root turn; grandchildren report to their
                // own parent, and running root turns receive results natively.
                const parent = input.context.subagent.parentContext;
                const parentNativeThreadId = parent.providerThread.nativeThreadRef?.nativeId;
                if (
                  continuationRequests !== undefined &&
                  parent.subagent === null &&
                  (input.status === "completed" || input.status === "failed") &&
                  !(yield* Ref.get(interruptingNativeTurns)).has(input.nativeTurnId) &&
                  !(yield* Ref.get(terminalizedNonCompletedNativeTurns)).has(parent.nativeTurnId) &&
                  (yield* Ref.get(deferredRootTerminals)).get(parent.nativeTurnId)
                    ?.overloadRetry === undefined &&
                  (parentNativeThreadId == null || !goalHolds.has(parentNativeThreadId)) &&
                  ![...(yield* Ref.get(activeTurns)).values()].some(
                    (active) =>
                      active.subagent === null &&
                      active.providerThread.id === parent.providerThread.id,
                  )
                ) {
                  const task = input.context.subagent.task;
                  yield* continuationRequests.offer({
                    threadId: parent.projectionThreadId,
                    providerThreadId: parent.providerThread.id,
                    driver: CODEX_PROVIDER,
                    detail: codexNativeSubagentDetail(task),
                    // The detail is the whole wake; Codex buffers no output for it.
                    delivery: "message_text",
                    notification: backgroundWorkNotification([
                      {
                        kind: "subagent",
                        label: codexNativeSubagentLabel(task),
                        outcome: input.status,
                        childThreadId: input.context.subagent.childThreadId,
                      },
                    ]),
                  });
                }
              }
              if (input.status === "interrupted" || input.status === "failed") {
                yield* terminalizeRunningCommandItems(
                  input.context,
                  input.nativeTurnId,
                  input.status,
                  input.completedAt,
                );
                yield* terminalizeMcpCaptures(input.context, input.nativeTurnId);
              }
              const unfinishedToolStatus: "cancelled" | "interrupted" | "failed" =
                input.status === "interrupted" || input.status === "failed"
                  ? input.status
                  : "cancelled";
              // A completed turn does not establish whether an unfinished search succeeded.
              for (const item of input.context.runningWebSearchItems.values()) {
                const artifacts = yield* buildWebSearchArtifacts({
                  context: input.context,
                  item,
                  status: unfinishedToolStatus,
                  updatedAt: input.completedAt,
                });
                yield* emitProviderEvent({
                  type: "node.updated",
                  driver: CODEX_PROVIDER,
                  node: artifacts.node,
                });
                yield* emitProviderEvent({
                  type: "turn_item.updated",
                  driver: CODEX_PROVIDER,
                  turnItem: artifacts.turnItem,
                });
              }
              input.context.runningWebSearchItems.clear();
              for (const item of input.context.runningFileChangeItems.values()) {
                yield* emitFileChangeArtifacts(input.context, item, {
                  status: unfinishedToolStatus,
                  updatedAt: input.completedAt,
                });
              }
              input.context.runningFileChangeItems.clear();
              yield* terminalizeRunningDynamicTools(
                input.context,
                input.nativeTurnId,
                unfinishedToolStatus,
                input.completedAt,
                input.status === "interrupted" || input.status === "failed",
              );
              if (input.context.pendingCommandWakes !== undefined) {
                const wakes = input.context.pendingCommandWakes;
                delete input.context.pendingCommandWakes;
                if (input.status === "completed" && !interrupting) {
                  yield* Effect.forEach(wakes, ({ wake }) => wake, { discard: true });
                }
              }
              if (input.context.subagent === null) {
                yield* emitOrDeferRootTerminal({
                  ...input,
                  ...(providerRetry === undefined ? {} : { providerRetry }),
                  ...(holdsForGoal ? { goalHoldTurn: completedTurn } : {}),
                  ...(overloadAttempt === undefined
                    ? {}
                    : { overloadRetry: { attempt: overloadAttempt, failedTurn: completedTurn } }),
                });
              }
              const waiter = (yield* Ref.get(turnWaiters)).get(input.nativeTurnId);
              if (waiter !== undefined) {
                yield* Deferred.succeed(waiter, undefined);
              }
              const interruptInProgress = (yield* Ref.get(interruptingNativeTurns)).has(
                input.nativeTurnId,
              );
              const retainSettledContext =
                input.status === "completed" &&
                (yield* turnHasRetainedBackgroundWork(input.nativeTurnId));
              // A held goal predicts when settleGoalHold completes it.
              if (
                input.status === "completed" &&
                input.context.subagent === null &&
                overloadAttempt === undefined &&
                !holdsForGoal &&
                nativeThreadId != null
              ) {
                yield* samplePromptSuggestion(
                  input.context,
                  nativeThreadId,
                  input.nativeTurnId,
                ).pipe(Effect.forkIn(scope));
              }
              if (retainSettledContext) {
                yield* Ref.update(settledTurns, (current) => {
                  const updated = new Map(current);
                  updated.set(input.nativeTurnId, input.context);
                  return updated;
                });
                // Recheck after recording settlement; background work may have finished before a settled turn existed to release.
                yield* releaseSettledTurnIfIdle(input.nativeTurnId);
                const commands = (yield* Ref.get(runningCommandItemsByTurn)).get(
                  input.nativeTurnId,
                );
                if (nativeThreadId != null && commands !== undefined && commands.size > 0) {
                  // Fork requests off the notification reader so it can read their responses.
                  yield* settleExitedCommandItems(nativeThreadId, input.nativeTurnId).pipe(
                    Effect.forkIn(scope, { startImmediately: true }),
                  );
                }
              }
              yield* Ref.update(activeTurns, (current) => {
                const updated = new Map(current);
                updated.delete(input.nativeTurnId);
                return updated;
              });
              if (input.context.nativeStartReady !== undefined) {
                yield* Deferred.succeed(input.context.nativeStartReady, undefined);
              }
              yield* flushReadyRootTerminals();
              if (!retainSettledContext && !interruptInProgress) {
                yield* Ref.update(runningCommandItemsByTurn, (current) => {
                  if (!current.has(input.nativeTurnId)) {
                    return current;
                  }
                  const updated = new Map(current);
                  updated.delete(input.nativeTurnId);
                  return updated;
                });
                yield* syncBackgroundWait(input.context.providerThread);
                yield* Ref.update(runningDynamicToolsByTurn, (current) => {
                  if (!current.has(input.nativeTurnId)) {
                    return current;
                  }
                  const updated = new Map(current);
                  updated.delete(input.nativeTurnId);
                  return updated;
                });
              }
              if (!retainSettledContext) {
                imageTurns.delete(input.nativeTurnId);
              }
              return interruptAfterFinalize;
            }),
          );

        const watchProviderRetry = Effect.fn("CodexAdapter.watchProviderRetry")(
          function* (context: ActiveCodexTurnContext, state: ActiveCodexProviderRetry) {
            // Ordinary retries share a deadline between capacity waits.
            yield* Effect.sleep(retryRemainingMs(state, yield* DateTime.now));
            // A silent stream retry can be Codex waiting for capacity. Preserve that
            // cause so root continuations use the unbounded capacity policy.
            const capacity = state.ordinaryRetryStartedAt === null;
            const interrupt = yield* finalizeCodexTurn({
              context,
              nativeTurnId: context.nativeTurnId,
              status: "failed",
              completedAt: yield* DateTime.now,
              ...(capacity
                ? {
                    failureErrorInfo: "serverOverloaded" as const,
                    failureMessage: state.failure.message,
                  }
                : {}),
              stalledRetry: {
                state,
                failure: {
                  nativeMessage: state.nativeMessage,
                  nativeCode: state.nativeCode,
                  ...(state.errorInfo === undefined ? {} : { errorInfo: state.errorInfo }),
                  failure: {
                    ...state.failure,
                    retryable: false,
                  },
                },
              },
            });
            if (interrupt !== undefined) yield* interrupt;
          },
          Effect.forkIn(scope, { startImmediately: true }),
        );

        const compactionLoopProviderFailure = (
          message: string,
        ): NonNullable<ActiveCodexTurnContext["latestProviderFailure"]> => ({
          nativeMessage: message,
          nativeCode: CompactionLoop.CODEX_COMPACTION_LOOP_CODE,
          failure: makeProviderFailure({
            message,
            code: CompactionLoop.CODEX_COMPACTION_LOOP_CODE,
            class: "provider_error",
            retryable: false,
          }),
        });

        // Fork: stops a looping root turn only between tools (rules.md#compaction-loop). Sent once;
        // a lost interrupt is not retried, and a person's Stop already in flight wins.
        const stopCompactionLoop = Effect.fn("CodexAdapter.stopCompactionLoop")(function* (
          context: ActiveCodexTurnContext,
        ) {
          const stop = context.compactionLoopStop;
          if (
            stop === undefined ||
            stop.sent ||
            (sideEffectItemsByTurn.get(context.nativeTurnId)?.size ?? 0) > 0
          )
            return;
          stop.sent = true;
          const nativeThreadId = context.providerThread.nativeThreadRef?.nativeId;
          // An active goal would start the next turn itself; it stays paused until someone resumes it.
          if (
            nativeThreadId != null &&
            goalsByNativeThread.get(nativeThreadId)?.status === "active"
          ) {
            yield* client
              .request("thread/goal/set", { threadId: nativeThreadId, status: "paused" })
              .pipe(
                Effect.timeout("10 seconds"),
                Effect.flatMap(({ goal }) =>
                  Effect.sync(() =>
                    goalsByNativeThread.set(nativeThreadId, providerGoalFromCodex(goal)),
                  ).pipe(Effect.andThen(emitGoalUpdate(nativeThreadId))),
                ),
                Effect.catch((cause) =>
                  Effect.logWarning("orchestration-v2.codex-compaction-loop-goal-pause-failed", {
                    cause,
                  }),
                ),
              );
          }
          const interrupt = yield* finalizeCodexTurn({
            context,
            nativeTurnId: context.nativeTurnId,
            status: "failed",
            completedAt: yield* DateTime.now,
            compactionLoopFailure: compactionLoopProviderFailure(stop.message),
          });
          if (interrupt !== undefined) yield* interrupt;
        });

        yield* client.handleServerNotification("turn/completed", (payload) =>
          Effect.gen(function* () {
            sideEffectItemsByTurn.delete(payload.turn.id);
            const acceptance = nativeTurnAcceptances.get(payload.threadId);
            if (acceptance?.nativeTurnId === payload.turn.id) {
              yield* Deferred.succeed(acceptance.completed, undefined);
            }
            const compacted = yield* Ref.modify(threadsAwaitingContextRestore, (current) => {
              if (!current.has(payload.threadId)) return [false, current] as const;
              const next = new Set(current);
              next.delete(payload.threadId);
              return [true, next] as const;
            });
            if (compacted && !compactionKeepsAdditionalContext)
              // Fork requests off the notification reader so it can read their responses.
              yield* restoreAdditionalContext(payload.threadId).pipe(
                Effect.forkIn(scope, { startImmediately: true }),
              );
            const context = (yield* Ref.get(activeTurns)).get(payload.turn.id);
            if (context === undefined) {
              return;
            }
            const nativeStatus = mapCodexTurnStatus(payload.turn.status);
            const status =
              nativeStatus === "completed" &&
              (yield* Ref.get(interruptingNativeTurns)).has(payload.turn.id)
                ? "interrupted"
                : nativeStatus;
            // Codex can acknowledge turn/start before recording the user message.
            const promptDropped =
              nativeStatus === "interrupted" &&
              context.promptPending === true &&
              !payload.turn.items.some((item) => item.type === "userMessage");
            const terminal = {
              context,
              nativeTurnId: payload.turn.id,
              status,
              completedAt: codexTimestamp(payload.turn.completedAt),
              reportedAgentItemIds: new Set(
                payload.turn.items
                  .filter((item) => item.type === "agentMessage")
                  .map(({ id }) => id),
              ),
              ...(promptDropped ? { promptDropped: true as const } : {}),
              ...(payload.turn.error?.message === undefined
                ? {}
                : {
                    failureMessage: payload.turn.error.message,
                    ...(payload.turn.error.codexErrorInfo == null
                      ? {}
                      : { failureErrorInfo: payload.turn.error.codexErrorInfo }),
                  }),
            };
            // Codex reports a tool that lost its helper only to the model, and completes the turn.
            if (context.subagent === null && status !== "interrupted" && (yield* programReplaced)) {
              yield* emitSystemNotice(
                context,
                `codex-program-replaced:${payload.turn.id}`,
                "Codex was updated outside T3 Code",
                "Send another message if a tool failed. Codex was updated.",
                "warning",
              );
            }
            yield* finalizeCodexTurn(terminal);
          }).pipe(
            // The retry watchdog can register an orphan while completion waits for the permit.
            Effect.ensuring(endOrphanTurn(payload.threadId, payload.turn.id)),
          ),
        );

        /** Settles a /goal turn that never reaches Codex. State changes reply through the goal row. */
        const completeGoalCommandTurn = Effect.fnUntraced(function* (
          turnInput: ProviderAdapter.ProviderAdapterTurnInput,
          reply: string | null,
        ) {
          const now = yield* DateTime.now;
          const nativeId = `goal-command:${turnInput.attemptId}`;
          const context: ActiveCodexTurnContext = {
            input: turnInput,
            projectionAppThread: turnInput.appThread,
            projectionThreadId: turnInput.threadId,
            projectionRunId: turnInput.runId,
            nativeTurnId: nativeId,
            providerThread: turnInput.providerThread,
            providerTurnId: idAllocator.derive.providerTurn({
              driver: CODEX_PROVIDER,
              nativeTurnId: nativeId,
            }),
            providerTurnOrdinal: turnInput.providerTurnOrdinal,
            providerNodeId: turnInput.rootNodeId,
            providerNodeStartedAt: now,
            itemParentNodeId: turnInput.rootNodeId,
            rootNodeId: turnInput.rootNodeId,
            subagent: null,
            startedAt: now,
            itemPositions: new Map(),
            assistantMessagePhases: new Map(),
            fileChangeKindsByItem: new Map(),
            asyncMessageIds: new Set(),
            runningCompactions: new Map(),
            finalAnswerItemIds: new Set(),
            completedFinalAnswerTexts: new Set(),
            runningWebSearchItems: new Map(),
            runningFileChangeItems: new Map(),
          };
          const providerTurn = {
            id: context.providerTurnId,
            providerThreadId: turnInput.providerThread.id,
            nodeId: turnInput.rootNodeId,
            runAttemptId: turnInput.attemptId,
            nativeTurnRef: null,
            ordinal: turnInput.providerTurnOrdinal,
            status: "running",
            startedAt: now,
            completedAt: null,
          } satisfies OrchestrationV2ProviderTurn;
          yield* emitProviderEvent({
            type: "provider_turn.updated",
            driver: CODEX_PROVIDER,
            threadId: turnInput.threadId,
            providerTurn,
          });
          yield* rememberRootProviderThread(turnInput.providerThread);
          if (reply !== null) {
            const artifacts = yield* buildAgentMessageArtifacts(
              context,
              { id: nativeId, text: reply },
              true,
            );
            yield* emitProviderEvent({
              type: "node.updated",
              driver: CODEX_PROVIDER,
              node: artifacts.node,
            });
            yield* emitProviderEvent({
              type: "message.updated",
              driver: CODEX_PROVIDER,
              message: artifacts.message,
            });
            yield* emitProviderEvent({
              type: "turn_item.updated",
              driver: CODEX_PROVIDER,
              turnItem: artifacts.turnItem,
            });
          }
          yield* emitProviderEvent({
            type: "provider_turn.updated",
            driver: CODEX_PROVIDER,
            threadId: turnInput.threadId,
            providerTurn: { ...providerTurn, status: "completed", completedAt: now },
          });
          yield* emitRootTerminal(context, {
            type: "turn.terminal",
            driver: CODEX_PROVIDER,
            providerThreadId: turnInput.providerThread.id,
            providerTurnId: context.providerTurnId,
            runOrdinal: turnInput.runOrdinal,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
        });

        const heldGoalTurn = (
          providerThread: OrchestrationV2ProviderThread,
          providerTurnId: ProviderTurnId,
        ) => {
          const nativeThreadId = providerThread.nativeThreadRef?.nativeId;
          const hold = nativeThreadId == null ? undefined : goalHolds.get(nativeThreadId);
          return hold?.context.providerTurnId === providerTurnId && nativeThreadId != null
            ? { nativeThreadId, hold }
            : undefined;
        };

        /** Resolve Stop after pausing; Codex can settle or continue to a newer turn while pause is in flight. */
        const resolveGoalStopTarget = Effect.fnUntraced(function* (
          turnInput: ProviderAdapter.ProviderAdapterInterruptInput,
        ) {
          const goalThreadId = turnInput.providerThread.nativeThreadRef?.nativeId;
          // Exact cancellation must not pause a successor goal or retarget its latest turn.
          if (goalThreadId == null || turnInput.requestRuntimeRestart === false) {
            return { turnInput, goalTurns: [] as ReadonlyArray<ActiveCodexTurnContext> };
          }
          goalStops.set(goalThreadId, (goalStops.get(goalThreadId) ?? 0) + 1);
          return yield* Effect.gen(function* () {
            // The run can settle while the pause is in flight, which drops its record.
            const requestedTurnId = latestRunTurnId(turnInput.providerTurnId);
            const heldBefore = goalHolds.get(goalThreadId)?.context;
            const turnsBefore = [
              ...(continuedRuns.get(requestedTurnId) ?? []),
              ...Array.from((yield* Ref.get(activeTurns)).values()).filter(
                (context) => context.providerTurnId === requestedTurnId,
              ),
              ...(heldBefore?.providerTurnId === requestedTurnId ? [heldBefore] : []),
            ];
            const activation = goalActivations.get(goalThreadId);
            if (activation !== undefined) activation.stopped = true;
            if (goalsByNativeThread.get(goalThreadId)?.status === "active") {
              yield* client
                .request("thread/goal/set", { threadId: goalThreadId, status: "paused" })
                .pipe(
                  // Leave time to interrupt the turn even if Codex never confirms the pause.
                  Effect.timeout("1 second"),
                  Effect.tap(({ goal }) =>
                    Effect.sync(() =>
                      goalsByNativeThread.set(goalThreadId, providerGoalFromCodex(goal)),
                    ),
                  ),
                  Effect.catch((cause) =>
                    Effect.logWarning("orchestration-v2.codex-goal-pause-failed", { cause }),
                  ),
                );
            }
            return yield* turnTerminalizationPermit.withPermits(1)(
              Effect.gen(function* () {
                const providerTurnId = latestRunTurnId(turnInput.providerTurnId);
                const hold = goalHolds.get(goalThreadId);
                const held = hold !== undefined && hold.context.providerTurnId === providerTurnId;
                const goalTurns: ReadonlyArray<ActiveCodexTurnContext> = Array.from(
                  new Set([
                    ...turnsBefore,
                    ...(continuedRuns.get(providerTurnId) ?? []),
                    ...(held ? [hold.context] : []),
                  ]),
                );
                if (!held) return { turnInput: { ...turnInput, providerTurnId }, goalTurns };
                goalHolds.delete(goalThreadId);
                yield* settleGoalHold(hold, "interrupted");
                return {
                  turnInput: { ...turnInput, providerTurnId, requestRuntimeRestart: true },
                  goalTurns,
                };
              }),
            );
          }).pipe(
            Effect.ensuring(
              Effect.sync(() => {
                const stops = (goalStops.get(goalThreadId) ?? 1) - 1;
                if (stops > 0) goalStops.set(goalThreadId, stops);
                else goalStops.delete(goalThreadId);
              }),
            ),
          );
        });

        /** Retained work in the root turns `isRoot` picks or their native subagent turns. */
        const hasRetainedWorkUnder = Effect.fnUntraced(function* (
          isRoot: (context: ActiveCodexTurnContext) => boolean,
        ) {
          const active = yield* Ref.get(activeTurns);
          for (const context of [...active.values(), ...(yield* Ref.get(settledTurns)).values()]) {
            // A parent turn that ended is in neither list while its subagent still runs.
            let root: ActiveCodexTurnContext | undefined = context;
            while (root !== undefined && !isRoot(root)) root = root.subagent?.parentContext;
            if (root === undefined) continue;
            if (yield* turnHasRetainedBackgroundWork(context.nativeTurnId)) return true;
            if (context.subagent !== null && active.has(context.nativeTurnId)) return true;
          }
          return false;
        });

        // Fork: unloading kills a thread's background terminals and ends its active turn with any
        // pending approval or question, so a native compact limit change waits until it is idle.
        const nativeThreadBusy = Effect.fnUntraced(function* (nativeThreadId: string) {
          const owns = (context: ActiveCodexTurnContext) =>
            context.providerThread.nativeThreadRef?.nativeId === nativeThreadId;
          if ([...(yield* Ref.get(activeTurns)).values()].some(owns)) return true;
          return yield* hasRetainedWorkUnder(owns);
        });

        // Fork: unloading kills the thread's background terminals (exit -1), so a change in
        // router work marks alone waits until that work ends; funding changes still reload.
        // Stale marks are harmless today: the quota router (e6de3f4) reads Delegate only for
        // Claude requests and reads Worker nowhere. Revisit if it starts acting on Codex marks.
        const keepsLoadedHeaders = Effect.fnUntraced(function* (
          nativeThreadId: string,
          loaded: CodexRouterHeaderKey | undefined,
          next: CodexRouterHeaderKey,
        ) {
          // A closing thread is no longer loaded, so the resume after it applies the new key.
          if (
            loaded === undefined ||
            threadClosings.has(nativeThreadId) ||
            !codexKeysDifferOnlyInMarks(loaded, next)
          )
            return false;
          const busy = yield* hasRetainedWorkUnder(
            (context) => context.providerThread.nativeThreadRef?.nativeId === nativeThreadId,
          );
          if (busy) {
            yield* Effect.logInfo("orchestration-v2.codex-header-reload-deferred", {
              nativeThreadId,
              loaded,
              next,
            });
          }
          return busy;
        });

        // Codex refuses to resume a session archived elsewhere until it is unarchived, and
        // one it is still unloading after thread/unsubscribe until it emits thread/closed.
        const resumeNativeThread = Effect.fn("CodexAdapter.resumeNativeThread")(function* (
          threadId: string,
          mcpServerNames: CodexMcpServerNames,
          route: ReturnType<typeof codexThreadRoute>,
          params: Record<string, unknown> & ReturnType<typeof codexThreadRuntimeParams>,
          mcpSessionId: string | undefined,
          /** Fork: an automatic reload leaves a thread archived elsewhere alone. */
          keepArchived = false,
        ) {
          const previousFunding = loadedFunding.get(threadId);
          const requested = fundingFromConfig(params.config);
          // A loaded thread ignores resume overrides, so a kept thread keeps its old headers.
          const keep = yield* keepsLoadedHeaders(threadId, previousFunding, requested);
          const funding = keep && previousFunding !== undefined ? previousFunding : requested;
          // Fork: a compact limit change reloads only at an idle turn start (nativeTurnStartParams),
          // which needs no thread/closed; Codex 0.177 can send that a minute after unloading.
          const previousLimit = loadedNativeCompactLimit.get(threadId);
          const unloads = previousFunding !== undefined && previousFunding !== funding;
          if (unloads) {
            yield* Effect.logInfo("orchestration-v2.codex-header-reload", {
              nativeThreadId: threadId,
              loaded: previousFunding,
              next: funding,
            });
            // A loaded Codex thread ignores resume overrides. Wait for its runtime to
            // close before proceeding so neither direction of the toggle uses old headers.
            const closing = yield* unsubscribeNativeThread(threadId, true);
            yield* Deferred.await(closing).pipe(
              Effect.timeoutOrElse({
                duration: "10 seconds",
                orElse: () =>
                  Effect.fail(new Cause.TimeoutError("Codex has not unloaded this thread yet.")),
              }),
            );
          }
          const resumeRequest = Effect.gen(function* () {
            if (yield* codexPaused) {
              const { goal } = yield* client.request("thread/goal/get", { threadId }).pipe(
                Effect.catchIf(
                  (cause) =>
                    isCodexAppServerRequestError(cause) &&
                    (cause.code === -32601 || cause.errorMessage === "goals feature is disabled"),
                  () => Effect.succeed({ goal: null }),
                ),
              );
              if (goal?.status === "active") {
                const paused = yield* client.request("thread/goal/set", {
                  threadId,
                  status: "paused",
                });
                goalsByNativeThread.set(threadId, providerGoalFromCodex(paused.goal));
                if (paused.goal.status === "active") {
                  return yield* toProtocolError(
                    "The Codex goal is still active while Codex is paused.",
                  );
                }
                if (paused.goal.status === "paused") goalsPausedForWake.add(threadId);
              }
            }
            return yield* client.raw.request("thread/resume", {
              threadId,
              ...route.providerOverride,
              ...params,
            });
          });
          const resume = Effect.acquireUseRelease(
            Effect.sync(() => nativeResumesInFlight++),
            () => resumeRequest,
            () =>
              Effect.suspend(() => {
                nativeResumesInFlight--;
                if (nativeResumesInFlight > 0 || deferredThreadNames.size === 0) return Effect.void;
                // Read each name when it is sent: a newer rename may have replaced or sent it.
                return Effect.forEach(
                  [...deferredThreadNames.keys()],
                  (id) => {
                    const name = deferredThreadNames.get(id);
                    return name === undefined ? Effect.void : applyThreadName(id, name);
                  },
                  { discard: true },
                ).pipe(Effect.forkIn(scope), Effect.asVoid);
              }),
          );
          return yield* resume.pipe(
            Effect.catchTags({
              CodexAppServerRequestError: (cause) => {
                if (
                  !keepArchived &&
                  /\bsession \S+ is archived\b|\bcodex unarchive\b/i.test(cause.errorMessage)
                ) {
                  return client.raw.request("thread/unarchive", { threadId }).pipe(
                    // The retried resume can still fail, and the thread is unarchived either way.
                    Effect.tap(() => Effect.sync(() => archivedThreads.delete(threadId))),
                    Effect.andThen(resume),
                  );
                }
                if (/\bthread \S+ is closing\b/i.test(cause.errorMessage)) {
                  const closing = threadClosings.get(threadId);
                  return (
                    closing === undefined
                      ? Effect.void
                      : Deferred.await(closing).pipe(Effect.timeoutOption("10 seconds"))
                  ).pipe(Effect.andThen(resume));
                }
                return Effect.fail(cause);
              },
            }),
            Effect.tap(() =>
              Effect.sync(() => {
                archivedThreads.delete(threadId);
                recordLoad(
                  threadId,
                  mcpServerNames,
                  codexConfigEnablesAsyncCompaction(params.config),
                  params.config["features.multi_agent"] === false,
                  Object.hasOwn(params.config, `mcp_servers.${CODEX_T3_MCP_SERVER}`),
                  route,
                );
                loadedFunding.set(threadId, funding);
                // A thread still loaded ignored the resume's value and keeps the one it had.
                loadedNativeCompactLimit.set(
                  threadId,
                  previousLimit !== undefined && !unloads
                    ? previousLimit
                    : nativeCompactLimitFromConfig(params.config),
                );
                if (!mcpSessionByNativeThread.has(threadId)) {
                  mcpSessionByNativeThread.set(threadId, mcpSessionId);
                }
              }),
            ),
            // A resume applies new settings without sending thread/settings/updated.
            Effect.tap((response) =>
              decodeCodexChildModel(response).pipe(
                Effect.flatMap((resumed) =>
                  resumed.thread.id === threadId
                    ? Effect.sync(() => reroutedThreads.delete(threadId)).pipe(
                        Effect.andThen(
                          updateSubagentSelection(
                            threadId,
                            resumed.model,
                            resumed.reasoningEffort,
                            resumed.serviceTier,
                          ),
                        ),
                      )
                    : Effect.void,
                ),
                Effect.ignore,
              ),
            ),
          );
        });

        // Fork: a compaction-loop reload must know the unsubscribe really unloaded the thread.
        const unsubscribeStatuses = new WeakMap<Deferred.Deferred<void>, string>();
        /** Completes once the native thread is unloaded; Codex refuses a resume until then. */
        const unsubscribeNativeThread = Effect.fn("CodexAdapter.unsubscribeNativeThread")(
          function* (nativeThreadId: string, confirmClosed = false) {
            // A resume may already wait on the pending entry; replacing it would strand that wait.
            const pending = threadClosings.get(nativeThreadId);
            const closing = pending ?? Deferred.makeUnsafe<void>();
            if (pending !== undefined) reloadClosings.delete(pending);
            threadClosings.set(nativeThreadId, closing);
            const { status } = yield* client.request("thread/unsubscribe", {
              threadId: nativeThreadId,
            });
            unsubscribeStatuses.set(closing, status);
            // Codex 0.177 unloads an unsubscribed thread at once (thread/closed can come a minute
            // later), and the next resume loads it with that resume's config.
            if (status === "unsubscribed") loadedNativeCompactLimit.delete(nativeThreadId);
            if (
              status === "notLoaded" ||
              (status === "notSubscribed" && pending === undefined && !confirmClosed)
            ) {
              if (threadClosings.get(nativeThreadId) === closing) {
                threadClosings.delete(nativeThreadId);
              }
              mcpSessionByNativeThread.delete(nativeThreadId);
              loadedConfig.delete(nativeThreadId);
              if (status === "notLoaded") {
                loadedFunding.delete(nativeThreadId);
                loadedNativeCompactLimit.delete(nativeThreadId);
              }
              yield* Deferred.succeed(closing, undefined);
            }
            return closing;
          },
        );

        const nativeTurnStartParams = Effect.fn("CodexAdapter.nativeTurnStartParams")(function* (
          turnInput: ProviderAdapter.ProviderAdapterTurnInput,
          codexInput: ReadonlyArray<CodexSchema.V2UserInput>,
        ) {
          const threadId = yield* getNativeThreadId(turnInput.providerThread);
          yield* preemptCompactionLoopCheck(threadId);
          // A turn writes the rollout a "no rollout found" archive did not find.
          archivedThreads.delete(threadId);
          const mcpSession = yield* readMcpSession(turnInput.threadId);
          const models = adapterOptions.models === undefined ? [] : yield* adapterOptions.models;
          const requiredFunding = yield* verifiedFunding(
            turnInput.runtimePolicy,
            turnInput.runtimePolicy.codexAdmission?.config,
          );
          const previous = loadedFunding.get(threadId) ?? null;
          const config = yield* workspaceConfig(
            turnInput.runtimePolicy.cwd,
            turnInput.runtimePolicy.codexAdmission,
          ).pipe(
            Effect.catch((cause) =>
              requiredFunding !== previous &&
              (requiredFunding !== null || codexKeyAllowsCredits(previous))
                ? Effect.fail(cause)
                : Effect.logDebug("Codex config read failed.").pipe(Effect.as(undefined)),
            ),
            // An unanswered read retires the app-server and fails, as before admission.
            withAppServerDeadline("config/read"),
          );
          const funding = yield* verifiedFunding(turnInput.runtimePolicy, config);
          const configuredReasoningSummary = isCodexReasoningSummary(
            config?.model_reasoning_summary,
          )
            ? config.model_reasoning_summary
            : undefined;
          const mcpServerNames = config === undefined ? undefined : codexMcpServerNames(config);
          const pinned = loadedConfig.get(threadId);
          const restricted = yield* restrictNative;
          // A warm reload can kill running terminals and children. Retain those sessions
          // and use the turn notice until a clean boundary permits reloading.
          const restrictionChanged =
            config !== undefined &&
            pinned !== undefined &&
            pinned.restrictNative !== restricted &&
            !(yield* nativeThreadBusy(threadId));
          const asyncCompaction = yield* backgroundCompactionEnabled;
          const route = codexThreadRoute(config ?? {}, funding);
          const planConfig = route.planOnlyConfig;
          const nextKey = planConfig === undefined ? null : funding;
          const planChanged =
            (funding === null || config !== undefined) &&
            nextKey !== previous &&
            !(yield* keepsLoadedHeaders(threadId, loadedFunding.get(threadId), nextKey));
          const loadedLimit = loadedNativeCompactLimit.get(threadId);
          const limitChanged =
            // Without the config a reload would drop the funding header, so it waits.
            config !== undefined &&
            loadedLimit !== undefined &&
            loadedLimit !== (codexNativeCompactLimit(turnInput.runtimePolicy) ?? null) &&
            !(yield* nativeThreadBusy(threadId));
          // Reloading without the server list would lose the user's disabled MCP overrides.
          if (
            planChanged ||
            restrictionChanged ||
            limitChanged ||
            (mcpServerNames !== undefined &&
              pinned !== undefined &&
              (pinned.backgroundCompaction !== asyncCompaction ||
                [...pinned.servers].some((name) => !mcpServerNames.all.includes(name))))
          ) {
            // Only a fresh load drops the removed server's override, changes async compaction or
            // applies a new compact limit.
            let reloadClosing: Deferred.Deferred<void> | undefined;
            if (!planChanged) {
              const joined = threadClosings.has(threadId);
              reloadClosing = yield* unsubscribeNativeThread(threadId);
              if (!joined && threadClosings.get(threadId) === reloadClosing) {
                reloadClosings.add(reloadClosing);
              }
            }
            loadedConfig.delete(threadId);
            const { config } = codexThreadRuntimeParams({
              restrictNative: restricted,
              backgroundCompaction: asyncCompaction,
              lateBackgroundCompaction: supportsCompactionThreshold,
              mcpToolRefresh: supportsMcpToolRefresh,
              threadId: turnInput.threadId,
              mcpSession: yield* readThreadMcpSession(
                turnInput.threadId,
                turnInput.runtimePolicy.cwd,
                mcpServerNames ?? NO_CODEX_MCP_SERVER_NAMES,
              ),
              mcpServerNames: mcpServerNames ?? NO_CODEX_MCP_SERVER_NAMES,
              planOnlyConfig: planConfig,
              modelSelection: turnInput.modelSelection,
              runtimePolicy: turnInput.runtimePolicy,
              reasoningEffort: codexReasoningEffort(models, turnInput.modelSelection),
            });
            yield* resumeNativeThread(
              threadId,
              mcpServerNames ?? NO_CODEX_MCP_SERVER_NAMES,
              route,
              { excludeTurns: true, config },
              mcpSession?.providerSessionId,
            ).pipe(withAppServerDeadline("thread/resume"));
            // The thread is loaded again: drop the entry without signalling an unload to anyone.
            if (
              reloadClosing !== undefined &&
              reloadClosings.has(reloadClosing) &&
              threadClosings.get(threadId) === reloadClosing
            ) {
              reloadClosings.delete(reloadClosing);
              threadClosings.delete(threadId);
            }
          }
          return yield* buildCodexTurnStartParams({
            models,
            cyberAccess: codexCyberAccess(models, turnInput.modelSelection.model),
            ...(configuredReasoningSummary === undefined ? {} : { configuredReasoningSummary }),
            nativeThreadId: threadId,
            codexInput,
            runtimePolicy: turnInput.runtimePolicy,
            modelSelection: turnInput.modelSelection,
            hasT3Mcp: mcpSession !== undefined,
            agentFeedback: turnInput.agentFeedback ?? "off",
            browserToolsAvailable: mcpSession?.browserToolsAvailable ?? true,
            deviceToolsAvailable: mcpSession?.capabilities?.has("device") ?? false,
            homeWidgetsAvailable: Option.exists(
              yield* Effect.serviceOption(FeatureFlags.FeatureFlags),
              (flags) => flags.homeWidgets,
            ),
            subscriptionSharing: adapterOptions.resolveRuntime !== undefined,
            ...(turnInput.appContext === undefined ? {} : { appContext: turnInput.appContext }),
          });
        });

        /** The reset of a synchronous, unmanaged Codex usage-limit refusal; undefined otherwise. */
        const usageLimitRefusal = Effect.fnUntraced(function* (failure: unknown) {
          if (!isCodexAppServerRequestError(failure)) return undefined;
          const { data, errorMessage } = failure;
          const code =
            typeof data === "object" && data !== null && "codexErrorInfo" in data
              ? codexErrorInfoCode(data.codexErrorInfo)
              : null;
          if (
            !codexUsageLimitError(code) ||
            classifyCodexManagedError(data)?.usageLimit ||
            gatewayQuotaFailure(errorMessage, 0) !== null
          )
            return undefined;
          return { resetAt: codexMessageResetAt(errorMessage, yield* DateTime.now, codexZone) };
        });

        const requestTurnStart = Effect.fnUntraced(function* (
          params: CodexTurnStartParams,
          acceptance: NativeTurnAcceptance | undefined,
          finishPromptSubmission: Effect.Effect<void> | undefined,
        ) {
          for (let attempt = 1; ; attempt++) {
            const result = yield* Effect.result(
              client.request("turn/start", params, finishPromptSubmission),
            );
            if (result._tag === "Success") return result.success;
            if (acceptance && offerFor(acceptance.input)) return yield* result.failure;
            const stopped = () =>
              retired || acceptance?.abandoned || acceptance?.nativeTurnId !== undefined;
            // Only an explicit overload refusal proves that resending the prepared prompt is safe.
            if (
              stopped() ||
              !isCodexAppServerRequestError(result.failure) ||
              result.failure.code !== -32001
            ) {
              // Codex never accepted this turn, so it can wait like an admission hold.
              const park = acceptance?.input.parkCodexSubmission;
              if (park !== undefined && !stopped() && acceptance?.nativeStarted !== true) {
                const gateway =
                  isCodexAppServerRequestError(result.failure) &&
                  acceptance?.input.runtimePolicy.codexAdmission?.nativeRoute === false
                    ? codexGatewayQuotaFailure(
                        result.failure.errorMessage,
                        DateTime.toEpochMillis(yield* DateTime.now),
                      )
                    : null;
                const refusal = gateway ?? (yield* usageLimitRefusal(result.failure));
                if (refusal !== undefined) {
                  let resetAt = refusal.resetAt ?? null;
                  if (resetAt === null && acceptance && spendsDirectLogin(acceptance.input)) {
                    yield* readUsageLimitReset;
                    resetAt = codexUsageLimitResetAt(
                      yield* Ref.get(rateLimitSnapshot),
                      yield* DateTime.now,
                    );
                  }
                  yield* park({ resetAt });
                  // Not parked: the run ends, and recovery and the unsent history need to know why.
                  return yield* new ProviderAdapter.ProviderAdapterProtocolError({
                    driver: CODEX_PROVIDER,
                    detail: "Codex refused the turn with a usage limit before accepting it.",
                    usageLimit: { resetAt, directLogin: spendsDirectLogin(acceptance!.input) },
                    cause: result.failure,
                  });
                }
              }
              return yield* result.failure;
            }
            if (attempt >= CODEX_START_CONFIRMATION_CHECKS) {
              return yield* new ProviderAdapter.ProviderAdapterProtocolError({
                driver: CODEX_PROVIDER,
                detail: "Codex remained busy after three turn start attempts",
                reason: "provider_start_busy",
                cause: result.failure,
              });
            }
            if (acceptance !== undefined) {
              yield* emitStartWaiting(acceptance, "Codex is busy. T3 will retry the turn start.");
            }
            yield* Effect.sleep("5 seconds");
            if (stopped()) return yield* result.failure;
            // A pause during the backoff must hold the start through the credit gate, not resend it.
            if (yield* codexPaused) {
              const gate = acceptance?.input.beforeCodexSubmission;
              if (gate === undefined) return yield* pausedSubmission;
              yield* gate();
            }
          }
        });

        /** Starts a native turn with this run's full turn configuration. */
        const startNativeTurn = Effect.fn("CodexAdapter.startNativeTurn")(function* (
          turnInput: ProviderAdapter.ProviderAdapterTurnInput,
          codexInput: ReadonlyArray<CodexSchema.V2UserInput>,
          // The turn continues the goal for a run a restart cut off, when the goal is still active.
          continuesRestartGoal = false,
        ) {
          const threadId = yield* getNativeThreadId(turnInput.providerThread);
          // A fork can start a turn without ensureThread or resumeThread.
          if (!appThreadByNativeThread.has(threadId)) {
            appThreadByNativeThread.set(threadId, turnInput.threadId);
            yield* reportStartupPhase();
          }
          yield* submitNativeTurn(
            turnInput,
            "turn/start",
            Effect.gen(function* () {
              // Preparation must wait for an abandoned native start to stop.
              yield* applyThreadName(threadId, turnInput.appThread.title);
              const turnStartParams = yield* nativeTurnStartParams(turnInput, codexInput);
              overloadRetryAttempts.delete(threadId);
              yield* Ref.update(additionalContextByThread, (current) => {
                const next = new Map(current);
                if (turnStartParams.additionalContext)
                  next.set(threadId, turnStartParams.additionalContext);
                else next.delete(threadId);
                return next;
              });
              // Completion can remove the old context while turn/start is in flight.
              const previousTurns = new Map([
                ...(yield* Ref.get(settledTurns)),
                ...(yield* Ref.get(activeTurns)),
              ]);
              // An orphan turn can start, and the goal can end or change, at any point before the
              // request. So this reads both again after each wait.
              let input = codexInput;
              let restartObjective: string | undefined;
              while (true) {
                const orphan = orphanTurns.get(threadId);
                if (orphan !== undefined) {
                  // A turn that never ends fails this start: its prompt would join that turn. Only
                  // this start fails, since the app-server still serves its other threads.
                  const ended = yield* Deferred.await(orphan.ended).pipe(
                    Effect.timeoutOption(CODEX_APP_SERVER_REQUEST_DEADLINE),
                  );
                  if (Option.isNone(ended)) {
                    return yield* toProtocolError(
                      `Codex did not report the end of the previous turn within ${CODEX_APP_SERVER_REQUEST_DEADLINE}; the new turn was not started.`,
                    );
                  }
                  continue;
                }
                const goal = continuesRestartGoal ? goalsByNativeThread.get(threadId) : undefined;
                const activeGoal = goal?.status === "active" ? goal : undefined;
                if (activeGoal?.objective === restartObjective) break;
                restartObjective = activeGoal?.objective;
                input =
                  activeGoal === undefined
                    ? codexInput
                    : yield* toCodexInput(
                        withRestartGoalContext(turnInput.message, activeGoal),
                        turnInput.modelSelection.model,
                      );
              }
              const acceptance = nativeTurnAcceptances.get(threadId);
              let finishPromptSubmission: Effect.Effect<void> | undefined;
              if (turnInput.preparePrompt !== undefined && acceptance !== undefined) {
                const submission = yield* Deferred.make<void>();
                if (acceptance.abandoned) {
                  return yield* toProtocolError("The turn was stopped before prompt submission.");
                }
                acceptance.promptSubmission = submission;
                finishPromptSubmission = Deferred.succeed(submission, undefined).pipe(
                  Effect.asVoid,
                );
              }
              const { turn } = yield* Effect.gen(function* () {
                const prepared = yield* turnInput.preparePrompt?.() ?? Effect.undefined;
                yield* turnInput.beforeCodexSubmission?.() ?? Effect.void;
                const idleMs = turnInput.threadIdleBeforeMessageMs;
                const notices =
                  idleMs === undefined ||
                  turnInput.resume ||
                  turnInput.recovery ||
                  codexInput.length === 0
                    ? undefined
                    : yield* (turnInput.prepareTurnNotices ?? prepareCompactionNotice)({
                        idleBeforeMessageMs: idleMs,
                        usedTokens: turnInput.providerThread.contextUsage?.usedTokens,
                        threshold:
                          turnInput.runtimePolicy.compactionLimits?.reminder ??
                          DEFAULT_COMPACTION_REMINDER_TOKENS.codex,
                      });
                const preparedInput =
                  prepared === undefined ||
                  (prepared.blocks.length === 0 && prepared.leadText === undefined)
                    ? input
                    : [
                        ...prepared.blocks
                          .slice(0, prepared.blocksBeforeLead ?? 0)
                          .map((text) => ({ type: "text" as const, text })),
                        ...input.map((item, index) =>
                          index === 0 && item.type === "text"
                            ? {
                                ...item,
                                text:
                                  prepared.leadText === undefined
                                    ? prepared.leadPrefix + item.text
                                    : prepared.leadText +
                                      item.text.slice(turnInput.message.text.length),
                              }
                            : item,
                        ),
                        ...prepared.blocks
                          .slice(prepared.blocksBeforeLead ?? 0)
                          .map((text) => ({ type: "text" as const, text })),
                      ];
                const low = preparedInput.length
                  ? yield* lowMode.notice(threadId, turnInput.attemptId)
                  : undefined;
                const outbound = withCodexTurnNotices(
                  preparedInput,
                  low && notices ? low + "\n" + notices.text : (low ?? notices?.text),
                );
                yield* turnInput.onPromptOffer ?? Effect.void;
                const claim = offerFor(turnInput);
                const extra = claim
                  ? yield* claim(turnInput, {
                      driver: CODEX_PROVIDER,
                      thread: sessionThreadId,
                      transport: client.request,
                      session: session.id,
                      instance: adapterOptions.instanceId,
                      native: turnStartParams.threadId,
                      prompt:
                        // Only lowMode may append a server block to a paired prompt.
                        // Never infer provenance by parsing notice-shaped user text.
                        preparedInput.length === 1 &&
                        preparedInput[0]?.type === "text" &&
                        notices === undefined
                          ? preparedInput[0].text
                          : undefined,
                      safe:
                        !!acceptance &&
                        acceptance.input === turnInput &&
                        !acceptance.abandoned &&
                        !retired &&
                        !continuesRestartGoal &&
                        !prepared &&
                        turnStartParams.model === turnInput.modelSelection.model &&
                        turnStartParams.collaborationMode?.mode === "default" &&
                        turnStartParams.approvalPolicy === "untrusted" &&
                        turnStartParams.approvalsReviewer === "user" &&
                        turnStartParams.sandboxPolicy?.type === "readOnly" &&
                        !Object.hasOwn(turnStartParams.additionalContext ?? {}, switchKey),
                    })
                  : undefined;
                if (
                  claim &&
                  (retired ||
                    acceptance?.abandoned ||
                    acceptance?.nativeTurnId !== undefined ||
                    nativeTurnAcceptances.get(threadId) !== acceptance)
                )
                  return yield* toProtocolError("Supervised start no longer owns the turn.");
                if (acceptance !== undefined) {
                  if (notices !== undefined)
                    acceptance.markTurnNoticesSubmitted = notices.markSubmitted;
                  acceptance.requestSent = true;
                }
                const turnTrigger = input.length > 0 ? codexTurnTrigger(turnInput) : undefined;
                return yield* requestTurnStart(
                  {
                    ...turnStartParams,
                    input: outbound,
                    ...(extra === undefined
                      ? {}
                      : {
                          additionalContext: {
                            ...turnStartParams.additionalContext,
                            [switchKey]: { kind: "untrusted" as const, value: extra },
                          },
                        }),
                    // Retries without a prompt must not replay its attachments.
                    ...(input.length && turnInput.message.attachedTexts?.length
                      ? {
                          additionalContext: {
                            ...turnStartParams.additionalContext,
                            ...buildCodexAttachedTextContext(turnInput.message.attachedTexts),
                          },
                        }
                      : {}),
                    ...(turnTrigger === undefined ? {} : { turnTrigger }),
                    // Retries and continuations resend no prompt, so they carry no steers to confirm.
                    ...(turnInput.message.carriedSteerMessageIds === undefined || input.length === 0
                      ? {}
                      : { clientUserMessageId: turnInput.message.messageId }),
                  },
                  acceptance,
                  finishPromptSubmission,
                );
              }).pipe(Effect.ensuring(finishPromptSubmission ?? Effect.void));
              // Codex applies turn/start's model without a settings update, so the thread's last
              // update would still name the previous model.
              if (subagentSelections.has(threadId)) {
                yield* updateSubagentSelection(
                  threadId,
                  turnStartParams.model ?? null,
                  turnStartParams.effort,
                  turnStartParams.serviceTier,
                );
              }
              const previousTurn =
                previousTurns.get(turn.id) ?? (yield* Ref.get(activeTurns)).get(turn.id);
              if (
                previousTurn !== undefined &&
                previousTurn.input.attemptId !== turnInput.attemptId
              ) {
                return yield* new ProviderAdapter.ProviderAdapterProtocolError({
                  driver: CODEX_PROVIDER,
                  detail:
                    "Codex returned a turn belonging to an earlier run. Stop the existing turn before retrying this message.",
                });
              }
              return {
                id: turn.id,
                startedAt: codexTimestamp(turn.startedAt),
                queued: turn.startedAt === null,
              };
            }),
            { hasPrompt: codexInput.length > 0 || turnInput.preparePrompt !== undefined },
          );
        });

        /** Starts a turn and then activates its paused goal; Stop cancels activation. */
        const activateGoal = Effect.fnUntraced(function* (
          turnInput: ProviderAdapter.ProviderAdapterTurnInput,
          threadId: string,
          codexInput: ReturnType<typeof toCodexInput>,
        ) {
          // Hold fast first turns until activation.
          const activation = {
            stopped: false,
            wakeObjective: goalsPausedForWake.delete(threadId)
              ? goalsByNativeThread.get(threadId)?.objective
              : undefined,
          };
          goalActivations.set(threadId, activation);
          yield* Effect.gen(function* () {
            const goalBeforeStart = goalsByNativeThread.get(threadId);
            yield* startNativeTurn(turnInput, yield* codexInput);
            if (activation.stopped) return;
            // A blocked update can land while the first turn starts; do not force active.
            // A goal already blocked before `/goal resume` is the one the user asked to reactivate.
            const goalAfterStart = goalsByNativeThread.get(threadId);
            if (goalAfterStart !== goalBeforeStart && goalAfterStart?.status === "blocked") return;
            if (yield* codexPaused) {
              goalsPausedForWake.add(threadId);
              return;
            }
            const { goal } = yield* client
              .request("thread/goal/set", { threadId, status: "active" })
              .pipe(withAppServerDeadline("thread/goal/set"));
            goalsByNativeThread.set(threadId, providerGoalFromCodex(goal));
            if (activation.stopped || (yield* codexPaused)) {
              const paused = yield* client
                .request("thread/goal/set", { threadId, status: "paused" })
                .pipe(withAppServerDeadline("thread/goal/set"));
              goalsByNativeThread.set(threadId, providerGoalFromCodex(paused.goal));
              if (!activation.stopped && paused.goal.status === "paused")
                goalsPausedForWake.add(threadId);
            }
          }).pipe(
            Effect.onError(() =>
              Effect.gen(function* () {
                const goal = goalsByNativeThread.get(threadId);
                if (
                  !activation.stopped &&
                  goalActivations.get(threadId) === activation &&
                  goal?.status === "paused" &&
                  goal.objective === activation.wakeObjective
                ) {
                  goalsPausedForWake.add(threadId);
                  yield* emitGoalUpdate(threadId);
                }
              }),
            ),
            Effect.ensuring(
              turnTerminalizationPermit.withPermits(1)(
                Effect.gen(function* () {
                  if (goalActivations.get(threadId) === activation) {
                    goalActivations.delete(threadId);
                  }
                  if (goalsByNativeThread.get(threadId)?.status !== "active") {
                    yield* releaseGoalHold(threadId);
                  }
                }),
              ),
            ),
          );
        });

        // Codex reports a thread's goal after it answers the load, so the report can still be in
        // flight. Reading the goal also delivers a turn Codex started before it answers the read.
        // A failed read leaves the goal unknown, and it fails: an unknown goal is not an absent one.
        const readUnreportedGoal = (threadId: string) =>
          Effect.suspend(() =>
            goalsByNativeThread.has(threadId)
              ? Effect.void
              : client.request("thread/goal/get", { threadId }).pipe(
                  withAppServerDeadline("thread/goal/get"),
                  // A Codex without goals has none to read.
                  Effect.catchIf(isCodexGoalsUnsupportedError, () =>
                    Effect.succeed({ goal: null }),
                  ),
                  Effect.flatMap(({ goal }) => {
                    if (goalsByNativeThread.has(threadId)) return Effect.void;
                    recordNativeGoal(threadId, goal == null ? null : providerGoalFromCodex(goal));
                    return emitGoalUpdate(threadId);
                  }),
                  // A report that arrived during a failed read is the answer. A read with no answer
                  // retired the session, and that still fails.
                  Effect.catchIf(
                    () => !retired && goalsByNativeThread.has(threadId),
                    () => Effect.void,
                  ),
                ),
          );

        /**
         * Ends a restart load whose run did not take the goal over, so the goal pauses like it
         * does for a turn no run owns. The load stays in place until the pause is done, so a turn
         * Codex reports in between is stopped here and does not pause the goal out of sight.
         */
        const endRestartLoad = Effect.fnUntraced(function* (
          threadId: string,
          load: NonNullable<ReturnType<typeof restartLoads.get>>,
          // A run that ended no longer reads this thread's events, so the session stores the pause.
          runEnded: boolean,
        ) {
          const owned = () => restartLoads.get(threadId) === load;
          if (!owned()) return;
          if (!load.loaded) {
            // No answer yet: the goal is not T3's to pause, and Stop does not wait for Codex.
            if (runEnded) load.ended = true;
            else restartLoads.delete(threadId);
            return;
          }
          goalUpdatesHeld.add(threadId);
          yield* Effect.gen(function* () {
            yield* readUnreportedGoal(threadId);
            // The read took time: a retry of the run can own the load by now.
            if (!owned()) return;
            if (goalsByNativeThread.get(threadId)?.status === "active") {
              const { goal } = yield* client
                .request("thread/goal/set", { threadId, status: "paused" })
                .pipe(withAppServerDeadline("thread/goal/set"));
              recordNativeGoal(threadId, providerGoalFromCodex(goal));
            }
            if (owned()) restartLoads.delete(threadId);
          }).pipe(
            Effect.catch((cause) => {
              // The goal can still be active. The load of a run that ended stays in place as
              // ended, so no retry takes it, and the next end, turn or orphan turn pauses again.
              if (owned()) {
                if (runEnded) load.ended = true;
                if (load.ended !== true) restartLoads.delete(threadId);
              }
              return Effect.logWarning("orchestration-v2.codex-goal-pause-failed", { cause });
            }),
            Effect.ensuring(
              Effect.suspend(() => {
                goalUpdatesHeld.delete(threadId);
                return emitGoalUpdate(threadId, runEnded);
              }),
            ),
          );
        });

        /**
         * Whether a turn continues the goal for a run a restart cut off. Any other turn on a
         * restart load means that run never took the goal over. So does a turn on a load whose
         * run ended with the goal not paused.
         */
        const continuesRestartLoad = Effect.fnUntraced(function* (
          turnInput: ProviderAdapter.ProviderAdapterTurnInput,
          threadId: string,
        ) {
          const load = restartLoads.get(threadId);
          if (
            (load?.ended === true && load.loaded) ||
            (turnInput.restartContinuationOfRunId === undefined && load?.runId !== turnInput.runId)
          ) {
            if (load !== undefined) {
              yield* endRestartLoad(threadId, load, false);
              // Only a failed pause of a stopped goal leaves the load in place. The goal can
              // still be active, so this turn does not start, and the next one pauses again.
              if (restartLoads.get(threadId) === load) {
                return yield* toProtocolError(
                  "Codex did not pause the stopped goal; the new turn was not started.",
                );
              }
            }
            return false;
          }
          // A turn Codex started on load must stop before this one.
          yield* readUnreportedGoal(threadId);
          return true;
        });

        /**
         * Setting or resuming a goal starts the first goal turn with this run's
         * turn configuration (approvals, sandbox, model, plan mode), since a
         * turn Codex starts on its own reuses the last turn's settings.
         */
        const runGoalCommand = Effect.fn("CodexAdapter.runGoalCommand")(
          function* (
            turnInput: ProviderAdapter.ProviderAdapterTurnInput,
            command: OrchestrationV2GoalCommand,
          ) {
            yield* rejectIfRetired;
            if (command.type === "set") yield* validateCodexGoalObjective(command.objective);
            const threadId = yield* getNativeThreadId(turnInput.providerThread);
            rootProviderThreads.set(threadId, turnInput.providerThread);
            const readGoal = client
              .request("thread/goal/get", { threadId })
              .pipe(
                Effect.map((response) =>
                  response.goal == null ? null : providerGoalFromCodex(response.goal),
                ),
              );
            const current = yield* readGoal;
            recordNativeGoal(threadId, current);
            if (command.type === "show") {
              return yield* completeGoalCommandTurn(
                turnInput,
                current === null ? "No goal is set." : describeCodexGoal(current),
              );
            }
            goalsPausedForWake.delete(threadId);
            restartLoads.delete(threadId);
            if (command.type === "clear") {
              const { cleared } = yield* client.request("thread/goal/clear", { threadId });
              goalsByNativeThread.set(threadId, null);
              return yield* completeGoalCommandTurn(turnInput, cleared ? null : "No goal is set.");
            }
            if (current === null && command.type !== "set") {
              return yield* completeGoalCommandTurn(turnInput, "No goal is set.");
            }
            if (command.type === "pause") {
              const { goal } = yield* client.request("thread/goal/set", {
                threadId,
                status: "paused",
              });
              goalsByNativeThread.set(threadId, providerGoalFromCodex(goal));
              return yield* completeGoalCommandTurn(turnInput, null);
            }
            if (command.type === "set") {
              goalUpdatesHeld.add(threadId);
              if (current !== null) yield* client.request("thread/goal/clear", { threadId });
              // Keep paused until our turn starts so Codex cannot start one first.
              const { goal } = yield* client.request("thread/goal/set", {
                threadId,
                objective: command.objective,
                status: "paused",
              });
              goalsByNativeThread.set(threadId, providerGoalFromCodex(goal));
            }
            // A bare objective gets echoed back, and "start this goal" gets a
            // create_goal call that Codex rejects because the goal already exists.
            yield* activateGoal(
              turnInput,
              threadId,
              command.type === "set"
                ? toCodexInput(
                    {
                      ...turnInput.message,
                      text: `This thread's goal is already set. Do not call create_goal. Start working on it now: ${command.objective}`,
                    },
                    turnInput.modelSelection.model,
                  )
                : Effect.succeed([]),
            );
          },
          (effect, turnInput) =>
            effect.pipe(
              Effect.ensuring(
                Effect.suspend(() => {
                  const threadId = turnInput.providerThread.nativeThreadRef?.nativeId;
                  return threadId == null || !goalUpdatesHeld.has(threadId)
                    ? Effect.void
                    : releaseGoalUpdates(threadId);
                }),
              ),
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterTurnStartError({
                    driver: CODEX_PROVIDER,
                    threadId: turnInput.threadId,
                    providerThreadId: turnInput.providerThread.id,
                    runId: turnInput.runId,
                    cause,
                  }),
              ),
            ),
        );

        const mcpAppsError = (detail: string) => (cause: unknown) =>
          new ProviderAdapter.ProviderAdapterProtocolError({
            driver: CODEX_PROVIDER,
            detail,
            payload: cause,
          });
        // A maintenance reload keeps Codex's saved cwd and model for this native thread.
        const resumeSavedThread = Effect.fn("CodexAdapter.resumeSavedThread")(function* (
          providerThread: OrchestrationV2ProviderThread,
          threadId: string,
          overrides?: {
            readonly modelSelection?: ModelSelection;
            readonly runtimePolicy?: ProviderAdapter.ProviderAdapterRuntimePolicy;
            /** The saved cwd from the caller's own `thread/read`, so it is not read twice. */
            readonly savedCwd?: { readonly cwd: string | undefined };
            readonly keepArchived?: true;
          },
        ) {
          const latest = threadInputsFor(providerThread.appThreadId);
          const modelSelection =
            overrides?.modelSelection ??
            latest?.modelSelection ??
            providerThread.nativeMetadata?.modelSelection;
          const runtimePolicy = overrides?.runtimePolicy ?? latest?.runtimePolicy;
          // Codex resumes in the thread's saved cwd, whose project config can add servers.
          const savedCwd = Effect.gen(function* () {
            if (requestedFunding(runtimePolicy) !== null) return runtimePolicy?.cwd;
            if (overrides?.savedCwd !== undefined) return overrides.savedCwd.cwd;
            return yield* readCodexThreadHistoryMetadata(client.raw, threadId).pipe(
              Effect.map(({ cwd }) => cwd),
              Effect.orElseSucceed(() => undefined),
              withAppServerDeadline("thread/read"),
            );
          });
          const [{ mcpSession, mcpServerNames, providerRoute }, backgroundCompaction] =
            yield* Effect.all([
              Effect.gen(function* () {
                const cwd = yield* savedCwd;
                const config = yield* readThreadConfig(cwd, runtimePolicy);
                const mcpSession = yield* readThreadMcpSession(
                  providerThread.appThreadId,
                  cwd,
                  config.mcpServerNames,
                );
                return { ...config, mcpSession };
              }),
              backgroundCompactionEnabled,
            ]);
          const { config } = codexThreadRuntimeParams({
            restrictNative: yield* restrictNative,
            backgroundCompaction,
            lateBackgroundCompaction: supportsCompactionThreshold,
            mcpToolRefresh: supportsMcpToolRefresh,
            threadId: providerThread.appThreadId,
            mcpSession,
            mcpServerNames,
            ...(modelSelection === undefined ? {} : { modelSelection }),
            ...(runtimePolicy === undefined ? {} : { runtimePolicy }),
            planOnlyConfig: providerRoute.planOnlyConfig,
          });
          yield* resumeNativeThread(
            threadId,
            mcpServerNames,
            providerRoute,
            { excludeTurns: true, config },
            mcpSession?.providerSessionId,
            overrides?.keepArchived === true,
          );
        });
        // Fork: a fresh load plus one `thread/sample`, which answers on an ephemeral copy without
        // running tools or compacting, show whether the next real request is back to normal
        // (rules.md#compaction-loop). Every doubt fails closed and leaves the thread held.
        const runCompactionLoopCheck = Effect.fn("CodexAdapter.runCompactionLoopCheck")(function* (
          nativeThreadId: string,
          input: Parameters<
            NonNullable<
              ProviderAdapter.ProviderAdapterSessionRuntime["checkCompactionLoopRecovery"]
            >
          >[0],
        ) {
          const fail = (reason: string): ProviderAdapter.CompactionLoopRecoveryCheck => ({
            ok: false,
            reason,
          });
          if (yield* codexPaused) return fail("Codex is paused.");
          // The loop's own stop fails the run before Codex confirms the interrupted turn ended.
          const stopping = orphanTurns.get(nativeThreadId);
          if (
            stopping !== undefined &&
            (yield* Deferred.await(stopping.ended).pipe(Effect.timeoutOption("2 minutes")))._tag ===
              "None"
          ) {
            return fail("Codex has not confirmed the stopped turn ended.");
          }
          if (
            nativeTurnAcceptances.has(nativeThreadId) ||
            orphanTurns.has(nativeThreadId) ||
            threadClosings.has(nativeThreadId) ||
            (yield* nativeThreadBusy(nativeThreadId))
          ) {
            return fail("The thread has other Codex work.");
          }
          yield* ensureInitialized;
          const { data: latest } = yield* client
            .request("thread/turns/list", {
              threadId: nativeThreadId,
              limit: 1,
              sortDirection: "desc",
              itemsView: "notLoaded",
            })
            .pipe(withAppServerDeadline("thread/turns/list"));
          if (latest[0]?.id !== input.expectedNativeTurnId) {
            return fail("A newer Codex turn exists on this thread.");
          }
          // Only a turn Codex confirms it interrupted; one that completed or failed on its own
          // proves nothing about the loop's stop.
          if (latest[0].status !== "interrupted") {
            return fail(`The stopped Codex turn ended ${latest[0].status}, not interrupted.`);
          }
          const config = yield* workspaceConfig(
            input.runtimePolicy.cwd,
            input.runtimePolicy.codexAdmission,
          ).pipe(withAppServerDeadline("config/read"));
          const catalogPath =
            typeof config.model_catalog_json === "string"
              ? config.model_catalog_json
              : initializedCodexHome === undefined
                ? undefined
                : `${initializedCodexHome.replace(/[\\/]+$/u, "")}/models_cache.json`;
          if (catalogPath === undefined) return fail("Codex's model catalog location is unknown.");
          const catalog = yield* fileSystem.readFileString(catalogPath).pipe(
            Effect.flatMap(decodeCodexCatalogJson),
            Effect.orElseSucceed((): unknown => undefined),
          );
          // The cache Codex fetched for another version is not the catalog this one uses.
          const cacheVersion =
            catalog !== null && typeof catalog === "object"
              ? Reflect.get(catalog, "client_version")
              : undefined;
          if (
            typeof config.model_catalog_json !== "string" &&
            (initializedVersion === undefined || cacheVersion !== initializedVersion)
          ) {
            return fail("Codex's cached model catalog does not match the running Codex version.");
          }
          const model = input.modelSelection.model;
          const entry = CompactionLoop.codexCatalogModel(
            catalog,
            model,
            config.model_context_window,
          );
          if (entry === undefined) {
            return fail(`${model} is missing from Codex's model catalog, so Codex would guess.`);
          }
          const tools = `tool mode ${entry.toolMode ?? "unknown"}, search tool ${entry.supportsSearchTool ?? "unknown"}, Responses Lite ${entry.useResponsesLite ?? "unknown"}`;
          const invalidTools = CompactionLoop.codexCatalogToolsInvalid(model, entry);
          if (invalidTools !== undefined) return fail(`${invalidTools} (${tools}).`);
          if (entry.effectiveWindow !== input.recordedWindow) {
            return fail(
              `The catalog window for ${model} (${entry.effectiveWindow}) does not match the ${input.recordedWindow} Codex reported (${tools}).`,
            );
          }
          // A goal Codex would continue on load must already read inactive.
          const goal = yield* client.request("thread/goal/get", { threadId: nativeThreadId }).pipe(
            withAppServerDeadline("thread/goal/get"),
            Effect.catchIf(isCodexGoalsUnsupportedError, () => Effect.succeed({ goal: null })),
          );
          if (goal.goal?.status === "active") return fail("The Codex goal is still active.");
          // Reload: drop the loaded thread, wait for Codex to confirm it closed, then resume
          // the saved conversation. Once the unsubscribe is sent this runs to the end, so a turn
          // start that preempts the check finds the thread loaded again; an unload or archive
          // that preempts it skips the resume.
          const reload = Effect.gen(function* () {
            const closing = yield* unsubscribeNativeThread(nativeThreadId, true);
            const status = unsubscribeStatuses.get(closing);
            if (status !== "unsubscribed" && status !== "notLoaded") {
              return `Codex did not unload the thread (${status ?? "no answer"}).`;
            }
            // A failed resume must not read as loaded from the entry the old load left.
            loadedConfig.delete(nativeThreadId);
            const closed = yield* Deferred.await(closing).pipe(Effect.timeoutOption("2 minutes"));
            if (closed._tag === "None") return "Codex did not confirm the thread closed.";
            if (compactionLoopUnloads.has(nativeThreadId)) return "The thread is being unloaded.";
            const resumed = yield* resumeSavedThread(input.providerThread, nativeThreadId, {
              modelSelection: input.modelSelection,
              runtimePolicy: input.runtimePolicy,
              keepArchived: true,
            }).pipe(
              withAppServerDeadline("thread/resume"),
              Effect.as(true),
              Effect.catchCause((cause) =>
                Effect.logWarning("orchestration-v2.codex-compaction-loop-resume-failed", {
                  nativeThreadId,
                  cause,
                }).pipe(Effect.as(false)),
              ),
            );
            return resumed && loadedConfig.has(nativeThreadId)
              ? undefined
              : "Codex did not reload the thread.";
          }).pipe(Effect.uninterruptible);
          const reloadFailure = yield* reload;
          if (reloadFailure !== undefined) return fail(reloadFailure);
          compactionLoops.forget(nativeThreadId);
          const changed = yield* input.beforeSample ?? Effect.undefined;
          if (changed !== undefined) return fail(changed);
          // Last, right before spending: the recheck above is itself asynchronous.
          if (yield* codexPaused) return fail("Codex is paused.");
          const sample = yield* client.raw
            .request("thread/sample", {
              threadId: nativeThreadId,
              expectedTurnId: input.expectedNativeTurnId,
              prompt: CompactionLoop.COMPACTION_LOOP_SAMPLE_PROMPT,
              effort: "low",
            })
            .pipe(
              Effect.flatMap(decodeCodexCompactionLoopSample),
              Effect.timeoutOption("45 seconds"),
            );
          if (sample._tag === "None") return fail("Codex did not answer the size check in time.");
          const { sourceTurnId, inputTokens } = sample.value;
          if (sourceTurnId !== input.expectedNativeTurnId) {
            return fail("Codex measured a different turn.");
          }
          if (inputTokens == null || !(inputTokens > 0)) {
            return fail("Codex did not report the request size.");
          }
          const limit = CompactionLoop.COMPACTION_LOOP_WINDOW_SHARE * input.recordedWindow;
          if (inputTokens > limit) {
            return fail(
              `The reloaded context still needs ${inputTokens} of ${input.recordedWindow} tokens (${tools}).`,
            );
          }
          return {
            ok: true,
            inputTokens,
            window: input.recordedWindow,
            detail: `The reloaded context needs ${inputTokens} of ${input.recordedWindow} tokens (${tools}).`,
          } satisfies ProviderAdapter.CompactionLoopRecoveryCheck;
        });

        const withLoadedThread = <A, E, R>(
          providerThread: OrchestrationV2ProviderThread,
          threadId: string,
          request: Effect.Effect<A, E, R>,
        ) =>
          request.pipe(
            Effect.catchIf(isCodexThreadNotFoundError, () =>
              resumeSavedThread(providerThread, threadId).pipe(Effect.andThen(request)),
            ),
          );
        const mcpApps: ProviderAdapter.ProviderAdapterMcpApps = {
          listTools: Effect.fn("CodexAdapter.listTools")(
            function* (toolsInput) {
              const threadId = yield* getNativeThreadId(toolsInput.providerThread);
              const response = yield* withLoadedThread(
                toolsInput.providerThread,
                threadId,
                ensureInitialized.pipe(
                  Effect.andThen(
                    client.request("mcpServerStatus/list", {
                      threadId,
                      serverName: toolsInput.server,
                      detail: "toolsAndAuthOnly",
                    }),
                  ),
                ),
              );
              const server = response.data.find((entry) => entry.name === toolsInput.server);
              return Object.values(server?.tools ?? {});
            },
            Effect.mapError(mcpAppsError("Failed to list Codex MCP tools.")),
          ),
          callTool: Effect.fn("CodexAdapter.callTool")(
            function* (callInput) {
              const threadId = yield* getNativeThreadId(callInput.providerThread);
              const response = yield* withLoadedThread(
                callInput.providerThread,
                threadId,
                ensureInitialized.pipe(
                  Effect.andThen(
                    client.request("mcpServer/tool/call", {
                      threadId,
                      server: callInput.server,
                      tool: callInput.tool,
                      arguments: callInput.arguments as Schema.Json,
                    }),
                  ),
                ),
              );
              return {
                content: response.content,
                ...(response.structuredContent === undefined
                  ? {}
                  : { structuredContent: response.structuredContent }),
                ...(response.isError === true ? { isError: true } : {}),
                ...(response._meta === undefined ? {} : { _meta: response._meta }),
              };
            },
            Effect.mapError(mcpAppsError("Codex MCP tool call failed.")),
          ),
          readResource: Effect.fn("CodexAdapter.readResource")(
            function* (readInput) {
              const threadId = yield* getNativeThreadId(readInput.providerThread);
              const response = yield* withLoadedThread(
                readInput.providerThread,
                threadId,
                ensureInitialized.pipe(
                  Effect.andThen(
                    client.request("mcpServer/resource/read", {
                      threadId,
                      server: readInput.server,
                      uri: readInput.uri,
                    }),
                  ),
                ),
              );
              return { contents: response.contents };
            },
            Effect.mapError(mcpAppsError("Codex MCP resource read failed.")),
          ),
        };

        // turn/steer carries no settings, and the turns Codex starts on its own reuse the thread's.
        const applyServiceTier = Effect.fn("CodexAdapter.applyServiceTier")(function* (
          threadId: string,
          modelSelection: ModelSelection | undefined,
        ) {
          const serviceTier =
            adapterOptions.resolveRuntime === undefined
              ? getCodexServiceTierOptionValue(modelSelection)
              : undefined;
          if (serviceTier === undefined) return;
          const applied = yield* client
            .request("thread/settings/update", { threadId, serviceTier })
            .pipe(
              Effect.as(true),
              Effect.catch((cause) =>
                Effect.logWarning("orchestration-v2.codex-service-tier-update-failed", {
                  cause,
                }).pipe(Effect.as(false)),
              ),
            );
          if (!applied) return;
          for (const turn of (yield* Ref.get(activeTurns)).values()) {
            if (turn.providerThread.nativeThreadRef?.nativeId === threadId) {
              turn.appliedServiceTier = serviceTier;
            }
          }
        });

        const runtime: ProviderAdapter.ProviderAdapterSessionRuntime = {
          instanceId: adapterOptions.instanceId,
          driver: CODEX_PROVIDER,
          providerSessionId: input.providerSessionId,
          // Turn start republishes this record, so it carries the step MCP startup is still on.
          get providerSession() {
            return withStartupPhase(session);
          },
          events: Stream.fromEffectRepeat(Queue.take(events)),
          isUsageLoginCurrent,
          onTurnItemDelivered: (item) => {
            undeliveredResults.delete(item);
          },
          canReuseContextUsage: canReuseCodexContextUsage,
          normalizeThreadLoadModelSelection: normalizeCodexThreadLoadModelSelection,
          // Exec sessions, background terminals and subagents all live in the app-server process.
          backgroundTasksEndWithProcess: true,
          awaitBackgroundTasks: Effect.fn("CodexAdapter.awaitBackgroundTasks")(
            function* ({ providerThread, taskIds, awaited, needsUserAction = false }) {
              const turns = yield* commandTurnsFor(providerThread);
              const requested = new Set(taskIds);
              const matched = yield* Ref.modify(runningCommandItemsByTurn, (current) => {
                const updated = new Map(current);
                const matches = new Set<string>();
                const match = (id: string, processId?: string) => {
                  const taskId =
                    processId !== undefined && requested.has(processId) ? processId : id;
                  if (!requested.has(taskId)) return undefined;
                  matches.add(taskId);
                  return taskId;
                };
                for (const [turnId, turn] of turns) {
                  if (!awaited && turn.pendingCommandWakes !== undefined) {
                    turn.pendingCommandWakes = turn.pendingCommandWakes.filter(
                      ({ id, processId }) => match(id, processId) === undefined,
                    );
                  }
                  const items = current.get(turnId);
                  if (items === undefined) continue;
                  const next = new Map(items);
                  for (const item of items.values()) {
                    const taskId = match(item.id, item.processId);
                    if (taskId === undefined) continue;
                    const { awaited: _previous, ...command } = item;
                    next.set(
                      item.id,
                      awaited ? { ...command, awaited: { taskId, needsUserAction } } : command,
                    );
                  }
                  updated.set(turnId, next);
                }
                return [[...matches], updated] as const;
              });
              if (matched.length > 0) yield* publishBackgroundWait(providerThread);
              return { matched };
            },
            (effect) => backgroundRosterPermit.withPermits(1)(effect),
          ),
          // Idle release can beat delayed subagent resumes: Codex reports them completed between turns with no resume-expected signal.
          hasPendingBackgroundWork: Effect.gen(function* () {
            if (nativeTurnAcceptances.size > 0) return true;
            for (const items of (yield* Ref.get(runningCommandItemsByTurn)).values()) {
              if (items.size > 0) {
                return true;
              }
            }
            for (const items of (yield* Ref.get(runningDynamicToolsByTurn)).values()) {
              if (items.size > 0) {
                return true;
              }
            }
            if ((yield* Ref.get(pendingMcpCaptures)).size > 0) {
              return true;
            }
            for (const state of imageTurns.values()) {
              if (state.running.size > 0 || state.saved.size > 0) return true;
            }
            const registeredSubagents = yield* Ref.get(subagentThreads);
            for (const subagent of registeredSubagents.values()) {
              if (subagent.task.status === "running") {
                return true;
              }
            }
            if (undeliveredResults.size > 0) return true;
            // Start-Process can finish while its worker still belongs to the app-server's kill job.
            if (client.windowsShellThreads !== undefined) {
              const threads = yield* client.windowsShellThreads;
              return threads.some(
                (id) => appThreadByNativeThread.has(id) || registeredSubagents.has(id),
              );
            }
            return false;
          }),
          // Untraced: the run's event stream calls this once per provider event.
          hasPendingBackgroundWorkForThread: Effect.fnUntraced(function* (providerThread) {
            const nativeThreadId = providerThread.nativeThreadRef?.nativeId;
            if (nativeThreadId != null && nativeTurnAcceptances.has(nativeThreadId)) return true;
            return yield* hasRetainedWorkUnder(
              (context) => context.providerThread.id === providerThread.id,
            );
          }),
          ensureThread: (threadInput) =>
            rejectIfRetired.pipe(
              Effect.andThen(
                Effect.sync(() =>
                  recordThreadInputs(
                    threadInput.threadId,
                    threadInput.modelSelection,
                    threadInput.runtimePolicy,
                  ),
                ),
              ),
              Effect.andThen(ensureInitialized),
              Effect.andThen(
                Effect.all([
                  readThreadConfig(threadInput.runtimePolicy.cwd, threadInput.runtimePolicy).pipe(
                    Effect.flatMap((config) =>
                      readThreadMcpSession(
                        threadInput.threadId,
                        threadInput.runtimePolicy.cwd,
                        config.mcpServerNames,
                      ).pipe(Effect.map((mcpSession) => ({ ...config, mcpSession }))),
                    ),
                  ),
                  adapterOptions.models ?? Effect.succeed([]),
                  backgroundCompactionEnabled,
                  restrictNative,
                ]),
              ),
              Effect.flatMap(
                ([
                  { mcpSession, mcpServerNames, providerRoute },
                  models,
                  backgroundCompaction,
                  restricted,
                ]) => {
                  const params = codexThreadRuntimeParams({
                    restrictNative: restricted,
                    backgroundCompaction,
                    lateBackgroundCompaction: supportsCompactionThreshold,
                    mcpToolRefresh: supportsMcpToolRefresh,
                    threadId: threadInput.threadId,
                    mcpSession,
                    mcpServerNames,
                    modelSelection: threadInput.modelSelection,
                    runtimePolicy: threadInput.runtimePolicy,
                    planOnlyConfig: providerRoute.planOnlyConfig,
                    reasoningEffort: codexReasoningEffort(models, threadInput.modelSelection),
                  });
                  return client
                    .request("thread/start", {
                      ...params,
                      // Codex tags the child's MCP calls with thread_source "subagent".
                      threadSource: IdAllocator.isDelegatedTaskThread(threadInput.threadId)
                        ? "subagent"
                        : "user",
                    })
                    .pipe(
                      Effect.tap((response) =>
                        Effect.sync(() => {
                          recordLoad(
                            response.thread.id,
                            mcpServerNames,
                            backgroundCompaction,
                            params.config["features.multi_agent"] === false,
                            mcpSession !== undefined,
                            providerRoute,
                          );
                          loadedFunding.set(response.thread.id, fundingFromConfig(params.config));
                          loadedNativeCompactLimit.set(
                            response.thread.id,
                            nativeCompactLimitFromConfig(params.config),
                          );
                          mcpSessionByNativeThread.set(
                            response.thread.id,
                            mcpSession?.providerSessionId,
                          );
                        }),
                      ),
                    );
                },
              ),
              Effect.tap((response) => {
                appThreadByNativeThread.set(response.thread.id, threadInput.threadId);
                return reportStartupPhase().pipe(
                  Effect.andThen(reportMcpStartup(response.thread.id)),
                );
              }),
              Effect.map((response): OrchestrationV2ProviderThread =>
                providerThreadFromCodexThread({
                  appThreadId: threadInput.threadId,
                  idAllocator,
                  ownerNodeId: null,
                  providerSessionId: input.providerSessionId,
                  providerInstanceId: adapterOptions.instanceId,
                  thread: response.thread,
                }),
              ),
              withAppServerDeadline("thread/start"),
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterEnsureThreadError({
                    driver: CODEX_PROVIDER,
                    threadId: threadInput.threadId,
                    cause,
                  }),
              ),
            ),
          resumeThread: Effect.fn("CodexAdapter.resumeThread")(
            function* (threadInput) {
              yield* rejectIfRetired;
              const nativeThreadId = yield* getNativeThreadId(threadInput.providerThread);
              const appThreadId = threadInput.threadId ?? threadInput.providerThread.appThreadId;
              if (appThreadId != null) appThreadByNativeThread.set(nativeThreadId, appThreadId);
              recordThreadInputs(
                appThreadId,
                threadInput.modelSelection,
                threadInput.runtimePolicy,
              );
              const { mcpServerNames, providerRoute } = yield* readThreadConfig(
                threadInput.runtimePolicy?.cwd,
                threadInput.runtimePolicy,
              );
              const mcpSession = yield* readThreadMcpSession(
                appThreadId,
                threadInput.runtimePolicy?.cwd,
                mcpServerNames,
              );
              const asyncCompaction = yield* backgroundCompactionEnabled;
              const resume = resumeNativeThread(
                nativeThreadId,
                mcpServerNames,
                providerRoute,
                {
                  excludeTurns: true,
                  ...codexThreadRuntimeParams({
                    restrictNative: yield* restrictNative,
                    backgroundCompaction: asyncCompaction,
                    lateBackgroundCompaction: supportsCompactionThreshold,
                    mcpToolRefresh: supportsMcpToolRefresh,
                    threadId: appThreadId,
                    mcpSession,
                    mcpServerNames,
                    planOnlyConfig: providerRoute.planOnlyConfig,
                    ...(threadInput.modelSelection === undefined
                      ? {}
                      : {
                          modelSelection: threadInput.modelSelection,
                          // A loaded thread runs at its load effort; a higher turn/start effort is ignored.
                          reasoningEffort: codexReasoningEffort(
                            adapterOptions.models === undefined ? [] : yield* adapterOptions.models,
                            threadInput.modelSelection,
                          ),
                        }),
                    ...(threadInput.runtimePolicy === undefined
                      ? {}
                      : { runtimePolicy: threadInput.runtimePolicy }),
                  }),
                  ...(threadInput.restartContinuationRunId === undefined ||
                  threadInput.runtimePolicy === undefined
                    ? {}
                    : yield* codexLoadPermissions(threadInput.runtimePolicy)),
                },
                mcpSession?.providerSessionId,
              );
              // Codex resumes an active goal's turns right after the response; own them before it.
              const previousRoot = rootProviderThreads.get(nativeThreadId);
              rootProviderThreads.set(nativeThreadId, threadInput.providerThread);
              // A Stop whose pause Codex rejected keeps its ended load through a reload of the same
              // thread. The goal can still be active, so no new load replaces it, and it counts
              // as not loaded until Codex accepts this load or starts a turn on it.
              const stoppedLoad = restartLoads.get(nativeThreadId);
              const restartLoad =
                stoppedLoad?.ended === true
                  ? stoppedLoad
                  : threadInput.restartContinuationRunId === undefined
                    ? undefined
                    : { runId: threadInput.restartContinuationRunId, loaded: false };
              if (restartLoad === undefined) restartLoads.delete(nativeThreadId);
              else {
                restartLoad.loaded = false;
                restartLoads.set(nativeThreadId, restartLoad);
              }
              goalUpdatesHeld.add(nativeThreadId);
              const response = yield* ensureInitialized.pipe(
                Effect.andThen(appThreadId == null ? resume : reportingResume(appThreadId, resume)),
                withAppServerDeadline("thread/resume"),
                Effect.flatMap(decodeCodexResumeMetadata),
                // Stay registered: a lost or undecodable response may still have resumed the thread.
                Effect.onError(() =>
                  Effect.suspend(() => {
                    if (previousRoot !== undefined) {
                      rootProviderThreads.set(nativeThreadId, previousRoot);
                    }
                    return releaseGoalUpdates(nativeThreadId);
                  }),
                ),
              );
              if (restartLoad !== undefined) restartLoad.loaded = true;
              const resumed = {
                ...threadInput.providerThread,
                providerSessionId: input.providerSessionId,
                providerInstanceId: adapterOptions.instanceId,
                status: "idle",
                nativeThreadRef: {
                  driver: CODEX_PROVIDER,
                  nativeId: response.thread.id,
                  strength: "strong",
                },
                nativeConversationHeadRef: threadInput.providerThread.nativeConversationHeadRef,
                updatedAt: codexTimestamp(response.thread.updatedAt),
              } satisfies OrchestrationV2ProviderThread;
              rootProviderThreads.set(nativeThreadId, resumed);
              yield* releaseGoalUpdates(nativeThreadId);
              return rootProviderThreads.get(nativeThreadId) ?? resumed;
            },
            (effect, threadInput) =>
              effect.pipe(
                Effect.mapError((cause) =>
                  isCodexActiveWriterError(cause)
                    ? new ProviderAdapter.ProviderAdapterThreadInUseError({
                        driver: CODEX_PROVIDER,
                        providerThreadId: threadInput.providerThread.id,
                        detail: CODEX_THREAD_IN_USE_MESSAGE,
                        cause,
                      })
                    : new ProviderAdapter.ProviderAdapterResumeThreadError({
                        driver: CODEX_PROVIDER,
                        providerSessionId: input.providerSessionId,
                        providerThreadId: threadInput.providerThread.id,
                        cause,
                      }),
                ),
              ),
          ),
          codexRoute: Effect.fn("CodexAdapter.codexRoute")(
            function* (routeInput) {
              yield* rejectIfRetired;
              yield* ensureInitialized;
              const { config } = yield* client.request("config/read", {
                ...(routeInput.cwd == null ? {} : { cwd: routeInput.cwd }),
                includeLayers: false,
              });
              return { route: codexRouteKey(config) };
            },
            withAppServerDeadline("config/read"),
            Effect.catchCause((cause) =>
              Effect.logWarning("Could not read the Codex session's route.", { cause }).pipe(
                Effect.as(undefined),
              ),
            ),
          ),
          compactThread: Effect.fn("CodexAdapter.compactThread")(
            function* (turnInput) {
              const threadId = yield* getNativeThreadId(turnInput.providerThread);
              // Compaction spends like a turn, so it reloads for the admitted funding the same way.
              if (
                (loadedFunding.get(threadId) ?? null) !== requestedFunding(turnInput.runtimePolicy)
              ) {
                yield* nativeTurnStartParams(turnInput, []);
              }
              yield* submitNativeTurn(
                turnInput,
                "thread/compact/start",
                Effect.gen(function* () {
                  yield* turnInput.beforeCodexSubmission?.() ?? Effect.void;
                  const acceptance = nativeTurnAcceptances.get(threadId);
                  if (acceptance !== undefined) acceptance.requestSent = true;
                  return yield* client.request("thread/compact/start", { threadId });
                }).pipe(Effect.as(undefined)),
              );
            },
            (effect, turnInput) =>
              effect.pipe(
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterTurnStartError({
                      driver: CODEX_PROVIDER,
                      threadId: turnInput.threadId,
                      providerThreadId: turnInput.providerThread.id,
                      runId: turnInput.runId,
                      cause,
                    }),
                ),
              ),
          ),
          injectHistory: Effect.fn("CodexAdapter.injectHistory")(
            function* (input) {
              const threadId = yield* getNativeThreadId(input.providerThread);
              return yield* client
                .request("thread/inject_items", {
                  threadId,
                  items: historyResponseItems(input.messages, input.context),
                })
                .pipe(
                  Effect.as(true),
                  // Retry only unknown-method errors, which precede history mutation. Transport or payload errors leave delivery ambiguous.
                  Effect.catchTags({
                    CodexAppServerRequestError: (error) =>
                      error.code === -32601 ? Effect.succeed(false) : Effect.fail(error),
                  }),
                );
            },
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterProtocolError({
                  driver: CODEX_PROVIDER,
                  detail: "Failed to inject historical context",
                  cause,
                }),
            ),
          ),
          endRestartLoad: ({ providerThread, runId }) =>
            Effect.suspend(() => {
              const nativeThreadId = providerThread.nativeThreadRef?.nativeId;
              const load = nativeThreadId == null ? undefined : restartLoads.get(nativeThreadId);
              return nativeThreadId == null || load?.runId !== runId
                ? Effect.void
                : endRestartLoad(nativeThreadId, load, true);
            }),
          retryRestartLoad: ({ providerThread, runId, retryRunId }) =>
            Effect.sync(() => {
              const nativeThreadId = providerThread.nativeThreadRef?.nativeId;
              const load = nativeThreadId == null ? undefined : restartLoads.get(nativeThreadId);
              if (nativeThreadId != null && load?.runId === runId && load.ended !== true) {
                restartLoads.set(nativeThreadId, { ...load, runId: retryRunId });
              }
            }),
          resumeTurn: (input) => runtime.startTurn(ProviderAdapter.resumeTurnInput(input)),
          // The fork keeps the full prompt when this CLI cannot attach the text.
          prefersMessageReferences: false,
          canAttachMessageText: (text) =>
            supportsAttachedTexts &&
            Buffer.byteLength(text) <= CODEX_ATTACHED_TEXT_MAX_BYTES &&
            text.search(SKILL_MENTION_PATTERN) === -1,
          supportsRestartSteerReceipts: () => supportsRestartSteerReceipts,
          reportsSteerAcceptance: true,
          startTurn: Effect.fn("CodexAdapter.startTurn")(
            (turnInput: ProviderAdapter.ProviderAdapterTurnInput) => {
              const refused = refuseVariant(turnInput);
              if (refused) return refused;
              const continuation =
                turnInput.restartContinuationOfRunId !== undefined || turnInput.resume === true;
              const goalCommand = !continuation ? parseCodexGoalCommand(turnInput.message) : null;
              if (goalCommand !== null) return runGoalCommand(turnInput, goalCommand);
              const nativeThreadId = turnInput.providerThread.nativeThreadRef?.nativeId;
              return Effect.gen(function* () {
                yield* rejectIfRetired;
                recordThreadInputs(
                  turnInput.threadId,
                  turnInput.modelSelection,
                  turnInput.runtimePolicy,
                );
                const continuesRestartGoal =
                  nativeThreadId != null &&
                  (yield* continuesRestartLoad(turnInput, nativeThreadId));
                const projectedGoal = turnInput.providerThread.goal;
                if (
                  !continuation &&
                  nativeThreadId != null &&
                  projectedGoal?.status === "paused" &&
                  projectedGoal.resumeOnWake === true &&
                  !goalsByNativeThread.has(nativeThreadId)
                ) {
                  const { goal } = yield* client
                    .request("thread/goal/get", { threadId: nativeThreadId })
                    .pipe(withAppServerDeadline("thread/goal/get"));
                  recordNativeGoal(
                    nativeThreadId,
                    goal == null ? null : providerGoalFromCodex(goal),
                    projectedGoal,
                  );
                }
                if (
                  !continuation &&
                  nativeThreadId != null &&
                  goalsPausedForWake.has(nativeThreadId) &&
                  goalsByNativeThread.get(nativeThreadId)?.status === "paused"
                ) {
                  return yield* activateGoal(
                    turnInput,
                    nativeThreadId,
                    toCodexInput(turnInput.message, turnInput.modelSelection.model),
                  );
                }
                yield* startNativeTurn(
                  turnInput,
                  turnInput.resume !== true
                    ? yield* toCodexInput(turnInput.message, turnInput.modelSelection.model)
                    : [],
                  continuesRestartGoal,
                );
              }).pipe(
                // Kept until the turn starts: Codex can report the turn it started on load until then.
                Effect.tap(() =>
                  Effect.sync(() => {
                    if (nativeThreadId != null) restartLoads.delete(nativeThreadId);
                  }),
                ),
                Effect.mapError((cause) =>
                  isCodexActiveWriterError(cause)
                    ? new ProviderAdapter.ProviderAdapterThreadInUseError({
                        driver: CODEX_PROVIDER,
                        providerThreadId: turnInput.providerThread.id,
                        detail: CODEX_THREAD_IN_USE_MESSAGE,
                        cause,
                      })
                    : new ProviderAdapter.ProviderAdapterTurnStartError({
                        driver: CODEX_PROVIDER,
                        threadId: turnInput.threadId,
                        providerThreadId: turnInput.providerThread.id,
                        runId: turnInput.runId,
                        cause,
                      }),
                ),
              );
            },
          ),
          steerTurn: Effect.fn("CodexAdapter.steerTurn")(
            function* (turnInput) {
              const threadId = yield* getNativeThreadId(turnInput.providerThread);
              const latestTurnId = latestRunTurnId(turnInput.providerTurnId);
              const held = heldGoalTurn(turnInput.providerThread, latestTurnId);
              const providerTurnId =
                held === undefined
                  ? latestTurnId
                  : ((yield* Deferred.await(held.hold.next))?.providerTurnId ?? latestTurnId);
              const activeTurn = Array.from((yield* Ref.get(activeTurns)).values()).find(
                (candidate) => candidate.providerTurnId === providerTurnId,
              );
              if (activeTurn === undefined) {
                return yield* toProtocolError(
                  `Provider turn ${turnInput.providerTurnId} is not active and cannot be steered.`,
                );
              }

              // Codex loads skills only from turn/start; turn/steer ignores even a typed skill item.
              // Declining runs the message as the next turn.
              if (
                turnInput.message.text.search(SKILL_MENTION_PATTERN) !== -1 &&
                steerInvokesCodexSkill(
                  turnInput.message.text,
                  yield* readSkillNames(activeTurn.input.runtimePolicy.cwd, turnInput.message.text),
                )
              ) {
                return yield* new ProviderAdapter.ProviderAdapterSteerDeclinedError({
                  driver: CODEX_PROVIDER,
                  providerThreadId: turnInput.providerThread.id,
                  providerTurnId: turnInput.providerTurnId,
                });
              }

              yield* applyServiceTier(threadId, turnInput.modelSelection);
              const codexInput = yield* toCodexInput(
                turnInput.message,
                reroutedTurnModels.get(activeTurn.nativeTurnId) ??
                  activeTurn.input.modelSelection.model,
              );
              // Notes the thread has not been sent go as quoted user input, the way
              // restoreAdditionalContext resends them.
              const sentContext = (yield* Ref.get(additionalContextByThread)).get(threadId);
              const unsentNotes = (turnInput.appContext ?? []).filter(
                (entry) => sentContext?.[entry.key]?.value !== entry.text,
              );
              if (yield* codexPaused) {
                return yield* new ProviderAdapter.ProviderAdapterSteerDeclinedError({
                  driver: CODEX_PROVIDER,
                  providerThreadId: turnInput.providerThread.id,
                  providerTurnId: turnInput.providerTurnId,
                });
              }
              const attachedContext = buildCodexAttachedTextContext(
                turnInput.message.attachedTexts,
              );
              // Register before sending: Codex can record the steer before it answers the request.
              const clientUserMessageId = turnInput.message.messageId;
              const pendingSteers = (activeTurn.pendingSteers ??= new Map());
              const pendingSteer = {
                type: "steer.updated",
                driver: CODEX_PROVIDER,
                threadId: turnInput.threadId,
                runId: turnInput.runId,
                messageId: turnInput.message.messageId,
                status: "pending",
              } satisfies CodexSteerUpdate;
              pendingSteers.set(clientUserMessageId, {
                update: pendingSteer,
                message: turnInput.message,
              });
              yield* emitProviderEvent(pendingSteer);
              yield* client
                .request("turn/steer", {
                  clientUserMessageId,
                  expectedTurnId: activeTurn.nativeTurnId,
                  input: [
                    ...unsentNotes.map((entry) => ({
                      type: "text" as const,
                      text: `<external_${entry.key}>${entry.text}</external_${entry.key}>`,
                    })),
                    ...codexInput,
                  ],
                  threadId,
                  // The map replaces the thread's active entries, so it repeats the turn's own.
                  ...(Object.keys(attachedContext).length === 0
                    ? {}
                    : { additionalContext: { ...sentContext, ...attachedContext } }),
                })
                .pipe(
                  // A steer Codex did not take is not waiting to be read; the caller handles the
                  // failure. One the orchestrator requeues is reported unread instead.
                  Effect.onError(() =>
                    pendingSteers.delete(clientUserMessageId)
                      ? emitProviderEvent({
                          ...pendingSteer,
                          status: turnInput.requeuedIfUnread === true ? "cancelled" : "completed",
                        })
                      : Effect.void,
                  ),
                );
              if (unsentNotes.length > 0) {
                yield* Ref.update(additionalContextByThread, (current) => {
                  const next = new Map(current);
                  next.set(threadId, {
                    ...current.get(threadId),
                    ...Object.fromEntries(
                      unsentNotes.map((entry) => [
                        entry.key,
                        { kind: "untrusted" as const, value: entry.text },
                      ]),
                    ),
                  });
                  return next;
                });
              }
            },
            (effect, turnInput) =>
              effect.pipe(
                Effect.mapError((cause) =>
                  isProviderAdapterSteerDeclinedError(cause)
                    ? cause
                    : new ProviderAdapter.ProviderAdapterSteerRunError({
                        driver: CODEX_PROVIDER,
                        providerThreadId: turnInput.providerThread.id,
                        providerTurnId: turnInput.providerTurnId,
                        cause,
                      }),
                ),
              ),
          ),
          applyThreadTitle: Effect.fn("CodexAdapter.applyThreadTitle")(function* ({
            providerThread,
            title,
          }) {
            const nativeThreadId = providerThread.nativeThreadRef?.nativeId;
            if (nativeThreadId != null) yield* applyThreadName(nativeThreadId, title);
          }),
          applyModelSelection: Effect.fn("CodexAdapter.applyModelSelection")(function* ({
            providerThread,
            modelSelection,
          }) {
            const threadId = providerThread.nativeThreadRef?.nativeId;
            if (threadId == null) return;
            // Codex cannot change a running turn's model, but a capacity retry starts a
            // new turn, which must use the model the thread was switched to meanwhile.
            yield* turnTerminalizationPermit.withPermits(1)(
              Effect.gen(function* () {
                const running = yield* Ref.get(activeTurns);
                const deferred = yield* Ref.get(deferredRootTerminals);
                // A failed root can be waiting for its native children before it enters backoff.
                for (const turn of [
                  ...running.values(),
                  ...Array.from(deferred.values(), (terminal) => terminal.context),
                ]) {
                  if (turn.providerThread.nativeThreadRef?.nativeId === threadId) {
                    turn.appliedModelSelection = modelSelection;
                  }
                }
                const hold = goalHolds.get(threadId);
                if (hold !== undefined) hold.context.appliedModelSelection = modelSelection;
              }),
            );
            yield* applyServiceTier(threadId, modelSelection);
          }),
          checkCompactionLoopRecovery: Effect.fn("CodexAdapter.checkCompactionLoopRecovery")(
            function* (checkInput) {
              const nativeThreadId = yield* getNativeThreadId(checkInput.providerThread);
              if (compactionLoopChecks.has(nativeThreadId)) {
                return { ok: false, reason: "Another check is running." } as const;
              }
              const fiber = yield* acceptanceLock
                .withLock(nativeThreadId, runCompactionLoopCheck(nativeThreadId, checkInput))
                .pipe(Effect.forkIn(scope));
              compactionLoopChecks.set(nativeThreadId, fiber);
              const exit = yield* Fiber.await(fiber).pipe(
                Effect.onInterrupt(() => Fiber.interrupt(fiber)),
                Effect.ensuring(
                  Effect.sync(() => {
                    if (compactionLoopChecks.get(nativeThreadId) === fiber) {
                      compactionLoopChecks.delete(nativeThreadId);
                    }
                  }),
                ),
              );
              if (Exit.isSuccess(exit)) return exit.value;
              return {
                ok: false,
                reason: Cause.hasInterruptsOnly(exit.cause)
                  ? "A new turn started on this thread first."
                  : "Codex could not complete the check.",
              } as const;
            },
          ),
          isThreadArchived: (providerThread) =>
            archivedThreads.has(providerThread.nativeThreadRef?.nativeId ?? ""),
          releaseOnNetworkChange: Effect.succeed(true),
          programReplaced: Effect.suspend(() => programReplaced),
          // Dropping this connection's subscription lets the shared app-server
          // shut the native thread (and its MCP servers) down once it is idle.
          unloadThread: Effect.fn("CodexAdapter.unloadThread")(
            function* (unloadInput) {
              const nativeThreadId = yield* getNativeThreadId(unloadInput.providerThread);
              // Fork: an unload or archive cancels a compaction-loop check and waits for it.
              compactionLoopUnloads.add(nativeThreadId);
              yield* preemptCompactionLoopCheck(nativeThreadId).pipe(
                Effect.ensuring(Effect.sync(() => compactionLoopUnloads.delete(nativeThreadId))),
              );
              sessionApprovals.delete(nativeThreadId);
              // Another writer can take an unloaded thread, so its goal is no longer T3's to pause.
              restartLoads.delete(nativeThreadId);
              // Archive also unloads, inline and without thread/closed; resumeNativeThread
              // unarchives it on the next turn.
              if (unloadInput.archive === true) {
                if (
                  !archivedThreads.has(nativeThreadId) &&
                  !loadedConfig.has(nativeThreadId) &&
                  (yield* wasArchivedByCodex(client.raw, nativeThreadId))
                ) {
                  archivedThreads.add(nativeThreadId);
                }
                if (!archivedThreads.has(nativeThreadId)) {
                  yield* client.request("thread/archive", { threadId: nativeThreadId }).pipe(
                    Effect.tapError((cause) =>
                      Effect.sync(() => {
                        if (
                          cause._tag === "CodexAppServerRequestError" &&
                          /\bno rollout found\b/i.test(cause.errorMessage)
                        ) {
                          archivedThreads.add(nativeThreadId);
                        }
                      }),
                    ),
                  );
                  archivedThreads.add(nativeThreadId);
                }
                mcpSessionByNativeThread.delete(nativeThreadId);
                loadedConfig.delete(nativeThreadId);
                loadedFunding.delete(nativeThreadId);
                loadedNativeCompactLimit.delete(nativeThreadId);
              } else {
                const closing = yield* unsubscribeNativeThread(nativeThreadId);
                if (unloadInput.awaitClosed === true) yield* Deferred.await(closing);
              }
              // No turn/completed arrives for an unloaded thread, so a Stop Codex never
              // confirmed would otherwise keep its turn open for the life of the session.
              yield* endOrphanTurn(nativeThreadId);
              const interrupting = yield* Ref.get(interruptingNativeTurns);
              const completedAt = yield* DateTime.now;
              for (const context of (yield* Ref.get(activeTurns)).values()) {
                if (
                  context.providerThread.id !== unloadInput.providerThread.id ||
                  !interrupting.has(context.nativeTurnId)
                )
                  continue;
                yield* finalizeCodexTurn({
                  context,
                  nativeTurnId: context.nativeTurnId,
                  status: "interrupted",
                  completedAt,
                });
              }
            },
            (effect, unloadInput) =>
              effect.pipe(
                Effect.mapError((cause) =>
                  cause._tag === "ProviderAdapterProtocolError"
                    ? cause
                    : new ProviderAdapter.ProviderAdapterProtocolError({
                        driver: CODEX_PROVIDER,
                        detail: `Failed to unload Codex thread for provider thread ${unloadInput.providerThread.id}`,
                        cause,
                      }),
                ),
              ),
          ),
          interruptTurn: Effect.fn("CodexAdapter.interruptTurn")(
            function* (requestedInput) {
              const { turnInput, goalTurns } = yield* resolveGoalStopTarget(requestedInput);
              const [activeTurnContexts, settledTurnContexts, deferredRoot] =
                yield* turnTerminalizationPermit.withPermits(1)(
                  Effect.gen(function* () {
                    // A failed root waiting for its subagents settles with its
                    // failure, not an overload retry, once Stop ends them.
                    const deferredRoot = yield* Ref.modify(deferredRootTerminals, (current) => {
                      for (const [nativeTurnId, deferred] of current) {
                        if (deferred.context.providerTurnId !== turnInput.providerTurnId) continue;
                        if (deferred.overloadRetry === undefined)
                          return [deferred.context, current];
                        const updated = new Map(current).set(nativeTurnId, {
                          ...deferred,
                          overloadRetry: { ...deferred.overloadRetry, stopped: true },
                        });
                        return [deferred.context, updated];
                      }
                      return [undefined, current];
                    });
                    return [
                      Array.from((yield* Ref.get(activeTurns)).values()),
                      Array.from((yield* Ref.get(settledTurns)).values()),
                      deferredRoot,
                    ] as const;
                  }),
                );
              const activeTurn =
                activeTurnContexts.find(
                  (candidate) => candidate.providerTurnId === turnInput.providerTurnId,
                ) ??
                (turnInput.requestRuntimeRestart === true
                  ? settledTurnContexts.find(
                      (candidate) => candidate.providerThread.id === turnInput.providerThread.id,
                    )
                  : undefined);
              // Finished root turns that still have subagents running, or commands those left behind.
              const outlivedRoots = new Set(
                requestedInput.requestRuntimeRestart === true
                  ? [...activeTurnContexts, ...settledTurnContexts]
                      .filter((context) =>
                        isSubagentOfProviderThread(context, requestedInput.providerThread.id),
                      )
                      .map((context) => rootCodexTurn(context).owner)
                      .filter((owner) => !activeTurnContexts.includes(owner))
                  : [],
              );
              const outlivedItsRoot = (context: ActiveCodexTurnContext) =>
                isSubagentOfProviderThread(context, requestedInput.providerThread.id) &&
                outlivedRoots.has(rootCodexTurn(context).owner);
              // These have no active root turn to confirm Stop for them.
              const outlivingSubagents = activeTurnContexts.filter(outlivedItsRoot);
              const lineageRoots = Array.from(
                new Set([
                  ...(activeTurn === undefined ? [] : [activeTurn]),
                  ...(deferredRoot === undefined ? [] : [deferredRoot]),
                  ...goalTurns,
                  ...outlivingSubagents,
                ]),
              );
              const inLineage = (context: ActiveCodexTurnContext) =>
                lineageRoots.some(
                  (root) => context === root || isDescendantCodexTurn(context, root),
                ) ||
                // Not the whole thread: late cleanup must spare subagents of turns started after Stop.
                outlivedItsRoot(context);
              const interruptTargetContexts = [
                ...(activeTurn === undefined ? [] : [activeTurn]),
                ...activeTurnContexts.filter(
                  (candidate) => candidate !== activeTurn && inLineage(candidate),
                ),
                ...settledTurnContexts.filter(
                  (candidate) =>
                    candidate !== activeTurn &&
                    ((turnInput.requestRuntimeRestart === true &&
                      candidate.providerThread.id === turnInput.providerThread.id) ||
                      inLineage(candidate)),
                ),
              ];
              if (interruptTargetContexts.length === 0) {
                if (turnInput.requestRuntimeRestart === true) return;
                // The exact turn was running when Stop began and settled while it paused the
                // goal, as a capacity failure under Stop does; there is nothing left to stop.
                if (
                  goalTurns.some((context) => context.providerTurnId === turnInput.providerTurnId)
                )
                  return;
                return yield* toProtocolError(
                  `Provider turn ${turnInput.providerTurnId} is not active and cannot be interrupted.`,
                );
              }
              const interruptTargets: Array<{
                readonly context: ActiveCodexTurnContext;
                readonly completion: Deferred.Deferred<void, never>;
              }> = [];
              const trackedInterruptNativeTurnIds = new Set<string>();
              let joinedPendingStop = false;
              // Untraced: runs once per lineage turn inside the interruptTurn span.
              const trackInterruptTarget = Effect.fnUntraced(function* (
                context: ActiveCodexTurnContext,
              ) {
                const fresh = yield* Deferred.make<void>();
                // An earlier Stop may still wait on this turn; replacing its waiter would strand it.
                const completion = yield* Ref.modify(turnWaiters, (current) => {
                  const pending = current.get(context.nativeTurnId);
                  return pending === undefined
                    ? [fresh, new Map(current).set(context.nativeTurnId, fresh)]
                    : [pending, current];
                });
                joinedPendingStop ||= completion !== fresh;
                yield* Ref.update(interruptingNativeTurns, (current) =>
                  new Set(current).add(context.nativeTurnId),
                );
                const target = { context, completion };
                interruptTargets.push(target);
                trackedInterruptNativeTurnIds.add(context.nativeTurnId);
                return target;
              });
              for (const context of interruptTargetContexts) {
                yield* trackInterruptTarget(context);
              }
              const registeredActiveTurns = yield* Ref.get(activeTurns);
              for (const target of interruptTargets) {
                if (registeredActiveTurns.get(target.context.nativeTurnId) !== target.context) {
                  yield* Deferred.succeed(target.completion, undefined);
                }
              }

              const cleanupInterruptState = Effect.gen(function* () {
                yield* Ref.update(turnWaiters, (current) => {
                  const updated = new Map(current);
                  for (const target of interruptTargets) {
                    updated.delete(target.context.nativeTurnId);
                  }
                  return updated;
                });
                yield* Ref.update(interruptingNativeTurns, (current) => {
                  const updated = new Set(current);
                  for (const target of interruptTargets) {
                    updated.delete(target.context.nativeTurnId);
                  }
                  return updated;
                });
                yield* Ref.update(runningCommandItemsByTurn, (current) => {
                  const updated = new Map(current);
                  for (const target of interruptTargets) {
                    if (settledTurnContexts.includes(target.context)) continue;
                    updated.delete(target.context.nativeTurnId);
                  }
                  return updated;
                });
                for (const target of interruptTargets) {
                  yield* syncBackgroundWait(target.context.providerThread);
                }
              });

              const finalizeRemainingInterruptLineage = Effect.gen(function* () {
                while (true) {
                  const newlyDiscovered: Array<ActiveCodexTurnContext> = [];
                  const activeLineage = yield* turnTerminalizationPermit.withPermits(1)(
                    Effect.gen(function* () {
                      const lineage = Array.from((yield* Ref.get(activeTurns)).values()).filter(
                        inLineage,
                      );
                      for (const context of lineage) {
                        if (trackedInterruptNativeTurnIds.has(context.nativeTurnId)) {
                          continue;
                        }
                        yield* trackInterruptTarget(context);
                        newlyDiscovered.push(context);
                      }
                      return lineage;
                    }),
                  );
                  if (activeLineage.length === 0) {
                    return;
                  }
                  if (newlyDiscovered.length > 0) {
                    const completed = yield* Effect.forEach(
                      newlyDiscovered,
                      (context) =>
                        Effect.flatMap(getNativeThreadId(context.providerThread), (threadId) =>
                          client.request("turn/interrupt", {
                            threadId,
                            turnId: context.nativeTurnId,
                          }),
                        ).pipe(
                          Effect.catch((cause) =>
                            Effect.logWarning(
                              "orchestration-v2.codex-remaining-lineage-interrupt-failed",
                              {
                                nativeTurnId: context.nativeTurnId,
                                providerSessionId: input.providerSessionId,
                                cause,
                              },
                            ),
                          ),
                        ),
                      { concurrency: "unbounded", discard: true },
                    ).pipe(Effect.timeoutOption("10 seconds"));
                    if (Option.isNone(completed)) {
                      yield* Effect.logWarning(
                        "orchestration-v2.codex-remaining-lineage-interrupt-timeout",
                        {
                          nativeTurnIds: newlyDiscovered.map((context) => context.nativeTurnId),
                          providerSessionId: input.providerSessionId,
                        },
                      );
                    }
                  }
                  const completedAt = yield* DateTime.now;
                  for (const context of activeLineage) {
                    yield* finalizeCodexTurn({
                      context,
                      nativeTurnId: context.nativeTurnId,
                      status: "interrupted",
                      completedAt,
                    });
                  }
                }
              });

              const interruptLateDescendants = Effect.gen(function* () {
                const activeLineage = yield* turnTerminalizationPermit.withPermits(1)(
                  Effect.gen(function* () {
                    const lineage = Array.from((yield* Ref.get(activeTurns)).values()).filter(
                      (context) =>
                        !lineageRoots.includes(context) &&
                        inLineage(context) &&
                        !trackedInterruptNativeTurnIds.has(context.nativeTurnId),
                    );
                    for (const context of lineage) {
                      yield* trackInterruptTarget(context);
                    }
                    return lineage;
                  }),
                );
                const completed = yield* Effect.forEach(
                  activeLineage,
                  (context) =>
                    Effect.flatMap(getNativeThreadId(context.providerThread), (threadId) =>
                      client.request("turn/interrupt", {
                        threadId,
                        turnId: context.nativeTurnId,
                      }),
                    ),
                  { concurrency: "unbounded", discard: true },
                ).pipe(Effect.timeoutOption("10 seconds"));
                if (Option.isNone(completed)) {
                  yield* Effect.logWarning(
                    "orchestration-v2.codex-late-descendant-interrupt-timeout",
                    {
                      nativeTurnIds: activeLineage.map((context) => context.nativeTurnId),
                      providerSessionId: input.providerSessionId,
                    },
                  );
                }
              });

              const containedTerminalKeys = new Set<string>();
              const attemptedTerminalKeys = new Set<string>();
              const collectTrackedTerminals = Effect.fn("CodexAdapter.collectTrackedTerminals")(
                function* (targets: typeof interruptTargets) {
                  const trackedTerminals = new Map<
                    string,
                    { readonly nativeThreadId: string; readonly processId: string }
                  >();
                  const runningItems = yield* Ref.get(runningCommandItemsByTurn);
                  for (const target of targets) {
                    const nativeThreadId = yield* getNativeThreadId(target.context.providerThread);
                    const items = runningItems.get(target.context.nativeTurnId);
                    for (const item of items?.values() ?? []) {
                      if (item.processId !== undefined) {
                        trackedTerminals.set(`${nativeThreadId}:${item.processId}`, {
                          nativeThreadId,
                          processId: item.processId,
                        });
                      }
                    }
                  }
                  return trackedTerminals;
                },
              );
              const terminateTrackedTerminals = Effect.fn("CodexAdapter.terminateTrackedTerminals")(
                function* (targets: typeof interruptTargets) {
                  const trackedTerminals = yield* collectTrackedTerminals(targets);
                  const pendingTerminals = Array.from(trackedTerminals.entries())
                    .filter(([key]) => !containedTerminalKeys.has(key))
                    .sort(
                      ([leftKey], [rightKey]) =>
                        Number(attemptedTerminalKeys.has(leftKey)) -
                        Number(attemptedTerminalKeys.has(rightKey)),
                    );
                  return yield* Effect.forEach(
                    pendingTerminals,
                    ([key, { nativeThreadId, processId }]) =>
                      Effect.gen(function* () {
                        attemptedTerminalKeys.add(key);
                        yield* terminateBackgroundTerminal(nativeThreadId, processId);
                        containedTerminalKeys.add(key);
                      }).pipe(
                        Effect.as({ success: true as const }),
                        Effect.catch((error) => Effect.succeed({ success: false as const, error })),
                      ),
                  );
                },
              );
              const settleInterruptedLineage = Effect.gen(function* () {
                yield* interruptLateDescendants;
                yield* finalizeRemainingInterruptLineage;

                const terminationResults = yield* terminateTrackedTerminals(interruptTargets);
                const failedTermination = terminationResults.find((result) => !result.success);
                if (failedTermination !== undefined && !failedTermination.success) {
                  return yield* failedTermination.error;
                }
                yield* turnTerminalizationPermit.withPermits(1)(
                  Effect.gen(function* () {
                    const completedAt = yield* DateTime.now;
                    for (const target of interruptTargets) {
                      const context = target.context;
                      if ((yield* Ref.get(settledTurns)).get(context.nativeTurnId) !== context)
                        continue;
                      yield* terminalizeRunningCommandItems(
                        context,
                        context.nativeTurnId,
                        "interrupted",
                        completedAt,
                      );
                      yield* terminalizeRunningDynamicTools(
                        context,
                        context.nativeTurnId,
                        "interrupted",
                        completedAt,
                        true,
                      );
                      yield* terminalizeMcpCaptures(context, context.nativeTurnId);
                      yield* Ref.update(runningCommandItemsByTurn, (current) => {
                        const updated = new Map(current);
                        updated.delete(context.nativeTurnId);
                        return updated;
                      });
                      yield* syncBackgroundWait(context.providerThread);
                      yield* clearImageWork(context);
                      yield* releaseSettledTurnIfIdle(context.nativeTurnId);
                    }
                  }),
                );
              });
              // Codex may still be working, so a root stays open and marked interrupting.
              // Whatever ends it later (Codex, Force stop) settles the rest of this Stop.
              const deferToActiveRoots = Effect.gen(function* () {
                const registered = yield* Ref.get(activeTurns);
                const roots = interruptTargets.filter(
                  ({ context }) =>
                    lineageRoots.includes(context) &&
                    registered.get(context.nativeTurnId) === context,
                );
                if (roots.length === 0) return false;
                for (const { context } of roots) {
                  yield* Effect.logWarning("orchestration-v2.codex-interrupt-timeout", {
                    providerSessionId: input.providerSessionId,
                    providerThreadId: context.providerThread.id,
                    providerTurnId: context.providerTurnId,
                    nativeTurnId: context.nativeTurnId,
                  });
                }
                yield* Effect.forEach(roots, (target) => Deferred.await(target.completion), {
                  concurrency: "unbounded",
                  discard: true,
                }).pipe(
                  Effect.andThen(settleInterruptedLineage),
                  Effect.catchCause((cause) =>
                    Cause.hasInterruptsOnly(cause)
                      ? Effect.void
                      : Effect.logWarning("orchestration-v2.codex-late-stop-settle-failed", {
                          providerSessionId: input.providerSessionId,
                          cause,
                        }),
                  ),
                  Effect.ensuring(cleanupInterruptState),
                  Effect.forkIn(scope),
                );
                return true;
              });

              const unconfirmed = yield* Effect.gen(function* () {
                for (const target of interruptTargets) {
                  const context = target.context;
                  // Null start timestamps ACK queued turns; interruption must wait for turn/started.
                  if (context.nativeStartReady !== undefined) {
                    const ready = yield* Deferred.await(context.nativeStartReady).pipe(
                      Effect.timeoutOption("10 seconds"),
                    );
                    if (Option.isNone(ready)) {
                      return yield* toProtocolError(
                        "Codex did not start the queued turn within 10 seconds; Stop could not be delivered.",
                      );
                    }
                  }
                  if ((yield* Ref.get(activeTurns)).get(context.nativeTurnId) !== context) {
                    continue;
                  }
                  yield* client.request("turn/interrupt", {
                    threadId: yield* getNativeThreadId(context.providerThread),
                    turnId: context.nativeTurnId,
                  });
                }
                const [, completed] = yield* Effect.all(
                  [
                    terminateTrackedTerminals(interruptTargets),
                    Effect.forEach(
                      interruptTargets,
                      (target) => Deferred.await(target.completion),
                      { concurrency: "unbounded", discard: true },
                    ).pipe(Effect.timeoutOption(CODEX_STOP_CONFIRM_TIMEOUT_MS)),
                  ],
                  { concurrency: "unbounded" },
                );
                if (Option.isSome(completed) || !(yield* deferToActiveRoots)) {
                  yield* settleInterruptedLineage;
                  return false;
                }
                return true;
              }).pipe(
                Effect.onExit((exit) => {
                  if (Exit.isSuccess(exit)) return exit.value ? Effect.void : cleanupInterruptState;
                  const abandon = finalizeRemainingInterruptLineage.pipe(
                    Effect.ensuring(cleanupInterruptState),
                  );
                  // Neither a caller's deadline nor a failed retry of a pending Stop confirms
                  // that the turn ended. Subagents that outlive their root have no root to confirm it.
                  return Cause.hasInterruptsOnly(exit.cause) ||
                    joinedPendingStop ||
                    outlivingSubagents.length > 0
                    ? Effect.flatMap(deferToActiveRoots, (deferred) =>
                        deferred ? Effect.void : abandon,
                      )
                    : abandon;
                }),
              );
              if (unconfirmed) {
                return yield* new ProviderAdapter.ProviderAdapterInterruptTimeoutError({
                  driver: CODEX_PROVIDER,
                  providerThreadId: turnInput.providerThread.id,
                  providerTurnId: turnInput.providerTurnId,
                  timeoutMs: CODEX_STOP_CONFIRM_TIMEOUT_MS,
                });
              }
            },
            (effect, requestedInput) =>
              Effect.acquireUseRelease(
                Effect.sync(() => {
                  const nativeThreadId = requestedInput.providerThread.nativeThreadRef?.nativeId;
                  if (nativeThreadId != null)
                    goalStops.set(nativeThreadId, (goalStops.get(nativeThreadId) ?? 0) + 1);
                  return nativeThreadId;
                }),
                () => effect,
                (nativeThreadId) =>
                  Effect.sync(() => {
                    if (nativeThreadId == null) return;
                    const stops = (goalStops.get(nativeThreadId) ?? 1) - 1;
                    if (stops > 0) goalStops.set(nativeThreadId, stops);
                    else goalStops.delete(nativeThreadId);
                  }),
              ).pipe(
                Effect.mapError((cause) =>
                  cause._tag === "ProviderAdapterInterruptTimeoutError"
                    ? cause
                    : new ProviderAdapter.ProviderAdapterInterruptError({
                        driver: CODEX_PROVIDER,
                        providerThreadId: requestedInput.providerThread.id,
                        providerTurnId: requestedInput.providerTurnId,
                        cause,
                      }),
                ),
              ),
          ),
          respondToRuntimeRequest: Effect.fn("CodexAdapter.respondToRuntimeRequest")(
            function* (requestInput) {
              const pending = (yield* Ref.get(pendingRuntimeRequests)).get(
                String(requestInput.requestId),
              );
              if (pending === undefined) {
                return yield* new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
                  driver: CODEX_PROVIDER,
                  requestId: requestInput.requestId,
                  cause: toProtocolError(
                    `No pending Codex runtime request ${requestInput.requestId}.`,
                  ),
                });
              }
              if (pending.type === "user_input") {
                if (requestInput.answers === undefined) {
                  return yield* new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
                    driver: CODEX_PROVIDER,
                    requestId: requestInput.requestId,
                    cause: toProtocolError(
                      `Codex user input request ${requestInput.requestId} requires answers.`,
                    ),
                  });
                }
                yield* Deferred.succeed(pending.answers, requestInput.answers);
                return;
              }
              if (requestInput.decision === undefined) {
                return yield* new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
                  driver: CODEX_PROVIDER,
                  requestId: requestInput.requestId,
                  cause: toProtocolError(
                    `Codex ${pending.requestKind} request ${requestInput.requestId} requires an approval decision.`,
                  ),
                });
              }
              yield* Deferred.succeed(pending.decision, requestInput.decision);
            },
            (effect, requestInput) =>
              effect.pipe(
                Effect.mapError((cause) =>
                  isProviderAdapterRuntimeRequestResponseError(cause)
                    ? cause
                    : new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
                        driver: CODEX_PROVIDER,
                        requestId: requestInput.requestId,
                        cause,
                      }),
                ),
              ),
          ),
          uploadFeedback: Effect.fn("CodexAdapter.uploadFeedback")(
            function* (feedbackInput) {
              const threadId = yield* getNativeThreadId(feedbackInput.providerThread);
              const response = yield* ensureInitialized.pipe(
                Effect.andThen(
                  client.request("feedback/upload", {
                    classification: "bug",
                    includeLogs: true,
                    ...(feedbackInput.reason ? { reason: feedbackInput.reason } : {}),
                    threadId,
                  }),
                ),
              );
              return { feedbackId: response.threadId };
            },
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterProtocolError({
                  driver: CODEX_PROVIDER,
                  detail: "Failed to upload Codex thread feedback.",
                  payload: cause,
                }),
            ),
          ),
          mcpApps,
          mcpSignIn: {
            // Codex reconnects every loaded thread's servers from their config, the thread-level
            // gateway entries included.
            reconnect: Effect.fn("CodexAdapter.mcpSignIn.reconnect")(function* ({ server }) {
              yield* ensureInitialized.pipe(
                Effect.andThen(client.request("config/mcpServer/reload", undefined)),
                Effect.mapError(
                  () =>
                    // oxlint-disable-next-line t3code/require-error-cause -- RPC wire error with no cause field; clients show only this detail
                    new ProviderMcpSignInError({
                      server,
                      detail: `Signed in, but ${server} didn't reconnect. Restart the agent session to use it.`,
                    }),
                ),
              );
            }),
            start: Effect.fn("CodexAdapter.mcpSignIn.start")(
              function* ({ providerThread, server }) {
                const threadId = yield* getNativeThreadId(providerThread);
                // A notice can outlive its problem, as when another client signed the server in.
                const status = yield* ensureInitialized.pipe(
                  Effect.andThen(
                    withLoadedThread(
                      providerThread,
                      threadId,
                      client.request("mcpServerStatus/list", {
                        serverName: server,
                        threadId,
                        detail: "toolsAndAuthOnly",
                      }),
                    ),
                  ),
                  Effect.orElseSucceed(() => ({ data: [] })),
                );
                if (status.data.some((entry) => entry.runtimeStatus === "connected")) {
                  return { authorizationUrl: null };
                }
                // With the thread, Codex reconnects the server there once the sign-in succeeds.
                const { authorizationUrl } = yield* ensureInitialized.pipe(
                  Effect.andThen(
                    withLoadedThread(
                      providerThread,
                      threadId,
                      client.request("mcpServer/oauth/login", { name: server, threadId }),
                    ),
                  ),
                );
                const params = yield* Effect.try({
                  try: () => new URL(authorizationUrl).searchParams,
                  catch: () =>
                    new ProviderMcpSignInError({
                      server,
                      detail: `Codex returned a sign-in page for ${server} that T3 Code can't open.`,
                    }),
                });
                const redirectUri = params.get("redirect_uri");
                const state = params.get("state");
                if (redirectUri !== null && state !== null) {
                  mcpSignIns.set(server, {
                    redirectUri,
                    state,
                    succeeded: yield* Deferred.make<boolean>(),
                  });
                }
                return { authorizationUrl };
              },
              Effect.mapError((cause) =>
                isProviderMcpSignInError(cause)
                  ? cause
                  : new ProviderAdapter.ProviderAdapterProtocolError({
                      driver: CODEX_PROVIDER,
                      detail: "Failed to start a Codex MCP sign-in.",
                      payload: cause,
                    }),
              ),
            ),
            complete: Effect.fn("CodexAdapter.mcpSignIn.complete")(function* ({
              server,
              callbackUrl,
            }) {
              const fail = (detail: string) => new ProviderMcpSignInError({ server, detail });
              const signIn = mcpSignIns.get(server);
              if (signIn === undefined) return yield* fail(`Start the sign-in to ${server} again.`);
              // A browser on this machine may already have opened Codex's callback page.
              let delivered = true;
              if (!(yield* Deferred.isDone(signIn.succeeded))) {
                const callback = yield* Effect.try({
                  try: () => oauthCallbackUrl(callbackUrl, signIn.redirectUri, signIn.state),
                  catch: () =>
                    fail(
                      "That address isn't from this sign-in. Paste the address your browser went to after you approved.",
                    ),
                });
                if (!LOOPBACK_HOSTNAMES.has(callback.hostname)) {
                  return yield* fail(
                    `Codex takes this sign-in at ${callback.host}. Finish it in a browser that can reach that address.`,
                  );
                }
                // Codex listens on the machine it runs on, which may not be the browser's. Its
                // listener closes once a browser reached it, so a refused request can still win.
                delivered = yield* HttpClient.get(callback).pipe(
                  Effect.provide(FetchHttpClient.layer),
                  Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
                  Effect.provideService(HttpClient.TracerPropagationEnabled, false),
                  Effect.timeout("10 seconds"),
                  Effect.as(true),
                  Effect.orElseSucceed(() => false),
                );
              }
              const succeeded = yield* Deferred.await(signIn.succeeded).pipe(
                Effect.timeoutOrElse({
                  duration: delivered ? "30 seconds" : "2 seconds",
                  orElse: () =>
                    Effect.fail(
                      fail(
                        delivered
                          ? `Codex didn't finish the sign-in to ${server}. Start again.`
                          : `Codex didn't take the sign-in to ${server}. Start again.`,
                      ),
                    ),
                }),
              );
              // A newer start may have replaced this sign-in while it finished.
              if (mcpSignIns.get(server) === signIn) mcpSignIns.delete(server);
              if (!succeeded) {
                return yield* fail(`${server} didn't accept the sign-in. Start again.`);
              }
            }),
          },
          readThreadSnapshot: Effect.fn("CodexAdapter.readThreadSnapshot")(
            function* (threadInput) {
              const threadId = yield* getNativeThreadId(threadInput.providerThread);
              const response = yield* ensureInitialized.pipe(
                Effect.andThen(client.request("thread/read", { threadId, includeTurns: true })),
              );
              return {
                providerThread: {
                  ...threadInput.providerThread,
                  nativeThreadRef: {
                    driver: CODEX_PROVIDER,
                    nativeId: response.thread.id,
                    strength: "strong" as const,
                  },
                  nativeConversationHeadRef: threadInput.providerThread.nativeConversationHeadRef,
                  updatedAt: codexTimestamp(response.thread.updatedAt),
                },
                messages: [],
                runtimeRequests: [],
                providerPayload: response.thread,
              };
            },
            (effect, threadInput) =>
              effect.pipe(
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
                      driver: CODEX_PROVIDER,
                      providerThreadId: threadInput.providerThread.id,
                      cause,
                    }),
                ),
              ),
          ),
          rollbackThread: Effect.fn("CodexAdapter.rollbackThread")(
            function* (threadInput) {
              const threadId = yield* getNativeThreadId(threadInput.providerThread);
              const rollbackTurns = yield* resolveCodexRollbackTurns(threadInput);
              const numTurns = rollbackTurns.length;
              const nativeConversationHeadRef =
                threadInput.target.type === "provider_turn"
                  ? threadInput.target.providerTurn.nativeTurnRef
                  : null;
              if (numTurns === 0) {
                return {
                  providerThread: {
                    ...threadInput.providerThread,
                    nativeConversationHeadRef,
                    status: "idle" as const,
                  },
                  messages: [],
                  runtimeRequests: [],
                };
              }
              const keptNativeTurnId = nativeConversationHeadRef?.nativeId ?? null;
              const nativeTurnIds = rollbackTurns.flatMap(
                (turn) => turn.nativeTurnRef?.nativeId ?? [],
              );
              if (keptNativeTurnId === null && nativeTurnIds.length === 0) {
                return yield* new ProviderAdapter.ProviderAdapterRollbackThreadError({
                  driver: CODEX_PROVIDER,
                  providerThreadId: threadInput.providerThread.id,
                  cause: `Cannot roll back Codex thread ${threadId}: no recorded native turn IDs are available for the turns being removed.`,
                });
              }
              // Subagents can outlive the parent turn that spawned them; reverting only the
              // parent would leave them running commands against the restored workspace.
              // Loop so subagents that register while interrupts are in flight are stopped too.
              const stoppedSubagentTurns = new Set<ActiveCodexTurnContext>();
              const markedInterruptingNativeTurns = new Set<string>();
              yield* Effect.gen(function* () {
                while (true) {
                  const runningSubagentTurns = Array.from(
                    (yield* Ref.get(activeTurns)).values(),
                  ).filter(
                    (context) =>
                      !stoppedSubagentTurns.has(context) &&
                      isSubagentOfProviderThread(context, threadInput.providerThread.id),
                  );
                  if (runningSubagentTurns.length === 0) return;
                  // A child that completes before its interrupt lands must not wake the parent.
                  yield* Ref.update(interruptingNativeTurns, (current) => {
                    const updated = new Set(current);
                    for (const context of runningSubagentTurns) {
                      if (updated.has(context.nativeTurnId)) continue;
                      updated.add(context.nativeTurnId);
                      markedInterruptingNativeTurns.add(context.nativeTurnId);
                    }
                    return updated;
                  });
                  const interrupted = yield* Effect.forEach(
                    runningSubagentTurns,
                    (context) =>
                      Effect.flatMap(
                        getNativeThreadId(context.providerThread),
                        (subagentThreadId) =>
                          client.request("turn/interrupt", {
                            threadId: subagentThreadId,
                            turnId: context.nativeTurnId,
                          }),
                      ).pipe(
                        // Codex rejects the interrupt when the turn ended on its own meanwhile.
                        Effect.catch((cause) =>
                          Ref.get(activeTurns).pipe(
                            Effect.flatMap((turns) =>
                              turns.get(context.nativeTurnId) === context
                                ? Effect.fail(cause)
                                : Effect.void,
                            ),
                          ),
                        ),
                      ),
                    { concurrency: "unbounded", discard: true },
                  ).pipe(Effect.timeoutOption("10 seconds"));
                  if (Option.isNone(interrupted)) {
                    return yield* toProtocolError(
                      "Codex did not confirm stopping the thread's running subagents within 10 seconds; rollback was not applied.",
                    );
                  }
                  // Codex leaves a turn's unified exec commands running after turn/interrupt.
                  const runningItems = yield* Ref.get(runningCommandItemsByTurn);
                  for (const context of runningSubagentTurns) {
                    const subagentThreadId = yield* getNativeThreadId(context.providerThread);
                    for (const item of runningItems.get(context.nativeTurnId)?.values() ?? []) {
                      if (item.processId === undefined) continue;
                      yield* terminateBackgroundTerminal(subagentThreadId, item.processId);
                    }
                  }
                  const completedAt = yield* DateTime.now;
                  for (const context of runningSubagentTurns) {
                    stoppedSubagentTurns.add(context);
                    yield* finalizeCodexTurn({
                      context,
                      nativeTurnId: context.nativeTurnId,
                      status: "interrupted",
                      completedAt,
                    });
                  }
                }
              }).pipe(
                Effect.ensuring(
                  Effect.all([
                    Ref.update(interruptingNativeTurns, (current) => {
                      const updated = new Set(current);
                      for (const nativeTurnId of markedInterruptingNativeTurns) {
                        updated.delete(nativeTurnId);
                      }
                      return updated;
                    }),
                    // finalizeCodexTurn keeps these while the turn is marked interrupting.
                    Ref.update(runningCommandItemsByTurn, (current) => {
                      const updated = new Map(current);
                      for (const context of stoppedSubagentTurns) {
                        if (markedInterruptingNativeTurns.has(context.nativeTurnId)) {
                          updated.delete(context.nativeTurnId);
                        }
                      }
                      return updated;
                    }),
                  ]),
                ),
              );
              const { historyMode, loaded, cwd } = yield* ensureInitialized.pipe(
                Effect.andThen(readCodexThreadHistoryMetadata(client.raw, threadId)),
              );
              if (historyMode !== "paginated") {
                return yield* new ProviderAdapter.ProviderAdapterRollbackThreadError({
                  driver: CODEX_PROVIDER,
                  providerThreadId: threadInput.providerThread.id,
                  cause: `Cannot roll back Codex thread ${threadId}: the thread uses legacy history, which Codex 0.156 cannot revert.`,
                });
              }
              // thread/revert requires the thread loaded in this app-server.
              if (!loaded) {
                yield* resumeSavedThread(threadInput.providerThread, threadId, {
                  ...(threadInput.modelSelection === undefined
                    ? {}
                    : { modelSelection: threadInput.modelSelection }),
                  ...(threadInput.runtimePolicy === undefined
                    ? {}
                    : { runtimePolicy: threadInput.runtimePolicy }),
                  savedCwd: { cwd },
                });
              }
              const response = yield* ensureInitialized.pipe(
                Effect.andThen(
                  keptNativeTurnId === null
                    ? revertCodexThreadFromKnownTurns(client, threadId, nativeTurnIds)
                    : revertCodexThreadAfterTurn(client, threadId, keptNativeTurnId, numTurns),
                ),
              );
              turnTokenUsageByThread.delete(threadId);
              return {
                providerThread: {
                  ...threadInput.providerThread,
                  nativeThreadRef: {
                    driver: CODEX_PROVIDER,
                    nativeId: response.thread.id,
                    strength: "strong" as const,
                  },
                  nativeConversationHeadRef,
                  status: "idle" as const,
                  updatedAt: codexTimestamp(response.thread.updatedAt),
                },
                messages: [],
                runtimeRequests: [],
                providerPayload: response.thread,
              };
            },
            (effect, threadInput) =>
              effect.pipe(
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterRollbackThreadError({
                      driver: CODEX_PROVIDER,
                      providerThreadId: threadInput.providerThread.id,
                      cause,
                    }),
                ),
              ),
          ),
          forkThread: Effect.fn("CodexAdapter.forkThread")(
            function* (threadInput) {
              const threadId = yield* getNativeThreadId(threadInput.sourceProviderThread);
              const boundary = yield* resolveCodexForkBoundary(threadInput);
              recordThreadInputs(
                threadInput.targetThreadId,
                threadInput.modelSelection,
                threadInput.runtimePolicy,
              );
              const { mcpServerNames, providerRoute } = yield* readThreadConfig(
                threadInput.runtimePolicy?.cwd,
                threadInput.runtimePolicy,
              );
              const mcpSession = yield* readThreadMcpSession(
                threadInput.targetThreadId,
                threadInput.runtimePolicy?.cwd,
                mcpServerNames,
              );
              const forkBackgroundCompaction = yield* backgroundCompactionEnabled;
              const params = codexThreadRuntimeParams({
                restrictNative: yield* restrictNative,
                backgroundCompaction: forkBackgroundCompaction,
                lateBackgroundCompaction: supportsCompactionThreshold,
                mcpToolRefresh: supportsMcpToolRefresh,
                threadId: threadInput.targetThreadId,
                mcpSession,
                mcpServerNames,
                planOnlyConfig: providerRoute.planOnlyConfig,
                ...(threadInput.modelSelection === undefined
                  ? {}
                  : {
                      modelSelection: threadInput.modelSelection,
                      reasoningEffort: codexReasoningEffort(
                        adapterOptions.models === undefined ? [] : yield* adapterOptions.models,
                        threadInput.modelSelection,
                      ),
                    }),
                ...(threadInput.runtimePolicy === undefined
                  ? {}
                  : { runtimePolicy: threadInput.runtimePolicy }),
              });
              // Recheck after initialization and again if an archived thread is retried.
              const fork = Effect.gen(function* () {
                const denial = yield* lowMode.forkDenial(threadInput.agentInitiated);
                if (denial)
                  return yield* new ProviderAdapter.ProviderAdapterProtocolError({
                    driver: CODEX_PROVIDER,
                    detail: denial,
                  });
                return yield* client.request("thread/fork", {
                  threadId,
                  excludeTurns: true,
                  ...providerRoute.providerOverride,
                  ...(boundary.lastTurnId === undefined ? {} : { lastTurnId: boundary.lastTurnId }),
                  ...params,
                });
              });
              const response = yield* ensureInitialized.pipe(
                Effect.andThen(
                  fork.pipe(
                    Effect.catchTags({
                      CodexAppServerRequestError: (cause) =>
                        /\bsession \S+ is archived\b|\bcodex unarchive\b/i.test(cause.errorMessage)
                          ? client.raw.request("thread/unarchive", { threadId }).pipe(
                              Effect.tap(() => Effect.sync(() => archivedThreads.delete(threadId))),
                              Effect.andThen(fork),
                            )
                          : Effect.fail(cause),
                    }),
                  ),
                ),
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterForkThreadError({
                      driver: CODEX_PROVIDER,
                      providerThreadId: threadInput.sourceProviderThread.id,
                      cause,
                    }),
                ),
              );
              mcpSessionByNativeThread.set(response.thread.id, mcpSession?.providerSessionId);
              loadedFunding.set(response.thread.id, fundingFromConfig(params.config));
              loadedNativeCompactLimit.set(
                response.thread.id,
                nativeCompactLimitFromConfig(params.config),
              );
              recordLoad(
                response.thread.id,
                mcpServerNames,
                forkBackgroundCompaction,
                params.config["features.multi_agent"] === false,
                mcpSession !== undefined,
                providerRoute,
              );
              let forkedThread = response.thread;
              if (boundary.rollbackTurnCount > 0) {
                const { historyMode } = yield* ensureInitialized.pipe(
                  Effect.andThen(readCodexThreadHistoryMetadata(client.raw, response.thread.id)),
                );
                if (historyMode !== "paginated") {
                  return yield* new ProviderAdapter.ProviderAdapterForkThreadError({
                    driver: CODEX_PROVIDER,
                    providerThreadId: threadInput.sourceProviderThread.id,
                    cause: `Cannot fork Codex thread ${threadId} at provider turn ${threadInput.providerTurnId}: the source turn has no native Codex turn reference, and the forked thread uses legacy history which Codex 0.156 cannot revert.`,
                  });
                }
                forkedThread = (yield* ensureInitialized.pipe(
                  Effect.andThen(
                    revertCodexThread(client, response.thread.id, boundary.rollbackTurnCount),
                  ),
                  Effect.mapError(
                    (cause) =>
                      new ProviderAdapter.ProviderAdapterForkThreadError({
                        driver: CODEX_PROVIDER,
                        providerThreadId: threadInput.sourceProviderThread.id,
                        cause,
                      }),
                  ),
                )).thread;
              }
              return providerThreadFromCodexThread({
                appThreadId: threadInput.targetThreadId,
                idAllocator,
                ownerNodeId: threadInput.ownerNodeId ?? null,
                providerSessionId: input.providerSessionId,
                providerInstanceId: adapterOptions.instanceId,
                thread: forkedThread,
                forkedFrom: {
                  providerThreadId: threadInput.sourceProviderThread.id,
                  ...(threadInput.providerTurnId === undefined
                    ? {}
                    : { providerTurnId: threadInput.providerTurnId }),
                },
              });
            },
            (effect, threadInput) =>
              effect.pipe(
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterForkThreadError({
                      driver: CODEX_PROVIDER,
                      providerThreadId: threadInput.sourceProviderThread.id,
                      cause,
                    }),
                ),
              ),
          ),
        };
        if (settings !== undefined) {
          yield* settings.streamChanges.pipe(
            Stream.map((value) => value.codexPaused),
            Stream.changes,
            Stream.filter((paused) => paused),
            Stream.runForEach(() =>
              Effect.forEach(
                goalsByNativeThread,
                ([threadId, goal]) =>
                  goal?.status === "active" ? pauseNativeGoal(threadId) : Effect.void,
                { concurrency: "unbounded", discard: true },
              ),
            ),
            Effect.forkIn(scope),
          );
        }
        return runtime;
      },
      (effect, input) =>
        effect.pipe(
          Effect.mapError(
            (cause) =>
              new ProviderAdapter.ProviderAdapterOpenSessionError({
                driver: CODEX_PROVIDER,
                providerSessionId: input.providerSessionId,
                cause,
              }),
          ),
        ),
    ),
  });
});
