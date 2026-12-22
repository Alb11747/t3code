import {
  ClaudeKeepWarmAccountReleaseError,
  ClaudeKeepWarmAccountReleaseInput,
  ClaudeKeepWarmAccountReleaseResult,
  ClaudeKeepWarmAction,
  ClaudeKeepWarmActionError,
  ClaudeKeepWarmActionInput,
  OrchestratorMcpEnvironmentTarget,
  OrchestratorMcpFailure,
  ThreadAccountError,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as Orchestrator from "../../../orchestration-v2/Orchestrator.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as ThreadAccountService from "../../../usage/ThreadAccountService.fork.ts";

/** Fork: the keep-warm stall banner's actions, for agents. */
const ThreadStallActionTool = Tool.make("t3_thread_stall_action", {
  description:
    "Act on a Claude turn the quota router has stalled or held. Read stalled or held in t3_thread_list/read; routerReason is the router's reason (protected_reserve: its reserve; short_cap: a short-session cap). Choose by the wait. Held for protected_reserve or short_cap: switch with account to one that has quota (t3_usage lists accounts and quota) or pause; allow_fallback, compact and release (unless the hold shows usageHoldOverride) are refused. Held with waitingForAccount (a pin waiting for its spent account): use allow_fallback (alias stop_waiting), never release (if the hold shows usageHoldOverride, it runs on the spent account); allow_fallback lets the router use another account until resetAt (an hour when resetAt is null), then the pin waits again; T3 refuses it when no other account has quota. Stalled (warm): release, restore (ends a release), compact, switch or pause; release lasts until resetAt by default. When a wait shows usageHoldOverride: true (a field to read, not an argument), release runs now without changing the pin, until the current blocking reset by default (unknown reset fails). For an explicit expiry choose one of expiresAt (ISO), forMinutes (1-10080) or permanent: true. Optional tier priority or full (default), maxUsedPercent 0-100 inclusive for both windows and, only with maxUsedPercent, scope account (default) or overall (weighted Claude capacity). Above the ceiling ordinary policy applies. For retries reuse requestId (UUID) and identical absolute expiry; it may hit the provider's limit, and restore ends it early. Switch with account (email or alias) moves the conversation directly and rewrites its cache. When the user explicitly asks to switch an account-bound conversation, pass dropThinking: true to switch anyway, and say in your reply that earlier thinking was dropped. The explicit request is confirmation. Compact with account is the opt-in alternative to switch: it compacts on the warm account first and then moves the thread there (accountMove pending), so the new account writes only the summary. Pause ends the turn as a usage limit and resumes it at the known reset. To snooze instead, use t3_thread_organize.",
  parameters: Schema.Struct({
    environmentId: OrchestratorMcpEnvironmentTarget,
    ...ClaudeKeepWarmActionInput.fields,
    account: Schema.optional(TrimmedNonEmptyString),
    dropThinking: Schema.optional(Schema.Boolean),
  }),
  success: Schema.Struct({
    threadId: ThreadId,
    action: ClaudeKeepWarmAction,
    /** Compact with account: pending until the compaction runs, or applied at once. */
    accountMove: Schema.optional(Schema.Literals(["pending", "applied"])),
    /** The choice was saved, but the router's control API could not confirm the pin. */
    accountWarning: Schema.optional(Schema.String),
  }),
  failure: Schema.Union([OrchestratorMcpFailure, ClaudeKeepWarmActionError, ThreadAccountError]),
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    Orchestrator.OrchestratorV2,
    ThreadAccountService.ThreadAccounts,
  ],
})
  .annotate(Tool.Title, "Act on a stalled thread")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true);

/** Fork: Run now for every held turn on one hub account. */
const AccountRunNowTool = Tool.make("t3_account_run_now", {
  description:
    "Run now for every Claude turn one hub account stalls or holds: each gets t3_thread_stall_action release with these options (default: until its reset). t3_usage names the account (email or alias) and, beside held, its hub (sourceId). Pins, idle threads and other accounts stay; so do pins waiting for a spent account and holds without usageHoldOverride. skipped and failed say why. Only when asked to run that account's held work.",
  parameters: ClaudeKeepWarmAccountReleaseInput,
  success: ClaudeKeepWarmAccountReleaseResult,
  failure: Schema.Union([OrchestratorMcpFailure, ClaudeKeepWarmAccountReleaseError]),
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    Orchestrator.OrchestratorV2,
    ThreadAccountService.ThreadAccounts,
  ],
})
  .annotate(Tool.Title, "Run an account's held threads now")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true);

export const StallToolkit = Toolkit.make(ThreadStallActionTool, AccountRunNowTool);
