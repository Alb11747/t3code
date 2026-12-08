import {
  ClaudeKeepWarmAction,
  ClaudeKeepWarmActionError,
  ClaudeKeepWarmActionInput,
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
    "Act on a Claude turn held by the quota router. Read stalled or accountHold in t3_thread_list/read. protectedReserve indicates the router's reserve, reason short_cap indicates a short-session cap, aheadOfPace indicates pacing (resetAt is when the account is back on pace), and waitingForAccount indicates a pin set to wait for the chosen account. If usageHoldOverride is true, release runs now without changing the pin. The default is 30 minutes. Pass forMinutes (1–10080) or untilReset: true to choose the expiry. It may hit the provider's limit. Use restore to end the override early. Without usageHoldOverride, release and restore work only on warm stalls (stalled), with a default expiry at resetAt; for a reserve, short_cap or pace accountHold, switch with account to one that has quota, or pause. For a waiting pin whose account is out (waitingForAccount without aheadOfPace), use allow_fallback (alias stop_waiting), never release, which would send the request to the spent account: it lets the router use another account until resetAt (an hour when resetAt is null), then the pin waits again; it needs another account with quota. On older routers, set paced: off with t3_thread_configure to clear pacing configured on the thread. Switch with account (email or alias) moves the conversation directly and rewrites its cache. When the user explicitly asks to switch an account-bound conversation, pass dropThinking: true to switch anyway, and say in your reply that earlier thinking was dropped. The explicit request is confirmation. Compact is available for ordinary warm stalls. Compact with account is the opt-in alternative to switch: it compacts on the warm account first and then moves the thread there (accountMove pending), so the new account writes only the summary. Pause ends the turn as a usage limit and resumes it at the known reset. To snooze instead, use t3_thread_organize.",
  parameters: Schema.Struct({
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

export const StallToolkit = Toolkit.make(ThreadStallActionTool);
