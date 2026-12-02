import {
  CodexCreditPolicy,
  HttpQuotaRefreshResult,
  IsoDateTime,
  OrchestratorMcpFailure,
  ProviderConsumeResetCreditResult,
  ProviderInstanceId,
  RouterProvider,
  ThreadAccountError,
  ThreadAccountMarginInput,
  ThreadAccountUsage,
  ThreadId,
  TrimmedNonEmptyString,
  UsageLimitSourceId,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import * as Prompt from "effect/ai/Prompt";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ThreadAccountService from "../../../usage/ThreadAccountService.ts";
import * as UsageLimitSources from "../../../usage/UsageLimitSources.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const UsageJsonResult = Schema.Union([
  CodexCreditPolicy,
  ThreadAccountUsage,
  ProviderConsumeResetCreditResult,
  HttpQuotaRefreshResult,
  Schema.Struct({ done: Schema.Literal(true) }),
]);
const encodeUsageJson = Schema.encodeSync(Schema.toCodecJson(UsageJsonResult));

/** Fork: account usage and CLI Proxy quota-router controls, for agents. */
const UsageTool = Tool.make("t3_usage", {
  description:
    "Account usage and CLI Proxy routing. `read` (default) gives one line per account with quota, reset times and reading age when stale, plus the thread's cache account and any held requests. Use `detail:true` for full JSON, including individual routing controls, reset redemption permission, the thread's `next`, `afterCompaction` and `owner`, Antigravity `quotaAccounts`, active `observedQuotaResets`, and Codex expected resets for compatible hubs. `sourceId` narrows hubs; `threadId` defaults to this thread. Read it before saying which account has quota. Pin or pace a thread with t3_thread_configure. `steer`: new threads go to `account` (email or alias); null with `provider` clears. `margin`: let a Claude thread use the router's spare headroom (`headroomScale` 0-1, null clears) until `until` (default 1h). `end`: declare `account`'s subscription end `endsAt` (null removes). `redeem`: spend a banked rate-limit reset on `instanceId` (native account) or `account` (hub account), with `creditId` when the reading lists `resetCreditOptions`. It cannot be undone: redeem only when the user asked or your standing instructions allow it. `refresh`: ask that source to read `accountId` of hub `sourceId` again now (only when `refreshable`; it runs the provider's CLI, so refresh only an old reading a decision depends on); `rate-limited` names `retryAt`. `expected-reset` records a Codex reset expectation for hub `sourceId`: choose `window` (5h or 7d), `source`, optional `account`, and either `expectedAt` with an offset or `date` (YYYY-MM-DD) and an IANA `timezone` for the end of that day. `clear:true` removes that scope and window. `codex-credit-protection` sets `enabled` on a hub. Change spending policy only when the user asks.",
  parameters: Schema.Struct({
    action: Schema.optional(
      Schema.Literals([
        "read",
        "steer",
        "margin",
        "end",
        "redeem",
        "refresh",
        "expected-reset",
        "codex-credit-protection",
      ]),
    ),
    detail: Schema.optional(Schema.Boolean).annotate({
      description: "For read, return full JSON including individual routing controls.",
    }),
    threadId: Schema.optional(ThreadId),
    account: Schema.optional(
      Schema.Union([
        TrimmedNonEmptyString,
        Schema.Null.annotate({ description: "Clear the steer for the named provider." }),
      ]),
    ),
    provider: Schema.optional(RouterProvider),
    headroomScale: Schema.optional(ThreadAccountMarginInput.fields.headroomScale),
    until: Schema.optional(IsoDateTime),
    endsAt: Schema.optional(
      Schema.Union([
        IsoDateTime,
        Schema.Null.annotate({ description: "Remove the account's declared subscription end." }),
      ]),
    ),
    instanceId: Schema.optional(ProviderInstanceId),
    creditId: Schema.optional(TrimmedNonEmptyString),
    sourceId: Schema.optional(UsageLimitSourceId),
    accountId: Schema.optional(TrimmedNonEmptyString),
    enabled: Schema.optional(Schema.Boolean),
    expectedReset: Schema.optional(
      Schema.Struct({
        window: Schema.Literals(["5h", "7d"]),
        expectedAt: Schema.optional(IsoDateTime),
        date: Schema.optional(TrimmedNonEmptyString),
        timezone: Schema.optional(TrimmedNonEmptyString),
        source: Schema.optional(TrimmedNonEmptyString),
        clear: Schema.optional(Schema.Boolean),
      }),
    ),
  }),
  success: Schema.Union([Schema.String, UsageJsonResult]),
  toModelOutput: (result) => [
    // Match MCP's structured encoding so clients can deduplicate the JSON text.
    Prompt.textPart({
      text: typeof result === "string" ? result : JSON.stringify(encodeUsageJson(result)),
    }),
  ],
  failure: Schema.Union([OrchestratorMcpFailure, ThreadAccountError]),
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    ThreadAccountService.ThreadAccounts,
    UsageLimitSources.UsageLimitSources,
  ],
})
  .annotate(Tool.Title, "Account usage and routing")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true);

export const UsageToolkit = Toolkit.make(UsageTool);
