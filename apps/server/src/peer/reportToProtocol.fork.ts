import { EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { RuntimeMode, ProviderInteractionMode } from "@t3tools/contracts/providerPolicy";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { ThreadReportTo } from "@t3tools/contracts/threadReportTo.fork";
import * as Digest from "effect/crypto/Digest";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Schema from "effect/Schema";

import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";

import { ReportToNotice } from "./reportToNotice.fork.ts";

export const PeerReportToTool = Tool.make("t3_peer_report_to", {
  description: "Validate a reportTo recipient or deliver an automatic report over a peer link.",
  parameters: Schema.Struct({
    threadId: ThreadId,
    reporterModes: Schema.optional(
      Schema.Struct({ runtimeMode: RuntimeMode, interactionMode: ProviderInteractionMode }),
    ),
    notice: Schema.optional(ReportToNotice),
    cancel: Schema.optional(MessageId),
  }),
  success: Schema.Struct({
    threadId: Schema.optional(ThreadId),
    reportTo: Schema.optional(ThreadReportTo),
  }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [Digest.Digest, McpInvocationContext.McpInvocationContext, ThreadManagementService],
})
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.linkedCallersOnly);

export const PeerReportersTool = Tool.make("t3_peer_reporters", {
  description: "Read threads here that report to a thread on the requesting environment.",
  parameters: Schema.Struct({
    ownerThreadId: ThreadId,
    ownerEnvironmentId: EnvironmentId,
  }),
  success: Schema.Struct({
    reporters: Schema.Array(Schema.Struct({ threadId: ThreadId, title: Schema.String })),
  }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [McpInvocationContext.McpInvocationContext, ThreadManagementService],
})
  .annotate(Tool.Readonly, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.linkedCallersOnly);

// A distinct peer method prevents old hosts from treating a subscription as an owner notice.
export const PeerSubscriptionTool = Tool.make("t3_peer_subscription", {
  description: "Check a linked subscription, register a listener or deliver its report.",
  parameters: Schema.Struct({
    threadId: ThreadId,
    action: Schema.Literals(["inspect", "register", "deliver"]),
    notice: Schema.optional(ReportToNotice),
  }),
  success: Schema.Struct({
    subscribed: Schema.Boolean,
    next: Schema.Array(Schema.Struct({ environmentId: EnvironmentId, threadId: ThreadId })),
  }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [Digest.Digest, McpInvocationContext.McpInvocationContext, ThreadManagementService],
})
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.linkedCallersOnly);
