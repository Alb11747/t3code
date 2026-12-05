import {
  EnvironmentId,
  RuntimeMode,
  ProviderInteractionMode,
  MessageId,
  OrchestratorMcpFailure,
  ThreadId,
  ThreadReportTo,
} from "@t3tools/contracts";
import * as Digest from "effect/crypto/Digest";
import { McpSchema, Tool } from "effect/ai";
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
