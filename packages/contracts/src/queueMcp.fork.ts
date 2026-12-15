import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { EnvironmentId, IsoDateTime, RunId, ScheduledTaskId, ThreadId } from "./baseSchemas.ts";
import { OrchestrationV2Actor, OrchestrationV2CreationSource } from "./orchestrationV2.ts";

// Older linked environments return only the run ID, text and truncation flag.
export const OrchestratorMcpQueueEntry = Schema.Struct({
  queuedRunId: RunId,
  text: Schema.String,
  truncated: Schema.Boolean,
  deliveryUncertain: Schema.optional(Schema.Literal(true)),
  requestedAt: Schema.NullOr(IsoDateTime).pipe(Schema.withDecodingDefaultKey(Effect.succeed(null))),
  createdBy: Schema.NullOr(OrchestrationV2Actor).pipe(
    Schema.withDecodingDefaultKey(Effect.succeed(null)),
  ),
  creationSource: Schema.NullOr(OrchestrationV2CreationSource).pipe(
    Schema.withDecodingDefaultKey(Effect.succeed(null)),
  ),
  origin: Schema.Literals([
    "user",
    "agent",
    "scheduled_task",
    "forwarded",
    "system",
    "unknown",
  ]).pipe(Schema.withDecodingDefaultKey(Effect.succeed("unknown" as const))),
  isDirectUser: Schema.Boolean.pipe(Schema.withDecodingDefaultKey(Effect.succeed(false))),
  senderThreadId: Schema.optional(ThreadId),
  linkedSender: Schema.optional(
    Schema.Struct({ environmentId: EnvironmentId, threadId: ThreadId }),
  ),
  scheduledTaskId: Schema.optional(ScheduledTaskId),
});
export type OrchestratorMcpQueueEntry = typeof OrchestratorMcpQueueEntry.Type;
