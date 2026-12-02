import * as Schema from "effect/Schema";

import { EnvironmentId, IsoDateTime, ThreadId } from "./baseSchemas.ts";

/**
 * Fork: the thread a long-lived thread reports to, as a delegated child reports to its parent,
 * without lineage. `environmentId` is reserved for owners on linked environments; today the owner
 * is always in the thread's own environment and it is absent. `on: "turn"` sends a notice after
 * every finished turn instead of only when the thread settles.
 */
export const ThreadReportTo = Schema.Struct({
  threadId: ThreadId,
  environmentId: Schema.optional(EnvironmentId),
  on: Schema.optional(Schema.Literal("turn")),
  /** Server-assigned time from which missed notice recovery may read turn results. */
  boundAt: Schema.optional(IsoDateTime),
});
export type ThreadReportTo = typeof ThreadReportTo.Type;
