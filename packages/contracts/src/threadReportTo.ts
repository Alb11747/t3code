import * as Schema from "effect/Schema";

import { EnvironmentId, IsoDateTime, ThreadId } from "./baseSchemas.ts";

/**
 * Fork: the thread a long-lived thread reports to, as a delegated child reports to its parent,
 * without lineage. `environmentId` names a linked owner and is absent for local owners.
 * `on: "turn"` reports every finished turn. `on: "never"` keeps the relationship for lineage with no notices.
 */
export const ThreadReportTo = Schema.Struct({
  threadId: ThreadId,
  environmentId: Schema.optional(EnvironmentId),
  on: Schema.optional(Schema.Literals(["turn", "never"])),
  /** Server-assigned time from which missed notice recovery may read turn results. */
  boundAt: Schema.optional(IsoDateTime),
});
export type ThreadReportTo = typeof ThreadReportTo.Type;
