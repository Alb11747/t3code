import * as Schema from "effect/Schema";

import { EnvironmentId, IsoDateTime, ThreadId } from "./baseSchemas.ts";

/** Fork: a reporting relationship without task lineage. `on: "never"` keeps only the relationship. */
export const ThreadReportTo = Schema.Struct({
  threadId: ThreadId,
  environmentId: Schema.optional(EnvironmentId),
  on: Schema.optional(Schema.Literals(["turn", "never"])),
  /** Server-assigned time from which missed notice recovery may read turn results. */
  boundAt: Schema.optional(IsoDateTime),
});
export type ThreadReportTo = typeof ThreadReportTo.Type;
