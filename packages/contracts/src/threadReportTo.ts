import * as Schema from "effect/Schema";

import { EnvironmentId, IsoDateTime, ThreadId } from "./baseSchemas.ts";

export const DEFAULT_THREAD_REPORT_ON = "fyi";

/** Fork: a reporting relationship. Existing bindings without `on` use the default. */
export const ThreadReportTo = Schema.Struct({
  threadId: ThreadId,
  environmentId: Schema.optional(EnvironmentId),
  on: Schema.optional(Schema.Literals(["never", "settle", "turn"])),
  /** Server-assigned time from which missed notice recovery may read turn results. */
  boundAt: Schema.optional(IsoDateTime),
});
export type ThreadReportTo = typeof ThreadReportTo.Type;
