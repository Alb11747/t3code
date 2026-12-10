import type { OrchestrationV2Run } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import { isPassiveInboxRun } from "./QueuedRunOrder.ts";

/** The inbox fields a new run copies from its message. A deadline means nothing outside the inbox. */
export const inboxRunFields = (command: {
  readonly inboxOnly?: true | undefined;
  readonly inboxFlushAt?: DateTime.Utc | undefined;
}) =>
  command.inboxOnly !== true
    ? {}
    : {
        inboxOnly: true as const,
        ...(command.inboxFlushAt === undefined ? {} : { inboxFlushAt: command.inboxFlushAt }),
      };

export const isTimedInboxRun = (run: OrchestrationV2Run) =>
  isPassiveInboxRun(run) && run.inboxFlushAt !== undefined;

/** The run whose deadline comes first; it leads the flush turn the other FYIs join. */
export function earliestTimedInboxRun(
  runs: ReadonlyArray<OrchestrationV2Run>,
): (OrchestrationV2Run & { readonly inboxFlushAt: DateTime.Utc }) | undefined {
  let earliest: (OrchestrationV2Run & { readonly inboxFlushAt: DateTime.Utc }) | undefined;
  for (const run of runs) {
    const at = run.inboxFlushAt;
    if (at === undefined || !isPassiveInboxRun(run)) continue;
    if (
      earliest === undefined ||
      DateTime.toEpochMillis(at) < DateTime.toEpochMillis(earliest.inboxFlushAt) ||
      (DateTime.toEpochMillis(at) === DateTime.toEpochMillis(earliest.inboxFlushAt) &&
        run.ordinal < earliest.ordinal)
    )
      earliest = { ...run, inboxFlushAt: at };
  }
  return earliest;
}
