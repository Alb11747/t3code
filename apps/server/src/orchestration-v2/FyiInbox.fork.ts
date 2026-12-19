import type { OrchestrationV2Run } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import { isPassiveInboxRun } from "./QueuedRunOrder.ts";
import { PENDING_HOLD_PREFIX } from "../peer/reportToNotice.fork.ts";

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
  isPassiveInboxRun(run) &&
  run.inboxFlushAt !== undefined &&
  !run.userMessageId.startsWith(PENDING_HOLD_PREFIX);

/** The run whose deadline comes first; it leads the flush turn the other FYIs join. */
export function earliestTimedInboxRun(
  runs: ReadonlyArray<OrchestrationV2Run>,
  kind: "flush" | "expire" = "flush",
): (OrchestrationV2Run & { readonly inboxFlushAt: DateTime.Utc }) | undefined {
  let earliest: (OrchestrationV2Run & { readonly inboxFlushAt: DateTime.Utc }) | undefined;
  for (const run of runs) {
    const at = run.inboxFlushAt;
    if (at === undefined || !isPassiveInboxRun(run)) continue;
    if (run.userMessageId.startsWith(PENDING_HOLD_PREFIX) !== (kind === "expire")) continue;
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

/** The task field for FYIs a delegated child left unread at completion; absent when none. */
export const unreadFyiCountField = (
  runs: ReadonlyArray<Pick<OrchestrationV2Run, "status" | "inboxOnly" | "deliveryUncertain">>,
): { readonly unreadFyiCount?: number } => {
  const count = runs.filter(isPassiveInboxRun).length;
  return count === 0 ? {} : { unreadFyiCount: count };
};

/** Completion envelope note; the result text itself stays the child's verbatim reply. */
export const unreadFyiNote = (count: number | undefined): string =>
  count === undefined
    ? ""
    : `; the child had ${count} unread FYI${count === 1 ? "" : "s"} in its inbox at completion`;
