import type { ThreadStructure } from "@t3tools/client-runtime/state/shell";

/** Quota-hold notices, which are the only rows the keep-warm banner reads. */
export const selectKeepWarmNotices = (structure: ThreadStructure | null) =>
  (structure?.turnItems ?? []).filter(
    (item) => item.type === "system_notice" && item.keepWarm !== undefined,
  );
