import { runtimeModeRank } from "./delegatedTaskModes.ts";
import { fencingLinkOrigin } from "./linkOrigin.ts";
import type { Caller } from "./threadAccess.ts";

// A running thread can still have broader modes than a newly lowered administrator ceiling.
export function queueReadLimits({ scope, limits }: Pick<Caller, "scope" | "limits">) {
  const ceiling = scope.runtimeModeCeiling;
  return ceiling !== undefined && runtimeModeRank(ceiling) < runtimeModeRank(limits.runtimeMode)
    ? { ...limits, runtimeMode: ceiling }
    : limits;
}

export function canReadQueueSender(context: Caller) {
  const limits = queueReadLimits(context);
  return (
    limits.runtimeMode === "full-access" &&
    limits.interactionMode === "default" &&
    fencingLinkOrigin(context) === undefined
  );
}
