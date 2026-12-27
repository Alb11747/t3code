import { linkOriginIsFenced, type OrchestrationV2ThreadShell } from "./orchestrationV2.ts";
import { isRuntimeModeAbove } from "./providerPolicy.ts";

export type ThreadSubscriptionEndpoint = Pick<
  OrchestrationV2ThreadShell,
  | "id"
  | "archivedAt"
  | "deletedAt"
  | "lineage"
  | "delegatedFrom"
  | "linkOrigin"
  | "runtimeMode"
  | "interactionMode"
>;

type Modes = Pick<ThreadSubscriptionEndpoint, "runtimeMode" | "interactionMode">;

export const subscriptionWithinModes = (listener: Modes, source: Modes) =>
  !isRuntimeModeAbove(source.runtimeMode, listener.runtimeMode) &&
  (listener.interactionMode !== "plan" || source.interactionMode === "plan");

/** Subscribing never gives a listener access to work above its own permission mode. */
export function threadSubscriptionBlockReason(
  listener: ThreadSubscriptionEndpoint,
  source: ThreadSubscriptionEndpoint | null | undefined,
): string | undefined {
  if (source == null || source.deletedAt !== null) return "The source is unavailable.";
  if (source.id === listener.id) return "A thread cannot subscribe to itself.";
  if (source.archivedAt !== null) return "The source is archived.";
  if (listener.archivedAt !== null || listener.deletedAt !== null)
    return "The listener is inactive.";
  if (listener.lineage.relationshipToParent === "subagent" || listener.delegatedFrom != null)
    return "A delegated child cannot subscribe to reports.";
  if (!subscriptionWithinModes(listener, source))
    return "The source exceeds the listener's permission mode.";
  if (
    source.linkOrigin?.sessionId !== listener.linkOrigin?.sessionId &&
    ((source.linkOrigin && linkOriginIsFenced(source.linkOrigin)) ||
      (listener.linkOrigin && linkOriginIsFenced(listener.linkOrigin)))
  )
    return "Reports cannot cross this link's session boundary.";
  return undefined;
}
