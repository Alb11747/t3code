import type { ModelSelection, ProviderInstanceId } from "@t3tools/contracts";

import { isProviderInstancePickerReady, type ProviderInstanceEntry } from "../../providerInstances";
import { getTriggerDisplayModelName } from "./providerIconUtils";

/**
 * Names where a run stopped by a usage limit would continue, once the composer's selection has
 * left the limited provider. Two instances of one provider can offer the same model, so there the
 * instance names the destination.
 */
export function resolveLimitContinuation(
  entries: ReadonlyArray<ProviderInstanceEntry>,
  limitedInstanceId: ProviderInstanceId | undefined,
  selection: ModelSelection | null | undefined,
): string | null {
  if (
    limitedInstanceId === undefined ||
    selection == null ||
    selection.instanceId === limitedInstanceId
  )
    return null;
  const entry = entries.find((candidate) => candidate.instanceId === selection.instanceId);
  if (entry === undefined || !isProviderInstancePickerReady(entry)) return null;
  const limited = entries.find((candidate) => candidate.instanceId === limitedInstanceId);
  if (limited?.driverKind === entry.driverKind) return entry.displayName;
  const model = entry.models.find((candidate) => candidate.slug === selection.model);
  return model === undefined
    ? selection.model
    : getTriggerDisplayModelName(model, entry.driverKind);
}
