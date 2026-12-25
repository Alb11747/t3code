import { resolveLimitContinuation as resolveContinuation } from "@t3tools/client-runtime/state/limitContinuation";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";

import { isProviderInstancePickerReady, type ProviderInstanceEntry } from "../../providerInstances";
import { getTriggerDisplayModelName } from "./providerIconUtils";

/** The shared rule, with web's own provider and model names. */
export function resolveLimitContinuation(
  entries: ReadonlyArray<ProviderInstanceEntry>,
  limitedInstanceId: ProviderInstanceId | undefined,
  selection: ModelSelection | null | undefined,
): string | null {
  return resolveContinuation(
    entries.map((entry) => ({
      instanceId: entry.instanceId,
      driverKind: entry.driverKind,
      displayName: entry.displayName,
      ready: isProviderInstancePickerReady(entry),
      modelName: (slug) => {
        const model = entry.models.find((candidate) => candidate.slug === slug);
        return model && getTriggerDisplayModelName(model, entry.driverKind);
      },
    })),
    limitedInstanceId,
    selection,
  );
}
