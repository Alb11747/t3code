import type { ProviderInstanceId } from "@t3tools/contracts";
import type { UsageRecord } from "@t3tools/provider-core/server/usage";

import { servedByOf, type HubModelAliasMap } from "../provider/HubModelAliases.fork.ts";

/**
 * A hub's map is current. Apply it only to an identified instance and only once that instance's
 * history contains the target by its own name at or before the record being mapped.
 */
export function makeServedUsageModel(
  aliases: HubModelAliasMap,
  history: Iterable<{
    readonly instanceId: ProviderInstanceId;
    readonly records: readonly UsageRecord[];
    readonly tailRecords: readonly UsageRecord[];
  }>,
): ((record: UsageRecord, instanceId: ProviderInstanceId | undefined) => UsageRecord) | undefined {
  const firstSeen = new Map<ProviderInstanceId, Map<string, number>>();
  for (const [instanceId, map] of aliases) {
    const targets = new Map<string, number>();
    for (const [from, to] of Object.entries(map)) {
      if (from !== to) targets.set(to, Infinity);
    }
    if (targets.size > 0) firstSeen.set(instanceId, targets);
  }
  if (firstSeen.size === 0) return undefined;
  for (const entry of history) {
    const targets = firstSeen.get(entry.instanceId);
    if (targets === undefined) continue;
    for (const records of [entry.records, entry.tailRecords]) {
      for (const record of records) {
        const seen = targets.get(record.model);
        if (seen !== undefined && record.timestampMs < seen) {
          targets.set(record.model, record.timestampMs);
        }
      }
    }
  }

  return (record, instanceId) => {
    if (instanceId === undefined) return record;
    const target = servedByOf(aliases.get(instanceId), record.model);
    if (target === undefined || target === record.model) return record;
    const since = firstSeen.get(instanceId)?.get(target) ?? Infinity;
    if (record.timestampMs < since) return record;
    // The requested ID's provider-specific rate name no longer applies.
    const { rateModel: _rateModel, ...rest } = record;
    return { ...rest, model: target };
  };
}
