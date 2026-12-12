import { modelAutoCompactLimit } from "@t3tools/contracts";

// Fork: a thread's auto-compaction limit comes from its runtime policy (set by agents); without
// one, the instance's per-model `autoCompactLimits` from settings.json applies, and otherwise the
// provider keeps its own setting.
export function resolveAutoCompactLimit(
  threadLimit: number | undefined,
  modelDefaults: Readonly<Record<string, unknown>>,
  modelKeys: ReadonlyArray<string>,
): number | undefined {
  return threadLimit ?? modelAutoCompactLimit(modelDefaults, modelKeys);
}
