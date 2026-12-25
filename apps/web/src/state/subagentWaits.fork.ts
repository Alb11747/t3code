import { useAtomValue } from "@effect/atom-react";
import {
  stalledRollupStatus,
  type SubagentWait,
} from "@t3tools/client-runtime/state/claudeKeepWarm";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { M } from "gt-react";

import { environmentThreadShells } from "./threads";

/** Fork: every held subagent's wait in one environment; the map changes only when a wait does. */
export function useSubagentWaits(
  environmentId: EnvironmentId,
): ReadonlyMap<ThreadId, SubagentWait> {
  return useAtomValue(environmentThreadShells.subagentWaitsAtom(environmentId));
}

/** Fork: one subagent's wait, or undefined when it is not held or has no thread here. */
export function useSubagentWait(
  environmentId: EnvironmentId,
  threadId: ThreadId | null,
): SubagentWait | undefined {
  return useAtomValue(environmentThreadShells.subagentWaitsAtom(environmentId), (waits) =>
    threadId === null ? undefined : waits.get(threadId),
  );
}

/** Fork: "2 Stalled · 1 Held" for these held subagents; re-renders only when the label changes. */
export function useStalledRollupLabel(
  environmentId: EnvironmentId,
  threadIds: ReadonlyArray<ThreadId> | undefined,
  resolve: M,
): string {
  return useAtomValue(environmentThreadShells.subagentWaitsAtom(environmentId), (waits) =>
    stalledRollupStatus(
      (threadIds ?? []).map((id) => waits.get(id)),
      resolve,
    ),
  );
}
