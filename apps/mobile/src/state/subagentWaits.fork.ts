import { useAtomValue } from "@effect/atom-react";
import {
  stalledRollupLabel,
  type SubagentWait,
} from "@t3tools/client-runtime/state/claudeKeepWarm";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";

import type { MessageResolver } from "../i18n/messages";
import { environmentThreadShells } from "./threads";

/** Fork: every held subagent's wait in one environment; the map changes only when a wait does. */
export function useSubagentWaits(
  environmentId: EnvironmentId,
): ReadonlyMap<ThreadId, SubagentWait> {
  return useAtomValue(environmentThreadShells.subagentWaitsAtom(environmentId));
}

/** Fork: "2 stalled · 1 held" for these held subagents; re-renders only when the label changes. */
export function useStalledRollupLabel(
  environmentId: EnvironmentId,
  threadIds: ReadonlyArray<ThreadId> | undefined,
  resolve: MessageResolver,
): string {
  return useAtomValue(environmentThreadShells.subagentWaitsAtom(environmentId), (waits) =>
    stalledRollupLabel(
      (threadIds ?? []).map((id) => waits.get(id)),
      resolve,
    ),
  );
}
