import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { notificationLinkedTask } from "@t3tools/client-runtime/state/notificationLinkedTask";
import { subagentThreadTarget } from "@t3tools/client-runtime/state/thread-subagents";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import * as Atom from "effect/reactivity/Atom";

import { useLinkedThreadReach } from "../../state/linkedThread";
import { environmentThreadDetails } from "../../state/threads";
import { useOpenLinkedThread, useOpenLinkedThreadRead } from "./useOpenLinkedThread";

const NO_TASK = Atom.make(null);

/** Fork: opens the thread of the linked task a result notice reports, or null for other rows. */
export function useNotifiedLinkedTask(
  environmentId: EnvironmentId,
  item: OrchestrationV2TurnItem,
): (() => void) | null {
  const source =
    item.type === "notification" &&
    item.source.kind === "delegated_task" &&
    item.source.childThreadId === undefined
      ? item.source
      : null;
  const task = useAtomValue(
    source === null
      ? NO_TASK
      : environmentThreadDetails.threadAtom(scopeThreadRef(environmentId, item.threadId)),
    (thread) =>
      source === null || thread === null
        ? null
        : notificationLinkedTask(source, thread.projection.subagents),
  );
  const reach = useLinkedThreadReach(environmentId, task === null ? [] : [task]);
  const open = useOpenLinkedThread();
  const openRead = useOpenLinkedThreadRead();
  const target =
    task && subagentThreadTarget(task, environmentId, reach.ownConnection, reach.isLinked);
  if (target === null) return null;
  // Nothing reaches that environment any more, so the row keeps its own text to expand.
  if (target.linked !== undefined && !reach.isLinked(target.environmentId)) return null;
  return () => {
    if (target.linked !== undefined) openRead(target, target.linked, task?.title ?? null);
    else open(target);
  };
}
