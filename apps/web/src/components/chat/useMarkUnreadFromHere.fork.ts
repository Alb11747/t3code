import type { ScopedThreadRef } from "@t3tools/contracts";
import { scopedThreadKey } from "@t3tools/client-runtime/environment";

import { readEnvironmentServerConfigLoaded } from "../../state/entities";
import { threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";
import { useUiStateStore } from "../../uiStateStore";
import { requestUnreadAnchor } from "./unreadJumpStore.fork";

/**
 * "Mark unread from here": moves the thread's one read marker (`lastVisitedAt`) to just before
 * `unreadFrom`, so that row and everything after it is unread on every client, like the sidebar's
 * Mark unread does for the latest run. The shown thread's line moves at once.
 */
export function useMarkUnreadFromHere() {
  const markUnread = useAtomCommand(threadEnvironment.markUnread);
  const markUnreadLocal = useUiStateStore((state) => state.markThreadUnread);
  return (target: ScopedThreadRef, unreadFrom: string) => {
    const unreadFromMs = Date.parse(unreadFrom);
    if (Number.isNaN(unreadFromMs)) return;
    const threadKey = scopedThreadKey(target);
    requestUnreadAnchor(threadKey, new Date(unreadFromMs - 1).toISOString());
    if (readEnvironmentServerConfigLoaded(target.environmentId)) {
      void markUnread({
        environmentId: target.environmentId,
        input: { threadId: target.threadId, unreadFrom },
      });
      return;
    }
    // Servers without visit tracking keep the watermark locally; this stores unreadFrom − 1 ms.
    markUnreadLocal(threadKey, unreadFrom);
  };
}
