import { parseScopedThreadKey } from "@t3tools/client-runtime/environment";
import { useEffect, useState } from "react";

import { getDocumentActivity, subscribeDocumentActivity } from "../../lib/documentActivity";
import { appAtomRegistry } from "../../rpc/atomRegistry";
import { environmentThreadShells } from "../../state/threads";
import { useUiStateStore } from "../../uiStateStore";
import { resolveThreadLastVisitedAt } from "../Sidebar.logic";
import { resolveUnreadAnchorAt, type UnreadWindow } from "./unreadDivider.fork.logic";
import { useUnreadJumpStore } from "./unreadJumpStore.fork";

// The live shell, not the quiet one ChatView renders: the quiet shell holds updatedAt through a run.
function liveShell(threadKey: string) {
  const ref = parseScopedThreadKey(threadKey);
  return ref === null ? null : appAtomRegistry.get(environmentThreadShells.threadShellAtom(ref));
}

function lastVisitedAtFor(
  threadKey: string,
  shell: NonNullable<ReturnType<typeof liveShell>>,
): string | undefined {
  return resolveThreadLastVisitedAt(
    shell.lastVisitedAt,
    useUiStateStore.getState().threadLastVisitedAtById[threadKey],
  );
}

function windowFor(threadKey: string): UnreadWindow | null {
  const shell = liveShell(threadKey);
  if (shell === null) return null;
  return {
    anchorAt: resolveUnreadAnchorAt({
      lastVisitedAt: lastVisitedAtFor(threadKey, shell),
      latestRun: shell.latestRun,
    }),
    seenUntil: shell.updatedAt,
  };
}

const isViewed = () => {
  const activity = getDocumentActivity();
  return activity.visible && activity.focused;
};

/**
 * New rows of the shown thread, captured once per open so the rule stays put. The first render still sees
 * the previous visit (the tracker's watermark returns with the server echo); rows after the open arrived
 * while the user watched. Returning to the window after something arrived counts as a new open.
 */
export function useUnreadAnchor(threadKey: string | null, hasShell: boolean): UnreadWindow | null {
  const [captured, setCaptured] = useState<{
    readonly threadKey: string;
    readonly window: UnreadWindow | null;
  } | null>(null);
  let current = captured;
  if (threadKey !== null && hasShell && captured?.threadKey !== threadKey) {
    current = { threadKey, window: windowFor(threadKey) };
    setCaptured(current);
  }

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- follows window focus and visibility, which live outside React
  useEffect(() => {
    if (threadKey === null) return;
    let viewed = isViewed();
    return subscribeDocumentActivity(() => {
      const returned = isViewed() && !viewed;
      viewed = isViewed();
      if (!returned) return;
      const shell = liveShell(threadKey);
      if (shell === null) return;
      const visitedAtMs = Date.parse(lastVisitedAtFor(threadKey, shell) ?? "");
      if (Date.parse(shell.updatedAt) <= visitedAtMs) return;
      setCaptured({ threadKey, window: windowFor(threadKey) });
    });
  }, [threadKey]);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- applies "Mark unread from here", published to an outside store by the timeline's row menu
  useEffect(() => {
    if (threadKey === null) return;
    return useUnreadJumpStore.subscribe((state, previous) => {
      const request = state.anchorRequest;
      if (request === previous.anchorRequest || request?.threadKey !== threadKey) return;
      const seenUntil = liveShell(threadKey)?.updatedAt ?? new Date().toISOString();
      setCaptured({ threadKey, window: { anchorAt: request.anchorAt, seenUntil } });
    });
  }, [threadKey]);

  return current?.threadKey === threadKey ? current.window : null;
}
