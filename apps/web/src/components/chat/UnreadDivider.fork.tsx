import { useGT } from "gt-react";
import { HistoryIcon } from "lucide-react";
import { useEffect, useRef, useState } from "react";

import { Button } from "../ui/button";
import type { UnreadBoundary } from "./unreadDivider.fork.logic";
import {
  setUnreadJumpAvailable,
  setUnreadRuleVisible,
  useUnreadJumpStore,
} from "./unreadJumpStore.fork";

// Matches the history loader's own auto-continue cap (MAX_AUTO_CONTINUE_HISTORY_PAGES).
const MAX_JUMP_HISTORY_PAGES = 16;

/** The "New since last visit" rule, drawn above the first new row. */
export function UnreadDividerRule({ threadKey }: { readonly threadKey: string }) {
  const gt = useGT();
  const ruleRef = useRef<HTMLDivElement | null>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- reports whether the rule is on screen, which only an IntersectionObserver knows
  useEffect(() => {
    const element = ruleRef.current;
    if (!element) return;
    const observer = new IntersectionObserver(([entry]) =>
      setUnreadRuleVisible(threadKey, entry?.isIntersecting === true),
    );
    observer.observe(element);
    return () => {
      observer.disconnect();
      setUnreadRuleVisible(threadKey, false);
    };
  }, [threadKey]);
  const label = gt`New since last visit`;
  return (
    <div className="messages-timeline-row-frame">
      <div
        ref={ruleRef}
        role="separator"
        aria-label={label}
        data-unread-divider="true"
        className="chat-content-lane flex items-center gap-3 pb-3 text-primary text-xs"
      >
        <span aria-hidden="true" className="h-px flex-1 bg-primary/50" />
        <span aria-hidden="true" className="shrink-0 font-medium">
          {label}
        </span>
        <span aria-hidden="true" className="h-px flex-1 bg-primary/50" />
      </div>
    </div>
  );
}

interface UnreadJumpHistory {
  readonly hasMoreHistory: boolean;
  readonly loading: boolean;
  readonly error: string | null;
  readonly onLoadEarlier: () => void;
}

/**
 * The "Jump to where you left off" pill. Shows while the rule is off screen, and while older history
 * is being loaded to find a boundary that is not loaded yet. Also serves palette and shortcut requests.
 */
export function UnreadJumpControl({
  threadKey,
  boundary,
  rowCount,
  history,
  onJump,
}: {
  readonly threadKey: string;
  readonly boundary: UnreadBoundary | null;
  readonly rowCount: number;
  readonly history: UnreadJumpHistory | undefined;
  readonly onJump: (index: number) => void;
}) {
  const gt = useGT();
  const available = boundary !== null;
  const ruleVisible = useUnreadJumpStore((state) => state.ruleVisibleThreadKey === threadKey);
  const request = useUnreadJumpStore((state) =>
    state.request?.threadKey === threadKey ? state.request.nonce : null,
  );
  const [pending, setPending] = useState<{
    readonly threadKey: string;
    readonly pages: number;
    readonly rowCount: number;
    /** The loader took the page request; a page that adds no rows still ends the wait. */
    readonly started: boolean;
  } | null>(null);
  const [scrollRequest, setScrollRequest] = useState<{ readonly index: number } | null>(null);
  const activePending = pending?.threadKey === threadKey ? pending : null;

  // Pages older history in, one page at a time, until the boundary loads.
  if (activePending !== null) {
    let next: typeof activePending | null = activePending;
    if (boundary?.kind === "row") {
      next = null;
      setScrollRequest({ index: boundary.index });
    } else if (boundary === null || history === undefined || history.error !== null) {
      next = null;
    } else if (history.loading) {
      if (!activePending.started) next = { ...activePending, started: true };
    } else if (activePending.started || rowCount !== activePending.rowCount) {
      next =
        history.hasMoreHistory && activePending.pages < MAX_JUMP_HISTORY_PAGES
          ? { threadKey, pages: activePending.pages + 1, rowCount, started: false }
          : null;
    }
    if (next !== activePending) setPending(next);
  }

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- publishes availability to the palette and keybinding, which render outside this tree
  useEffect(() => {
    setUnreadJumpAvailable(threadKey, available);
    return () => setUnreadJumpAvailable(threadKey, false);
  }, [threadKey, available]);

  const requestedPageRef = useRef<object | null>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- asks the history loader, outside React, for the page the paging state above wants
  useEffect(() => {
    if (activePending === null || activePending.started) return;
    if (requestedPageRef.current === activePending) return;
    requestedPageRef.current = activePending;
    history?.onLoadEarlier();
  });

  const handledScrollRef = useRef(scrollRequest);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- scrolls the list, outside React, once paging has loaded the boundary
  useEffect(() => {
    if (scrollRequest === null || scrollRequest === handledScrollRef.current) return;
    handledScrollRef.current = scrollRequest;
    onJump(scrollRequest.index);
  });

  const jump = () => {
    if (boundary?.kind === "row") onJump(boundary.index);
    else if (boundary?.kind === "before-loaded" && history?.hasMoreHistory)
      setPending({ threadKey, pages: 1, rowCount, started: false });
  };

  const handledRequestRef = useRef(request);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- runs a jump the palette or a keybinding asked for from outside this tree
  useEffect(() => {
    if (request === null || request === handledRequestRef.current) return;
    handledRequestRef.current = request;
    jump();
  });

  if (!available || (ruleVisible && activePending === null)) return null;
  return (
    <div className="chat-scroll-to-bottom pointer-events-none absolute top-3 z-30 flex justify-center py-1.5">
      <Button
        data-unread-jump="true"
        onPointerDown={(event) => event.preventDefault()}
        onClick={jump}
        disabled={activePending !== null}
        className="pointer-events-auto"
        size="xs"
        variant="glass"
      >
        <HistoryIcon className="size-3.5" />
        {activePending !== null ? gt`Finding where you left off…` : gt`Jump to where you left off`}
      </Button>
    </div>
  );
}
