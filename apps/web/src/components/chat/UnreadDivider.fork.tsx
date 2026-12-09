import { useGT } from "gt-react";
import { ArrowDownIcon, ArrowUpIcon } from "lucide-react";
import { useEffect, useEffectEvent, useRef, useState } from "react";

import { cn } from "~/lib/utils";
import { Button } from "../ui/button";
import type { UnreadBoundary } from "./unreadDivider.fork.logic";
import { setUnreadJumpAvailable, useUnreadJumpStore } from "./unreadJumpStore.fork";

// Matches the history loader's own auto-continue cap (MAX_AUTO_CONTINUE_HISTORY_PAGES).
const MAX_JUMP_HISTORY_PAGES = 16;

/** The "New since last visit" rule, drawn above the first new row. */
export function UnreadDividerRule() {
  const gt = useGT();
  const label = gt`New since last visit`;
  return (
    <div className="messages-timeline-row-frame">
      <div
        role="separator"
        aria-label={label}
        data-unread-divider="true"
        className="chat-content-lane flex items-center gap-3 pt-2 pb-3 text-primary text-xs"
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

type RuleSide = "visible" | "above" | "below";

interface UnreadJumpHistory {
  readonly hasMoreHistory: boolean;
  readonly loading: boolean;
  readonly error: string | null;
  readonly onLoadEarlier: () => void;
}

/**
 * The "Jump to new messages" pill, on the side of the view the rule is on. Shows while the rule is off
 * screen, and while older history pages in to find a rule that is not loaded yet; clicking it then
 * cancels. Also serves palette and shortcut requests.
 */
export function UnreadJumpControl({
  threadKey,
  boundary,
  rowCount,
  history,
  bottomInset,
  listReady,
  getScrollNode,
  estimateSide,
  onJump,
}: {
  readonly threadKey: string;
  readonly boundary: UnreadBoundary | null;
  readonly rowCount: number;
  readonly history: UnreadJumpHistory | undefined;
  /** Clearance above the composer; the pill stacks above "Scroll to end" when the rule is below. */
  readonly bottomInset: number;
  /** The list has mounted its scroll node. */
  readonly listReady: boolean;
  readonly getScrollNode: () => HTMLElement | null;
  /** For a rule outside the list's draw buffer, from its estimated row positions. */
  readonly estimateSide: (index: number) => "above" | "below";
  readonly onJump: (index: number) => void;
}) {
  const gt = useGT();
  const available = boundary !== null;
  const boundaryIndex = boundary?.kind === "row" ? boundary.index : null;
  // Keyed by thread and row: the timeline is not keyed by thread, so a side measured for another
  // thread's rule must not hide or aim this one. Unmeasured, it falls back to the estimate.
  const [measured, setMeasured] = useState<{
    readonly threadKey: string;
    readonly index: number;
    readonly side: RuleSide;
  } | null>(null);
  const ruleSide: RuleSide | null =
    measured?.threadKey === threadKey && measured.index === boundaryIndex ? measured.side : null;
  const measureRuleSide = useEffectEvent((forThread: string) => {
    const node = getScrollNode();
    if (node === null || boundaryIndex === null || forThread !== threadKey) return;
    const rule = node.querySelector("[data-unread-divider]")?.getBoundingClientRect();
    const view = node.getBoundingClientRect();
    const next: RuleSide =
      rule === undefined
        ? estimateSide(boundaryIndex)
        : rule.bottom <= view.top
          ? "above"
          : rule.top >= view.bottom
            ? "below"
            : "visible";
    setMeasured((current) =>
      current?.threadKey === forThread && current.index === boundaryIndex && current.side === next
        ? current
        : { threadKey: forThread, index: boundaryIndex, side: next },
    );
  });
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- follows the list's scroll position, which lives in the DOM; state changes only when the rule changes side
  useEffect(() => {
    const node = listReady ? getScrollNode() : null;
    if (node === null || boundaryIndex === null) return;
    const measure = () => measureRuleSide(threadKey);
    const frame = requestAnimationFrame(measure);
    node.addEventListener("scroll", measure, { passive: true });
    return () => {
      cancelAnimationFrame(frame);
      node.removeEventListener("scroll", measure);
    };
  }, [getScrollNode, listReady, boundaryIndex, threadKey]);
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
  // The timeline is not keyed by thread, so paging for a thread the user left must not resume later.
  if (pending !== null && pending.threadKey !== threadKey) setPending(null);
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
    // A click while paging cancels; the loader may never report a page that adds nothing.
    if (activePending !== null) setPending(null);
    else if (boundary?.kind === "row") onJump(boundary.index);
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

  if (!available) return null;
  if (boundary.kind === "row" && ruleSide === "visible" && activePending === null) return null;
  const side =
    boundary.kind === "before-loaded" || ruleSide === "visible"
      ? "above"
      : (ruleSide ?? estimateSide(boundary.index));
  return (
    <div
      className={cn(
        "chat-scroll-to-bottom pointer-events-none absolute z-30 flex justify-center py-1.5",
        side === "above" && "top-3",
      )}
      // "Scroll to end" sits just above the composer; stack above it.
      style={side === "below" ? { bottom: bottomInset + 40 } : undefined}
    >
      <Button
        data-unread-jump={side}
        onPointerDown={(event) => event.preventDefault()}
        onClick={jump}
        className="pointer-events-auto"
        size="xs"
        variant="glass"
      >
        {side === "above" ? (
          <ArrowUpIcon className="size-3.5" />
        ) : (
          <ArrowDownIcon className="size-3.5" />
        )}
        {activePending !== null ? gt`Finding new messages…` : gt`Jump to new messages`}
      </Button>
    </div>
  );
}
