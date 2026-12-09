import { msg, useGT } from "gt-react";
import { MailIcon } from "lucide-react";
import { use, type MouseEvent as ReactMouseEvent } from "react";

import { contextMenuSourceOf } from "../../contextMenuSource";
import { m } from "../../i18n/messages";
import { readLocalApi } from "../../localApi";
import type { ChatMessage } from "../../types";
import { Button } from "../ui/button";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { TimelineRowCtx } from "./timelineRowContext";
import { useMarkUnreadFromHere } from "./useMarkUnreadFromHere.fork";

// Right-clicks here keep the browser's own menu: links, media, code, fields, and selected text.
// Shift+right-click always does, for Inspect, Translate and similar.
const NATIVE_MENU_TARGETS = "a, img, video, audio, pre, code, input, textarea, [contenteditable]";

/**
 * Opens the row menu with "Mark unread from here" when a timeline row is right-clicked. Returns
 * without preventing the event when the browser's own menu fits better.
 */
export function openMarkUnreadMenu(event: ReactMouseEvent, onMark: () => void) {
  if (event.defaultPrevented || event.shiftKey) return;
  const target = event.target;
  if (target instanceof Element && target.closest(NATIVE_MENU_TARGETS)) return;
  if (window.getSelection()?.isCollapsed === false) return;
  const api = readLocalApi();
  if (!api) return;
  event.preventDefault();
  void api.contextMenu
    .show(
      [{ id: "mark-unread-from-here", label: m(msg("Mark unread from here")), icon: "mail-open" }],
      { x: event.clientX, y: event.clientY },
      contextMenuSourceOf(event),
    )
    .then((action) => {
      if (action === "mark-unread-from-here") onMark();
    });
}

/** The reply's hover action: everything from this reply on becomes unread. */
export function MarkUnreadFromHereButton({ message }: { readonly message: ChatMessage }) {
  const { threadRef } = use(TimelineRowCtx);
  const gt = useGT();
  const markUnreadFromHere = useMarkUnreadFromHere();
  if (!threadRef) return null;
  const label = gt`Mark unread from here`;
  return (
    <SharedTooltipTrigger
      side="top"
      render={
        <Button
          type="button"
          size="xs"
          variant="ghost"
          onClick={() => markUnreadFromHere(threadRef, message.createdAt)}
          aria-label={label}
          data-mark-unread-from-here="true"
        />
      }
      label={label}
    >
      <MailIcon aria-hidden="true" className="size-3" />
    </SharedTooltipTrigger>
  );
}
