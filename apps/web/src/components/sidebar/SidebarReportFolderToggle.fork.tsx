import { ChevronRightIcon } from "lucide-react";
import { plural, part, msg, useGT, useMessages } from "gt-react";
import type { MouseEvent as ReactMouseEvent } from "react";

import { cn } from "~/lib/utils";

const DOT_CLASS_NAME = {
  attention: "bg-warning",
  failed: "bg-error",
  unread: "bg-success",
  working: "bg-info",
} as const;

// Shares the project folder header's strings and their translations.
const DOT_LABEL = {
  attention: msg({ context: "project folder status, read after its name" })`, needs you`,
  failed: msg({ context: "project folder status, read after its name" })`, failed`,
  unread: msg({ context: "project folder status, read after its name" })`, done`,
  working: msg({ context: "project folder status, read after its name" })`, working`,
} as const;

/** Fork: the chevron and count on an owner's row that opens its reporting-thread folder. */
export function SidebarReportFolderToggle(props: {
  readonly count: number;
  readonly expanded: boolean;
  /** The most urgent state among the closed folder's threads, as a project folder shows it. */
  readonly dot: keyof typeof DOT_CLASS_NAME | null;
  readonly onToggle: () => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const handleClick = (event: ReactMouseEvent) => {
    event.preventDefault();
    event.stopPropagation();
    props.onToggle();
  };
  return (
    <button
      type="button"
      aria-expanded={props.expanded}
      aria-label={
        gt`${plural({ count: props.count }, { one: part`${{ count: props.count }} reporting thread`, other: part`${{ count: props.count }} reporting threads` })}` +
        (props.dot ? m(DOT_LABEL[props.dot]) : "")
      }
      onClick={handleClick}
      onDoubleClick={(event) => event.stopPropagation()}
      className="-ms-1 inline-flex h-5 shrink-0 cursor-pointer items-center gap-0.5 rounded-sm pe-1 text-xs tabular-nums text-muted-foreground outline-none hover:text-foreground focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
    >
      <ChevronRightIcon
        aria-hidden
        className={cn(
          "size-3.5 transition-transform motion-reduce:transition-none",
          props.expanded && "rotate-90",
        )}
      />
      {props.count}
      {props.dot ? (
        <span
          aria-hidden
          className={cn("ms-1 size-1.5 shrink-0 rounded-full", DOT_CLASS_NAME[props.dot])}
        />
      ) : null}
    </button>
  );
}
