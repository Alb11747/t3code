import { T, useGT } from "gt-react";
import type { ReactNode } from "react";

import { cn } from "~/lib/utils";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import type { SidebarRowLayout } from "./sidebarRowLayout";

/** Fork: an answer the row's own status hides, because the lead works or waits again. */
export const SidebarUnreadAnswerDot = () => (
  <span className="size-1.5 shrink-0 rounded-full bg-success">
    <span className="sr-only">
      <T>Unread answer</T>
    </span>
  </span>
);

/** Fork: how many of a lead's workers run, right after its title. */
export function SidebarRunningCount(props: { readonly count: number }) {
  const gt = useGT();
  if (props.count === 0) return null;
  const label = gt`${{ count: props.count }} running`;
  return (
    <SharedTooltipTrigger
      render={
        <span
          role="img"
          aria-label={label}
          className="shrink-0 text-xs text-muted-foreground tabular-nums"
        />
      }
      label={label}
    >
      ({props.count})
    </SharedTooltipTrigger>
  );
}

/** Fork: the state at the end of a row in Leads, as an icon. It stays in view beside the hover controls. */
export const SidebarLeadState = (props: {
  readonly unread: boolean;
  readonly status: { readonly label: string; readonly className: string } | null;
  readonly icon: ReactNode;
}) => (
  <span className="ml-auto flex shrink-0 items-center gap-1.5">
    {props.unread ? <SidebarUnreadAnswerDot /> : null}
    {props.status === null ? null : (
      <SharedTooltipTrigger
        render={
          <span
            role="img"
            aria-label={props.status.label}
            className={cn("inline-flex", props.status.className)}
          />
        }
        label={props.status.label}
      >
        {props.icon}
      </SharedTooltipTrigger>
    )}
  </span>
);

/**
 * Fork: brings the "done" line under a lead to the titles of the threads above it. The list hands
 * its layout over instead of reading it: a read there makes React Compiler rebuild the layout, and
 * with it every row, on each render.
 */
export const SidebarLeadIndent = (props: { readonly layout: SidebarRowLayout }) => (
  <span
    aria-hidden
    className={cn(
      "shrink-0",
      props.layout.hidden.some((token) => token.id === "projectIcon") ? "w-2" : "w-7",
    )}
  />
);
