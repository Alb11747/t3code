import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import { needsUserDetail, type NeedsUserState } from "@t3tools/client-runtime/state/thread-leads";
import { msg, T, useMessages } from "gt-react";
import type { ReactNode } from "react";

import { textDirection } from "~/textDirection";
import { NeedsAttentionTimeLeft } from "./NeedsAttentionDeadline.fork";

const STATE_LABEL = {
  approval: msg("Waits for your approval"),
  input: msg("Waits for your answer"),
  action: msg("Waits for you to finish a step"),
  request: msg("A guest's message waits for you"),
  marked: msg("Waits for you"),
} satisfies Record<NeedsUserState, string>;

/** Fork: the second line of a Needs you row: why it waits, the time left, and its lead. */
export function SidebarNeedsYouLine(props: {
  readonly thread: EnvironmentThreadShell;
  readonly lead: string | undefined;
}) {
  const m = useMessages();
  const { state, reason, deadline } = needsUserDetail(props.thread);
  const text = reason ?? m(STATE_LABEL[state]);
  return (
    <div className="flex min-h-4 min-w-0 items-center gap-1.5 text-secondary-label text-xs">
      <span className="min-w-0 truncate" dir={textDirection(text)}>
        {text}
      </span>
      {deadline === null ? null : (
        <span className="shrink-0 tabular-nums">
          <NeedsAttentionTimeLeft deadline={deadline} />
        </span>
      )}
      {props.lead === undefined ? null : (
        <span className="ms-auto max-w-[40%] min-w-0 shrink-0 truncate rounded bg-muted px-1.5 text-2xs text-muted-foreground">
          {props.lead}
        </span>
      )}
    </div>
  );
}

/** Fork: the heading of a section the user cannot fold. */
export function SidebarStaticSectionHeader(props: {
  readonly testId: string;
  readonly count?: number;
  readonly children: ReactNode;
}) {
  return (
    <li
      data-testid={props.testId}
      data-thread-selection-safe
      className="mx-0.5 flex h-8 list-none items-center gap-2 px-2 text-xs font-medium text-sidebar-muted-foreground"
    >
      <span className="min-w-0 truncate">{props.children}</span>
      {props.count === undefined ? (
        <span aria-hidden className="h-px min-w-2 flex-1 bg-sidebar-border/50" />
      ) : (
        <span className="ms-auto font-normal tabular-nums">{props.count}</span>
      )}
    </li>
  );
}

/** Fork: the heading over the ordinary list while Needs you or Leads is shown above it. */
export const SidebarThreadsHeader = () => (
  <SidebarStaticSectionHeader testId="sidebar-threads-header">
    <T context="sidebar section">Threads</T>
  </SidebarStaticSectionHeader>
);
