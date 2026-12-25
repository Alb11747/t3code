import { T, Var } from "gt-react";

/** Fork: an answer the row's own status hides, because the lead works or waits again. */
export const SidebarUnreadAnswerDot = () => (
  <span className="size-1.5 shrink-0 rounded-full bg-success">
    <span className="sr-only">
      <T>Unread answer</T>
    </span>
  </span>
);

/** Fork: how many of a lead's workers run. */
export const SidebarRunningCount = (props: { readonly count: number }) =>
  props.count === 0 ? null : (
    <span className="shrink-0 text-xs text-info-foreground tabular-nums">
      <T>
        <Var>{props.count}</Var> running
      </T>
    </span>
  );
