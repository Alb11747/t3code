import { needsAttentionTimeLeft } from "@t3tools/client-runtime/state/needsAttentionDeadline";
import type { ThreadNeedsAttention } from "@t3tools/contracts/threadNeedsAttention.fork";
import type { TimestampFormat } from "@t3tools/contracts/settings";
import { useGT, useMessages } from "gt-react";

import { useNowMinute } from "../../hooks/useNowMinute";
import { formatDateTimeTimestamp } from "../../timestampFormat";

/** Subscribes to the shared minute tick itself, so only the label re-renders each minute. */
export function NeedsAttentionTimeLeft(props: { deadline: string }) {
  const nowMinute = useNowMinute();
  const m = useMessages();
  const label = needsAttentionTimeLeft(props.deadline, Date.parse(`${nowMinute}:00.000Z`), m);
  // An element of its own, so the status label's gap separates it.
  return <span>{label}</span>;
}

/** The hover card's line for a mark with a deadline: the full date, then the reason. */
export function NeedsAttentionDeadlineLine(props: {
  mark: ThreadNeedsAttention | null | undefined;
  timestampFormat: TimestampFormat;
}) {
  const gt = useGT();
  if (!props.mark?.deadline) return null;
  const time = formatDateTimeTimestamp(props.mark.deadline, props.timestampFormat);
  return (
    <div className="wrap-break-word text-foreground">
      {gt`Due ${{ time }}: ${{ reason: props.mark.reason }}`}
    </div>
  );
}
