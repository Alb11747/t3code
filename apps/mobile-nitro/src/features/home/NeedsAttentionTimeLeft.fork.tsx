import { needsAttentionTimeLeft } from "@t3tools/client-runtime/state/needsAttentionDeadline";
import { Text } from "nitro-ui-renderer";

import { useMessages } from "../../i18n/messages.ts";
import { useSecondClock } from "../../lib/useSecondClock.ts";

/** On the rows' shared clock, stepped to the minute so the label re-renders once a minute. */
export function NeedsAttentionTimeLeft(props: {
  readonly deadline: string;
  readonly color: string;
  readonly style?: { readonly opacity: number };
}) {
  const nowMs = useSecondClock(true, (ms) => Math.floor(ms / 60_000) * 60_000);
  return (
    <Text fontSize={13} fontWeight="bold" color={props.color} style={props.style}>
      {needsAttentionTimeLeft(props.deadline, nowMs, useMessages())}
    </Text>
  );
}
