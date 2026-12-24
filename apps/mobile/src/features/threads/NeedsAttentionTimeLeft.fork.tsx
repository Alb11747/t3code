import { needsAttentionTimeLeft } from "@t3tools/client-runtime/state/needsAttentionDeadline";
import { useMessages } from "gt-react-native";

import { useNowMinuteMs } from "../../lib/clock";

/** Nested in the status label's text; ticks on the shared minute. */
export function NeedsAttentionTimeLeft(props: { readonly deadline: string }) {
  return ` ${needsAttentionTimeLeft(props.deadline, useNowMinuteMs(), useMessages())}`;
}
