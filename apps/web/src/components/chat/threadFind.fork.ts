import type { OrchestrationV2SearchThreadResult } from "@t3tools/contracts";

/** The server lists at most this many messages with matches, around the one it selected. */
const LISTED_MESSAGES = 17;
/** Steps left before the end of the list when a new one is requested, for a held-down key. */
const LIST_MARGIN = 4;

/**
 * Whether a step while the server counts should ask for a list around its match. A step off the
 * list has to wait for the full count, which can take many seconds.
 */
export function nearsListEnd(
  navigation: NonNullable<OrchestrationV2SearchThreadResult["navigation"]>,
  entryId: string,
): boolean {
  const index = navigation.findIndex((entry) => entry.entryId === entryId);
  return (
    navigation.length >= LISTED_MESSAGES &&
    (index < LIST_MARGIN || index >= navigation.length - LIST_MARGIN)
  );
}
