/**
 * Where "New since last visit" goes in a thread's timeline. The anchor is the
 * visit watermark the thread had before this open (`lastVisitedAt`), which the
 * visit tracker sets to the shell's `updatedAt` while the user looks at it.
 */

interface UnreadAnchorInput {
  readonly lastVisitedAt: string | null | undefined;
  readonly latestRun: {
    readonly requestedAt: string | null;
    readonly startedAt: string | null;
    readonly completedAt: string | null;
  } | null;
}

/**
 * The time after which a row counts as new, or null for a thread never
 * visited (everything is new, so no rule). Mark unread rewinds the watermark
 * to 1 ms before the latest run completed, which would leave nothing after it,
 * so that rewind maps to just before the latest run was requested.
 */
export function resolveUnreadAnchorAt(input: UnreadAnchorInput): string | null {
  const visitedAtMs = Date.parse(input.lastVisitedAt ?? "");
  if (Number.isNaN(visitedAtMs)) return null;
  const run = input.latestRun;
  const completedAtMs = Date.parse(run?.completedAt ?? "");
  // Same test as `markedUnread` in client-runtime's threadVisits.ts; change both together.
  if (!Number.isNaN(completedAtMs) && visitedAtMs === completedAtMs - 1) {
    const runStartMs = Date.parse(run?.requestedAt ?? run?.startedAt ?? "");
    if (!Number.isNaN(runStartMs)) return new Date(runStartMs - 1).toISOString();
  }
  return new Date(visitedAtMs).toISOString();
}

interface UnreadRow {
  readonly id: string;
  readonly kind: string;
  readonly createdAt: string | null;
  readonly message?: {
    readonly role: string;
    readonly createdBy?: string | undefined;
    readonly creationSource?: string | undefined;
    readonly scheduledTaskId?: string | undefined;
    readonly createdAt?: string;
  };
}

export type UnreadBoundary =
  | { readonly kind: "row"; readonly rowId: string; readonly index: number }
  /** Every loaded row is new and older history is still unloaded. */
  | { readonly kind: "before-loaded" };

// Placeholders the next stream event replaces; a rule on one would jump.
const TRANSIENT_ROW_KINDS = new Set(["working", "thinking", "work-live"]);

export interface UnreadWindow {
  readonly anchorAt: string | null;
  /** The shell's `updatedAt` at the open: later rows arrived while the user was watching. */
  readonly seenUntil: string;
}

/**
 * The first row created after the anchor, if it arrived before the open. Scans back from the end
 * and stops at the first row at or before the anchor, so a long timeline costs only its new tail.
 */
export function resolveUnreadBoundary(
  rows: ReadonlyArray<UnreadRow>,
  window: UnreadWindow | null,
  hasMoreHistory: boolean,
): UnreadBoundary | null {
  const anchorMs = Date.parse(window?.anchorAt ?? "");
  const seenUntilMs = Date.parse(window?.seenUntil ?? "");
  if (Number.isNaN(anchorMs) || Number.isNaN(seenUntilMs)) return null;
  let first = -1;
  let reachedRead = false;
  for (let index = rows.length - 1; index >= 0; index -= 1) {
    const row = rows[index]!;
    if (row.createdAt === null || TRANSIENT_ROW_KINDS.has(row.kind)) continue;
    const createdAtMs = Date.parse(row.createdAt);
    if (Number.isNaN(createdAtMs)) continue;
    if (createdAtMs <= anchorMs) {
      reachedRead = true;
      break;
    }
    // A message the person typed is never where the line starts, wherever they sent it from, but
    // it does not end the unread run: "Mark unread from here" can sit above later typed messages.
    // Agent sends, steers and scheduled prompts are role "user" too, and server resends and UI-made
    // scheduled tasks are createdBy "user"; the same test as the server's tells typed ones apart.
    const message = row.kind === "message" ? row.message : undefined;
    const typedByUser =
      message?.role === "user" &&
      (message.createdBy === undefined || message.createdBy === "user") &&
      (message.creationSource === undefined ||
        message.creationSource === "web" ||
        message.creationSource === "mobile") &&
      message.scheduledTaskId === undefined;
    if (!typedByUser) first = index;
  }
  if (first === -1 || Date.parse(rows[first]!.createdAt!) > seenUntilMs) return null;
  if (!reachedRead && hasMoreHistory) return { kind: "before-loaded" };
  return { kind: "row", rowId: rows[first]!.id, index: first };
}

/**
 * The moment "Mark unread from here" uses for a row: a message's own creation time, else the
 * row's. Placeholders and rows without a time have none.
 */
export function markUnreadPointOf(row: UnreadRow): string | null {
  if (TRANSIENT_ROW_KINDS.has(row.kind)) return null;
  return row.message?.createdAt ?? row.createdAt;
}
