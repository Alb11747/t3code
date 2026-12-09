// @effect-diagnostics globalTimers:off - Debounces localStorage writes from scroll handlers, outside an Effect runtime.
import type { RememberedTimelinePosition } from "./timelineScrollAnchoring";

/**
 * Keeps each thread's reading position across reloads and desktop restarts, which drop the
 * in-memory positions in timelineScrollAnchoring. Only a row id and the offset within it are
 * stored: a thread that no longer exists is never opened, so its entry just ages out of the cap.
 */
const STORAGE_KEY = "t3code:timeline-positions:v1";
// Same cap as the in-memory positions.
const MAX_POSITIONS = 100;
// Scrolling rewrites the position every frame; storage only needs where it came to rest.
const WRITE_DELAY_MS = 500;

interface StoredPosition {
  readonly rowId: string;
  readonly offsetWithinRow: number;
}

let positions: Map<string, StoredPosition> | null = null;
let writeTimer: ReturnType<typeof setTimeout> | undefined;
// Another tab's writes survive a tab that changed nothing; tabs that both change positions still race.
let dirty = false;

function load(): Map<string, StoredPosition> {
  if (positions !== null) return positions;
  positions = new Map();
  try {
    const saved: unknown = JSON.parse(window.localStorage.getItem(STORAGE_KEY) ?? "[]");
    if (Array.isArray(saved)) {
      for (const entry of saved.slice(-MAX_POSITIONS)) {
        if (!Array.isArray(entry)) continue;
        const [threadKey, rowId, offsetWithinRow] = entry as unknown[];
        if (
          typeof threadKey === "string" &&
          typeof rowId === "string" &&
          typeof offsetWithinRow === "number" &&
          Number.isFinite(offsetWithinRow)
        ) {
          positions.set(threadKey, { rowId, offsetWithinRow });
        }
      }
    }
  } catch {
    // Unreadable storage (private mode, corrupt JSON) starts empty; positions are a convenience.
  }
  return positions;
}

function flush() {
  if (writeTimer !== undefined) clearTimeout(writeTimer);
  writeTimer = undefined;
  if (positions === null || !dirty) return;
  dirty = false;
  try {
    window.localStorage.setItem(
      STORAGE_KEY,
      JSON.stringify(
        [...positions].map(([threadKey, { rowId, offsetWithinRow }]) => [
          threadKey,
          rowId,
          Math.round(offsetWithinRow),
        ]),
      ),
    );
  } catch {
    // A full or blocked storage keeps the in-memory positions for this session.
  }
}

if (typeof window !== "undefined") window.addEventListener("pagehide", flush);

/**
 * A position from an earlier session. It has no usable scroll offset (NaN), so a row outside the
 * loaded history opens the thread at its end instead of at a stale offset.
 */
export function readStoredTimelinePosition(
  threadKey: string,
): RememberedTimelinePosition | undefined {
  if (typeof window === "undefined") return undefined;
  const stored = load().get(threadKey);
  if (stored === undefined) return undefined;
  return { ...stored, scrollOffset: Number.NaN, atEnd: false };
}

/** Following the end is the default, so it is stored as no entry. */
export function storeTimelinePosition(threadKey: string, position: RememberedTimelinePosition) {
  if (typeof window === "undefined") return;
  const stored = load();
  const previous = stored.get(threadKey);
  if (position.atEnd) {
    if (previous === undefined) return;
    stored.delete(threadKey);
  } else {
    if (
      previous?.rowId === position.rowId &&
      Math.round(previous.offsetWithinRow) === Math.round(position.offsetWithinRow)
    ) {
      return;
    }
    stored.delete(threadKey);
    stored.set(threadKey, { rowId: position.rowId, offsetWithinRow: position.offsetWithinRow });
    if (stored.size > MAX_POSITIONS) {
      const oldest = stored.keys().next().value;
      if (oldest !== undefined) stored.delete(oldest);
    }
  }
  dirty = true;
  if (writeTimer === undefined) writeTimer = setTimeout(flush, WRITE_DELAY_MS);
}
