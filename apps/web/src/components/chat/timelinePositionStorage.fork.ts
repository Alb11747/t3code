// @effect-diagnostics globalTimers:off - Debounces localStorage writes from scroll handlers, outside an Effect runtime.
import type { RememberedTimelinePosition } from "./timelineScrollAnchoring";

/**
 * Keeps each thread's reading position across reloads and desktop restarts, which drop the
 * in-memory positions in timelineScrollAnchoring. Only a row id and the offset within it are
 * stored: a deleted thread is never opened, so its entry just ages out of the cap.
 */
// Expanded work groups and runs are not stored: a position inside one reopens near its row, not on it.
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
// This tab's changes since its last write (null removes); a write applies only these onto what
// storage holds then, so tabs keep each other's positions for other threads.
const changes = new Map<string, StoredPosition | null>();
let writeTimer: ReturnType<typeof setTimeout> | undefined;

/** Null when storage cannot be read at all (blocked), as opposed to empty or corrupt. */
function readStorage(): Map<string, StoredPosition> | null {
  const read = new Map<string, StoredPosition>();
  let raw: string | null;
  try {
    raw = window.localStorage.getItem(STORAGE_KEY);
  } catch {
    return null;
  }
  try {
    const saved: unknown = JSON.parse(raw ?? "[]");
    if (!Array.isArray(saved)) return read;
    for (const entry of saved.slice(-MAX_POSITIONS)) {
      if (!Array.isArray(entry)) continue;
      const [threadKey, rowId, offsetWithinRow] = entry as unknown[];
      if (
        typeof threadKey === "string" &&
        typeof rowId === "string" &&
        typeof offsetWithinRow === "number" &&
        Number.isFinite(offsetWithinRow)
      ) {
        read.set(threadKey, { rowId, offsetWithinRow });
      }
    }
  } catch {
    // Corrupt JSON reads as empty; positions are a convenience.
  }
  return read;
}

function load(): Map<string, StoredPosition> {
  positions ??= readStorage() ?? new Map();
  return positions;
}

function put(map: Map<string, StoredPosition>, threadKey: string, value: StoredPosition | null) {
  map.delete(threadKey);
  if (value === null) return;
  map.set(threadKey, value);
  if (map.size > MAX_POSITIONS) {
    const oldest = map.keys().next().value;
    if (oldest !== undefined) map.delete(oldest);
  }
}

function flush() {
  if (writeTimer !== undefined) clearTimeout(writeTimer);
  writeTimer = undefined;
  if (changes.size === 0) return;
  // Blocked storage: the in-memory map already holds every change and stays this session's copy.
  const merged = readStorage() ?? load();
  for (const [threadKey, value] of changes) put(merged, threadKey, value);
  changes.clear();
  positions = merged;
  try {
    window.localStorage.setItem(
      STORAGE_KEY,
      JSON.stringify(
        [...merged].map(([threadKey, { rowId, offsetWithinRow }]) => [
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
  let next: StoredPosition | null = null;
  if (position.atEnd) {
    // Not clearing an entry this tab's copy lacks keeps following the end free of writes; another
    // tab's newer position for the thread survives until this tab scrolls away from the end.
    if (previous === undefined) return;
  } else {
    if (
      previous?.rowId === position.rowId &&
      Math.round(previous.offsetWithinRow) === Math.round(position.offsetWithinRow)
    ) {
      return;
    }
    next = { rowId: position.rowId, offsetWithinRow: position.offsetWithinRow };
  }
  put(stored, threadKey, next);
  changes.set(threadKey, next);
  writeTimer ??= setTimeout(flush, WRITE_DELAY_MS);
}
