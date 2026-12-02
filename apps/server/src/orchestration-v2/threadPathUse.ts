import { isWindowsAbsolutePath, normalizeProjectPathForComparison } from "@t3tools/shared/path";

/** How a thread's folder relates to a queried path. */
export type ThreadPathRelation = "exact" | "inside" | "contains";

/**
 * The key `orchestration_v2_projection_threads_worktree_path_key_idx` stores:
 * SQLite `trim` (spaces only), `\` to `/`, trailing `/` removed, ASCII-only `lower`.
 * It is a loose superset; `threadPathRelation` decides the real match.
 */
export const looseThreadPathKey = (value: string) =>
  value
    .replace(/^ +| +$/g, "")
    .replaceAll("\\", "/")
    .replace(/\/+$/, "")
    .replace(/[A-Z]/g, (letter) => letter.toLowerCase());

/** Loose keys of every folder above `key`, outermost first (`""` is the POSIX root). */
export const looseAncestorKeys = (key: string) => {
  const parts = key.split("/");
  return parts.slice(0, -1).map((_, index) => parts.slice(0, index + 1).join("/"));
};

/**
 * Whether `stored` is `query`, inside it, or contains it. Windows drive and UNC
 * paths compare case-insensitively with either separator; POSIX paths compare
 * exactly. Matches whole segments only, so `C:/a/foo` never matches `C:/a/foobar`.
 */
export function threadPathRelation(stored: string, query: string): ThreadPathRelation | null {
  const storedKey = normalizeProjectPathForComparison(stored);
  const queryKey = normalizeProjectPathForComparison(query);
  if (storedKey === queryKey) return "exact";
  const windows = isWindowsAbsolutePath(queryKey);
  if (isWindowsAbsolutePath(storedKey) !== windows) return null;
  const separator = windows ? "\\" : "/";
  const within = (child: string, parent: string) =>
    child.startsWith(parent.endsWith(separator) ? parent : `${parent}${separator}`);
  if (within(storedKey, queryKey)) return "inside";
  if (within(queryKey, storedKey)) return "contains";
  return null;
}
