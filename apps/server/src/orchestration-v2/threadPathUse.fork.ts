// oxlint-disable effecttsgo/node-builtin-import -- Paths are canonicalized by their own shape, not the host's.
import * as NodePath from "node:path";

import type { ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { isWindowsAbsolutePath, normalizeProjectPathForComparison } from "@t3tools/shared/path";
import type * as DateTime from "effect/DateTime";

/** How a folder relates to a queried path. */
export type ThreadPathRelation = "exact" | "inside" | "contains";

/**
 * Where a thread or project uses a folder: a thread's worktree, the task folder holding it (with
 * the sibling repositories' worktrees), or, for a thread without a worktree, its project's root
 * and tracked folders.
 */
export type PathUseField = "worktreePath" | "taskFolder" | "projectRoot" | "trackedFolder";

export interface ThreadPathCandidate {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly title: string;
  readonly updatedAt: DateTime.Utc;
  readonly archived: boolean;
  readonly deleted: boolean;
  readonly settled: boolean;
  readonly field: PathUseField;
  readonly path: string;
}

export interface ProjectPathCandidate {
  readonly projectId: ProjectId;
  readonly title: string;
  readonly deleted: boolean;
  readonly field: "projectRoot" | "trackedFolder";
  readonly path: string;
}

/** Loose matches: callers refine them with `resolvePathUses`. */
export interface PathUseCandidates {
  readonly threads: ReadonlyArray<ThreadPathCandidate>;
  readonly projects: ReadonlyArray<ProjectPathCandidate>;
}

export interface ThreadPathUse extends ThreadPathCandidate {
  readonly relation: ThreadPathRelation;
}

export interface ProjectPathUse extends ProjectPathCandidate {
  readonly relation: ThreadPathRelation;
}

export interface PathUses {
  /** One entry per thread, its closest match, ordered by thread id so pages stay stable. */
  readonly threads: ReadonlyArray<ThreadPathUse>;
  /** Every project folder that matches, deleted projects included. */
  readonly projects: ReadonlyArray<ProjectPathUse>;
  /** A thread that is not deleted (archived counts) or a live project uses the path in any relation. */
  readonly bound: boolean;
}

/**
 * The absolute path with `.`, `..`, doubled and trailing separators resolved, by the path's own
 * shape (Windows drive or UNC, else POSIX), or null when it is not absolute.
 */
export function canonicalAbsolutePath(value: string): string | null {
  const trimmed = value.trim();
  if (isWindowsAbsolutePath(trimmed) || /^[\\/]{2}/.test(trimmed)) {
    // A bare `C:` is relative to that drive's current directory.
    if (/^[a-zA-Z]:$/.test(trimmed)) return null;
    return NodePath.win32.resolve(trimmed);
  }
  return trimmed.startsWith("/") ? NodePath.posix.resolve(trimmed) : null;
}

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

/** Whether two loose keys may be the same folder, or one inside the other. */
export const looseKeysRelated = (left: string, right: string) =>
  left === right || left.startsWith(`${right}/`) || right.startsWith(`${left}/`);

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

const RELATION_RANK: Record<ThreadPathRelation, number> = { exact: 0, inside: 1, contains: 2 };
const FIELD_RANK: Record<PathUseField, number> = {
  worktreePath: 0,
  taskFolder: 1,
  projectRoot: 2,
  trackedFolder: 3,
};

/** Refines loose candidates against `path` and keeps each thread's closest match. */
export function resolvePathUses(candidates: PathUseCandidates, path: string): PathUses {
  const relate = <C extends { readonly path: string }>(candidate: C) => {
    const relation = threadPathRelation(candidate.path, path);
    return relation === null ? [] : [{ ...candidate, relation }];
  };
  const closer = (left: ThreadPathUse, right: ThreadPathUse) =>
    RELATION_RANK[left.relation] - RELATION_RANK[right.relation] ||
    FIELD_RANK[left.field] - FIELD_RANK[right.field];
  const best = new Map<ThreadId, ThreadPathUse>();
  for (const use of candidates.threads.flatMap(relate)) {
    const current = best.get(use.threadId);
    if (current === undefined || closer(use, current) < 0) best.set(use.threadId, use);
  }
  const threads = [...best.values()].toSorted((left, right) =>
    left.threadId.localeCompare(right.threadId),
  );
  const projects = candidates.projects
    .flatMap(relate)
    .toSorted(
      (left, right) =>
        left.projectId.localeCompare(right.projectId) || left.path.localeCompare(right.path),
    );
  return {
    threads,
    projects,
    bound: threads.some((use) => !use.deleted) || projects.some((project) => !project.deleted),
  };
}
