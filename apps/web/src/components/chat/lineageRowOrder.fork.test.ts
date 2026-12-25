import type {
  ThreadRelationshipGraph,
  ThreadRelationshipWalkRow,
} from "@t3tools/client-runtime/state/thread-relationships";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import { sortLineageSectionRows, type LineageSortableRow } from "./lineageRowOrder.fork";

const currentId = ThreadId.make("current");

function makeWalkRow(input: {
  readonly id: string;
  readonly status: string;
  readonly kind?: "report" | "subagent" | "fork";
  readonly isParent?: boolean;
}): ThreadRelationshipWalkRow {
  const threadId = ThreadId.make(input.id);
  const kind = input.kind ?? "report";
  return {
    threadId,
    fromThreadId: currentId,
    depth: 1,
    edge: input.isParent
      ? { sourceThreadId: threadId, targetThreadId: currentId, kind, status: input.status }
      : { sourceThreadId: currentId, targetThreadId: threadId, kind, status: input.status },
  };
}

function makeGraph(
  entries: ReadonlyArray<{
    readonly id: string;
    readonly createdAt?: string;
    readonly updatedAt?: string;
    readonly activityRunStartedAt?: string;
    readonly latestRunStartedAt?: string;
    readonly latestRunCompletedAt?: string;
  }>,
): ThreadRelationshipGraph {
  return {
    nodes: new Map(
      entries.map((entry) => {
        const threadId = ThreadId.make(entry.id);
        return [
          threadId,
          {
            threadId,
            missing: false,
            thread: {
              id: threadId,
              createdAt: entry.createdAt ? DateTime.makeUnsafe(entry.createdAt) : undefined,
              updatedAt: entry.updatedAt ? DateTime.makeUnsafe(entry.updatedAt) : undefined,
              activityRunStartedAt: entry.activityRunStartedAt
                ? DateTime.makeUnsafe(entry.activityRunStartedAt)
                : null,
              latestRunStartedAt: entry.latestRunStartedAt
                ? DateTime.makeUnsafe(entry.latestRunStartedAt)
                : null,
              latestRunCompletedAt: entry.latestRunCompletedAt
                ? DateTime.makeUnsafe(entry.latestRunCompletedAt)
                : null,
            } as never,
          },
        ];
      }),
    ),
    edges: [],
  };
}

describe("sortLineageSectionRows", () => {
  it("floats running rows above stalled and finished rows, sorted newest-first by time", () => {
    const graph = makeGraph([
      {
        id: "idle-new",
        createdAt: "2026-12-04T10:00:00Z",
        latestRunCompletedAt: "2026-12-04T10:30:00Z",
      },
      {
        id: "running-old",
        createdAt: "2026-12-01T10:00:00Z",
        activityRunStartedAt: "2026-12-04T10:10:00Z",
      },
      {
        id: "stalled-mid",
        createdAt: "2026-12-04T09:00:00Z",
        latestRunStartedAt: "2026-12-04T10:25:00Z",
      },
      {
        id: "running-new",
        createdAt: "2026-12-02T10:00:00Z",
        activityRunStartedAt: "2026-12-04T10:20:00Z",
      },
      {
        id: "idle-old",
        createdAt: "2026-12-04T08:00:00Z",
        latestRunCompletedAt: "2026-12-04T10:05:00Z",
      },
    ]);

    const sorted = sortLineageSectionRows({
      rows: [
        makeWalkRow({ id: "idle-new", status: "completed" }),
        makeWalkRow({ id: "running-old", status: "running" }),
        makeWalkRow({ id: "stalled-mid", status: "stalled" }),
        makeWalkRow({ id: "running-new", status: "running" }),
        makeWalkRow({ id: "idle-old", status: "idle" }),
      ],
      graph,
      subagentsByThreadId: new Map(),
    });

    expect(sorted.map((row) => row.threadId)).toEqual([
      "running-new",
      "running-old",
      "stalled-mid",
      "idle-new",
      "idle-old",
    ]);
  });

  it("interleaves local and remote subagents by status and time", () => {
    const graph = makeGraph([
      { id: "local-older", activityRunStartedAt: "2026-12-04T10:01:00Z" },
      { id: "local-stalled", latestRunStartedAt: "2026-12-04T10:09:00Z" },
    ]);
    const rows: ReadonlyArray<LineageSortableRow> = [
      makeWalkRow({ id: "local-stalled", kind: "subagent", status: "stalled" }),
      makeWalkRow({ id: "local-older", kind: "subagent", status: "running" }),
      {
        remote: {
          status: "running",
          startedAt: DateTime.makeUnsafe("2026-12-04T10:05:00Z"),
          completedAt: null,
          updatedAt: DateTime.makeUnsafe("2026-12-04T10:05:00Z"),
        },
      },
    ];

    const sorted = sortLineageSectionRows({
      rows,
      graph,
      subagentsByThreadId: new Map(),
    });

    expect(sorted.map((row) => ("remote" in row ? "remote" : row.threadId))).toEqual([
      "remote",
      "local-older",
      "local-stalled",
    ]);
  });

  it("keeps parent pinned above running child forks in related rows", () => {
    const graph = makeGraph([
      {
        id: "parent",
        createdAt: "2026-12-01T00:00:00Z",
        latestRunCompletedAt: "2026-12-01T00:00:00Z",
      },
      {
        id: "running-fork",
        createdAt: "2026-12-04T10:00:00Z",
        activityRunStartedAt: "2026-12-04T10:00:00Z",
      },
    ]);

    const sorted = sortLineageSectionRows({
      rows: [
        makeWalkRow({ id: "running-fork", kind: "fork", status: "running" }),
        makeWalkRow({ id: "parent", kind: "fork", status: "completed", isParent: true }),
      ],
      graph,
      subagentsByThreadId: new Map(),
      currentThreadId: currentId,
    });

    expect(sorted.map((row) => row.threadId)).toEqual(["parent", "running-fork"]);
  });
});
