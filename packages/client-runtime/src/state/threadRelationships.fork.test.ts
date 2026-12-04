import { describe, expect, it } from "vite-plus/test";
import { ThreadId } from "@t3tools/contracts";

import {
  deriveThreadRelationshipGraph,
  immediateThreadRelationships,
} from "./threadRelationships.ts";

describe("thread relationships (fork)", () => {
  it("drops a delegated child from the old parent's lineage once its shell shows the move", () => {
    const oldParent = ThreadId.make("thread-old-parent");
    const newParent = ThreadId.make("thread-new-parent");
    const child = ThreadId.make("thread-moved-child");
    const shell = (id: ThreadId, parentThreadId: ThreadId | null) => ({
      id,
      title: id,
      status: "running",
      archivedAt: null,
      forkedFrom: null,
      lineage: {
        rootThreadId: parentThreadId ?? id,
        parentThreadId,
        relationshipToParent: parentThreadId === null ? null : "subagent",
      },
    });
    const graph = deriveThreadRelationshipGraph({
      threads: [shell(oldParent, null), shell(newParent, null), shell(child, newParent)] as never,
      // The old parent's task list, read before the move.
      projection: {
        thread: { id: oldParent },
        subagents: [{ childThreadId: child, origin: "app_owned", status: "running" }],
        contextTransfers: [],
      } as never,
    });

    expect(immediateThreadRelationships(graph, oldParent).map((row) => row.threadId)).not.toContain(
      child,
    );
    expect(immediateThreadRelationships(graph, newParent).map((row) => row.threadId)).toContain(
      child,
    );
  });
});
