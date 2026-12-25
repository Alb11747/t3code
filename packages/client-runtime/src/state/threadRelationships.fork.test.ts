import { describe, expect, it } from "vite-plus/test";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  deriveThreadRelationshipGraph,
  immediateThreadRelationships,
  isParentThreadRelationship,
  threadRelationshipRowStatus,
} from "./threadRelationships.ts";

describe("thread relationships", () => {
  it("links a thread to the thread it reports to without making it a parent", () => {
    const owner = ThreadId.make("owner");
    const reporter = ThreadId.make("reporter");
    const graph = deriveThreadRelationshipGraph({
      threads: [
        { id: owner, status: "running", lineage: { parentThreadId: null } },
        {
          id: reporter,
          status: "completed",
          lineage: { parentThreadId: null },
          reportTo: { threadId: owner },
        },
      ] as never,
      projection: null,
    });
    const [ownerRow] = immediateThreadRelationships(graph, reporter);
    expect(ownerRow).toMatchObject({ threadId: owner, edge: { kind: "report" } });
    expect(isParentThreadRelationship(ownerRow!.edge, reporter)).toBe(false);
    expect(threadRelationshipRowStatus(graph, ownerRow!)).toBe("running");
    const [reporterRow] = immediateThreadRelationships(graph, owner);
    expect(threadRelationshipRowStatus(graph, reporterRow!)).toBe("completed");
  });

  it("keeps both relationships when a fork reports to its source thread", () => {
    const owner = ThreadId.make("owner");
    const child = ThreadId.make("fork");
    const graph = deriveThreadRelationshipGraph({
      threads: [
        { id: owner, status: "running", lineage: { parentThreadId: null } },
        {
          id: child,
          status: "running",
          lineage: { parentThreadId: owner, relationshipToParent: "fork" },
          reportTo: { threadId: owner },
        },
      ] as never,
      projection: null,
    });
    for (const root of [owner, child]) {
      expect(immediateThreadRelationships(graph, root).map(({ edge }) => edge.kind)).toEqual([
        "fork",
        "report",
      ]);
    }
  });
});
