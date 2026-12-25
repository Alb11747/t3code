import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { describe, expect, it } from "vite-plus/test";
import { selectThreadRelationshipShells } from "./entities";
const shell = (id: string, parentThreadId: string | null = null) =>
  ({
    id,
    forkedFrom: null,
    lineage: { parentThreadId, relationshipToParent: parentThreadId === null ? null : "fork" },
  }) as unknown as OrchestrationV2ThreadShell;

const threadId = "current" as OrchestrationV2ThreadShell["id"];

describe("selectThreadRelationshipShells", () => {
  it("keeps the thread it reports to and the threads reporting to it", () => {
    const reporting = (id: string, owner: string) =>
      ({ ...shell(id), reportTo: { threadId: owner } }) as unknown as OrchestrationV2ThreadShell;
    const threads = [
      reporting("current", "owner"),
      shell("owner"),
      reporting("reporter", "current"),
      reporting("elsewhere", "owner"),
    ];
    expect(
      selectThreadRelationshipShells(threadId, null, threads).map((thread) => thread.id),
    ).toEqual(["current", "owner", "reporter"]);
  });
});
