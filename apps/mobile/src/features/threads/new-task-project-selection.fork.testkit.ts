import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { expect, it } from "vite-plus/test";
import type { EnvironmentProject } from "@t3tools/client-runtime/state/shell";
import { type HomeProjectScope } from "../home/homeThreadList";
import { getProjectScopeSelectionTarget } from "./new-task-project-selection";

export function runNewTaskProjectSelectionForkSuite({
  makeProject,
  makeScope,
}: {
  makeProject: (
    id: string,
    environmentId: string,
    options?: { workspaceRoot?: string; repositoryKey?: string },
  ) => EnvironmentProject;
  makeScope: (projects: ReadonlyArray<EnvironmentProject>) => HomeProjectScope;
}) {
  it("starts in the first-added repository root in the same environment", () => {
    const identity = (project: EnvironmentProject) => ({
      ...project.repositoryIdentity!,
      rootPath: "/work/workspace",
    });
    const base = makeProject("old-tool", "mac", {
      workspaceRoot: "/work/workspace/_archive/old-tool",
      repositoryKey: "github.com/owner/workspace",
    });
    const subfolder = { ...base, repositoryIdentity: identity(base) };
    const root = {
      ...makeProject("workspace", "mac", { workspaceRoot: "/work/workspace" }),
      repositoryIdentity: identity(base),
    };
    const newerClone = {
      ...makeProject("workspace-clone", "mac"),
      createdAt: "2026-07-02T00:00:00.000Z",
      repositoryIdentity: { ...identity(base), rootPath: "/work/workspace-clone" },
    };
    expect(
      getProjectScopeSelectionTarget(
        makeScope([subfolder, newerClone, root]),
        EnvironmentId.make("mac"),
        new Set([EnvironmentId.make("mac")]),
      ),
    ).toBe(root);
  });
}
