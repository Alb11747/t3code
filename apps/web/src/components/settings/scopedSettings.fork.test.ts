import {
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  ProjectId,
  type ServerSettings,
} from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import type { SidebarProjectSnapshot } from "../../sidebarProjectGrouping";
import { planScopedSettingsPatch } from "./scopedSettings";
import { resolveSettingsScope } from "./settingsScope";

const environmentId = EnvironmentId.make("Server");
const projectId = ProjectId.make("project");
const environment = (settings: Partial<ServerSettings>) => ({
  environmentId,
  label: "Server",
  connection: { phase: "connected" as const },
  serverConfig: { settings: { ...DEFAULT_SERVER_SETTINGS, ...settings } },
});
const member = {
  id: projectId,
  environmentId,
  title: "Project",
  workspaceRoot: "/repo",
  physicalProjectKey: `${environmentId}:/repo`,
  environmentLabel: "Server",
  defaultModelSelection: null,
  scripts: [],
  createdAt: "2026-12-11T00:00:00.000Z",
  updatedAt: "2026-12-11T00:00:00.000Z",
};
const group: SidebarProjectSnapshot = {
  ...member,
  projectKey: "project-group",
  displayName: "Project",
  memberProjects: [member],
  memberProjectRefs: [{ environmentId, projectId }],
  groupedProjectCount: 1,
  environmentPresence: "remote-only",
  allRemoteMembersAreDesktopLocal: false,
  allRemoteMembersAreWsl: false,
  remoteEnvironmentLabels: ["Server"],
  pinned: false,
  archived: false,
};

describe("project compaction defaults", () => {
  it("replaces the per-provider map, so clearing one provider removes it", () => {
    const server = environment({
      projectSettingsOverrides: {
        [projectId]: { defaultAutoCompactLimits: { claudeAgent: 400_000, codex: 300_000 } },
      },
    });
    const scope = resolveSettingsScope({ project: group.projectKey }, [group], [server]);
    const plan = planScopedSettingsPatch(scope, [server], {
      defaultAutoCompactLimits: { claudeAgent: 400_000 },
    });
    expect(plan.serverWrites.map((write) => write.patch.projectSettingsOverrides)).toEqual([
      { [projectId]: { defaultAutoCompactLimits: { claudeAgent: 400_000 } } },
    ]);
  });
});
