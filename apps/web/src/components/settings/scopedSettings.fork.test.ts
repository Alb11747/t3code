import { DEFAULT_COMPACTION_RULES } from "@t3tools/contracts/compactionLimits.fork";
import { DEFAULT_SERVER_SETTINGS, type ServerSettings } from "@t3tools/contracts/settings";
import { EnvironmentId, ProjectId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "vite-plus/test";

import type { SidebarProjectSnapshot } from "../../sidebarProjectGrouping";
import {
  planScopedSettingsPatch,
  scopedIdleCompaction,
  scopedIdleCompactionTier,
} from "./scopedSettings";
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

describe("compaction rules", () => {
  it("saves the whole list, so a deleted rule stays deleted", () => {
    const rule = { match: { threadType: "regular" as const }, limits: { autoCompact: 350_000 } };
    const server = environment({ compactionRules: [...DEFAULT_COMPACTION_RULES, rule] });
    const scope = resolveSettingsScope({ machine: environmentId }, [group], [server]);
    const plan = planScopedSettingsPatch(scope, [server], { compactionRules: [rule] });
    expect(plan.serverWrites.map((write) => write.patch)).toEqual([{ compactionRules: [rule] }]);
  });
});

describe("scoped settings writes", () => {
  it("shows reuse tiers only where every server reports them, and each field's Mixed", () => {
    const target = (settled?: { readonly enabled: boolean; readonly minTokens: number }) => ({
      settings: {
        ...DEFAULT_SERVER_SETTINGS,
        idleCompaction: "beforeCacheExpires" as const,
        ...(settled === undefined ? {} : { idleCompactionSettled: settled }),
      },
    });
    const { idleCompactionWaiting: _waiting, ...older } = DEFAULT_SERVER_SETTINGS;
    expect(scopedIdleCompaction([target(), { settings: older }]).tiersAvailable).toBe(false);
    expect(scopedIdleCompaction([target()])).toMatchObject({
      choice: "beforeCacheExpires",
      tiersAvailable: true,
      beforeCacheExpires: true,
    });
    const on = target({ enabled: true, minTokens: 500_000 });
    const off = target({ enabled: false, minTokens: 500_000 });
    // Unset, the minimum is computed per model for a thread that compacts at 1M.
    expect(scopedIdleCompactionTier([target()], "settled")).toEqual({
      enabled: false,
      minTokens: undefined,
      computed: { opus: 509_000, fable: 510_000 },
    });
    const refitted = {
      settings: { ...target().settings, idleCompactionCosts: { returnRates: { settled: 0.2 } } },
    };
    expect(scopedIdleCompactionTier([target(), refitted], "settled").computed).toBe("mixed");
    expect(scopedIdleCompactionTier([on, off], "settled")).toMatchObject({
      enabled: null,
      minTokens: 500_000,
    });
    expect(scopedIdleCompactionTier([target(), off], "settled")).toMatchObject({
      enabled: false,
      minTokens: null,
    });
    // A Claude provider override keeps the tiers and snoozed threads relevant under "When you return".
    const overridden = {
      settings: {
        ...DEFAULT_SERVER_SETTINGS,
        idleCompaction: "onReturn" as const,
        providerInstances: {
          claude: { driver: "claudeAgent", config: { idleCompaction: "beforeCacheExpires" } },
        },
      } as unknown as ServerSettings,
    };
    expect(scopedIdleCompaction([overridden])).toMatchObject({
      choice: "onReturn",
      beforeCacheExpires: true,
    });
  });
});
