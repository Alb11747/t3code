import { DEFAULT_SERVER_SETTINGS, EnvironmentId, ProjectId } from "@t3tools/contracts";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import { describe, expect, it } from "vite-plus/test";

import { isEnvironmentSettingCustomized, settingInheritanceLayers } from "./SettingInheritance";

const environmentId = EnvironmentId.make("laptop");
const projectId = ProjectId.make("project");

describe("settingInheritanceLayers", () => {
  it("labels idle compaction modes and resolves the default layer", () => {
    const { idleCompaction: _mode, ...legacySettings } = DEFAULT_SERVER_SETTINGS;
    const cases = [
      [DEFAULT_SERVER_SETTINGS, "Inherits", false],
      [{ ...DEFAULT_SERVER_SETTINGS, idleCompaction: "onReturn" }, "When you return", true],
      [{ ...DEFAULT_SERVER_SETTINGS, idleCompaction: "off" }, "Never", true],
      [{ ...legacySettings, compactIdleThreads: true }, "Inherits", false],
      [{ ...legacySettings, compactIdleThreads: false }, "When you return", true],
    ] as const;

    for (const [settings, value, customized] of cases) {
      const layers = settingInheritanceLayers(
        {
          environmentId,
          label: "Laptop",
          projectId: null,
          ...resolveProjectSettings(settings, projectId),
        },
        settings,
        "idleCompaction",
      );
      expect(layers.map((layer) => [layer.key, layer.value, layer.effective])).toEqual([
        ["environment", value, customized],
        ["built-in", "Before the cache expires (beta)", !customized],
      ]);
      expect(isEnvironmentSettingCustomized(settings, "idleCompaction")).toBe(customized);
      expect(isEnvironmentSettingCustomized(settings, "compactIdleThreads")).toBe(customized);
    }
  });
});

describe("settingInheritanceLayers agent feedback", () => {
  it("labels agent feedback modes as the Labs picker does", () => {
    const settings = { ...DEFAULT_SERVER_SETTINGS, agentFeedback: { mode: "on-request" as const } };
    const layers = settingInheritanceLayers(
      {
        environmentId,
        label: "Laptop",
        projectId: null,
        ...resolveProjectSettings(settings, projectId),
      },
      settings,
      "agentFeedback",
    );
    expect(layers.map((layer) => [layer.key, layer.value, layer.effective])).toEqual([
      ["environment", "When I ask", true],
      ["built-in", "Off", false],
    ]);
  });
});
