import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "vite-plus/test";
import { createDraft } from "./scheduledTaskDraft";
import { scheduledTaskEditorHasChanges } from "./scheduled-task-editor-state";

describe("scheduled task editor changes", () => {
  it.each([
    [undefined, "America/Toronto", true],
    ["UTC", "America/Toronto", true],
    ["UTC", "", true],
    [undefined, "", false],
    ["UTC", " UTC ", false],
  ])("compares the fixed-time zone %s when edited to %s", (stored, edited, changed) => {
    const draft = createDraft(null, null);
    const initial = {
      environmentId: EnvironmentId.make("environment"),
      environmentLabel: "Environment",
      draft: { ...draft, schedule: { ...draft.schedule, ...(stored ? { timeZone: stored } : {}) } },
    };
    const current = {
      ...initial,
      draft: { ...draft, schedule: { ...draft.schedule, timeZone: edited } },
    };

    expect(scheduledTaskEditorHasChanges(initial, current)).toBe(changed);
  });
});
