import type { ScratchScheduleFixtures } from "./ScheduledTasksSettings.browser.test.tsx";

import * as Effect from "effect/Effect";
import { expect, it } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";
import "~/index.css";
import { render } from "../../../test/render";
import { ScheduledTasksSettings } from "./ScheduledTasksSettings";

export function runScheduledTasksSettingsBrowserForkSuite({
  setupEffortTask,
  state,
  task,
  environmentId,
  scratchProjectId,
}: ScratchScheduleFixtures) {
  it.each([
    { editing: false, scratchUnavailable: false },
    { editing: true, scratchUnavailable: false },
    { editing: true, scratchUnavailable: true },
  ])(
    "resolves Scratch before testing a No project script (editing: $editing, unavailable: $scratchUnavailable)",
    async ({ editing, scratchUnavailable }) => {
      setupEffortTask();
      state.scratchWorkspaceRoot = "/work/scratch";
      if (scratchUnavailable)
        state.openScratch.mockReturnValue(Effect.fail("Scratch is unavailable"));
      await using screen = await render(
        <ScheduledTasksSettings {...(editing ? { taskId: task.id } : {})} />,
      );
      if (!editing) await screen.getByRole("button", { name: "New task" }).click();
      await page.getByRole("combobox", { name: "Project", exact: true }).click();
      await page.getByRole("option", { name: "No project", exact: true }).click();
      await page.getByRole("button", { name: "Advanced" }).click();
      await userEvent.fill(page.getByLabelText("Check script"), "return true;");
      const testButton = page.getByRole("button", { name: "Test script" });
      await testButton.click();

      if (scratchUnavailable) {
        await expect.element(page.getByText(/Scratch is unavailable/)).toBeVisible();
        await expect.element(testButton).toBeEnabled();
        expect(state.testScript).not.toHaveBeenCalled();
        return;
      }

      await expect.element(page.getByText("Runs", { exact: true })).toBeVisible();
      expect(state.testScript).toHaveBeenCalledExactlyOnceWith(expect.anything(), {
        environmentId,
        input: expect.objectContaining({
          ...(editing ? { id: task.id } : {}),
          projectId: scratchProjectId,
          source: "return true;",
        }),
      });
    },
  );
}
