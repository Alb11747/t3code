import {
  type CompactionRule,
  DEFAULT_COMPACTION_RULES,
} from "@t3tools/contracts/compactionLimits.fork";
import { expect, it } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";
import { render } from "../../../test/render";
import { Dialog, DialogPopup } from "../ui/dialog";
import { CompactionRuleForm } from "./CompactionRulesRow.fork";

it("adds a rule, and refuses one that would cover the same threads as another", async () => {
  const saved: CompactionRule[] = [];
  await using _screen = await render(
    <Dialog open>
      <DialogPopup>
        <CompactionRuleForm
          rule={null}
          others={DEFAULT_COMPACTION_RULES}
          names={{ providers: [], instances: [], projects: [] }}
          onSave={(rule) => saved.push(rule)}
        />
      </DialogPopup>
    </Dialog>,
  );
  const choose = async (field: string, option: string) => {
    await userEvent.click(page.getByRole("combobox", { name: field }));
    const item = page.getByRole("option", { name: option, exact: true });
    await expect.element(item).toBeVisible();
    await userEvent.keyboard(option);
    // Enter takes the highlighted option, and the highlight can lag behind the typing.
    await expect.element(item).toHaveAttribute("data-highlighted");
    await userEvent.keyboard("{Enter}");
    await expect.element(page.getByRole("combobox", { name: field })).toHaveTextContent(option);
  };
  await choose("Auto-compact", "At");
  await userEvent.type(page.getByRole("textbox", { name: "Auto-compact in tokens" }), "350,000");
  await choose("Threads", "Priority");
  await userEvent.click(page.getByRole("button", { name: "Save" }));
  await expect.element(page.getByText(/already covers exactly these threads/)).toBeVisible();
  expect(saved).toEqual([]);

  await choose("Threads", "Subagents");
  await userEvent.click(page.getByRole("button", { name: "Save" }));
  expect(saved).toEqual([{ match: { threadType: "subagent" }, limits: { autoCompact: 350_000 } }]);
});
