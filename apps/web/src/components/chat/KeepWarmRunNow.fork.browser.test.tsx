import { ProviderDriverKind, RouterAccountAlias } from "@t3tools/contracts";
import { expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";

import { render } from "../../../test/render";
import { RunNowControl } from "./KeepWarmRunNow.fork";

const account = {
  id: "work",
  driver: ProviderDriverKind.make("claudeAgent"),
  routerAlias: RouterAccountAlias.make("account-0000000000000001"),
  email: "work@example.com",
  usageLimits: {
    checkedAt: "2026-12-22T17:09:00.000Z",
    windows: [
      { id: "five_hour", kind: "session" as const, label: "5h", usedPercent: 62 },
      { id: "seven_day", kind: "weekly" as const, label: "Weekly", usedPercent: 88 },
    ],
  },
};
const props = (untilReset: boolean, onRun: (options: object) => void) => ({
  runNow: { kind: "override" as const, untilReset },
  hold: { resetAt: "2099-12-22T19:10:00.000Z" },
  account,
  accountCount: 2,
  timestampFormat: "12-hour" as const,
  disabled: false,
  onRun,
});
const submit = () => page.getByRole("dialog").getByRole("button", { name: "Run now", exact: true });

it("runs until the reset in one click, and takes the other choices from its menu", async () => {
  const onRun = vi.fn();
  await using _screen = await render(<RunNowControl {...props(true, onRun)} />);
  await page.getByRole("button", { name: "Run now", exact: true }).click();
  expect(onRun).toHaveBeenLastCalledWith({ untilReset: true });

  await page.getByRole("button", { name: "Run now options" }).click();
  await page.getByRole("radio", { name: /One hour from now/ }).click();
  await page.getByRole("switch", { name: /Coordinators go first/ }).click();
  const stopAt = page.getByRole("textbox", { name: /Stop at/ });
  // A ceiling below what is already used lifts nothing: three releases asked for 1% (2026-12).
  await userEvent.fill(stopAt, "80");
  await expect.element(submit()).toBeDisabled();
  await userEvent.fill(stopAt, "95");
  await submit().click();
  expect(onRun).toHaveBeenLastCalledWith({
    expiresAt: expect.stringMatching(/Z$/),
    tier: "priority",
    maxUsedPercent: 95,
    scope: "account",
  });
});

it("asks for an end when the reset is unknown, by keyboard alone", async () => {
  const onRun = vi.fn();
  await using _screen = await render(<RunNowControl {...props(false, onRun)} />);
  await userEvent.tab();
  await userEvent.keyboard("{Enter}");
  await expect.element(submit()).toBeVisible();
  expect(onRun).not.toHaveBeenCalled();
  await expect.element(page.getByRole("radio", { name: /reset/ })).not.toBeInTheDocument();
  await page.getByRole("radio", { name: "You turn it off" }).click();
  await userEvent.keyboard("{Enter}");
  await submit().click();
  expect(onRun).toHaveBeenLastCalledWith({ permanent: true });
});
