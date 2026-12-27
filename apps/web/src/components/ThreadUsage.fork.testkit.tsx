import appCss from "../index.css?inline";
import { WS_METHODS } from "@t3tools/contracts/rpc";
import { UsageReadError } from "@t3tools/contracts/usage";
import * as Effect from "effect/Effect";
import { expect, it } from "vite-plus/test";
import { cdp, page, userEvent } from "vite-plus/test/browser";
import {
  CODEX_PROVIDER,
  ENVIRONMENT_ID,
  answerRpc,
  dispatchedCommands,
  installFakeEnvironment,
  threadWithHistory,
} from "../../test/fakeEnvironment";
import { openApp } from "../../test/openApp";

it("opens T3's /usage from the menu even when the provider offers it and a read fails", async () => {
  using stack = new DisposableStack();
  const style = document.createElement("style");
  style.textContent = appCss;
  document.head.append(style);
  stack.defer(() => style.remove());
  await page.viewport(1400, 900);
  const thread = threadWithHistory("usage-menu", 1);
  using _environment = installFakeEnvironment([thread], {
    acceptCommands: true,
    providers: [{ ...CODEX_PROVIDER, slashCommands: [{ name: "usage" }] }],
  });
  let reads = 0;
  let failed = true;
  using _read = answerRpc(WS_METHODS.serverGetThreadUsage, () => {
    reads++;
    if (failed)
      return Effect.fail(new UsageReadError({ reason: "scanFailed", detail: "Test failure" }));
    const counts = {
      measured: 1,
      input: 1234,
      output: 44,
      cached: 300,
      written: 0,
      reasoning: 6,
      partial: 0,
      missing: 0,
      unknownInput: false,
      unknownOutput: false,
      unknownCache: false,
      unknownOther: false,
      otherInput: 0,
      otherOutput: 0,
      calibrated: 0,
      priced: 1278,
      usd: 0.012,
      points: 0,
    };
    return Effect.succeed({
      self: counts,
      descendants: {
        ...counts,
        measured: 0,
        input: 0,
        output: 0,
        priced: 0,
        usd: 0,
        cached: 0,
        reasoning: 0,
      },
      total: counts,
      models: [],
      children: [],
      childCount: 0,
      remote: 0,
      truncated: false,
    });
  });
  await using _app = await openApp(`/${ENVIRONMENT_ID}/${thread.id}`);
  await expect.element(page.getByText(`Answer 0 for ${thread.id}.`)).toBeVisible();
  await userEvent.click(
    page.getByRole("textbox", { name: `Message ${thread.title}`, exact: true }),
  );
  await cdp().send("Input.insertText", { text: "/usa" });
  await userEvent.click(page.getByText("/usage", { exact: true }));
  await expect.element(page.getByText("Could not read thread usage.")).toBeVisible();
  expect(reads).toBe(1);
  failed = false;
  await userEvent.click(page.getByRole("button", { name: "Refresh", exact: true }));
  await expect.element(page.getByText("Lifetime on this machine", { exact: false })).toBeVisible();
  expect(reads).toBe(2);
  expect(dispatchedCommands().map((command) => command.type)).not.toContain("message.dispatch");
});
