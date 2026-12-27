import { NodeId, RuntimeRequestId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import * as DateTime from "effect/DateTime";
import { readComposerDraftPrompt, useComposerDraftStore } from "../composerDraftStore";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import appCss from "../index.css?inline";
import { WS_METHODS } from "@t3tools/contracts/rpc";
import { UsageReadError } from "@t3tools/contracts/usage";
import * as Effect from "effect/Effect";
import { expect, it } from "vite-plus/test";
import { cdp, page, userEvent } from "vite-plus/test/browser";
import {
  CLAUDE_PROVIDER,
  ENVIRONMENT_ID,
  answerRpc,
  dispatchedCommands,
  installFakeEnvironment,
  threadWithHistory,
} from "../../test/fakeEnvironment";
import { openApp } from "../../test/openApp";

const claudeModel = {
  instanceId: ProviderInstanceId.make("claudeAgent"),
  model: "claude-opus-4-6",
};
const providers = [{ ...CLAUDE_PROVIDER, slashCommands: [{ name: "usage" }] }];

it("opens /thread-usage alongside provider /usage and keeps a failed read local", async () => {
  using stack = new DisposableStack();
  const style = document.createElement("style");
  style.textContent = appCss;
  document.head.append(style);
  stack.defer(() => style.remove());
  await page.viewport(1400, 900);
  const thread = threadWithHistory("usage-menu", 1, claudeModel);
  using _environment = installFakeEnvironment([thread], {
    acceptCommands: true,
    providers,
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
      calibrated: 100,
      priced: 100,
      usd: 0.012,
      points: 0.002,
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
      total: { ...counts, unknownOther: true },
      deletedWithoutReceipts: 0,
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
  await expect.element(page.getByText("/usage", { exact: true })).toBeVisible();
  await userEvent.click(page.getByText("/thread-usage", { exact: true }));
  await expect.element(page.getByText("Could not read thread usage.")).toBeVisible();
  expect(reads).toBe(1);
  failed = false;
  await userEvent.click(page.getByRole("button", { name: "Refresh", exact: true }));
  await expect.element(page.getByText("Lifetime on this machine", { exact: false })).toBeVisible();
  expect(reads).toBe(2);
  const total = Array.from(document.querySelectorAll('[role="dialog"] tbody tr')).find((row) =>
    row.querySelector("th")?.textContent?.startsWith("Total"),
  );
  expect(total?.querySelector("th")?.textContent).toContain("Partial");
  expect(
    Array.from(total?.querySelectorAll("td") ?? [], (cell) => cell.textContent).slice(-2),
  ).toEqual(["$0.012Partial", "0.002Partial"]);
  expect(dispatchedCommands().map((command) => command.type)).not.toContain("message.dispatch");
});

it.each(["menu", "typed"])(
  "keeps a saved draft when opening /thread-usage from a custom answer via %s",
  async (mode) => {
    using stack = new DisposableStack();
    const style = document.createElement("style");
    style.textContent = appCss;
    document.head.append(style);
    stack.defer(() => style.remove());
    await page.viewport(1400, 900);
    const thread = threadWithHistory("usage-answer-" + mode, 1, claudeModel);
    const ref = scopeThreadRef(ENVIRONMENT_ID, thread.id);
    const requestId = RuntimeRequestId.make("answer");
    const nodeId = NodeId.make("node");
    const at = DateTime.makeUnsafe("2026-03-17T19:12:28.000Z");
    using _env = installFakeEnvironment(
      [
        {
          ...thread,
          runtimeRequests: [
            {
              id: requestId,
              nodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "user_input",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt: at,
              resolvedAt: null,
            },
          ],
          items: [
            ...thread.items,
            {
              id: TurnItemId.make("request"),
              threadId: thread.id,
              runId: null,
              nodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 2,
              status: "completed",
              title: null,
              startedAt: at,
              completedAt: at,
              updatedAt: at,
              type: "user_input_request",
              requestId,
              questions: [
                {
                  id: "which",
                  header: "Choice",
                  question: "Which module?",
                  options: [],
                  multiSelect: false,
                },
              ],
            },
          ],
        },
      ],
      { acceptCommands: true, providers },
    );
    useComposerDraftStore.getState().setPrompt(ref, "Saved draft");
    using _read = answerRpc(WS_METHODS.serverGetThreadUsage, () =>
      Effect.fail(new UsageReadError({ reason: "scanFailed", detail: "Test failure" })),
    );
    await using _app = await openApp(`/${ENVIRONMENT_ID}/${thread.id}`);
    await expect.element(page.getByText("Which module?").first()).toBeVisible();
    const editor = page.getByRole("textbox", { name: `Message ${thread.title}`, exact: true });
    await userEvent.click(editor);
    await cdp().send("Input.insertText", { text: "/thread-usage" });
    const item = page.getByText("/thread-usage", { exact: true }).last();
    if (mode === "menu") await userEvent.click(item);
    else {
      await expect.element(item).toBeVisible();
      await userEvent.keyboard("{Escape}{Enter}");
    }
    await expect.element(page.getByText("Could not read thread usage.")).toBeVisible();
    await userEvent.keyboard("{Escape}");
    await expect.poll(() => editor.element().textContent?.trim()).toBe("");
    expect(readComposerDraftPrompt(ref)).toBe("Saved draft");
    expect(dispatchedCommands().map((c) => c.type)).not.toContain("message.dispatch");
  },
);

it.each(["menu", "typed"])(
  "routes provider /usage via %s without opening /thread-usage",
  async (mode) => {
    using stack = new DisposableStack();
    const style = document.createElement("style");
    style.textContent = appCss;
    document.head.append(style);
    stack.defer(() => style.remove());
    await page.viewport(1400, 900);
    const thread = threadWithHistory("provider-usage-" + mode, 1, claudeModel);
    using _env = installFakeEnvironment([thread], { acceptCommands: true, providers });
    let reads = 0;
    using _read = answerRpc(WS_METHODS.serverGetThreadUsage, () => {
      reads++;
      return Effect.never;
    });
    await using _app = await openApp(`/${ENVIRONMENT_ID}/${thread.id}`);
    await expect.element(page.getByText(`Answer 0 for ${thread.id}.`)).toBeVisible();
    const editor = page.getByRole("textbox", { name: `Message ${thread.title}`, exact: true });
    await userEvent.click(editor);
    await cdp().send("Input.insertText", { text: mode === "typed" ? "/usage" : "/usa" });
    const item = page.getByText("/usage", { exact: true }).last();
    await expect.element(item).toBeVisible();
    if (mode === "menu") await userEvent.click(item);
    else await userEvent.keyboard("{Escape}");
    await expect.poll(() => editor.element().textContent?.trim()).toBe("/usage");
    await userEvent.keyboard("{Enter}");
    await expect
      .poll(() =>
        dispatchedCommands().flatMap((c) => (c.type === "message.dispatch" ? [c.text.trim()] : [])),
      )
      .toEqual(["/usage"]);
    expect(reads).toBe(0);
  },
);
