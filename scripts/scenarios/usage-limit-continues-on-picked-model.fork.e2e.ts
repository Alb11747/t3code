import {
  ProviderDriverKind,
  ProviderInstanceId,
  type ProviderInstanceMutation,
} from "@t3tools/contracts/providerInstance";
import { expect } from "e2e";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import { T3_HOME } from "../e2e.config.ts";
import { makeState, rpcClient, runPromise, test, WEB } from "./t3.ts";

// Answers its first prompt, then refuses with Mistral Vibe's rate-limit code, which T3 Code
// recognizes from the executable's name.
const VIBE = `#!${process.execPath}
import { createInterface } from "node:readline";

const sessionId = "limited-session";
let prompts = 0;
const send = (message) => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...message }) + "\\n");
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method } = JSON.parse(line);
  if (id === undefined) continue;
  if (method === "initialize") {
    send({ id, result: { protocolVersion: 1, agentInfo: { name: "limited-agent", version: "1.0.0" }, agentCapabilities: {}, authMethods: [] } });
  } else if (method === "session/new") {
    send({ id, result: { sessionId } });
  } else if (method === "session/prompt") {
    prompts += 1;
    if (prompts > 1) {
      send({ id, error: { code: -31001, message: "Rate limit exceeded." } });
      continue;
    }
    send({ method: "session/update", params: { sessionId, update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "The lint step fails." } } } });
    send({ id, result: { stopReason: "end_turn" } });
  } else {
    send({ id, error: { code: -32601, message: "Method not found" } });
  }
}
`;

test(
  "A usage-limited thread continues on a model picked from another provider",
  WEB,
  async ({ t3, app, screen, browser }) => {
    const instanceId = ProviderInstanceId.make("limited-agent");
    const project = await t3.project("demo", { "vibe-acp": VIBE });
    const updateProvider = (providerInstanceMutation: ProviderInstanceMutation) =>
      runPromise(
        Effect.gen(function* () {
          const client = yield* rpcClient(T3_HOME, app.baseUrl ?? "");
          yield* client["server.updateSettings"]({ patch: {}, providerInstanceMutation });
        }).pipe(Effect.scoped),
      );
    const commandPath = await runPromise(
      Effect.gen(function* () {
        const executable = (yield* Path.Path).join(project, "vibe-acp");
        yield* (yield* FileSystem.FileSystem).chmod(executable, 0o755);
        return executable;
      }),
    );
    await updateProvider({
      operation: "upsert",
      instanceId,
      instance: {
        driver: ProviderDriverKind.make("acpRegistry"),
        displayName: "Limited agent",
        enabled: true,
        config: { source: "local", commandPath, commandArgs: [] },
      },
    });
    try {
      const { cli } = makeState(T3_HOME);
      const started = await runPromise(
        cli([
          "thread",
          "start",
          project,
          "Look at the build",
          "--title",
          "Limited thread",
          "--provider",
          instanceId,
          "--model",
          "default",
          "--wait",
          "--json",
        ]),
      );
      const { threadId } = JSON.parse(started.stdout) as { threadId: string };
      await runPromise(
        cli(["thread", "send", threadId, "Fix the lint step", "--wait", "--json"], [1]),
      );
      const shown = async () => {
        const { stdout } = await runPromise(cli(["thread", "show", threadId, "--json"]));
        return JSON.parse(stdout) as {
          thread: { model: string; status: string };
          messages: Array<{ text: string }>;
        };
      };

      await t3.open({ threadId });
      await screen.getByText("Usage limit reached").first().waitFor({ timeout: 60_000 });
      await browser.locator("[data-chat-provider-model-picker-label]").first().tap();
      await browser.keyboard.type("Multi turn");
      await browser.keyboard.press("Enter");
      await browser.keyboard.press("Escape");
      // Both agents speak ACP, so the button names the destination instead of its model.
      const continueOn = screen.getByRole("button", "Continue on Replay (dev)");
      try {
        await expect(continueOn).toBeVisible();
      } finally {
        await app.screenshot("limited-with-another-pick");
      }
      // Picking alone moves nothing.
      expect((await shown()).thread.model).toBe("default");

      await continueOn.tap();
      await expect(continueOn).toBeHidden();
      await expect
        .poll(async () => {
          const { thread, messages } = await shown();
          return {
            model: thread.model,
            stopped: messages.filter(({ text }) => text === "Fix the lint step").length,
          };
        })
        .toEqual({ model: "multi-turn", stopped: 1 });
      // A send that names no model, as a schedule or another agent makes, follows the thread.
      await runPromise(cli(["thread", "send", threadId, "Agent update", "--wait", "--json"]));
      expect((await shown()).thread.model).toBe("multi-turn");
      await app.screenshot("continued");
    } finally {
      await updateProvider({ operation: "remove", instanceId });
    }
  },
);
