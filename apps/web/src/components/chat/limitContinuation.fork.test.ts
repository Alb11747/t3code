import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { expect, it } from "vite-plus/test";

import { deriveProviderInstanceEntries } from "../../providerInstances";
import { resolveLimitContinuation } from "./limitContinuation.fork";

const provider = (
  id: string,
  driver: string,
  status: ServerProvider["status"] = "ready",
): ServerProvider => ({
  instanceId: ProviderInstanceId.make(id),
  driver: ProviderDriverKind.make(driver),
  enabled: true,
  installed: true,
  version: "1.0.0",
  status,
  auth: { status: status === "ready" ? "authenticated" : "unauthenticated" },
  checkedAt: "2026-12-22T08:00:00.000Z",
  models: [],
  slashCommands: [],
  skills: [],
});
const entries = deriveProviderInstanceEntries([
  provider("codex", "codex"),
  provider("codex_work", "codex"),
  provider("claude", "claudeAgent"),
  provider("signed_out", "claudeAgent", "error"),
]);

it.each([
  { picked: "another provider", instanceId: "claude", offered: true },
  { picked: "another account", instanceId: "codex_work", offered: true },
  { picked: "another model on the limited account", instanceId: "codex", offered: false },
  { picked: "a signed-out provider", instanceId: "signed_out", offered: false },
])("with $picked picked, continuing elsewhere is offered: $offered", ({ instanceId, offered }) => {
  const name = resolveLimitContinuation(entries, ProviderInstanceId.make("codex"), {
    instanceId: ProviderInstanceId.make(instanceId),
    model: "picked-model",
  });
  expect(name !== null).toBe(offered);
});
