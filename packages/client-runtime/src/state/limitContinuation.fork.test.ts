import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { RunId } from "@t3tools/contracts/baseSchemas";
import type { ServerProvider } from "@t3tools/contracts/server";
import { expect, it } from "vite-plus/test";

import { threadLimitContinuation } from "./limitContinuation.fork.ts";
import { v2Projection } from "./orchestrationV2TestFixtures.ts";

type Input = Parameters<typeof threadLimitContinuation>[0];

const provider = (id: string, driver: string) =>
  ({
    instanceId: ProviderInstanceId.make(id),
    driver: ProviderDriverKind.make(driver),
    enabled: true,
    installed: true,
    status: "ready",
    models: [{ slug: "picked-model", name: "Picked Model" }],
  }) as unknown as ServerProvider;

const runId = RunId.make("limited");
const input = {
  thread: {
    runtime: { status: "failed", lastErrorClass: "usage_limit" },
    latestRun: { runId },
    handoff: null,
  },
  projection: {
    ...v2Projection,
    // Saved history is enough to hand off, so the limited provider need not resume by itself.
    thread: { ...v2Projection.thread, historyOrigin: "v1_import" },
    runs: [{ id: runId, status: "failed", providerInstanceId: "agent" }],
  },
  providers: [provider("agent", "acpRegistry"), provider("claude", "claudeAgent")],
  selection: { instanceId: ProviderInstanceId.make("claude"), model: "picked-model" },
} as unknown as Input;

// The mobile cards offered only the limited provider's own options after such a pick.
it("offers a mobile limit card the run and model that a pick on another provider continues", () => {
  expect(threadLimitContinuation(input)).toEqual({ runId, name: "Picked Model" });
});

it.each([
  ["no pick", { selection: null }],
  ["a pick on the limited provider", { selection: { instanceId: "agent", model: "picked-model" } }],
  ["another failure", { thread: { ...input.thread, runtime: { status: "failed" } } }],
  [
    "a thread that moved to another machine",
    { thread: { ...input.thread, handoff: { state: "departed" } } },
  ],
  [
    "an open question",
    {
      projection: {
        ...input.projection,
        runtimeRequests: [{ status: "pending", responseCapability: { type: "live" } }],
      },
    },
  ],
])("leaves the card unchanged with %s", (_name, change) => {
  expect(threadLimitContinuation({ ...input, ...change } as unknown as Input)).toBeNull();
});
