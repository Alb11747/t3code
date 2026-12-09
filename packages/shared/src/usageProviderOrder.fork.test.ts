import {
  EnvironmentId,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
} from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import type { LimitPool, LimitPresentations } from "./usageLimits.ts";
import { arrangeUsageLimits, orderByUsageDriver } from "./usageProviderOrder.fork.ts";

const environmentId = EnvironmentId.make("env");
const pool = (driver: string) =>
  ({ driver: ProviderDriverKind.make(driver), accounts: [], windows: [] }) as LimitPool;
const presentations = (providers: readonly Partial<ServerProvider>[] = []): LimitPresentations =>
  new Map([
    [
      environmentId,
      {
        entry: { target: { label: "Env" } },
        serverConfig: { providers: providers as ServerProvider[] },
      },
    ],
  ]);
const quotaSource = (key: string, providerInstanceId?: string, windows: unknown[] = [{}]) => ({
  key,
  environmentId,
  quotaAccounts: [{ providerInstanceId, windows }],
});

describe("orderByUsageDriver", () => {
  it("leads with Codex, Claude and Antigravity and keeps the rest in their order", () => {
    const drivers = ["cursor", "claudeAgent", "opencode", "antigravity", "codex", "kiro"];
    expect(orderByUsageDriver(drivers, (driver) => driver)).toEqual([
      "codex",
      "claudeAgent",
      "antigravity",
      "cursor",
      "opencode",
      "kiro",
    ]);
  });
});

describe("arrangeUsageLimits", () => {
  it("shows the router's Antigravity quota in Antigravity's place instead of its pool", () => {
    const arranged = arrangeUsageLimits(
      [pool("claudeAgent"), pool("cursor"), pool("antigravity"), pool("codex")],
      [quotaSource("router", "antigravity"), quotaSource("generic")],
      presentations(),
    );
    expect(arranged.pools.map(({ driver }) => driver)).toEqual(["codex", "claudeAgent", "cursor"]);
    expect(arranged.providerQuotaSources.map(({ source, driver }) => [source.key, driver])).toEqual(
      [["router", "antigravity"]],
    );
    expect(arranged.otherQuotaSources.map(({ key }) => key)).toEqual(["generic"]);
  });

  it("keeps the Antigravity pool when no router quota covers it", () => {
    const arranged = arrangeUsageLimits(
      [pool("antigravity"), pool("codex")],
      [quotaSource("named", "work")],
      presentations([
        { instanceId: ProviderInstanceId.make("work"), driver: ProviderDriverKind.make("cursor") },
      ]),
    );
    expect(arranged.pools.map(({ driver }) => driver)).toEqual(["codex", "antigravity"]);
    expect(arranged.providerQuotaSources.map(({ driver }) => driver)).toEqual(["cursor"]);
  });

  it("keeps the Antigravity pool while the router card has no readings", () => {
    const arranged = arrangeUsageLimits(
      [pool("antigravity")],
      [quotaSource("router", "antigravity", [])],
      presentations(),
    );
    expect(arranged.pools.map(({ driver }) => driver)).toEqual(["antigravity"]);
  });

  it("leaves a source with untied accounts out of the provider order", () => {
    const mixed = {
      ...quotaSource("mixed", "antigravity"),
      quotaAccounts: [{ providerInstanceId: "antigravity", windows: [{}] }, { windows: [{}] }],
    };
    const arranged = arrangeUsageLimits([pool("antigravity")], [mixed], presentations());
    expect(arranged.pools.map(({ driver }) => driver)).toEqual(["antigravity"]);
    expect(arranged.otherQuotaSources.map(({ key }) => key)).toEqual(["mixed"]);
  });
});
