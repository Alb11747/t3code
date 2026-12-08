import { describe, expect, it } from "vite-plus/test";
import { codexRouteKey, hubSourceIdentity } from "./CodexRouteAdmission.fork.ts";

describe("Codex route identity", () => {
  it("changes a hub source identity with its endpoint, credentials or pool", () => {
    const hub = { url: "https://hub.test", managementKey: "key" };
    const identity = hubSourceIdentity("hub", "https://hub.test", hub, "pool");
    expect(identity).toMatch(/^[0-9a-f]{32}$/);
    expect(hubSourceIdentity("hub", "https://other.test", hub, "pool")).not.toBe(identity);
    expect(
      hubSourceIdentity("hub", "https://hub.test", { ...hub, managementKey: "k2" }, "pool"),
    ).not.toBe(identity);
    expect(hubSourceIdentity("hub", "https://hub.test", hub, "pool-2")).not.toBe(identity);
    expect(hubSourceIdentity("hub", "https://hub.test", hub, undefined)).toBeUndefined();
  });

  it("keys a config by the provider and base URL it routes to", () => {
    expect(codexRouteKey({})).toBe(codexRouteKey({ model_provider: "openai" }));
    expect(codexRouteKey({ openai_base_url: "https://hub.test/v1" })).not.toBe(codexRouteKey({}));
  });
});
