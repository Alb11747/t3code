import { describe, expect, it } from "vite-plus/test";

import { providerBehindRouter } from "./threadAccount.fork.ts";

const provider = (
  driver: string,
  auth: "customEndpoint" | "apiKey" | "oauth",
  unsupportedUsage = false,
) =>
  ({
    driver,
    auth: { type: auth },
    ...(unsupportedUsage ? { usageLimits: { unavailable: { reason: "unsupported" } } } : {}),
  }) as unknown as Parameters<typeof providerBehindRouter>[0];

describe("router support", () => {
  it("routes only Claude and Codex behind a hub", () => {
    expect(providerBehindRouter(provider("codex", "customEndpoint"))).toBe(true);
    expect(providerBehindRouter(provider("claudeAgent", "oauth", true))).toBe(true);
    expect(providerBehindRouter(provider("claudeAgent", "oauth"))).toBe(false);
    expect(providerBehindRouter(provider("claudeAgent", "apiKey", true))).toBe(false);
    expect(providerBehindRouter(provider("cursor", "customEndpoint"))).toBe(false);
  });
});
