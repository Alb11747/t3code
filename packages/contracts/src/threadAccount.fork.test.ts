import { describe, expect, it } from "vite-plus/test";

import { pacedForMenu, providerSupportsPacing } from "./threadAccount.fork.ts";

const provider = (
  driver: string,
  auth: "customEndpoint" | "apiKey" | "oauth",
  unsupportedUsage = false,
) =>
  ({
    driver,
    auth: { type: auth },
    ...(unsupportedUsage ? { usageLimits: { unavailable: { reason: "unsupported" } } } : {}),
  }) as unknown as Parameters<typeof providerSupportsPacing>[0];

describe("pacing support", () => {
  it("holds only Claude and Codex behind a hub", () => {
    expect(providerSupportsPacing(provider("codex", "customEndpoint"))).toBe(true);
    expect(providerSupportsPacing(provider("claudeAgent", "oauth", true))).toBe(true);
    expect(providerSupportsPacing(provider("claudeAgent", "oauth"))).toBe(false);
    expect(providerSupportsPacing(provider("claudeAgent", "apiKey", true))).toBe(false);
    expect(providerSupportsPacing(provider("cursor", "customEndpoint"))).toBe(false);
  });

  it("hides Paced where it does nothing, but keeps a set value reachable", () => {
    const paced = { windows: ["5h"] as const };
    expect(pacedForMenu(null, provider("cursor", "customEndpoint"))).toBeUndefined();
    expect(pacedForMenu(null, undefined)).toBeUndefined();
    expect(pacedForMenu(null, provider("codex", "customEndpoint"))).toBeNull();
    expect(pacedForMenu(null, true)).toBeNull();
    expect(pacedForMenu(paced, false)).toBe(paced);
    // A server without pacing omits the field; menus keep hiding it.
    expect(pacedForMenu(undefined, true)).toBeUndefined();
  });
});
