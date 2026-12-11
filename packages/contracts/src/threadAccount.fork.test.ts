import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";

import { ProviderInstanceId } from "./providerInstance.ts";
import { RouterAccountAlias } from "./providerUsageLimits.ts";
import {
  accountChoiceVersionMs,
  nextAccountChoiceVersion,
  providerBehindRouter,
  ThreadAccountChoice,
  threadAccountChoiceSame,
} from "./threadAccount.fork.ts";
import { UsageLimitSourceId } from "./usageLimitSourceId.ts";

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

const decodeWithoutVersion = Schema.decodeUnknownSync(
  Schema.Struct({ accountChoice: Schema.optional(Schema.NullOr(ThreadAccountChoice)) }),
);

describe("account choice versions", () => {
  const at = (iso: string) => Date.parse(iso);
  it("always increases, even on an equal or earlier clock and above another client's", () => {
    const previous = "2026-12-11T00:00:00.000Z";
    expect(nextAccountChoiceVersion(null, at(previous))).toBe(previous);
    expect(nextAccountChoiceVersion(previous, at(previous))).toBe("2026-12-11T00:00:00.001Z");
    expect(nextAccountChoiceVersion(previous, at("2026-12-10T00:00:00.000Z"))).toBe(
      "2026-12-11T00:00:00.001Z",
    );
    expect(nextAccountChoiceVersion(previous, at(previous), at("2026-12-12T00:00:00.000Z"))).toBe(
      "2026-12-12T00:00:00.001Z",
    );
    expect(accountChoiceVersionMs(undefined)).toBe(0);
    expect(accountChoiceVersionMs(previous)).toBe(at(previous));
  });

  it("compares the five routing fields of a stored choice", () => {
    const choice = {
      sourceId: UsageLimitSourceId.make("hub"),
      account: RouterAccountAlias.make("account-0123456789abcdef"),
      stall: true,
    };
    expect(threadAccountChoiceSame(choice, { ...choice })).toBe(true);
    expect(threadAccountChoiceSame(null, undefined)).toBe(true);
    expect(threadAccountChoiceSame(choice, null)).toBe(false);
    for (const change of [
      { sourceId: UsageLimitSourceId.make("other") },
      { account: RouterAccountAlias.make("account-fedcba9876543210") },
      { stall: false },
      { stallResumesAt: "2026-12-11T05:00:00.000Z" },
      { instanceId: ProviderInstanceId.make("claude") },
    ]) {
      expect(threadAccountChoiceSame(choice, { ...choice, ...change } as never)).toBe(false);
    }
  });

  // Rollback safety: a build without `accountChoiceAt` still decodes a thread and its event.
  it("decodes a versioned thread under a schema without the field", () => {
    expect(
      decodeWithoutVersion({ accountChoice: null, accountChoiceAt: "2026-12-11T00:00:00.000Z" }),
    ).toEqual({ accountChoice: null });
  });
});
