import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ProviderInteractionMode, RuntimeMode } from "@t3tools/contracts/providerPolicy";
import type { ThreadAccountUsage } from "@t3tools/contracts/threadAccount.fork";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ThreadAccountService from "../../../usage/ThreadAccountService.fork.ts";
import * as UsageLimitSources from "../../../usage/UsageLimitSources.ts";
import { advertisedJsonSchema } from "../../advertisedJsonSchema.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccessTestkit from "../../McpToolAccess.testkit.ts";
import * as UsageHandlers from "./handlers.fork.ts";
import { UsageToolkit } from "./tools.fork.ts";

const threadId = ThreadId.make("usage-thread");
const scope: McpInvocationContext.McpInvocationScope = {
  environmentId: EnvironmentId.make("usage-environment"),
  requestNamespace: "usage-session",
  thread: {
    threadId,
    providerSessionId: "usage-session",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  issuedAt: 0,
  capabilities: new Set(["orchestration"]),
};
const client = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "usage", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "usage", version: "1" },
  },
  getClient: Effect.die("unused"),
});

const callTool = (
  args: object,
  capabilities = scope.capabilities,
  thread: McpInvocationContext.McpInvocationScope["thread"] | null = scope.thread,
  extra: Partial<McpInvocationContext.McpInvocationScope> = {},
) =>
  McpServer.McpServer.pipe(
    Effect.flatMap((server) => server.callTool({ name: "t3_usage", arguments: args })),
    Effect.provideService(McpInvocationContext.McpInvocationContext, {
      ...scope,
      capabilities,
      thread: thread ?? undefined,
      ...extra,
    }),
    Effect.provideService(McpSchema.McpServerClient, client),
  );

const failureCode = (result: McpSchema.CallToolResult) => {
  const text = result.content[0];
  return result.isError === true && text?.type === "text" ? JSON.parse(text.text).code : undefined;
};

const layer = (
  runtimeMode: RuntimeMode,
  calls: Array<unknown>,
  interactionMode: ProviderInteractionMode = "default",
  usage?: ThreadAccountUsage,
) =>
  McpHttpServer.toolkitRegistration(UsageToolkit, UsageHandlers.layer).pipe(
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    Layer.provide(NodeCrypto.layer),
    Layer.provide(
      Layer.mock(ThreadManagement.ThreadManagementService)({
        getThreadShell: (id) =>
          Effect.succeed(
            McpToolAccessTestkit.liveThreadShell(id, { runtimeMode, interactionMode }),
          ),
        getProjectThreadRecords: ({ threadId: id }) =>
          Effect.succeed(
            McpToolAccessTestkit.idleThreadProjection(
              McpToolAccessTestkit.liveThreadShell(id, { runtimeMode, interactionMode }),
            ),
          ),
      }),
    ),
    Layer.provide(
      Layer.succeed(ThreadAccountService.ThreadAccounts, {
        ...ThreadAccountService.ThreadAccounts.defaultValue(),
        ...(usage === undefined ? {} : { usage: () => Effect.succeed(usage) }),
        end: (input) => Effect.sync(() => void calls.push({ end: input })),
        redeem: (input) =>
          Effect.sync(() => {
            calls.push({ redeem: input });
            return { outcome: "reset" as const };
          }),
      }),
    ),
    Layer.provide(
      Layer.mock(UsageLimitSources.UsageLimitSources)({
        refreshHttpQuota: (input) =>
          Effect.sync(() => {
            calls.push({ refresh: input });
            return { outcome: "refreshed" as const };
          }),
      }),
    ),
  );

const account = "account-2222222222222222";

it.effect("shows a primed Codex reset in Eastern time", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-11-30T17:08:00.000Z"));
    const readable = yield* callTool({});
    expect(readable.content[0]).toMatchObject({
      type: "text",
      text: expect.stringContaining("Reset primed until Nov 30, 2:00 PM EST, 2 claims"),
    });
    const detailed = yield* callTool({ detail: true });
    expect(detailed.structuredContent).toMatchObject({
      hubs: [
        {
          accounts: [{ codexPrimedResets: [{ claims_remaining: 2 }] }],
        },
      ],
    });
  }).pipe(
    Effect.provide(
      layer("approval-required", [], "default", {
        agentsCanRedeemResetCredits: false,
        native: [],
        hubs: [
          {
            sourceId: UsageLimitSourceId.make("hub"),
            label: "Example hub",
            accounts: [
              {
                driver: ProviderDriverKind.make("codex"),
                account,
                checkedAt: "2026-11-30T17:07:00.000Z",
                windows: [],
                codexPrimedResets: [
                  {
                    account,
                    claims_remaining: 2,
                    expires_at: "2026-11-30T19:00:00.000Z",
                    source: "fixture",
                  },
                ],
              },
            ],
          },
        ],
      }),
    ),
  ),
);

it.effect("reads one line per account by default and preserves detailed JSON", () => {
  const checkedAt = "2026-11-30T17:07:00.000Z";
  const usage: ThreadAccountUsage = {
    agentsCanRedeemResetCredits: false,
    native: [],
    hubs: [
      {
        sourceId: UsageLimitSourceId.make("hub"),
        label: "Example hub",
        accounts: [
          {
            driver: ProviderDriverKind.make("claudeAgent"),
            account: "work@example.com (Pro)",
            checkedAt,
            subscriptionEndsAt: "2026-12-02T18:00:00.000Z",
            windows: [
              { label: "Session", usedPercent: 3, resetsAt: "2026-11-30T19:00:00.000Z" },
              { label: "Weekly", usedPercent: 99, resetsAt: "2026-12-01T12:00:00.000Z" },
              { label: "Weekly · Fable", usedPercent: 31 },
            ],
            resetCredits: 0,
          },
          {
            driver: ProviderDriverKind.make("claudeAgent"),
            account: "spare",
            checkedAt: "2026-11-30T16:57:00.000Z",
            windows: [],
            unavailable: "Usage probe failed with HTTP 429",
          },
          {
            driver: ProviderDriverKind.make("claudeAgent"),
            account: "backup@example.com (Claude Pro)",
            checkedAt: "2026-11-30T16:58:00.000Z",
            windows: [
              { label: "5h", usedPercent: 77, resetsAt: "2026-11-30T19:30:00.000Z" },
              { label: "Weekly", usedPercent: 49, resetsAt: "2026-12-06T03:45:00.000Z" },
            ],
          },
          {
            driver: ProviderDriverKind.make("claudeAgent"),
            account: "primary@example.com (Max)",
            checkedAt,
            windows: [
              { label: "Session", usedPercent: 100 },
              { label: "Weekly", usedPercent: 100, resetsAt: "2026-12-01T22:00:00.000Z" },
            ],
          },
          {
            driver: ProviderDriverKind.make("codex"),
            account: "code@example.com",
            checkedAt: "2026-11-30T17:00:00.000Z",
            subscriptionEndsAt: "2026-12-09T00:00:00.000Z",
            windows: [{ label: "Weekly", usedPercent: 46 }],
            usageCredits: { hasCredits: true, unlimited: false, balance: 20_400 },
            resetCredits: 1,
          },
          {
            driver: ProviderDriverKind.make("codex"),
            account: "unread@example.com",
            checkedAt,
            windows: [],
          },
        ],
        quotaAccounts: [
          {
            id: "neon",
            label: "Antigravity",
            readAt: "2026-11-30T15:07:00.000Z",
            ageMinutes: 120,
            windows: [{ label: "Gemini · Five hour", usedPercent: 30 }],
          },
          {
            id: "gemini@example.com",
            label: "Antigravity",
            readAt: checkedAt,
            ageMinutes: 1,
            windows: [{ label: "Gemini · Weekly", usedPercent: 21.573235750198364 }],
          },
        ],
        routing: { pins: [] },
        routingCounts: { pins: 0, held: 7, margins: 0, ends: 0 },
      },
    ],
    thread: {
      threadId,
      current: "work@example.com (Pro)",
      next: "spare",
      basis: "placed",
      owner: null,
      chosen: null,
    },
  };
  return Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-11-30T17:08:00.000Z"));
    const expected = [
      "work Pro | 5h 97% left →19:00Z | wk 1% left →Dec 1 12:00Z | Fable 69% left | ends Dec 2 18:00Z",
      "spare | unavailable (429) (read 11m ago)",
      "backup Pro | 5h 23% left →19:30Z | wk 51% left →Dec 6 03:45Z",
      "primary Max | 5h 0% left | wk 0% left →Dec 1 22:00Z",
      "codex code | wk 54% left | credits 20.4k | 1 reset",
      "codex unread | ?",
      "agy neon | Gemini 5h 70% left (read 2h ago)",
      "agy gemini | Gemini wk 78% left (read 1m ago)",
      "read 17:07Z | this thread: work (warm) | held 7 on hub hub",
    ].join("\n");
    for (const args of [{}, { action: "read", detail: false }]) {
      const result = yield* callTool(args);
      expect(result.isError, JSON.stringify(result.content)).not.toBe(true);
      expect(result.content).toEqual([{ type: "text", text: expected }]);
      expect(Buffer.byteLength(JSON.stringify(result))).toBeLessThan(600);
    }
    const detailed = yield* callTool({ detail: true });
    expect(detailed.structuredContent).toEqual(usage);
    expect(detailed.content).toEqual([
      { type: "text", text: JSON.stringify(detailed.structuredContent) },
    ]);
  }).pipe(Effect.provide(layer("approval-required", [], "default", usage)));
});

it("advertises explicit null for removing subscription ends", () => {
  const nullable = expect.objectContaining({
    anyOf: expect.arrayContaining([expect.objectContaining({ type: "null" })]),
  });
  expect(advertisedJsonSchema(UsageToolkit.tools.t3_usage)).toMatchObject({
    properties: { endsAt: nullable },
  });
});

it.effect.each([
  { action: "end", args: { account, endsAt: null }, call: { end: { account, endsAt: null } } },
  { action: "redeem", args: { account }, call: { redeem: { account } } },
])("$action needs a caller that can control threads, not full access", ({ action, args, call }) => {
  const calls: Array<unknown> = [];
  return Effect.gen(function* () {
    expect(failureCode(yield* callTool({ action, ...args }, new Set<never>()))).toBe(
      "capability_denied",
    );
    expect(calls).toEqual([]);
    const result = yield* callTool({ action, ...args });
    expect(result.isError).not.toBe(true);
    expect(calls).toEqual([call]);
  }).pipe(Effect.provide(layer("approval-required", calls)));
});

it.effect("reads only with orchestration", () =>
  Effect.gen(function* () {
    expect(failureCode(yield* callTool({}, new Set<never>()))).toBe("capability_denied");
  }).pipe(Effect.provide(layer("approval-required", []))),
);

it.effect.each([
  { action: "redeem", args: { account }, refused: true },
  { action: "end", args: { account, endsAt: null }, refused: false },
])("a plan-mode caller cannot $action when it is irreversible", ({ action, args, refused }) => {
  const calls: Array<unknown> = [];
  return Effect.gen(function* () {
    const result = yield* callTool({ action, ...args });
    expect(failureCode(result)).toBe(refused ? "interaction_mode_escalation_denied" : undefined);
    expect(calls).toHaveLength(refused ? 0 : 1);
  }).pipe(Effect.provide(layer("approval-required", calls, "plan")));
});

// A refresh sends the source's management key and can run the provider's CLI, which the RPC
// leaves to provider managers.
it.effect.each([
  { caller: "an approval-required thread", runtimeMode: "approval-required", refused: true },
  { caller: "a plan-mode thread", runtimeMode: "full-access", plan: true, refused: true },
  { caller: "a client outside T3", runtimeMode: "full-access", outside: true, refused: true },
  // An administrator's lower ceiling does not make its broadest thread a provider manager.
  {
    caller: "a thread at an approval-required ceiling",
    runtimeMode: "approval-required",
    ceiling: true,
    refused: true,
  },
  { caller: "a full-access thread", runtimeMode: "full-access", refused: false },
] as const)("refreshes a quota reading only for $caller with full access", (row) => {
  const calls: Array<unknown> = [];
  const args = { action: "refresh", sourceId: "antigravity", accountId: "neon" };
  return Effect.gen(function* () {
    const result = yield* callTool(
      args,
      scope.capabilities,
      "outside" in row ? null : scope.thread,
      "ceiling" in row ? { runtimeModeCeiling: "approval-required" } : {},
    );
    expect(result.isError === true).toBe(row.refused);
    expect(calls).toEqual(
      row.refused ? [] : [{ refresh: { sourceId: "antigravity", accountId: "neon" } }],
    );
  }).pipe(Effect.provide(layer(row.runtimeMode, calls, "plan" in row ? "plan" : "default")));
});
