import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import { EnvironmentId, ProviderTurnId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ClaudeKeepWarmHold } from "@t3tools/contracts/claudeKeepWarm.fork";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";
import * as Toolkit from "effect/ai/Toolkit";

import * as Orchestrator from "../../../orchestration-v2/Orchestrator.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as PeerForwarding from "../../../peer/PeerForwarding.ts";
import * as PeerLinks from "../../../peer/PeerLinks.ts";
import {
  descriptorOf,
  layerLinkingEnvironment,
  linkTo,
  servePeer,
} from "../../../peer/PeerLinks.testkit.ts";
import * as ClaudeKeepWarm from "../../../provider/ClaudeKeepWarm.fork.ts";
import * as ThreadAccountService from "../../../usage/ThreadAccountService.fork.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as McpToolAccessTestkit from "../../McpToolAccess.testkit.ts";
import * as StallHandlers from "./handlers.fork.ts";
import { StallToolkit } from "./tools.fork.ts";

const threadId = ThreadId.make("stall-thread");
const scope: McpInvocationContext.McpInvocationScope = {
  environmentId: EnvironmentId.make("stall-environment"),
  requestNamespace: "stall-session",
  thread: {
    threadId,
    providerSessionId: "stall-session",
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
  clientInfo: { name: "stall", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "stall", version: "1" },
  },
  getClient: Effect.die("unused"),
});
const hold: ClaudeKeepWarmHold = {
  resetAt: "2026-11-13T12:00:00.000Z",
  releaseAt: "2026-11-13T11:00:00.000Z",
};

const call = (
  args: object,
  capabilities = scope.capabilities,
  name: keyof typeof StallToolkit.tools = "t3_thread_stall_action",
) =>
  McpServer.McpServer.pipe(
    Effect.flatMap((server) => server.callTool({ name, arguments: args })),
    Effect.provideService(McpInvocationContext.McpInvocationContext, { ...scope, capabilities }),
    Effect.provideService(McpSchema.McpServerClient, client),
  );

const declaredFailure = (result: McpSchema.CallToolResult) => {
  const text = result.content[0];
  return result.isError === true && text?.type === "text" ? JSON.parse(text.text) : undefined;
};

const onlyThisThread = Layer.effect(
  ThreadManagementService.ThreadManagementService,
  Effect.map(ThreadManagementService.ThreadManagementService, (live) => ({
    ...live,
    getThreadShell: (id: ThreadId) =>
      id === threadId ? live.getThreadShell(id) : Effect.succeed(null),
  })),
).pipe(Layer.provide(McpToolAccessTestkit.liveThreadsLayer));

type Refresh = Effect.Success<
  NonNullable<(typeof ClaudeKeepWarm.ClaudeKeepWarm)["Service"]["refresh"]>
>;

const registration = (
  held: ClaudeKeepWarmHold | null,
  released: Array<[string, string | null]>,
  refresh?: Refresh,
) =>
  McpHttpServer.toolkitRegistration(StallToolkit, StallHandlers.layer).pipe(
    Layer.provide(NodeCrypto.layer),
    Layer.provide(onlyThisThread),
    Layer.provide(
      Layer.mock(Orchestrator.OrchestratorV2)({
        getThreadRecords: () => Effect.succeed({ attempts: [], runs: [], turnItems: [] } as never),
      }),
    ),
    Layer.provide(
      Layer.succeed(ClaudeKeepWarm.ClaudeKeepWarm, {
        register: () => Effect.void,
        forget: Effect.void,
        ...(refresh ? { refresh: Effect.succeed(refresh) } : {}),
        find: () =>
          Effect.succeed(
            held
              ? {
                  session: {
                    turn: Effect.succeed(null),
                    show: () => Effect.void,
                    restore: () => Effect.void,
                    pause: () => Effect.void,
                  },
                  turn: {
                    threadId,
                    runId: RunId.make("stall-run"),
                    providerTurnId: ProviderTurnId.make("stall-turn"),
                    session: "native-session",
                    hold: held,
                  },
                  hub: refresh?.turns.find((entry) => entry.threadId === threadId)?.hub,
                }
              : null,
          ),
        overrideUsageHold: (turn, until) =>
          Effect.sync(() => void released.push([turn.session, until])),
      }),
    ),
  );

const layer = (...fixture: Parameters<typeof registration>) =>
  registration(...fixture).pipe(Layer.provideMerge(McpHttpServer.layerInProcessMcpServer));

it.effect.each([
  { name: "default", args: { action: "release" }, until: hold.resetAt },
  {
    name: "custom",
    args: { action: "release", forMinutes: 17 },
    until: "1970-01-01T00:17:00.000Z",
  },
  { name: "until reset", args: { action: "release", untilReset: true }, until: hold.resetAt },
  { name: "early restore", args: { action: "restore" }, until: null },
] as const)("routes the $name override through MCP", ({ args, until }) => {
  const released: Array<[string, string | null]> = [];
  return Effect.gen(function* () {
    const result = yield* call({ threadId, ...args });
    expect(result.isError).not.toBe(true);
    expect(result.structuredContent).toEqual({ threadId, action: args.action });
    expect(released).toEqual([["native-session", until]]);
  }).pipe(
    Effect.provide(
      layer(
        {
          ...hold,
          kind: "pin",
          protectedReserve: true,
          usageHoldOverride: true,
          ...(args.action === "restore" ? { released: true } : {}),
        },
        released,
      ),
    ),
  );
});

// 2026-12-22: with a number-or-text schema Claude sent the text "95", which was refused.
it.effect("publishes the usage ceiling as a plain number", () =>
  Effect.gen(function* () {
    const { tools } = yield* McpServer.McpServer;
    const tool = tools.find(({ tool }) => tool.name === "t3_thread_stall_action")!.tool;
    expect(tool.inputSchema).toMatchObject({ properties: { maxUsedPercent: { type: "number" } } });
  }).pipe(Effect.provide(layer(null, []))),
);

it.effect("reports a thread that is not held and refuses clients without orchestration", () =>
  Effect.gen(function* () {
    expect(declaredFailure(yield* call({ threadId, action: "compact" }))).toMatchObject({
      _tag: "ClaudeKeepWarmActionError",
      detail: "This thread is no longer held to keep Claude's prompt cache warm.",
    });
    expect(
      declaredFailure(yield* call({ threadId, action: "pause" }, new Set<never>())),
    ).toMatchObject({ code: "capability_denied" });
  }).pipe(Effect.provide(layer(null, []))),
);

it.effect("says that a thread is not here instead of that its hold ended", () =>
  Effect.gen(function* () {
    const elsewhere = yield* call({ threadId: "thread:elsewhere", action: "release" });
    expect(declaredFailure(elsewhere)).toMatchObject({
      code: "thread_not_found",
      message: expect.stringContaining("pass its `environmentId`"),
    });
  }).pipe(Effect.provide(layer(null, []))),
);

it.effect("compacts before an account move when compact names an account", () => {
  const moves: Array<unknown> = [];
  return Effect.gen(function* () {
    const result = yield* call({ threadId, action: "compact", account: "spare@example.com" });
    expect(result.isError).not.toBe(true);
    expect(result.structuredContent).toEqual({
      threadId,
      action: "compact",
      accountMove: "pending",
    });
    expect(moves).toEqual([{ threadId, account: "spare@example.com", requireCompaction: true }]);
  }).pipe(
    Effect.provide(layer(hold, [])),
    Effect.provideService(ThreadAccountService.ThreadAccounts, {
      ...ThreadAccountService.ThreadAccounts.defaultValue(),
      move: (input) => Effect.sync(() => moves.push(input)).pipe(Effect.as("pending" as const)),
    }),
  );
});

it.effect("runs one hub account's held turns through MCP for the owner only", () => {
  const released: Array<[string, string | null]> = [];
  const runnable: ClaudeKeepWarmHold = {
    ...hold,
    kind: "pin",
    usageHoldOverride: true,
    account: "work@example.com",
  };
  const hub = { sourceId: "main", url: "https://hub.example.com", alias: "a1" };
  const other = ThreadId.make("other-hub-thread");
  const args = { sourceId: "main", account: "Work@example.com" };
  return Effect.gen(function* () {
    expect(
      declaredFailure(yield* call(args, new Set<never>(), "t3_account_run_now")),
    ).toMatchObject({ code: "capability_denied" });
    expect(released).toEqual([]);

    const result = yield* call(args, scope.capabilities, "t3_account_run_now");
    expect(result.structuredContent).toEqual({
      ...args,
      released: [threadId],
      skipped: [],
      failed: [],
    });
    expect(released).toEqual([["native-session", hold.resetAt]]);

    const unread = { ...args, sourceId: "down" };
    expect(
      declaredFailure(yield* call(unread, scope.capabilities, "t3_account_run_now")),
    ).toMatchObject({ _tag: "ClaudeKeepWarmAccountReleaseError" });
    expect(released).toHaveLength(1);
  }).pipe(
    Effect.provide(
      layer(runnable, released, {
        read: ["main"],
        turns: [
          { threadId, session: "native-session", hold: runnable, hub },
          { threadId: other, session: "other", hold: runnable, hub: { ...hub, sourceId: "spare" } },
        ],
      }),
    ),
  );
});

const overridableHold: ClaudeKeepWarmHold = {
  ...hold,
  kind: "pin",
  protectedReserve: true,
  usageHoldOverride: true,
};
const NoTools = Toolkit.make();

it.effect.each([
  {
    name: "runs there",
    access: "full-access",
    box: (released: Array<[string, string | null]>) => registration(overridableHold, released),
    ran: [["native-session", hold.resetAt]],
    answer: { threadId, action: "release" },
  },
  {
    name: "says why it was refused there",
    access: "full-access",
    box: (released: Array<[string, string | null]>) => registration(null, released),
    ran: [],
    answer: {
      code: "orchestration_error",
      message: "This thread is no longer held to keep Claude's prompt cache warm.",
    },
  },
  {
    name: "keeps to the link's access",
    access: "auto",
    box: (released: Array<[string, string | null]>) => registration(overridableHold, released),
    ran: [],
    answer: { code: "runtime_mode_escalation_denied" },
  },
  {
    name: "names an environment without the tool",
    access: "full-access",
    box: () => McpHttpServer.toolkitRegistration(NoTools, McpToolAccess.toLayer(NoTools, {})),
    ran: [],
    answer: {
      code: "invalid_request",
      message: expect.stringContaining("does not offer t3_thread_stall_action"),
    },
  },
] as const)("a stall action in a linked environment $name", ({ access, box, ran, answer }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const here: Array<[string, string | null]> = [];
      const there: Array<[string, string | null]> = [];
      const environment = descriptorOf("environment-box", "Box");
      const peer = yield* servePeer(environment, box(there));
      const linking = yield* Layer.build(
        layerLinkingEnvironment(descriptorOf(scope.environmentId, "Laptop")),
      );
      yield* linkTo(Context.get(linking, PeerLinks.PeerLinks), peer, access);
      const result = yield* call({
        environmentId: environment.environmentId,
        threadId,
        action: "release",
      }).pipe(
        Effect.provide(
          layer(overridableHold, here).pipe(
            Layer.provide(PeerForwarding.layer),
            Layer.provide(McpToolAccessTestkit.liveThreadsLayer),
            Layer.provide(Layer.succeedContext(linking)),
            Layer.fresh,
          ),
        ),
      );
      expect(result.isError ? declaredFailure(result) : result.structuredContent).toMatchObject(
        answer,
      );
      expect(there).toEqual(ran);
      expect(here).toEqual([]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
