import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  NodeId,
  OrchestratorMcpEnvironmentTarget,
  OrchestratorMcpFailure,
  ProviderInstanceId,
  ProviderInteractionMode,
  RuntimeMode,
  ThreadId,
} from "@t3tools/contracts";
import { hostedThreadLink } from "@t3tools/shared/threadLinks";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import { McpSchema, McpServer, Tool, Toolkit } from "effect/ai";
import * as PeerForwarding from "../peer/PeerForwarding.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as McpHttpServer from "./McpHttpServer.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import * as McpToolAccess from "./McpToolAccess.ts";
import {
  completedDelegatedTask,
  idleThreadProjection,
  liveThreadShell,
} from "./McpToolAccess.testkit.ts";
import { resolveThreadAddresses } from "./mcpAddresses.fork.ts";

const supervisedThreadId = ThreadId.make("thread:supervised");
const planThreadId = ThreadId.make("thread:plan");
const fullAccessThreadId = ThreadId.make("thread:full-access");
const endedThreadId = ThreadId.make("thread:ended");
const backgroundThreadId = ThreadId.make("thread:background");
const oldProviderThreadId = ThreadId.make("thread:old-provider-background");
const archivedThreadId = ThreadId.make("thread:archived-background");
const unknownOwnerThreadId = ThreadId.make("thread:unknown-background-owner");

const backgroundShell = (threadId: ThreadId, providerInstanceId: ProviderInstanceId) => ({
  ...liveThreadShell(threadId, { activeRunId: null }),
  pendingBackgroundTasks: [
    { taskId: "task:background", kind: "subagent" as const, providerInstanceId },
  ],
});

const shells = new Map([
  [supervisedThreadId, liveThreadShell(supervisedThreadId, { runtimeMode: "approval-required" })],
  [
    planThreadId,
    liveThreadShell(planThreadId, { runtimeMode: "approval-required", interactionMode: "plan" }),
  ],
  [fullAccessThreadId, liveThreadShell(fullAccessThreadId)],
  [endedThreadId, liveThreadShell(endedThreadId, { activeRunId: null })],
  [backgroundThreadId, backgroundShell(backgroundThreadId, ProviderInstanceId.make("codex"))],
  [oldProviderThreadId, backgroundShell(oldProviderThreadId, ProviderInstanceId.make("claude"))],
  [
    archivedThreadId,
    {
      ...backgroundShell(archivedThreadId, ProviderInstanceId.make("codex")),
      archivedAt: liveThreadShell(archivedThreadId).updatedAt,
    },
  ],
  [
    unknownOwnerThreadId,
    {
      ...liveThreadShell(unknownOwnerThreadId, { activeRunId: null }),
      pendingBackgroundTasks: [{ taskId: "task:unknown", kind: "subagent" as const }],
    },
  ],
]);

const threadCaller = (threadId: ThreadId): McpInvocationContext.McpInvocationScope => ({
  environmentId: EnvironmentId.make("environment"),
  requestNamespace: `provider:${threadId}`,
  thread: {
    threadId,
    providerSessionId: `provider:${threadId}`,
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 0,
});

const clientCaller = (
  access: McpInvocationContext.McpClientCaller["access"],
): McpInvocationContext.McpInvocationScope => ({
  environmentId: EnvironmentId.make("environment"),
  requestNamespace: "client:session",
  thread: undefined,
  client: { sessionId: "session", label: "Claude Code", access },
  capabilities: new Set(["orchestration"]),
  issuedAt: 0,
});

const mcpClient = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "mcp-test", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "mcp-test", version: "1" },
  },
  getClient: Effect.die("unused"),
});

const probe = {
  success: Schema.Struct({ ran: Schema.String }),
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagement.ThreadManagementService,
  ],
};
const ProbeToolkit = Toolkit.make(
  Tool.make("reads", probe),
  Tool.make("reads_as_caller", probe).annotate(
    McpSchema.EnabledWhen,
    McpInvocationContext.hiddenFromOutsideClients,
  ),
  Tool.make("acts_as_caller", probe).annotate(
    McpSchema.EnabledWhen,
    McpInvocationContext.hiddenFromOutsideClients,
  ),
  Tool.make("writes", probe),
  Tool.make("writes_with_capability", probe),
  Tool.make("writes_threads", {
    ...probe,
    parameters: Schema.Struct({ threadId: Schema.optional(ThreadId) }),
  }),
  Tool.make("starts_threads", {
    ...probe,
    parameters: Schema.Struct({
      runtimeMode: Schema.optional(RuntimeMode),
      interactionMode: Schema.optional(ProviderInteractionMode),
    }),
  }),
  Tool.make("writes_environment", probe),
  Tool.make("writes_owner_work", probe),
);
const ran = Effect.succeed({ ran: "ran" });
const probeHandlers: McpToolAccess.Handlers<typeof ProbeToolkit.tools> = {
  reads: McpToolAccess.reads(() => ran),
  reads_as_caller: McpToolAccess.readsAsCaller(() => ran),
  acts_as_caller: McpToolAccess.actsAsCaller(() => ran),
  writes: McpToolAccess.writes(() => ran),
  writes_with_capability: McpToolAccess.writesWithCapability(() => ran),
  writes_threads: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    () => ran,
  ),
  starts_threads: McpToolAccess.startsThreads(
    (input) => input,
    (_, modes) => Effect.succeed({ ran: `${modes.runtimeMode}/${modes.interactionMode}` }),
    "stamped",
  ),
  writes_environment: McpToolAccess.writesEnvironment(() => ran),
  writes_owner_work: McpToolAccess.writesOwnerWork("drive owner work", () => ran),
};
const layerProbeHandlers = McpToolAccess.toLayer(ProbeToolkit, probeHandlers);

const unchecked = () => ran;

// `@ts-expect-error` fails the build if one ever compiles. Never called.
export const refusedAtCompileTime = () => {
  McpToolAccess.toLayer(ProbeToolkit, {
    ...probeHandlers,
    // @ts-expect-error a handler that skips its declaration
    reads: unchecked,
  });
  McpToolAccess.toLayer(ProbeToolkit, {
    ...probeHandlers,
    // @ts-expect-error a declaration's fields copied onto an unchecked handler
    reads: Object.assign(
      unchecked,
      McpToolAccess.reads(() => ran),
    ),
  });
  // @ts-expect-error a declaration built outside McpToolAccess
  McpToolAccess.Declaration.make(unchecked);
  // @ts-expect-error a declaration constructed directly
  new McpToolAccess.Declaration(unchecked); // oxlint-disable-line eslint/no-new -- This type-contract test checks direct construction.
  // @ts-expect-error a handlers layer built outside McpToolAccess
  McpToolAccess.HandlersLayer.make(Layer.empty);
  // @effect-diagnostics-next-line anyUnknownInErrorContext:off
  McpHttpServer.toolkitRegistration(
    ProbeToolkit,
    // @ts-expect-error a handlers layer that skipped `McpToolAccess.toLayer`
    ProbeToolkit.toLayer({
      reads: unchecked,
      reads_as_caller: unchecked,
      acts_as_caller: unchecked,
      writes: unchecked,
      writes_with_capability: unchecked,
      writes_threads: unchecked,
      starts_threads: unchecked,
      writes_environment: unchecked,
      writes_owner_work: unchecked,
    }),
  );
};

const probeServer = (threads: Layer.Layer<ThreadManagement.ThreadManagementService>) =>
  McpHttpServer.toolkitRegistration(ProbeToolkit, layerProbeHandlers).pipe(
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    Layer.provideMerge(threads),
  );

const decodeOutcome = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Union([Schema.Struct({ ran: Schema.String }), Schema.Struct({ code: Schema.String })]),
  ),
);

const call = (
  tool: string,
  scope: McpInvocationContext.McpInvocationScope,
  args: Record<string, unknown> = {},
) =>
  McpServer.McpServer.pipe(
    Effect.flatMap((server) => server.callTool({ name: tool, arguments: args })),
    Effect.flatMap(({ content }) =>
      decodeOutcome(content.map((part) => (part.type === "text" ? part.text : "")).join("")),
    ),
    Effect.map((outcome) => ("code" in outcome ? outcome.code : outcome.ran)),
    Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
    Effect.provideService(McpSchema.McpServerClient, mcpClient),
  );

const supervised = threadCaller(supervisedThreadId);
const plan = threadCaller(planThreadId);
const fullAccess = threadCaller(fullAccessThreadId);
const ended = threadCaller(endedThreadId);
const background = threadCaller(backgroundThreadId);
const oldProviderBackground = threadCaller(oldProviderThreadId);
const archivedBackground = threadCaller(archivedThreadId);
const unknownOwnerBackground = threadCaller(unknownOwnerThreadId);
const mismatchedProvider = {
  ...background,
  thread: { ...background.thread!, providerInstanceId: ProviderInstanceId.make("claude") },
};
const supervisedClient = clientCaller("approval-required");
const fullAccessClient = clientCaller("full-access");
const readOnlyClient = clientCaller("read-only");
const linkedClient: McpInvocationContext.McpInvocationScope = {
  ...supervisedClient,
  client: { ...supervisedClient.client!, linked: true },
};
// A full-access link's agents can do anything this environment's user can.
const fullAccessLinkedClient: McpInvocationContext.McpInvocationScope = {
  ...fullAccessClient,
  client: { ...fullAccessClient.client!, linked: true },
};
// An administrator's ceiling narrows every client to it.
const atCeilingClient: McpInvocationContext.McpInvocationScope = {
  ...fullAccessClient,
  runtimeModeCeiling: "auto",
  client: {
    ...fullAccessClient.client!,
    narrowedTo: { runtimeMode: "auto", interactionMode: "default" },
  },
};
const previewOnly = { ...fullAccess, capabilities: new Set(["preview"] as const) };

it.effect.each([
  ["reads", ended, {}, "ran"],
  ["reads", readOnlyClient, {}, "ran"],

  ["writes", readOnlyClient, {}, "capability_denied"],
  ["writes_threads", readOnlyClient, { threadId: supervisedThreadId }, "capability_denied"],
  ["starts_threads", readOnlyClient, {}, "capability_denied"],
  ["writes_environment", readOnlyClient, {}, "capability_denied"],

  ["reads_as_caller", ended, {}, "ran"],
  ["acts_as_caller", supervised, {}, "ran"],
  ["acts_as_caller", ended, {}, "parent_not_active"],
  ["acts_as_caller", background, {}, "ran"],
  ["acts_as_caller", oldProviderBackground, {}, "parent_not_active"],
  ["acts_as_caller", mismatchedProvider, {}, "parent_not_active"],
  ["acts_as_caller", archivedBackground, {}, "parent_not_active"],
  ["acts_as_caller", unknownOwnerBackground, {}, "parent_not_active"],

  ["writes", supervised, {}, "ran"],
  ["writes", ended, {}, "parent_not_active"],
  ["writes", supervisedClient, {}, "ran"],
  ["writes", previewOnly, {}, "capability_denied"],
  ["writes_environment", previewOnly, {}, "capability_denied"],

  ["writes_with_capability", previewOnly, {}, "ran"],
  ["writes_with_capability", readOnlyClient, {}, "capability_denied"],
  ["writes_with_capability", ended, {}, "parent_not_active"],
  ["writes", linkedClient, {}, "capability_denied"],
  ["writes_with_capability", linkedClient, {}, "capability_denied"],
  ["writes", fullAccessLinkedClient, {}, "ran"],

  ["writes_threads", supervised, {}, "ran"],
  ["writes_threads", supervised, { threadId: planThreadId }, "ran"],
  [
    "writes_threads",
    supervised,
    { threadId: fullAccessThreadId },
    "runtime_mode_escalation_denied",
  ],
  ["writes_threads", plan, { threadId: supervisedThreadId }, "interaction_mode_escalation_denied"],
  ["writes_threads", ended, { threadId: supervisedThreadId }, "parent_not_active"],
  ["writes_threads", supervisedClient, { threadId: supervisedThreadId }, "ran"],
  [
    "writes_threads",
    supervisedClient,
    { threadId: fullAccessThreadId },
    "runtime_mode_escalation_denied",
  ],
  ["writes_threads", supervised, { threadId: "thread:missing" }, "ran"],

  ["starts_threads", supervised, {}, "approval-required/default"],
  ["starts_threads", supervised, { runtimeMode: "full-access" }, "runtime_mode_escalation_denied"],
  ["starts_threads", plan, {}, "approval-required/plan"],
  ["starts_threads", plan, { interactionMode: "default" }, "interaction_mode_escalation_denied"],
  ["starts_threads", fullAccess, { runtimeMode: "auto", interactionMode: "plan" }, "auto/plan"],
  ["starts_threads", ended, {}, "parent_not_active"],

  ["writes_environment", fullAccess, {}, "ran"],
  ["writes_environment", supervised, {}, "capability_denied"],
  ["writes_environment", fullAccessClient, {}, "ran"],

  ["writes_owner_work", fullAccess, {}, "ran"],
  ["writes_owner_work", supervised, {}, "capability_denied"],
  ["writes_owner_work", ended, {}, "parent_not_active"],
  ["writes_owner_work", readOnlyClient, {}, "capability_denied"],
  ["writes_owner_work", linkedClient, {}, "capability_denied"],
  ["writes_owner_work", atCeilingClient, {}, "ran"],
  ["writes_environment", atCeilingClient, {}, "capability_denied"],
] as const)("%s from %o with %o: %s", ([tool, scope, args, expected]) =>
  call(tool, scope, args).pipe(
    Effect.map((outcome) => expect(outcome).toBe(expected)),
    Effect.provide(
      probeServer(
        Layer.mock(ThreadManagement.ThreadManagementService)({
          getThreadShell: (threadId) => Effect.succeed(shells.get(threadId) ?? null),
        }),
      ),
    ),
  ),
);

// Fork: short thread ids. Each resolved id names a full-access thread, so a supervised caller is
// refused exactly when the check saw the full id; an unresolved id reaches the handler as missing.
const delegatedId = ThreadId.make(
  "thread:delegated-task:command%3Amcp%3Ab362d26a-62cf-4fd7-992d-37d7b53b6132%3Adelegate-task%3A60114142-4ad8-4dea-90ab-bd290cf71bee",
);
const ownedTask = NodeId.make(delegatedId.replace(/^thread:/, "node:"));
const literalTaskLikeId = ThreadId.make("node:delegated-task:literal");
const archivedLaunchId = ThreadId.make("mcp:launch:5df7ed4e963ae24b4b373194a21939564ff761319eda72");
// A deleted web thread whose whole id is the delegated thread's trailing uuid.
const deletedWebId = ThreadId.make("60114142-4ad8-4dea-90ab-bd290cf71bee");
const webId = ThreadId.make("a1234567-5b2d-4f61-8a0e-9876543210ab");
const uuidTailThreadId = ThreadId.make("mcp:9876543210ab");
const labelId = ThreadId.make("review-acme-9876543210ab");
const ownNativeId = "a1a20822-0000-4000-8000-000000000001";
const twinIds = [
  ThreadId.make("mcp:abcdef12-0000-4000-8000-000000000001"),
  ThreadId.make("mcp:abcdef12-0000-4000-8000-000000000002"),
];
const shortIdShells = new Map([
  ...shells,
  [delegatedId, liveThreadShell(delegatedId)],
  [literalTaskLikeId, liveThreadShell(literalTaskLikeId)],
  [
    archivedLaunchId,
    {
      ...liveThreadShell(archivedLaunchId),
      archivedAt: liveThreadShell(archivedLaunchId).updatedAt,
    },
  ],
  [webId, liveThreadShell(webId)],
  [uuidTailThreadId, liveThreadShell(uuidTailThreadId)],
  [labelId, liveThreadShell(labelId)],
  ...twinIds.map((id) => [id, liveThreadShell(id)] as const),
]);
const shortIdThreads = Layer.mock(ThreadManagement.ThreadManagementService)({
  getThreadShell: (threadId) => Effect.succeed(shortIdShells.get(threadId) ?? null),
  findThreadIdentity: (id) =>
    Effect.succeed(
      id === deletedWebId
        ? { deletedAt: shortIdShells.get(delegatedId)!.updatedAt }
        : (shortIdShells.get(id) ?? null),
    ),
  findThreadIdsContaining: (hex, nativeOwner) =>
    Effect.succeed([
      ...[...shortIdShells.keys(), deletedWebId]
        .filter((id) =>
          id
            .toLowerCase()
            .split(/:|%3a|%253a/)
            .some((segment) => segment.startsWith(hex)),
        )
        .map((threadId) => ({ threadId, deleted: threadId === deletedWebId })),
      ...(hex === ownNativeId && nativeOwner?.threadId === supervisedThreadId
        ? [{ threadId: supervisedThreadId, deleted: false, nativeMatch: true as const }]
        : []),
    ]),
  getThreadRecords: (id) =>
    Effect.succeed({
      subagents:
        id === supervisedThreadId
          ? [
              {
                id: ownedTask,
                threadId: supervisedThreadId,
                origin: "app_owned",
                childThreadId: delegatedId,
              },
            ]
          : [],
    } as never),
});

it.effect.each([
  ["a unique short id", "60114142", "runtime_mode_escalation_denied"],
  ["an unrelated label", "unrelated-60114142", "ran"],
  ["a decoded delegate id", decodeURIComponent(delegatedId), "runtime_mode_escalation_denied"],
  ["an encoded full id", encodeURIComponent(delegatedId), "runtime_mode_escalation_denied"],
  ["an owned node handle", ownedTask, "runtime_mode_escalation_denied"],
  ["a decoded owned node handle", decodeURIComponent(ownedTask), "runtime_mode_escalation_denied"],
  ["an exact ID shaped like a task handle", literalTaskLikeId, "runtime_mode_escalation_denied"],
  [
    "an owned turn-item handle",
    ownedTask.replace(/^node:/, "turn-item:"),
    "runtime_mode_escalation_denied",
  ],
  ["a Markdown link", `[Review](t3-thread://v1/${delegatedId})`, "runtime_mode_escalation_denied"],
  ["a hyphenated and escaped prefix", "60114142-4ad8%2D4dea", "ran"],
  ["a hyphenated prefix", "60114142-4ad8-4dea", "runtime_mode_escalation_denied"],
  [
    "the whole trailing uuid of an id",
    twinIds[0]!.slice("mcp:".length),
    "runtime_mode_escalation_denied",
  ],
  ["an archived thread's hash prefix", "5DF7ED4E96", "runtime_mode_escalation_denied"],
  ["an ambiguous short id", "abcdef12", "invalid_request"],
  ["a uuid that is not the trailing one", "b362d26a", "ran"],
  ["a prefix of no thread", "0123abcd", "ran"],
  ["a deleted thread's own full id", deletedWebId, "ran"],
  ["another spelling of a full id", webId.toUpperCase(), "runtime_mode_escalation_denied"],
] as const)("resolves %s before checking it", ([, threadId, expected]) =>
  call("writes_threads", supervised, { threadId }).pipe(
    Effect.map((outcome) => expect(outcome).toBe(expected)),
    Effect.provide(probeServer(shortIdThreads)),
  ),
);

it.effect.each([
  ["another thread", fullAccess, ownedTask],
  ["a client without a thread", clientCaller("full-access"), ownedTask],
  ["another thread (turn item)", fullAccess, ownedTask.replace(/^node:/, "turn-item:")],
  [
    "a client without a thread (turn item)",
    clientCaller("full-access"),
    ownedTask.replace(/^node:/, "turn-item:"),
  ],
] as const)("refuses to resolve a delegate handle for %s", ([, scope, threadId]) =>
  call("writes_threads", scope, { threadId }).pipe(
    Effect.map((outcome) => expect(outcome).toBe("thread_not_found")),
    Effect.provide(probeServer(shortIdThreads)),
  ),
);

it.effect("prefers exact owned node and turn-item handles over another delegate", () => {
  const parent = liveThreadShell(supervisedThreadId);
  const tasks = [
    completedDelegatedTask(parent, "example:key"),
    completedDelegatedTask(parent, "example%3Akey"),
  ];
  const queried: Array<ReadonlyArray<NodeId>> = [];
  return Effect.gen(function* () {
    for (const task of tasks) {
      for (const threadId of [task.id, task.id.replace(/^node:/, "turn-item:")]) {
        const resolved = yield* resolveThreadAddresses({ threadId });
        expect(resolved.threadId).toBe(task.childThreadId);
      }
    }
    expect(queried).toEqual(tasks.flatMap((task) => [[task.id], [task.id]]));
  }).pipe(
    Effect.provideService(McpInvocationContext.McpInvocationContext, supervised),
    Effect.provide(
      Layer.mock(ThreadManagement.ThreadManagementService)({
        findThreadIdentity: () => Effect.succeed(null),
        getThreadRecords: (_id, _fields, filter) =>
          Effect.sync(() => {
            const ids = filter?.subagentIds ?? [];
            queried.push(ids);
            return {
              ...idleThreadProjection(parent),
              subagents: tasks.filter((task) => ids.includes(task.id)),
            };
          }),
      }),
    ),
  );
});

it.effect.each([webId, labelId])("preserves exact thread ID %s ahead of a tail match", (threadId) =>
  resolveThreadAddresses({ threadId }).pipe(
    Effect.map((params) => expect(params.threadId).toBe(threadId)),
    Effect.provideService(McpInvocationContext.McpInvocationContext, supervised),
    Effect.provide(shortIdThreads),
  ),
);

it.effect("keeps the exact ID inside a hosted link that looks like a short ID", () => {
  const threadId = ThreadId.make("60114142");
  return resolveThreadAddresses({
    threadId: hostedThreadLink({ environmentId: supervised.environmentId, threadId }),
  }).pipe(
    Effect.map((params) => expect(params.threadId).toBe(threadId)),
    Effect.provideService(McpInvocationContext.McpInvocationContext, supervised),
    Effect.provide(shortIdThreads),
  );
});

it.effect("resolves the caller's provider session UUID to its T3 thread", () =>
  resolveThreadAddresses({ threadId: ownNativeId }).pipe(
    Effect.map((params) => expect(params.threadId).toBe(supervisedThreadId)),
    Effect.provideService(McpInvocationContext.McpInvocationContext, supervised),
    Effect.provide(shortIdThreads),
  ),
);

it.effect("lists an ambiguous short id's threads with their links", () =>
  resolveThreadAddresses({ threadId: "abcdef12" }).pipe(
    Effect.flip,
    Effect.map((error) => {
      expect(error.code).toBe("invalid_request");
      for (const id of twinIds) {
        expect(error.message).toContain(
          `\`${id}\` ${McpInvocationContext.threadLinkFor(supervised, id)}`,
        );
      }
    }),
    Effect.provideService(McpInvocationContext.McpInvocationContext, supervised),
    Effect.provide(shortIdThreads),
  ),
);

const box = EnvironmentId.make("environment-box");
const here = EnvironmentId.make("environment");
const literalPeerAliasLink = "t3-thread://v2/environment-box/@review";
const hostedPeerLink = hostedThreadLink({
  environmentId: box,
  threadId: ThreadId.make("60114142"),
});
const linkedProbe = {
  ...probe,
  parameters: Schema.Struct({
    environmentId: OrchestratorMcpEnvironmentTarget,
    threadId: Schema.optional(ThreadId),
    runtimeMode: Schema.optional(RuntimeMode),
    interactionMode: Schema.optional(ProviderInteractionMode),
  }),
};
const LinkedProbeToolkit = Toolkit.make(
  Tool.make("reads", linkedProbe),
  Tool.make("writes", linkedProbe),
  Tool.make("writes_with_capability", linkedProbe),
  Tool.make("writes_threads", linkedProbe),
  Tool.make("starts_threads", linkedProbe),
  Tool.make("writes_environment", linkedProbe),
);
/** Runs here, and tells whether `environmentId` reached the handler. */
const ranHere = <P extends object>(params: P) =>
  Effect.succeed({ ran: "environmentId" in params ? "saw environmentId" : "here" });

const linkedProbeServer = McpHttpServer.toolkitRegistration(
  LinkedProbeToolkit,
  McpToolAccess.toLayer(LinkedProbeToolkit, {
    reads: McpToolAccess.reads(ranHere),
    writes: McpToolAccess.writes(ranHere),
    writes_with_capability: McpToolAccess.writesWithCapability(ranHere),
    writes_threads: McpToolAccess.writesThreads((input) => [input.threadId], ranHere),
    starts_threads: McpToolAccess.startsThreads((input) => input, ranHere, "stamped"),
    writes_environment: McpToolAccess.writesEnvironment(ranHere),
  }),
).pipe(
  Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
  Layer.provideMerge(
    Layer.mock(ThreadManagement.ThreadManagementService)({
      getThreadShell: (threadId) => Effect.succeed(shells.get(threadId) ?? null),
    }),
  ),
  // Stands in for the linked environment, answering with where the call went.
  Layer.provide(
    Layer.mock(PeerForwarding.PeerForwarding)({
      call: (_scope, tool, environmentId, params) =>
        Effect.succeed({
          ran:
            typeof params === "object" &&
            params !== null &&
            "threadId" in params &&
            (params.threadId === literalPeerAliasLink || params.threadId === hostedPeerLink)
              ? params.threadId
              : `${tool.name} in ${environmentId}`,
        } as never),
    }),
  ),
);

it.effect.each([
  ["reads", supervised, { environmentId: box }, "reads in environment-box"],
  ["reads", supervised, { threadId: literalPeerAliasLink }, literalPeerAliasLink],
  ["reads", supervised, { threadId: hostedPeerLink }, hostedPeerLink],
  [
    "reads",
    supervised,
    { threadId: "t3-thread://v2/environment-box/thread-1" },
    "reads in environment-box",
  ],
  [
    "reads",
    supervised,
    { threadId: "t3-thread://v2/environment-box/thread-1", environmentId: here },
    "invalid_request",
  ],
  ["reads", supervised, { environmentId: here }, "here"],
  ["reads", supervised, {}, "here"],

  // The caller is checked here before anything goes.
  ["writes", readOnlyClient, { environmentId: box }, "capability_denied"],
  ["writes", supervised, { environmentId: box }, "writes in environment-box"],
  ["writes_with_capability", readOnlyClient, { environmentId: box }, "capability_denied"],
  [
    "starts_threads",
    plan,
    { environmentId: box, interactionMode: "default" },
    "interaction_mode_escalation_denied",
  ],
  ["starts_threads", plan, { environmentId: box }, "starts_threads in environment-box"],
  ["writes_environment", supervised, { environmentId: box }, "capability_denied"],
  [
    "writes_environment",
    fullAccess,
    { environmentId: box },
    "writes_environment in environment-box",
  ],

  // A thread id names a thread where the call runs, and is checked there.
  [
    "writes_threads",
    supervised,
    { environmentId: box, threadId: fullAccessThreadId },
    "writes_threads in environment-box",
  ],
  [
    "writes_threads",
    supervised,
    { environmentId: here, threadId: fullAccessThreadId },
    "runtime_mode_escalation_denied",
  ],
] as const)("a linked %s from %o with %o: %s", ([tool, scope, args, expected]) =>
  call(tool, scope, args).pipe(
    Effect.map((outcome) => expect(outcome).toBe(expected)),
    Effect.provide(linkedProbeServer),
  ),
);

// A full-access caller elsewhere, sending through a link approved for auto.
it.effect(
  "a refused thread write names the link's access when it, not the caller, set the limit",
  () =>
    Effect.gen(function* () {
      const autoLink = clientCaller("auto");
      const scope: McpInvocationContext.McpInvocationScope = {
        ...autoLink,
        client: {
          ...autoLink.client!,
          linked: true,
          narrowedTo: { runtimeMode: "full-access", interactionMode: "default" },
        },
      };
      const { content } = yield* McpServer.McpServer.pipe(
        Effect.flatMap((server) =>
          server.callTool({
            name: "writes_threads",
            arguments: { threadId: fullAccessThreadId },
          }),
        ),
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, mcpClient),
      );
      const text = content.map((part) => (part.type === "text" ? part.text : "")).join("");

      expect(text).toContain("runtime_mode_escalation_denied");
      expect(text).not.toContain("this caller's auto/default limit");
      expect(text).toMatch(/link[^.]*\bauto\b/i);
    }).pipe(
      Effect.provide(
        probeServer(
          Layer.mock(ThreadManagement.ThreadManagementService)({
            getThreadShell: (threadId) => Effect.succeed(shells.get(threadId) ?? null),
          }),
        ),
      ),
    ),
);

it.effect("runs two history reads at a time, so a burst leaves SQLite readers for the UI", () =>
  Effect.gen(function* () {
    let running = 0;
    let mostRunning = 0;
    const HistoryToolkit = Toolkit.make(Tool.make("reads", probe));
    const built = yield* HistoryToolkit.pipe(
      Effect.provide(
        McpToolAccess.HandlersLayer.layer(
          McpToolAccess.toLayer(HistoryToolkit, {
            reads: McpToolAccess.readsHistory(() =>
              Effect.gen(function* () {
                mostRunning = Math.max(mostRunning, ++running);
                // Every caller that got in is counted before the first one leaves.
                yield* Effect.yieldNow;
                running--;
                return { ran: "ran" };
              }),
            ),
          }),
        ),
      ),
    );
    yield* Effect.forEach(
      Array.from({ length: 6 }),
      () => built.handle("reads", {}).pipe(Stream.unwrap, Stream.runDrain),
      { concurrency: "unbounded", discard: true },
    );
    expect(mostRunning).toBe(2);
  }).pipe(
    Effect.provideService(McpInvocationContext.McpInvocationContext, fullAccessClient),
    Effect.provide(Layer.mock(ThreadManagement.ThreadManagementService)({})),
  ),
);

// Discovery hides these tools. The handler must refuse on its own if that ever changes.
it.effect.each(["reads_as_caller", "acts_as_caller"] as const)(
  "%s refuses an outside client behind discovery",
  (tool) =>
    Effect.gen(function* () {
      const built = yield* ProbeToolkit;
      const { result } = yield* built
        .handle(tool, {})
        .pipe(Stream.unwrap, Stream.run(Sink.last()), Effect.flatMap(Effect.fromOption));
      expect(result).toMatchObject({ code: "thread_credential_required" });
    }).pipe(
      Effect.provide(McpToolAccess.HandlersLayer.layer(layerProbeHandlers)),
      Effect.provideService(McpInvocationContext.McpInvocationContext, fullAccessClient),
      Effect.provide(Layer.mock(ThreadManagement.ThreadManagementService)({})),
    ),
);

it.effect("refuses to build a thread-bound tool that outside clients would be offered", () =>
  Effect.gen(function* () {
    const CallerToolkit = Toolkit.make(Tool.make("reads_as_caller", probe));
    const built = yield* Layer.build(
      McpToolAccess.HandlersLayer.layer(
        McpToolAccess.toLayer(CallerToolkit, {
          reads_as_caller: McpToolAccess.readsAsCaller(() => ran),
        }),
      ),
    ).pipe(Effect.scoped, Effect.exit);
    expect(Exit.isFailure(built) && Cause.pretty(built.cause)).toContain(
      "reads_as_caller acts as its calling thread",
    );
  }),
);
