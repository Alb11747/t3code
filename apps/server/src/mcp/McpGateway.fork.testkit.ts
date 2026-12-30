import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { EnvironmentId, RunAttemptId } from "@t3tools/contracts/baseSchemas";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as DateTime from "effect/DateTime";
import * as Queue from "effect/Queue";
import * as Layer from "effect/Layer";
import {
  makeWakeHarnessWithOptions,
  makeClaudeTestTurnInput,
  wakeTaskStarted,
  turnOneResult,
} from "../orchestration-v2/Adapters/ClaudeAdapterV2.fork.testkit.ts";
// Called once by McpGateway.test.ts with its harness: servers told which thread is calling.
import { assert, it } from "@effect/vitest";
import { acpMcpContext } from "@t3tools/provider-acp/server/adapter";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- In-memory bridge stdin.
import * as NodeStream from "node:stream";
import * as Fiber from "effect/Fiber";
import { runAcpMcpStdioBridge } from "./AcpMcpStdioBridge.ts";
import { antigravityAliases, antigravityToolName } from "./antigravityAliases.fork.ts";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ResolvedMcpServer } from "@t3tools/contracts/agentTools";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import type * as Scope from "effect/Scope";

import type * as EventSink from "../orchestration-v2/EventSink.ts";
import type * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as McpClientOAuth from "./McpClientOAuth.ts";
import type * as McpGateway from "./McpGateway.ts";
import { agentTools } from "./resolveAgentTools.ts";

type Services = Context.Context<
  | McpGateway.McpGateway
  | McpClientOAuth.McpClientOAuth
  | ProjectionStore.ProjectionStoreV2
  | EventSink.EventSinkV2
  | IdAllocator.IdAllocatorV2
>;
type Handler = (request: Request) => Promise<Response>;

interface Harness<E> {
  readonly setup: Effect.Effect<
    {
      readonly upstream: {
        readonly base: string;
        readonly hits: ReadonlyArray<{
          readonly body: string;
          readonly headers: Record<string, unknown>;
        }>;
        readonly refused: Set<string>;
        readonly writeHeld: (chunk: string) => void;
        readonly releaseHeld: () => void;
      };
      readonly services: Services;
      readonly gateway: McpGateway.McpGateway["Service"];
    },
    E,
    Scope.Scope
  >;
  readonly handlerFor: (
    services: Services,
    options: { readonly enabled: boolean; readonly servers: ReadonlyArray<ResolvedMcpServer> },
  ) => Effect.Effect<{ readonly handler: Handler }, never, Scope.Scope>;
  readonly call: (
    handler: Handler,
    path: string,
    init?: { readonly bearer?: string; readonly body?: string; readonly headers?: object },
  ) => Effect.Effect<Response>;
  readonly rpc: (method: string, id?: number, params?: object) => string;
  readonly threadA: ThreadId;
  readonly threadB: ThreadId;
}

const claude = ProviderInstanceId.make("claudeAgent");

export function runCallerIdentitySuite<E>(harness: Harness<E>) {
  const { setup, handlerFor, call, rpc, threadA, threadB } = harness;

  const tasksAt = (url: string): ResolvedMcpServer => ({
    name: "tasks",
    transport: {
      type: "http",
      url,
      headers: [
        { name: "Authorization", value: "Bearer shared-secret", sensitive: true },
        // Configured or not, the caller is never anything but the one T3 verified.
        { name: "T3-Caller-Thread", value: "environment/configured", sensitive: false },
      ],
      callerIdentity: true,
    },
  });
  const routeFor = (
    gateway: McpGateway.McpGateway["Service"],
    threadId: ThreadId,
    session: string,
    server: ResolvedMcpServer,
    enabled = true,
  ) =>
    gateway.route({
      enabled,
      providerInstanceId: claude,
      threadId,
      credentialId: `credential-${session}`,
      endpoint: "http://127.0.0.1:3773/mcp",
      authorizationHeader: `Bearer session-${session}`,
      tools: agentTools([server], ["kept"]),
    });

  it("reserves alias endings independently of page order and never reassigns collisions", () => {
    const original = "gmail.get_profile";
    const alias = antigravityToolName(original);
    const valid = "a".repeat(45);
    const names = [original, alias, valid, valid + "b", "📬.查", "...", "gmail_get_profile"];
    const tools = names.map((name) => ({ name }));
    const expected = names.map((name) => ({
      name: name === valid || name === "gmail_get_profile" ? name : antigravityToolName(name),
    }));
    const table = antigravityAliases();
    assert.deepStrictEqual(table.list({ tools }), { tools: expected });
    assert.deepStrictEqual(antigravityAliases().list({ tools: tools.toReversed() }), {
      tools: expected.toReversed(),
    });
    expected.forEach(({ name }, index) => {
      assert.match("mcp_connected_apps_" + name, /^[a-zA-Z0-9_-]{1,64}$/);
      assert.strictEqual(table.resolve(name), names[index]);
    });
    const collision = antigravityAliases(() => alias);
    collision.list({ tools: [{ name: original }] });
    assert.deepStrictEqual(
      collision.list({ tools: [{ name: "gmail.other" }], nextCursor: "more" }),
      { tools: [], nextCursor: "more" },
    );
    assert.strictEqual(collision.resolve(alias), original);
  });

  it("leaves connected_apps tool errors unchanged even with structured details", () => {
    const error = {
      isError: true,
      content: [{ type: "text", text: "Request failed" }],
      structuredContent: { code: 42 },
    };
    assert.strictEqual(antigravityAliases().call(error), error);
  });

  it.live("routes only Antigravity caller-identity connected_apps through the alias bridge", () =>
    Effect.gen(function* () {
      const { upstream, gateway, services } = yield* setup;
      const server = { ...tasksAt(upstream.base + "/mcp"), name: "connected_apps" };
      const endpoint = "http://127.0.0.1:3773/mcp";
      const base = {
        threadId: threadA,
        providerInstanceId: ProviderInstanceId.make("custom-instance"),
        endpoint,
        authorizationHeader: "Bearer session-a",
      };
      const tools = yield* gateway.route({
        ...base,
        enabled: true,
        credentialId: "credential-a",
        tools: agentTools([server], []),
      });
      const context = (driver: string, selected: typeof tools = tools) =>
        acpMcpContext(
          {
            ...base,
            tools: selected,
            environmentId: EnvironmentId.make("fixture"),
            providerSessionId: "credential-a",
            browserToolsAvailable: false,
          },
          { command: "t3", entrypoint: undefined },
          true,
          undefined,
          undefined,
          undefined,
          ProviderDriverKind.make(driver),
        );
      const ctx = context("antigravity");
      const url = endpoint + "/up/connected_apps";
      const entry = {
        name: server.name,
        command: "t3",
        args: ["acp-mcp-bridge", "--antigravity-connected-apps"],
        env: [
          { name: "ELECTRON_RUN_AS_NODE", value: "1" },
          { name: "T3_ACP_MCP_ENDPOINT", value: url },
          { name: "T3_ACP_MCP_AUTHORIZATION", value: base.authorizationHeader },
        ],
      };
      for (const list of [ctx.servers, ctx.acpServers, ctx.httpServers]) {
        assert.deepStrictEqual(
          list.filter((x) => x.name === server.name),
          [entry],
        );
      }
      const unmarked = agentTools(tools.servers, []);
      for (const other of [context("acpRegistry"), context("antigravity", unmarked)]) {
        assert.include(other.httpServers[1], { url });
        assert.deepInclude(other.servers[1], { args: ["acp-mcp-bridge"] });
      }
      const { handler } = yield* handlerFor(services, { enabled: true, servers: [server] });
      const input = new NodeStream.PassThrough();
      const replies = yield* Queue.unbounded<{
        id: number;
        result?: {
          tools?: Array<{ name: string }>;
          nextCursor?: string;
          structuredContent?: unknown;
          content?: unknown[];
        };
        error?: { code: number };
        method?: string;
      }>();
      const bridge = yield* Effect.forkChild(
        runAcpMcpStdioBridge({
          input,
          output: { write: (chunk) => Queue.offerUnsafe(replies, JSON.parse(chunk)) },
          endpoint: url,
          authorization: base.authorizationHeader,
          aliasConnectedApps: true,
          fetchImplementation: async (actual, init) => handler(new Request(actual, init)),
        }),
      );
      const send = (line: string) =>
        Effect.gen(function* () {
          input.write(line + "\n");
          return yield* Queue.take(replies);
        });
      const first = yield* send(rpc("tools/list", 1));
      const alias = first.result?.tools?.[0]?.name;
      assert.strictEqual(alias, antigravityToolName("gmail.get_profile"));
      assert.match("mcp_connected_apps_" + alias, /^[a-zA-Z0-9_-]{1,64}$/);
      assert.strictEqual(first.result?.nextCursor, "empty");
      const empty = yield* send(rpc("tools/list", 2, { cursor: "empty" }));
      assert.deepStrictEqual(empty.result, { tools: [], nextCursor: "last" });
      const late = antigravityToolName("drive.find");
      for (const name of [late, "gmail.get_profile", "x".repeat(46)]) {
        assert.strictEqual((yield* send(rpc("tools/call", 3, { name }))).error?.code, -32602);
      }
      assert.strictEqual(
        (yield* send("[" + rpc("tools/call", 4, { name: alias }) + "]")).error?.code,
        -32600,
      );
      assert.strictEqual(upstream.hits.length, 2);
      const last = yield* send(rpc("tools/list", 5, { cursor: "last" }));
      assert.strictEqual(last.result?.tools?.[0]?.name, late);
      for (const [name, original] of [
        [alias, "gmail.get_profile"],
        [late, "drive.find"],
      ]) {
        const args = { name: "unchanged", text: "fixture" };
        assert.strictEqual(
          (yield* send(rpc("tools/call", 6, { name, arguments: args }))).method,
          "notifications/progress",
        );
        const reply = yield* Queue.take(replies);
        assert.strictEqual(reply.id, 6);
        const data = { profile: "fixture", count: 1 };
        assert.deepStrictEqual(reply.result, {
          structuredContent: data,
          content: [
            { type: "text", text: "Action completed." },
            { type: "image", mimeType: "image/png", data: "AA==" },
            { type: "text", text: original === "drive.find" ? prettyData : compactData },
          ],
        });
        const hit = upstream.hits.at(-1)!;
        assert.strictEqual(hit.headers["mcp-name"], original);
        assert.strictEqual(hit.body, rpc("tools/call", 6, { name: original, arguments: args }));
        assert.strictEqual(hit.headers["t3-caller-thread"], "environment%3Agateway-test/thread-a");
      }
      yield* send(rpc("initialize", 7));
      assert.strictEqual((yield* send(rpc("tools/call", 8, { name: late }))).error?.code, -32602);
      assert.strictEqual(upstream.hits.length, 6);
      input.end();
      yield* Fiber.join(bridge);
    }).pipe(Effect.scoped),
  );

  it.live("calls the original gateway tool in the retained Claude process after an addition", () =>
    Effect.gen(function* () {
      const { upstream, services, gateway } = yield* setup;
      const tasks = tasksAt(`${upstream.base}/mcp`);
      const extra = { ...tasks, name: "extra" };
      const { handler } = yield* handlerFor(services, { enabled: true, servers: [tasks, extra] });
      const h = yield* makeWakeHarnessWithOptions({ threadId: threadA, freshQueueOnReopen: true });
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      const endpoint = "http://127.0.0.1:3773/mcp";
      const authorizationHeader = "Bearer session-a";
      const set = Effect.fnUntraced(function* (servers: ResolvedMcpServer[]) {
        const tools = yield* gateway.route({
          enabled: true,
          providerInstanceId: claude,
          threadId: threadA,
          credentialId: "credential-a",
          endpoint,
          authorizationHeader,
          tools: agentTools(servers, []),
        });
        yield* sessions.set({
          environmentId: EnvironmentId.make("gateway-test"),
          threadId: h.threadId,
          providerSessionId: "credential-a",
          providerInstanceId: claude,
          endpoint,
          authorizationHeader,
          tools,
          browserToolsAvailable: true,
        });
      });
      const now = yield* DateTime.now;
      const turn = (ordinal: number) =>
        makeClaudeTestTurnInput({
          threadId: h.threadId,
          providerThread: h.providerThread,
          now,
          attemptId: RunAttemptId.make("attempt-" + ordinal),
          text: "Continue",
          attachments: [],
          providerTurnOrdinal: ordinal,
          nativeThreadHasTurns: ordinal > 1,
        });
      yield* set([tasks]);
      yield* h.runtime.startTurn(turn(1));
      const launched = h.getOpenedOptions()?.mcpServers?.tasks;
      if (!launched || launched.type !== "http") return yield* Effect.die("missing HTTP route");
      const path = new URL(launched.url).pathname;
      const headers = launched.headers ?? {};
      const init = yield* call(handler, path, { headers });
      assert.strictEqual(init.status, 200);
      const session = init.headers.get("mcp-session-id");
      assert.isNotNull(session);
      yield* h.offerAndWait(wakeTaskStarted);
      yield* h.offerAndWait(turnOneResult);
      yield* Queue.take(h.terminalReceipts);
      yield* set([tasks, extra]);
      yield* h.runtime.startTurn(turn(2));
      assert.lengthOf(h.processQueues, 1);
      assert.lengthOf(h.offeredMessages, 2);
      assert.isTrue(yield* h.hasPendingBackgroundWork);
      const response = yield* call(handler, path, {
        headers: { ...headers, "mcp-session-id": session },
        body: rpc("tools/call", 2, { name: "echo" }),
      });
      assert.strictEqual(response.status, 200);
      assert.include(yield* Effect.promise(() => response.text()), '"text":"done"');
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          NodeServices.layer,
          NodeCrypto.layer,
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
        ),
      ),
    ),
  );

  it.live("retains sessions and streams only for unchanged routed servers of this credential", () =>
    Effect.gen(function* () {
      const { upstream, services, gateway } = yield* setup;
      const tasks = tasksAt(`${upstream.base}/mcp`);
      const other = { ...tasks, name: "other" };
      const direct: ResolvedMcpServer = {
        name: "docs",
        transport: { type: "http", url: `${upstream.base}/docs`, headers: [] },
      };
      const route = (
        servers: ResolvedMcpServer[],
        providerInstanceId = claude,
        credentialId = "credential-a",
      ) =>
        gateway.route({
          enabled: true,
          providerInstanceId,
          threadId: threadA,
          credentialId,
          endpoint: "http://127.0.0.1:3773/mcp",
          authorizationHeader: "Bearer session-a",
          tools: agentTools(servers, []),
        });
      const { handler } = yield* handlerFor(services, {
        enabled: true,
        servers: [tasks, other, direct],
      });
      const request = (name: string, method = "tools/call", bearer = "session-a") =>
        call(handler, "/mcp/up/" + name, {
          bearer,
          body: rpc(method, 2, { name: "echo" }),
          ...(method === "initialize" ? {} : { headers: { "mcp-session-id": "upstream-session" } }),
        });
      const check = Effect.fnUntraced(function* (name: string, status: number, method?: string) {
        const response = yield* request(name, method);
        assert.strictEqual(response.status, status);
        const body = yield* Effect.promise(() => response.text());
        if (status === 200 && !method) assert.include(body, '"text":"done"');
      });
      const readProgress = Effect.fnUntraced(function* (
        reader: ReadableStreamDefaultReader<Uint8Array>,
        progress: number,
      ) {
        // A single SSE event may span multiple HTTP chunks.
        const decoder = new TextDecoder();
        let event = "";
        while (!event.endsWith("\n\n")) {
          const chunk = yield* Effect.promise(() => reader.read());
          assert.isFalse(chunk.done);
          event += decoder.decode(chunk.value, { stream: true });
        }
        assert.include(event, '"method":"notifications/progress"');
        assert.include(event, `"params":{"progress":${progress}}`);
      });
      const stream = Effect.fnUntraced(function* () {
        const response = yield* call(handler, "/mcp/up/tasks", {
          bearer: "session-a",
          body: rpc("tools/call", 3, { name: "slow" }),
          headers: { "mcp-session-id": "upstream-session" },
        });
        const reader = response.body!.getReader();
        yield* Effect.addFinalizer(() => Effect.promise(() => reader.cancel()));
        yield* readProgress(reader, 1);
        return reader;
      });
      yield* route([tasks]);
      yield* check("tasks", 200, "initialize");
      const kept = yield* stream();
      yield* route([tasks, direct]);
      yield* check("tasks", 200);
      yield* route([tasks, direct, other]);
      yield* check("tasks", 200);
      yield* check("other", 404);
      yield* check("other", 200, "initialize");
      // EOF alone cannot distinguish a clean release from cancellation during rerouting.
      upstream.writeHeld(
        'event: message\ndata: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":2}}\n\n',
      );
      yield* readProgress(kept, 2);
      upstream.releaseHeld();
      assert.isTrue((yield* Effect.promise(() => kept.read())).done);
      const changed = { ...other, transport: { ...other.transport, headers: [] } };
      yield* route([tasks, changed]);
      yield* route([tasks, other]);
      yield* check("other", 404);
      yield* check("tasks", 200);
      yield* route([tasks]);
      yield* check("tasks", 200);
      yield* route([tasks, other]);
      yield* check("other", 200, "initialize");
      const ended = yield* stream();
      yield* route([other]);
      assert.isTrue((yield* Effect.promise(() => ended.read())).done);
      yield* route([tasks, other]);
      yield* check("tasks", 404);
      yield* check("other", 200);
      yield* routeFor(gateway, threadB, "b", other);
      assert.strictEqual((yield* request("other", "tools/call", "session-b")).status, 404);
      yield* route([other], ProviderInstanceId.make("another"));
      yield* route([other]);
      yield* check("other", 404);
      yield* check("other", 200, "initialize");
      yield* route([other], claude, "credential-a-old");
      yield* route([other]);
      yield* check("other", 404);
    }).pipe(Effect.scoped),
  );

  it.live("gives an agent a caller-identity server only through the gateway", () =>
    Effect.gen(function* () {
      const { upstream, gateway } = yield* setup;
      const tasks = tasksAt(`${upstream.base}/mcp`);

      // No sign-in is held for it, and the agent's config has none of its headers.
      const routed = yield* routeFor(gateway, threadA, "a", tasks);
      assert.deepStrictEqual(routed.servers, [
        {
          name: "tasks",
          transport: {
            type: "http",
            url: "http://127.0.0.1:3773/mcp/up/tasks",
            headers: [{ name: "Authorization", value: "Bearer session-a", sensitive: true }],
          },
        },
      ]);

      // Labs off, or an address T3 may not send its headers to: no server at all.
      const off = yield* routeFor(gateway, threadA, "a", tasks, false);
      assert.deepStrictEqual(off.servers, []);
      assert.deepStrictEqual(off.disabledSkills, ["kept"]);
      const plain = yield* routeFor(gateway, threadA, "a", tasksAt("http://tasks.example/mcp"));
      assert.deepStrictEqual(plain.servers, []);
    }).pipe(Effect.scoped),
  );

  it.live("tells the server which thread's credential made each request", () =>
    Effect.gen(function* () {
      const { upstream, services, gateway } = yield* setup;
      const tasks = tasksAt(`${upstream.base}/mcp`);
      yield* routeFor(gateway, threadA, "a", tasks);
      const { handler } = yield* handlerFor(services, { enabled: true, servers: [tasks] });
      const claim = { "T3-Caller-Thread": `environment%3Agateway-test/${threadB}` };

      const listed = yield* call(handler, "/mcp/up/tasks", {
        bearer: "session-a",
        body: rpc("tools/list"),
        headers: claim,
      });
      assert.strictEqual(listed.status, 200);
      assert.strictEqual(upstream.hits[0]?.headers.authorization, "Bearer shared-secret");
      assert.strictEqual(
        upstream.hits[0]?.headers["t3-caller-thread"],
        "environment%3Agateway-test/thread-a",
      );

      // A thread without a route of its own gets nothing, whoever it says it is.
      const stranger = yield* call(handler, "/mcp/up/tasks", {
        bearer: "session-b",
        headers: { "T3-Caller-Thread": "environment%3Agateway-test/thread-a" },
      });
      assert.strictEqual(stranger.status, 404);
      assert.strictEqual(upstream.hits.length, 1);

      yield* routeFor(gateway, threadB, "b", tasks);
      yield* call(handler, "/mcp/up/tasks", { bearer: "session-b" });
      assert.strictEqual(
        upstream.hits[1]?.headers["t3-caller-thread"],
        "environment%3Agateway-test/thread-b",
      );

      // A secret the server refuses is T3's to fix, so the agent isn't asked to sign in.
      upstream.refused.add("shared-secret");
      const refused = yield* call(handler, "/mcp/up/tasks", { bearer: "session-a" });
      assert.strictEqual(refused.status, 502);
      assert.notInclude(yield* Effect.promise(() => refused.text()), "shared-secret");
    }).pipe(Effect.scoped),
  );

  it.live("names the same thread after its credential rotates, and refuses the old one", () =>
    Effect.gen(function* () {
      const { upstream, services, gateway } = yield* setup;
      const tasks = tasksAt(`${upstream.base}/mcp`);
      const { handler } = yield* handlerFor(services, { enabled: true, servers: [tasks] });
      const ask = (bearer: string) =>
        call(handler, "/mcp/up/tasks", { bearer, body: rpc("tools/list") });

      yield* routeFor(gateway, threadA, "a-old", tasks);
      assert.strictEqual((yield* ask("session-a-old")).status, 200);
      yield* routeFor(gateway, threadA, "a", tasks);
      assert.strictEqual((yield* ask("session-a-old")).status, 404);
      assert.strictEqual((yield* ask("session-a")).status, 200);
      assert.deepStrictEqual(
        upstream.hits.map(({ headers }) => headers["t3-caller-thread"]),
        ["environment%3Agateway-test/thread-a", "environment%3Agateway-test/thread-a"],
      );
    }).pipe(Effect.scoped),
  );
}

export function connectedAppsPage(params: unknown) {
  const cursor =
    params && typeof params === "object" && "cursor" in params ? params.cursor : undefined;
  if (cursor === "empty") return { tools: [], nextCursor: "last" };
  const last = cursor === "last";
  return {
    tools: [{ name: last ? "drive.find" : "gmail.get_profile", inputSchema: { type: "object" } }],
    ...(last ? {} : { nextCursor: "empty" }),
  };
}

const compactData = '{"profile":"fixture","count":1}';
const prettyData = '{ "count": 1, "profile": "fixture" }';

export function connectedAppsCall(name?: string) {
  if (name !== "gmail.get_profile" && name !== "drive.find") return undefined;
  return {
    structuredContent: { profile: "fixture", count: 1 },
    content: [
      { type: "text", text: "Action completed." },
      { type: "image", mimeType: "image/png", data: "AA==" },
      ...(name === "drive.find" ? [{ type: "text", text: prettyData }] : []),
    ],
  };
}
