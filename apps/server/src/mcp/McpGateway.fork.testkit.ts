// Called once by McpGateway.test.ts with its harness: servers told which thread is calling.
import { assert, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ResolvedMcpServer } from "@t3tools/contracts/agentTools";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import type * as Scope from "effect/Scope";

import type * as EventSink from "../orchestration-v2/EventSink.ts";
import type * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import type * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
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
        readonly hits: ReadonlyArray<{ readonly headers: Record<string, unknown> }>;
        readonly refused: Set<string>;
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
