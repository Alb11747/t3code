import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import { OrchestratorToolkit } from "../mcp/toolkits/orchestrator/tools.ts";
import { ThreadToolkit } from "../mcp/toolkits/thread/tools.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerForwarding from "./PeerForwarding.ts";
import * as PeerLinks from "./PeerLinks.ts";
import * as PeerMcpClient from "./PeerMcpClient.ts";
import { descriptorOf } from "./PeerLinks.testkit.ts";

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");
const boxThread = ThreadId.make("thread:box-auto");

const layerForwarding = (peers: Pick<PeerMcpClient.PeerMcpClient["Service"], "call">) =>
  PeerForwarding.layer.pipe(
    Layer.provide(Layer.mock(PeerMcpClient.PeerMcpClient)(peers)),
    Layer.provide(
      Layer.mock(PeerLinks.PeerLinks)({ disabled: undefined, get: () => Effect.succeedNone }),
    ),
    Layer.provide(
      Layer.mock(ThreadManagement.ThreadManagementService)({
        getThreadShell: (id) => Effect.succeed(liveThreadShell(id)),
      }),
    ),
    Layer.provide(NodeCrypto.layer),
  );

const scope: McpInvocationContext.McpInvocationScope = {
  environmentId: laptop.environmentId,
  capabilities: new Set(["orchestration"]),
  issuedAt: 0,
  requestNamespace: "client:laptop",
  thread: undefined,
  client: undefined,
};

it.effect.each([
  { feature: "compactionLimits", keeps: true },
  { feature: "compactionLimits", keeps: undefined },
  { feature: "codexFunding", keeps: true },
  { feature: "codexFunding", keeps: undefined },
] as const)("asks a linked environment whether it keeps $feature ($keeps)", ({ feature, keeps }) =>
  Effect.gen(function* () {
    const called: Array<string> = [];
    const forwarding = yield* PeerForwarding.PeerForwarding.pipe(
      Effect.provide(
        layerForwarding({
          call: ({ tool }) => {
            called.push(tool);
            return Effect.succeed({ features: { [feature]: keeps } } as never);
          },
        }),
      ),
    );
    const answer = yield* (
      feature === "codexFunding"
        ? forwarding.requireCodexFunding(scope, box.environmentId)
        : forwarding.requireCompactionLimits(scope, box.environmentId)
    ).pipe(Effect.match({ onFailure: ({ message }) => message, onSuccess: () => "kept" }));
    if (keeps) expect(answer).toBe("kept");
    else expect(answer).toContain(`would ignore ${feature}`);
    expect(called).toEqual(["orchestrator_capabilities"]);
  }),
);

it.effect("sends the Priority mark under the name an older linked environment knows", () =>
  Effect.gen(function* () {
    const sent: Array<unknown> = [];
    const forwarding = yield* PeerForwarding.PeerForwarding.pipe(
      Effect.provide(
        layerForwarding({
          call: (input) => {
            sent.push(input.arguments);
            return Effect.succeed({ sequence: 1 } as never);
          },
        }),
      ),
    );
    yield* forwarding.call(scope, ThreadToolkit.tools.t3_thread_configure, box.environmentId, {
      environmentId: box.environmentId,
      threadId: boxThread,
      priority: true,
    });
    expect(sent).toEqual([{ threadId: boxThread, coordinator: true }]);
  }),
);

it.effect("names a retry key when a link loses the answer to a send that may have run", () =>
  Effect.gen(function* () {
    const forwardedIds: Array<unknown> = [];
    const forwarding = yield* PeerForwarding.PeerForwarding.pipe(
      Effect.provide(
        layerForwarding({
          call: (input) => {
            if (input.arguments.message === "Once.")
              expect(input.arguments).toMatchObject({ priority: "fyi", deliverWithinMinutes: 3 });
            forwardedIds.push(input.arguments.clientRequestId);
            return Effect.fail(PeerMcpClient.PeerTransportFailure.from({ kind: "replyLost" }));
          },
        }),
      ),
    );
    const send = (clientRequestId?: string, sender = scope) =>
      forwarding
        .call(sender, OrchestratorToolkit.tools.t3_thread_send, box.environmentId, {
          environmentId: box.environmentId,
          threadId: boxThread,
          message: "Once.",
          priority: "fyi",
          deliverWithinMinutes: 3,
          ...(clientRequestId === undefined ? {} : { clientRequestId }),
        })
        .pipe(Effect.flip);
    const lost = yield* send();
    const retryKey = /clientRequestId "([^"]+)"/.exec(lost.message)?.[1];
    expect(lost.code).toBe("orchestration_error");
    expect(retryKey).toBeDefined();
    yield* send(retryKey);
    // The retry carries the same key there, so the linked environment runs the send once.
    expect(forwardedIds[1]).toBe(forwardedIds[0]);
    expect(typeof forwardedIds[0]).toBe("string");
    const session = (threadId: ThreadId, providerSessionId: string) => ({
      ...scope,
      requestNamespace: providerSessionId,
      thread: { threadId, providerSessionId, providerInstanceId: ProviderInstanceId.make("codex") },
    });
    const source = ThreadId.make("thread:source");
    yield* send(retryKey, session(source, "before"));
    yield* send(retryKey, session(source, "after"));
    yield* send(retryKey, session(ThreadId.make("thread:other"), "other"));
    expect(forwardedIds).toHaveLength(5);
    expect(forwardedIds[3]).toBe(forwardedIds[2]);
    expect(forwardedIds[4]).not.toBe(forwardedIds[2]);
    // A tool the linked environment does not replay by key promises nothing.
    const interrupted = yield* forwarding
      .interruptThread(scope, box.environmentId, {
        environmentId: box.environmentId,
        threadId: boxThread,
      })
      .pipe(Effect.flip);
    expect(interrupted.message).toContain("The call may still have run there.");
    expect(interrupted.message).not.toContain("clientRequestId");
  }),
);
