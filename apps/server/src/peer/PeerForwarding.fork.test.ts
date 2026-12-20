import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { ThreadId } from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { OrchestratorToolkit } from "../mcp/toolkits/orchestrator/tools.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerForwarding from "./PeerForwarding.ts";
import * as PeerLinks from "./PeerLinks.ts";
import * as PeerMcpClient from "./PeerMcpClient.ts";
import { descriptorOf } from "./PeerLinks.testkit.ts";

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");
const boxThread = ThreadId.make("thread:box-auto");

it.effect("names a retry key when a link loses the answer to a send that may have run", () =>
  Effect.gen(function* () {
    const forwardedIds: Array<unknown> = [];
    const forwarding = yield* PeerForwarding.PeerForwarding.pipe(
      Effect.provide(
        PeerForwarding.layer.pipe(
          Layer.provide(
            Layer.mock(PeerMcpClient.PeerMcpClient)({
              call: (input) => {
                if (input.arguments.message === "Once.")
                  expect(input.arguments).toMatchObject({ priority: "fyi", expireAfterMinutes: 3 });
                forwardedIds.push(input.arguments.clientRequestId);
                return Effect.fail(PeerMcpClient.transportFailure.replyLost);
              },
            }),
          ),
          Layer.provide(
            Layer.mock(PeerLinks.PeerLinks)({
              disabled: undefined,
              get: () => Effect.succeedNone,
            }),
          ),
          Layer.provide(Layer.mock(ThreadManagement.ThreadManagementService)({})),
          Layer.provide(NodeCrypto.layer),
        ),
      ),
    );
    const scope: McpInvocationContext.McpInvocationScope = {
      environmentId: laptop.environmentId,
      capabilities: new Set(["orchestration"]),
      issuedAt: 0,
      requestNamespace: "client:laptop",
      thread: undefined,
      client: undefined,
    };
    const send = (clientRequestId?: string) =>
      forwarding
        .call(scope, OrchestratorToolkit.tools.t3_thread_send, box.environmentId, {
          environmentId: box.environmentId,
          threadId: boxThread,
          message: "Once.",
          priority: "fyi",
          expireAfterMinutes: 3,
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
