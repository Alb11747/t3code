import { assert, it } from "@effect/vitest";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import * as Effect from "effect/Effect";

import {
  COPILOT_TEST_LAYER,
  FakeCopilotRuntime,
  makeFakeCopilotAdapter,
} from "./fakeCopilotSdk.ts";

const MESSAGE = "Push tools?";
const MCP_SESSION = "mcp-credential";

it.layer(COPILOT_TEST_LAYER)((it) => {
  // The fork keeps an approval request under the MCP credential's ID, not the provider session's.
  it.effect("records the user's approval of a T3 tool, also in full access", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const copilot = new FakeCopilotRuntime();
        let action: string | undefined;
        copilot.onSend = (session, message) => {
          session.readPrompt(message);
          const answer = session.options.interaction?.onElicitationRequest?.({
            sessionId: session.sessionId,
            requestId: "elicitation-1",
            mode: "form",
            message: MESSAGE,
            requestedSchema: { type: "object", properties: {} },
          } as never);
          void Promise.resolve(answer).then((result) => {
            action = result?.action;
            session.idle();
          });
        };
        const harness = yield* AdapterHarness.open(yield* makeFakeCopilotAdapter(copilot), {
          cwd: "/work/project",
          model: "auto",
          runtimeMode: "full-access",
        });
        const thread = yield* harness.ensureThread();
        const threadId = thread.currentProviderThread().appThreadId!;
        const sessions = yield* McpProviderSessions.McpProviderSessions;
        yield* sessions.set({
          environmentId: EnvironmentId.make("env-copilot"),
          threadId,
          providerSessionId: MCP_SESSION,
          providerInstanceId: ProviderInstanceId.make("copilot-test"),
          endpoint: "http://127.0.0.1/mcp",
          authorizationHeader: "Bearer token",
          browserToolsAvailable: false,
        });
        yield* sessions.recordApprovalRequest(threadId, {
          providerSessionId: MCP_SESSION,
          message: MESSAGE,
        });

        const turn = yield* thread.startTurn("Push it");
        const pending = yield* turn.awaitRequest();
        yield* turn.respond({ requestId: pending.id, decision: "accept" });
        yield* turn.awaitTerminal();

        assert.equal(action, "accept");
        const kept = yield* sessions.findApprovalRequest(threadId, MESSAGE, MCP_SESSION);
        assert.isTrue(kept?.approved);
      }),
    ),
  );
});
