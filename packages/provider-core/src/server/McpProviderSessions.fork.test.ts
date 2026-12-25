import { assert, describe, it } from "@effect/vitest";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as McpProviderSessions from "./McpProviderSessions.ts";
const threadId = ThreadId.make("thread-provider-html");
const session = (instance: string, providerSessionId = instance) => ({
  environmentId: EnvironmentId.make("environment-provider-html"),
  threadId,
  providerInstanceId: ProviderInstanceId.make(instance),
  providerSessionId,
  endpoint: "http://127.0.0.1:9999/mcp",
  authorizationHeader: "Bearer fixture",
  browserToolsAvailable: true,
});
const page = { html: "<p>Report</p>", title: "Report", height: 240 };
const reference = { attachmentId: "report-html", title: page.title, height: page.height };

describe("McpProviderSessions tool results", () => {
  const threadId = ThreadId.make("thread-tool-results");

  it.effect("drops the oldest screenshot and its same-input siblings once a thread is full", () =>
    Effect.gen(function* () {
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      const shot = (fill: string) => ({
        content: [{ type: "image", mimeType: "image/png", data: fill.repeat(12 * 1024 * 1024) }],
      });
      const phone = { deviceId: "phone" };
      const tablet = { deviceId: "tablet" };
      const take = (thread: ThreadId, input: unknown, providerSessionId?: string) =>
        sessions.takeToolResult(thread, "device_screenshot", input, undefined, providerSessionId);

      const first = { providerSessionId: "session-1" };
      const second = { providerSessionId: "session-2" };
      yield* sessions.recordToolResult(threadId, "device_screenshot", phone, shot("A"), first);
      yield* sessions.recordToolResult(threadId, "device_screenshot", tablet, shot("B"), first);
      // The byte limit is shared across credentials, but identical inputs match within one.
      yield* sessions.recordToolResult(threadId, "device_screenshot", phone, shot("C"), second);
      assert.isUndefined(yield* take(threadId, phone, first.providerSessionId));
      assert.deepEqual(yield* take(threadId, tablet, first.providerSessionId), shot("B"));
      assert.deepEqual(yield* take(threadId, phone, second.providerSessionId), shot("C"));

      // Keeping the second phone shot alone would hand it to the first phone call.
      const siblings = ThreadId.make("thread-tool-results-siblings");
      yield* sessions.recordToolResult(siblings, "device_screenshot", phone, shot("A"));
      yield* sessions.recordToolResult(siblings, "device_screenshot", tablet, shot("B"));
      yield* sessions.recordToolResult(siblings, "device_screenshot", phone, shot("C"));
      assert.isUndefined(yield* take(siblings, phone));
      assert.deepEqual(yield* take(siblings, tablet), shot("B"));
    }).pipe(Effect.provide(McpProviderSessions.layer)),
  );
});
describe("provider HTML references", () => {
  it.effect.each(["attach", "replace", "clear", "finish turn"] as const)(
    "preserves another provider's pending results when a provider is changed: %s",
    (change) =>
      Effect.gen(function* () {
        const sessions = yield* McpProviderSessions.McpProviderSessions;
        yield* sessions.set(session("previous"));
        yield* sessions.set(session("active"));
        yield* sessions.recordHtmlRender(threadId, page, reference);
        const input = { task: "Audit" };
        const previousResult = { taskId: "previous-task" };
        const activeResult = { taskId: "active-task" };
        const previousEpoch = yield* sessions.toolResultEpoch(threadId, "previous");
        const activeEpoch = yield* sessions.toolResultEpoch(threadId, "active");
        yield* sessions.recordToolResult(threadId, "delegate_task", input, previousResult, {
          providerSessionId: "previous",
          epoch: previousEpoch,
        });
        if (change === "attach") yield* sessions.set(session("third"));
        if (change === "replace") yield* sessions.set(session("previous", "replacement"));
        if (change === "clear") yield* sessions.clear(threadId, "previous");
        if (change === "finish turn") yield* sessions.clearToolResults(threadId, "previous");
        yield* sessions.recordToolResult(threadId, "delegate_task", input, activeResult, {
          providerSessionId: "active",
          epoch: activeEpoch,
        });
        assert.deepEqual(
          yield* sessions.takeToolResult(threadId, "delegate_task", input, undefined, "active"),
          activeResult,
        );
        assert.deepEqual(
          yield* sessions.takeToolResult(threadId, "delegate_task", input, undefined, "previous"),
          change === "attach" ? previousResult : undefined,
        );
        assert.deepEqual(yield* sessions.takeHtmlRender(threadId, page), reference);
        assert.equal(
          (yield* sessions.read(threadId, ProviderInstanceId.make("active")))?.providerSessionId,
          "active",
        );
      }).pipe(Effect.provide(McpProviderSessions.layer)),
  );

  it.effect.each(["last session", "thread", "replace sole session"] as const)(
    "removes stale pending results when clearing %s",
    (cleanup) =>
      Effect.gen(function* () {
        const sessions = yield* McpProviderSessions.McpProviderSessions;
        yield* sessions.set(session("active"));
        yield* sessions.recordHtmlRender(threadId, page, reference);
        if (cleanup === "last session") yield* sessions.clear(threadId, "active");
        if (cleanup === "thread") yield* sessions.clear(threadId);
        if (cleanup === "replace sole session")
          yield* sessions.set(session("active", "replacement"));
        assert.isUndefined(yield* sessions.takeHtmlRender(threadId, page));
      }).pipe(Effect.provide(McpProviderSessions.layer)),
  );
});
describe("McpProviderSessions approval requests", () => {
  const threadId = ThreadId.make("thread-approval-requests");
  const approvalSessionId = "provider-session-1";
  const pushHooks = { branch: "tools", files: [".husky/pre-push"], commands: [] };
  const makeSession = (providerSessionId: string) => ({
    environmentId: EnvironmentId.make("env-approval-requests"),
    threadId,
    providerSessionId,
    providerInstanceId: ProviderInstanceId.make("codex"),
    endpoint: "http://127.0.0.1/mcp",
    authorizationHeader: "Bearer token",
    browserToolsAvailable: false,
  });

  it.effect("an answer forgets only the request it answers", () =>
    Effect.gen(function* () {
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      // Two calls asking the same thing are answered one at a time, each once.
      const first = yield* sessions.recordApprovalRequest(threadId, {
        providerSessionId: approvalSessionId,
        message: "Push tools?",
        pushHooks,
      });
      const second = yield* sessions.recordApprovalRequest(threadId, {
        providerSessionId: approvalSessionId,
        message: "Push tools?",
        pushHooks,
      });
      yield* sessions.forgetApprovalRequest(threadId, first, approvalSessionId);
      yield* sessions.forgetApprovalRequest(threadId, first, approvalSessionId);
      assert.deepInclude(
        yield* sessions.findApprovalRequest(threadId, "Push tools?", approvalSessionId),
        {
          message: "Push tools?",
          pushHooks,
        },
      );
      yield* sessions.forgetApprovalRequest(threadId, second, approvalSessionId);
      assert.isUndefined(
        yield* sessions.findApprovalRequest(threadId, "Push tools?", approvalSessionId),
      );
    }).pipe(Effect.provide(McpProviderSessions.layer)),
  );

  it.effect("a request that ends after its session was replaced leaves the new session's", () =>
    Effect.gen(function* () {
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      yield* sessions.set(makeSession("provider-session-1"));
      const earlier = yield* sessions.recordApprovalRequest(threadId, {
        providerSessionId: approvalSessionId,
        message: "Push tools?",
        pushHooks,
      });
      yield* sessions.set(makeSession("provider-session-2"));
      yield* sessions.recordApprovalRequest(threadId, {
        message: "Push tools?",
        pushHooks,
        providerSessionId: "provider-session-2",
      });

      yield* sessions.forgetApprovalRequest(threadId, earlier, approvalSessionId);
      assert.deepInclude(
        yield* sessions.findApprovalRequest(threadId, "Push tools?", "provider-session-2"),
        {
          message: "Push tools?",
          pushHooks,
        },
      );
    }).pipe(Effect.provide(McpProviderSessions.layer)),
  );

  it.effect("keeps approval answers and cleanup scoped to the calling provider session", () =>
    Effect.gen(function* () {
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      const message = "Push tools?";
      yield* sessions.set(makeSession("codex-session"));
      const codexRequest = yield* sessions.recordApprovalRequest(threadId, {
        message,
        providerSessionId: "codex-session",
      });
      yield* sessions.set({
        ...makeSession("claude-session"),
        providerInstanceId: ProviderInstanceId.make("claudeAgent"),
      });
      const claudeRequest = yield* sessions.recordApprovalRequest(threadId, {
        message,
        providerSessionId: "claude-session",
      });
      yield* sessions.answerApprovalRequests(threadId, message, true, "codex-session");
      assert.isUndefined(
        yield* sessions.takeApprovalRequest(threadId, codexRequest, "claude-session"),
      );
      assert.deepInclude(yield* sessions.findApprovalRequest(threadId, message, "codex-session"), {
        id: codexRequest,
        approved: true,
      });
      yield* sessions.clear(threadId, "codex-session");
      assert.isUndefined(yield* sessions.findApprovalRequest(threadId, message, "codex-session"));
      const pending = yield* sessions.takeApprovalRequest(
        threadId,
        claudeRequest,
        "claude-session",
      );
      assert.equal(pending?.id, claudeRequest);
      assert.isUndefined(pending?.approved);
    }).pipe(Effect.provide(McpProviderSessions.layer)),
  );

  it.effect("drops what was asked when the thread's session ends", () =>
    Effect.gen(function* () {
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      yield* sessions.recordApprovalRequest(threadId, {
        message: "Push tools?",
        pushHooks,
        providerSessionId: approvalSessionId,
      });
      yield* sessions.clear(threadId);
      assert.isUndefined(
        yield* sessions.findApprovalRequest(threadId, "Push tools?", approvalSessionId),
      );
    }).pipe(Effect.provide(McpProviderSessions.layer)),
  );
});
