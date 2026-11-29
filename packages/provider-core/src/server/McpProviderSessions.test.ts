import { assert, describe, it } from "@effect/vitest";
import { EnvironmentId, ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as McpProviderSessions from "./McpProviderSessions.ts";

describe("McpProviderSessions tool results", () => {
  const threadId = ThreadId.make("thread-tool-results");

  it.effect(
    "requires exact (tool, input, output) match when reported and refuses ambiguous differing outputs",
    () =>
      Effect.gen(function* () {
        const sessions = yield* McpProviderSessions.McpProviderSessions;
        yield* sessions.recordToolResult(
          threadId,
          "send_to_user",
          { message: "A" },
          { isError: true },
        );
        yield* sessions.recordToolResult(
          threadId,
          "send_to_user",
          { message: "B" },
          { sentMessage: "B" },
        );

        // A reported error for input B must not drain A's error or B's success.
        assert.strictEqual(
          yield* sessions.takeToolResult(
            threadId,
            "send_to_user",
            { message: "B" },
            { isError: true },
          ),
          undefined,
        );
        assert.deepEqual(
          yield* sessions.takeToolResult(
            threadId,
            "send_to_user",
            { message: "A" },
            { isError: true },
          ),
          { isError: true },
        );
        assert.deepEqual(
          yield* sessions.takeToolResult(threadId, "send_to_user", { message: "B" }),
          { sentMessage: "B" },
        );

        // Identical inputs with identical outputs are interchangeable.
        yield* sessions.recordToolResult(
          threadId,
          "send_to_user",
          { message: "Same" },
          { sentMessage: "Same" },
        );
        yield* sessions.recordToolResult(
          threadId,
          "send_to_user",
          { message: "Same" },
          { sentMessage: "Same" },
        );
        assert.deepEqual(
          yield* sessions.takeToolResult(threadId, "send_to_user", { message: "Same" }),
          { sentMessage: "Same" },
        );
        assert.deepEqual(
          yield* sessions.takeToolResult(threadId, "send_to_user", { message: "Same" }),
          { sentMessage: "Same" },
        );

        // Identical inputs with differing outputs stay unclaimed on input-only lookup.
        yield* sessions.recordToolResult(
          threadId,
          "delegate_task",
          { task: "Audit" },
          { taskId: "task-1" },
        );
        yield* sessions.recordToolResult(
          threadId,
          "delegate_task",
          { task: "Audit" },
          { taskId: "task-2" },
        );
        assert.strictEqual(
          yield* sessions.takeToolResult(threadId, "delegate_task", { task: "Audit" }),
          undefined,
        );
        assert.deepEqual(
          yield* sessions.takeToolResult(
            threadId,
            "delegate_task",
            { task: "Audit" },
            { taskId: "task-2" },
          ),
          { taskId: "task-2" },
        );
        assert.deepEqual(
          yield* sessions.takeToolResult(threadId, "delegate_task", { task: "Audit" }),
          { taskId: "task-1" },
        );
      }).pipe(Effect.provide(McpProviderSessions.layer)),
  );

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

  it.effect("drops stale-session writes and clears unconsumed results on clearToolResults", () =>
    Effect.gen(function* () {
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      yield* sessions.set({
        environmentId: EnvironmentId.make("env-tool-results"),
        threadId,
        providerSessionId: "session-2",
        providerInstanceId: ProviderInstanceId.make("codex"),
        endpoint: "http://127.0.0.1/mcp",
        authorizationHeader: "Bearer token",
        browserToolsAvailable: false,
      });
      // A handler finishing for replaced session-1 must not populate session-2.
      yield* sessions.recordToolResult(
        threadId,
        "send_to_user",
        { message: "Old" },
        { sentMessage: "Old" },
        { providerSessionId: "session-1" },
      );
      assert.strictEqual(
        yield* sessions.takeToolResult(
          threadId,
          "send_to_user",
          { message: "Old" },
          undefined,
          "session-2",
        ),
        undefined,
      );

      yield* sessions.recordToolResult(
        threadId,
        "send_to_user",
        { message: "Current" },
        { sentMessage: "Current" },
        { providerSessionId: "session-2" },
      );
      const turn1Epoch = yield* sessions.toolResultEpoch(threadId, "session-2");
      yield* sessions.clearToolResults(threadId, "session-2");
      yield* sessions.toolResultEpoch(threadId, "session-2");
      assert.strictEqual(
        yield* sessions.takeToolResult(
          threadId,
          "send_to_user",
          { message: "Current" },
          undefined,
          "session-2",
        ),
        undefined,
      );

      // A handler started in turn 1 that finishes after turn cleanup must not populate turn 2,
      // even when the same provider session is reused.
      yield* sessions.recordToolResult(
        threadId,
        "send_to_user",
        { message: "Late from turn 1" },
        { sentMessage: "Late from turn 1" },
        { providerSessionId: "session-2", epoch: turn1Epoch },
      );
      assert.strictEqual(
        yield* sessions.takeToolResult(
          threadId,
          "send_to_user",
          { message: "Late from turn 1" },
          undefined,
          "session-2",
        ),
        undefined,
      );
    }).pipe(Effect.provide(McpProviderSessions.layer)),
  );
});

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

  it.effect("keeps what a thread was asked until it is answered, per thread and message", () =>
    Effect.gen(function* () {
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      const asked = yield* sessions.recordApprovalRequest(threadId, {
        providerSessionId: approvalSessionId,
        message: "Push tools?",
        pushHooks,
      });

      assert.deepInclude(
        yield* sessions.findApprovalRequest(threadId, "Push tools?", approvalSessionId),
        {
          message: "Push tools?",
          pushHooks,
        },
      );
      // Showing the request does not end it.
      assert.isDefined(
        yield* sessions.findApprovalRequest(threadId, "Push tools?", approvalSessionId),
      );
      assert.isUndefined(
        yield* sessions.findApprovalRequest(threadId, "Push tools!", approvalSessionId),
      );
      assert.isUndefined(
        yield* sessions.findApprovalRequest(
          ThreadId.make("another-thread"),
          "Push tools?",
          approvalSessionId,
        ),
      );

      yield* sessions.forgetApprovalRequest(threadId, asked, approvalSessionId);
      assert.isUndefined(
        yield* sessions.findApprovalRequest(threadId, "Push tools?", approvalSessionId),
      );
    }).pipe(Effect.provide(McpProviderSessions.layer)),
  );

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

  it.effect("keeps the person's answer with the requests that ask that message, once", () =>
    Effect.gen(function* () {
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      const tools = yield* sessions.recordApprovalRequest(threadId, {
        providerSessionId: approvalSessionId,
        message: "Push tools?",
        pushHooks,
        state: "digest-1 1",
      });
      const docs = yield* sessions.recordApprovalRequest(threadId, {
        message: "Push docs?",
        providerSessionId: approvalSessionId,
      });
      const elsewhere = yield* sessions.recordApprovalRequest(ThreadId.make("another-thread"), {
        providerSessionId: approvalSessionId,
        message: "Push tools?",
      });

      yield* sessions.answerApprovalRequests(threadId, "Push tools?", true, approvalSessionId);
      // The first answer stands.
      yield* sessions.answerApprovalRequests(threadId, "Push tools?", false, approvalSessionId);
      // Asked after the answer: not answered by it.
      const later = yield* sessions.recordApprovalRequest(threadId, {
        message: "Push tools?",
        providerSessionId: approvalSessionId,
      });

      assert.deepInclude(yield* sessions.takeApprovalRequest(threadId, tools, approvalSessionId), {
        approved: true,
        state: "digest-1 1",
      });
      assert.isUndefined(yield* sessions.takeApprovalRequest(threadId, tools, approvalSessionId));
      assert.notProperty(
        yield* sessions.takeApprovalRequest(threadId, docs, approvalSessionId),
        "approved",
      );
      assert.notProperty(
        yield* sessions.takeApprovalRequest(threadId, later, approvalSessionId),
        "approved",
      );
      assert.notProperty(
        yield* sessions.takeApprovalRequest(
          ThreadId.make("another-thread"),
          elsewhere,
          approvalSessionId,
        ),
        "approved",
      );
      // A request is taken from its own thread only.
      assert.isUndefined(
        yield* sessions.takeApprovalRequest(threadId, elsewhere, approvalSessionId),
      );
    }).pipe(Effect.provide(McpProviderSessions.layer)),
  );

  it.effect("an answer does not outlive the thread's session", () =>
    Effect.gen(function* () {
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      yield* sessions.set(makeSession("provider-session-1"));
      const asked = yield* sessions.recordApprovalRequest(threadId, {
        message: "Push tools?",
        providerSessionId: "provider-session-1",
      });
      yield* sessions.answerApprovalRequests(threadId, "Push tools?", true, "provider-session-1");
      yield* sessions.set(makeSession("provider-session-2"));
      assert.isUndefined(
        yield* sessions.takeApprovalRequest(threadId, asked, "provider-session-1"),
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

  it.effect("knows which provider instances show T3 Code's own requests", () =>
    Effect.gen(function* () {
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      const codex = ProviderInstanceId.make("codex");
      assert.isFalse(yield* sessions.areApprovalRequestsShown(codex));
      yield* sessions.showsApprovalRequests(codex);
      assert.isTrue(yield* sessions.areApprovalRequestsShown(codex));
      assert.isFalse(yield* sessions.areApprovalRequestsShown(ProviderInstanceId.make("other")));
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
