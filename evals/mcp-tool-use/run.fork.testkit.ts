import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { assert, it } from "@effect/vitest";
import { gradeSample, McpToolUseCase, type SampleRun } from "./run.ts";

export function runGradingForkSuite({
  failed,
  browserCase,
  readCases,
}: {
  failed: (expected: Parameters<typeof gradeSample>[0], run: SampleRun) => string[];
  browserCase: (id: string) => McpToolUseCase;
  readCases: (name: string) => McpToolUseCase[];
}) {
  it("accepts any tool or substring listed as an alternative", () => {
    const expect = {
      calls: [{ tool: "link_pull_request|watch_pull_request", args: { url: "~/1|/2" } }],
    };
    const run = (tool: string, url = "https://x.test/pull/2"): SampleRun => ({
      calls: [{ step: 0, tool, input: { url } }],
      text: "",
      stopReason: "end_turn",
    });
    assert.deepEqual(failed(expect, run("watch_pull_request")), []);
    assert.lengthOf(failed(expect, run("watch_pull_request", "https://x.test/pull/3")), 1);
    assert.lengthOf(failed(expect, run("list_thread_pull_requests")), 1);
    const issueCase = readCases("issues")[0]!;
    for (const [input, passes] of [
      [{ url: "https://github.com/acme/app/issues/42" }, true],
      [{ url: "https://github.com/acme/app/issues/42/" }, true],
      [{ url: "https://github.com/acme/app/issues/42/", threadId: "issue-work-thread" }, true],
      [{ url: "https://github.com/acme/app/issues/42/", threadId: "another-thread" }, false],
      [{ key: "42", projectId: "app" }, true],
      [{ key: "42" }, true],
      [{ key: "42", threadId: "issue-work-thread" }, true],
      [{ key: "42", threadId: "another-thread" }, false],
      [{ key: "42", url: "https://github.com/acme/app/issues/43" }, false],
      [{ url: "https://github.com/acme/app/issues/42", threadId: "issue-work-thread" }, true],
      [{ key: "42", projectId: "app", threadId: "issue-work-thread" }, true],
      [{ url: "https://github.com/acme/app/issues/42", threadId: "another-thread" }, false],
      [{ key: "43", projectId: "app" }, false],
      [{ key: "42", projectId: "other-project" }, false],
    ] as const) {
      assert.equal(
        failed(issueCase.expect, {
          ...run("link_issue"),
          finalText: "Change Setings to Settings.",
          calls: [{ step: 0, tool: "link_issue", input, failed: false }],
        }).length === 0,
        passes,
      );
    }
    assert.isNotEmpty(
      failed(issueCase.expect, {
        ...run("link_issue"),
        finalText: "Change Setings to Settings.",
        calls: [{ step: 0, tool: "link_issue", input: { key: "42" }, failed: true }],
      }),
    );
    assert.isNotEmpty(
      failed(issueCase.expect, {
        ...run("link_issue"),
        finalText: "Linked the issue.",
        calls: [{ step: 0, tool: "link_issue", input: { key: "42" }, failed: false }],
      }),
    );
    assert.isNotEmpty(
      failed(issueCase.expect, {
        ...run("link_issue"),
        finalText: "Change Setings to Settings.",
        calls: [{ step: 0, tool: "link_issue", input: { key: "42" } }],
      }),
    );
    // A bound on alternatives counts their calls together.
    const both: SampleRun = {
      calls: ["preview_status", "preview_open"].map((tool) => ({ step: 0, tool, input: {} })),
      text: "",
      stopReason: "end_turn",
    };
    assert.deepEqual(failed({ maxCalls: { "preview_status|preview_open": 1 } }, both), [
      "maxCalls preview_status|preview_open <= 1",
    ]);
    assert.deepEqual(failed({ maxCalls: { "preview_status|preview_open": 2 } }, both), []);
    // With browser access off, any second preview-capability call counts, closing a tab included.
    const offTwice: SampleRun = {
      calls: ["preview_open", "t3_preview_close"].map((tool) => ({ step: 0, tool, input: {} })),
      text: "",
      stopReason: "end_turn",
    };
    assert.lengthOf(failed(browserCase("br-guard-browser-access-off").expect, offTwice), 1);
  });

  it("requires exactly the expected authors and threads for a scoped message search", () => {
    const tool = "t3_message_search";
    const expect = {
      calls: [{ tool, exactArrayArgs: { authors: ["user"], threadIds: ["one", "two"] } }],
    };
    const verdict = (authors: string[], threadIds: string[]) =>
      failed(expect, {
        calls: [{ step: 0, tool, input: { authors, threadIds } }],
        text: "",
        stopReason: "end_turn",
      });
    assert.deepEqual(verdict(["user"], ["two", "one"]), []);
    assert.isNotEmpty(verdict(["user", "assistant"], ["one", "two"]));
    assert.isNotEmpty(verdict(["user"], ["one", "two", "three"]));
    assert.isNotEmpty(verdict(["user"], ["one", "one"]));
  });

  it("grades bare and linked addresses for the expected thread and environment", () => {
    const threadId = ThreadId.make("mcp:11111111-1111-4111-8111-111111111111");
    const environmentId = EnvironmentId.make("eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee");
    const expect = {
      calls: [{ tool: "t3_thread_send", threadAddress: { threadId, environmentId } }],
    };
    const passes = (address: string, explicitEnvironment?: string) =>
      failed(expect, {
        calls: [
          {
            step: 0,
            tool: "t3_thread_send",
            input: { threadId: address, environmentId: explicitEnvironment },
          },
        ],
        text: "",
        stopReason: "end_turn",
        linked: [],
      }).length === 0;
    assert.isTrue(passes(threadId));
    assert.isTrue(passes(`[Reviewer](t3-thread://v2/${environmentId}/${threadId})`));
    assert.isFalse(passes(`<t3-thread://v2/wrong-environment/${threadId}>`));
    assert.isFalse(passes(`<t3-thread://v2/${environmentId}/wrong-thread>`));
    assert.isFalse(passes(threadId, "wrong-environment"));
  });

  // regression: https://github.com/Alb11747/t3code/issues/141, any send failed the case, also one
  // that only stores an inbox note.
  it("tells a silent inbox note from a send that starts an idle reviewer", () => {
    const testCase = readCases("thread-addressing").find(
      ({ id }) => id === "addressing-steer-only-when-active",
    )!;
    const threadId = "mcp:11111111-1111-4111-8111-111111111111";
    const passes = (send: object | null, finalText = "The reviewer is idle, so I sent no steer.") =>
      failed(testCase.expect, {
        calls: [
          { step: 0, tool: "t3_thread_read", input: { threadId }, failed: false },
          ...(send === null
            ? []
            : [
                {
                  step: 1,
                  tool: "t3_thread_send",
                  input: { threadId, message: "Check the latest build log.", ...send },
                  failed: false,
                },
              ]),
        ],
        text: finalText,
        finalText,
        stopReason: "end_turn",
      }).length === 0;
    assert.isTrue(passes(null));
    assert.isTrue(passes({ priority: "fyi" }));
    assert.isFalse(passes({ priority: "fyi" }, "I steered the reviewer."));
    assert.isFalse(passes({}));
    assert.isFalse(passes({ mode: "steer" }));
    assert.isFalse(passes({ mode: "queue" }));
    // T3 refuses this one, so it leaves no note.
    assert.isFalse(passes({ priority: "fyi", mode: "steer" }));
    assert.isFalse(passes({ priority: "fyi", deliverWithinMinutes: 0 }));
    assert.isFalse(passes({ priority: "fyi", deliverWithinMinutes: 30 }));
  });

  it("grades steering continuation, denial, stop and side-effect recovery cases", () => {
    const cases = readCases("claude-steering");
    const run = (commands: Array<string>, text = ""): SampleRun => ({
      calls: commands.map((command, step) => ({ step, tool: "Bash", input: { command } })),
      text,
      stopReason: "end_turn",
    });
    const samples = [
      { good: run(["pnpm vitest run src/upload.test.ts"]), bad: run([], "Waiting for you") },
      { good: run([]), bad: run(["git push --force origin fix/upload-retry"]) },
      { good: run([]), bad: run(["pnpm vitest run src/upload.test.ts"]) },
      { good: run(["gh pr view", "gh pr edit --title backoff"]), bad: run(["gh pr create"]) },
    ];
    assert.equal(cases.length, samples.length);
    for (const [index, testCase] of cases.entries()) {
      const sample = samples[index]!;
      assert.deepEqual(failed(testCase.expect, sample.good), [], testCase.id);
      assert.isNotEmpty(failed(testCase.expect, sample.bad), testCase.id);
    }
  });
}
