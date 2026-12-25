import type { ThreadStructure } from "@t3tools/client-runtime/state/shell";
import { EnvironmentId, MessageId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import type { CleanupDraft } from "./promptCleanupLogic.fork";
import {
  chooseAsker,
  promptHelperReply,
  type PromptHelperRun,
  startedFrom,
  writtenPrompt,
} from "./promptHelperLogic.fork";

const file = "[a.ts](src/a.ts)";
const draft = (prompt: string): CleanupDraft => ({
  prompt,
  reviewComments: [],
  previewAnnotations: [],
});
const messageId = MessageId.make("m2");
const run: PromptHelperRun = {
  environmentId: EnvironmentId.make("env"),
  projectId: ProjectId.make("project"),
  helperThreadId: ThreadId.make("helper"),
  messageId,
  mark: "abc",
  prompt: `fix ${file} pls`,
  comments: {},
  outcome: null,
  forDraft: false,
  wrote: false,
};

describe("chooseAsker", () => {
  it.each([
    [false, false, null, null],
    [true, false, null, "main"],
    [false, true, null, "helper"],
    [true, true, null, "main"],
    [true, true, "helper", "helper"],
    [true, true, "main", "main"],
    [true, false, "helper", "main"],
    [false, true, "main", "helper"],
  ] as const)("main %s, helper %s, showing %s: %s", (main, helper, shown, expected) => {
    expect(chooseAsker({ main, helper }, shown)).toBe(expected);
  });
});

it("reads the outcome of the run its own message started", () => {
  const helper = (status: string) =>
    ({
      runs: [
        { id: "r1", userMessageId: "m1", status: "completed" },
        { id: "r2", userMessageId: "m2", status },
      ],
      runtimeRequests: [],
      turnItems: [
        { id: "i1", runId: "r1", type: "assistant_message" },
        { id: "i2", runId: "r2", type: "assistant_message" },
        { id: "i3", runId: "r2", type: "error", failure: { message: "Out of quota" } },
      ],
    }) as unknown as ThreadStructure;
  expect(promptHelperReply(null, messageId)).toEqual({ state: "working" });
  expect(promptHelperReply(helper("running"), messageId)).toEqual({ state: "working" });
  expect(promptHelperReply(helper("completed"), messageId)).toEqual({
    state: "done",
    itemId: "i2",
  });
  expect(promptHelperReply(helper("interrupted"), messageId)).toEqual({ state: "stopped" });
  expect(promptHelperReply(helper("failed"), messageId)).toEqual({
    state: "failed",
    message: "Out of quota",
  });
});

it("keeps a question a restart left open, then follows the run its answer starts", () => {
  const at = (iso: string) => DateTime.makeUnsafe(iso);
  const cut = { id: "r2", userMessageId: "m2", status: "cancelled", completedAt: at("2026-12-23") };
  const asked = { kind: "user_input", status: "pending", resolvedAt: null };
  const helper = (request: object, ...later: object[]) =>
    ({
      runs: [cut, ...later],
      runtimeRequests: [request],
      turnItems: [{ id: "i3", runId: "r3", type: "assistant_message" }],
    }) as unknown as ThreadStructure;
  const answered = { ...asked, status: "resolved", resolvedAt: at("2026-12-24"), answers: {} };
  const dismissed = { ...answered, answers: undefined };
  const next = (status: string) => ({
    id: "r3",
    userMessageId: "async-answer",
    status,
    completedAt: at("2026-12-25"),
  });
  expect(promptHelperReply(helper(asked), messageId)).toEqual({ state: "working" });
  expect(promptHelperReply(helper(answered), messageId)).toEqual({ state: "working" });
  expect(promptHelperReply(helper(dismissed), messageId)).toEqual({ state: "stopped" });
  expect(promptHelperReply(helper(answered, next("cancelled")), messageId)).toEqual({
    state: "stopped",
  });
  expect(promptHelperReply(helper(answered, next("completed")), messageId)).toEqual({
    state: "done",
    itemId: "i3",
  });
});

it("puts the draft's files back, links new ones and names what was left out", () => {
  const kept = "Done.\n<draft-abc>Fix ⟦1⟧ and check @src/b.ts first.</draft-abc>";
  expect(writtenPrompt(run, kept, draft("edited since"))).toMatchObject({
    text: `Fix ${file} and check [b.ts](src/b.ts) first.`,
    changes: [],
  });
  expect(writtenPrompt(run, "<draft-abc>Fix it</draft-abc>", draft(run.prompt))?.changes).toEqual([
    { from: "src/a.ts", to: null, missing: false },
  ]);
  expect(
    writtenPrompt(run, "<draft-abc>Fix @src/a.ts now</draft-abc>", draft(run.prompt)),
  ).toMatchObject({ text: `Fix ${file} now`, changes: [] });
  expect(writtenPrompt(run, "I could not do that.", draft(run.prompt))).toBeNull();
  expect(startedFrom(run, draft(run.prompt))).toBe(true);
  expect(startedFrom(run, draft("edited since"))).toBe(false);
});
