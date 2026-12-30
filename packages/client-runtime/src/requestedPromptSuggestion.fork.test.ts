import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PromptSuggestionError } from "@t3tools/contracts/promptAssist.fork";
import * as Cause from "effect/Cause";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { mSource } from "gt-i18n";
import { describe, expect, it, vi } from "vite-plus/test";

import { scopedThreadKey } from "./environment/scoped.ts";
import {
  createRequestedPromptSuggestions,
  mobileSuggestionTurn,
  promptSuggestionTurn,
} from "./requestedPromptSuggestion.fork.ts";

const ref = { environmentId: EnvironmentId.make("host"), threadId: ThreadId.make("thread") };
const key = scopedThreadKey(ref);
const turn = promptSuggestionTurn({ runId: "first", status: "completed" });
const next = promptSuggestionTurn({ runId: "second", status: "completed" });
const answer = (text: string | null) => AsyncResult.success({ text });

describe("requested prompt suggestions", () => {
  it("allows requests without an automatic prediction, only on capable servers and empty drafts", () => {
    const idle = {
      offer: { turn, automatic: null },
      supported: true,
      permitted: true,
      connected: true,
      focused: true,
      available: true,
      draft: "",
      hasContent: false,
    };
    expect(mobileSuggestionTurn(idle)).toBe(turn);
    expect(mobileSuggestionTurn({ ...idle, supported: undefined })).toBeNull();
    expect(mobileSuggestionTurn({ ...idle, permitted: false })).toBeNull();
    expect(mobileSuggestionTurn({ ...idle, draft: " " })).toBeNull();
    expect(mobileSuggestionTurn({ ...idle, hasContent: true })).toBeNull();
    expect(mobileSuggestionTurn({ ...idle, offer: null })).toBeNull();
  });

  it("sends once while pending and ignores an older answer after a newer turn", async () => {
    const suggestions = createRequestedPromptSuggestions();
    const late = Promise.withResolvers<ReturnType<typeof answer>>();
    const send = vi.fn(() => late.promise);
    const pending = suggestions.request(ref, turn, send, mSource);
    await suggestions.request(ref, turn, send, mSource);
    expect(send).toHaveBeenCalledTimes(1);
    expect(suggestions.read(key, turn)?.text).toBeNull();
    expect(suggestions.read(key, next)).toBeUndefined();
    await suggestions.request(ref, next, async () => answer("Review the report"), mSource);
    late.resolve(answer("Stale message"));
    expect(await pending).toBeNull();
    expect(suggestions.read(key, next)?.text).toBe("Review the report");
    expect(suggestions.read(key, turn)).toBeUndefined();
    expect(
      suggestions.read(
        scopedThreadKey({ ...ref, environmentId: EnvironmentId.make("other") }),
        next,
      ),
    ).toBeUndefined();
    expect(
      suggestions.read(scopedThreadKey({ ...ref, threadId: ThreadId.make("other") }), next),
    ).toBeUndefined();
  });

  it("discards a late answer once typing closes the offer, even on the same turn", async () => {
    const suggestions = createRequestedPromptSuggestions();
    const pending = suggestions.request(ref, turn, async () => answer("Stale"), mSource);
    suggestions.dismiss(key);
    expect(await pending).toBeNull();
    expect(suggestions.read(key, turn)).toBeUndefined();
  });

  it("shows empty responses and reports failures including the model quota reason", async () => {
    const suggestions = createRequestedPromptSuggestions();
    const empty = await suggestions.request(ref, "", async () => answer(null), mSource);
    expect(empty?.title).toBe("No suggestion for the next prompt");
    for (const detail of ["Could not connect", "No quota remaining"]) {
      const failure = AsyncResult.failure<never, PromptSuggestionError>(
        Cause.fail(new PromptSuggestionError({ detail })),
      );
      const notice = await suggestions.request(ref, "", async () => failure, mSource);
      expect(notice).toMatchObject({ title: "Could not suggest a prompt", description: detail });
      expect(suggestions.read(key, "")).toBeUndefined();
    }
  });
});
