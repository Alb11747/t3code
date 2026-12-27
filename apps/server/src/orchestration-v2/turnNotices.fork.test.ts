import { describe, expect, it } from "@effect/vitest";
import { ProviderThreadId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import { selectTurnNotices, TurnNotices, layer } from "./turnNotices.fork.ts";

const NOW = Date.parse("2026-12-05T09:00:00Z");
const MINUTE = 60_000;
const CONTEXT = {
  usedTokens: 35_000,
  threshold: 120_000,
  idleBeforeMessageMs: 42_999,
};
const usage = (usedPercent: number, reset?: number) => ({
  text: `Usage: Codex (as of 2026-12-05T09:00Z) Pro 5h ${usedPercent}%`,
  windows: new Map([["pro:session", { usedPercent, reset }]]),
});

describe("turn notices", () => {
  it("combines both first notices into one block and leaves the idle text intact", () => {
    const snapshot = usage(30);
    expect(selectTurnNotices(CONTEXT, snapshot, NOW, {})?.text).toBe(
      `Last reported context: 35000 tokens used. Advisory compaction threshold: 120000 tokens. Idle before this message: 42 seconds.\n${snapshot.text}`,
    );
  });

  it.each([
    { minutes: 14, value: 35, show: false },
    { minutes: 15, value: 34, show: false },
    { minutes: 15, value: 35, show: true },
    { minutes: 15, value: 25, show: true },
  ])(
    "compares $value% after $minutes minutes with the last shown reading",
    ({ minutes, value, show }) => {
      const previous = selectTurnNotices(CONTEXT, usage(30), NOW, {})!.shown;
      const snapshot = usage(value);
      expect(selectTurnNotices(CONTEXT, snapshot, NOW + minutes * MINUTE, previous)?.text).toBe(
        show ? snapshot.text : undefined,
      );
    },
  );

  it.each([
    { reason: "new exhaustion", before: 96, after: 100, reset: undefined },
    { reason: "available again", before: 100, after: 99, reset: undefined },
    { reason: "reset passed", before: 64, after: 62, reset: NOW + MINUTE },
    {
      reason: "banked reset",
      before: 60,
      after: 0,
      reset: NOW + 30 * MINUTE,
      newReset: NOW + 60 * MINUTE,
    },
  ])("$reason bypasses the time and percentage limits", ({ before, after, reset, newReset }) => {
    const previous = selectTurnNotices(CONTEXT, usage(before, reset), NOW, {})!.shown;
    const snapshot = usage(after, newReset);
    const next = selectTurnNotices(CONTEXT, snapshot, NOW + MINUTE, previous);
    expect(next?.text).toBe(snapshot.text);
    expect(selectTurnNotices(CONTEXT, snapshot, NOW + 2 * MINUTE, next!.shown)).toBeUndefined();
  });

  it("keeps context and usage baselines separate until each is shown", () => {
    const previous = selectTurnNotices(CONTEXT, usage(30), NOW, {})!.shown;
    const grown = { ...CONTEXT, usedTokens: 47_000 };
    const next = selectTurnNotices(grown, undefined, NOW + 5 * MINUTE, previous);
    expect(next?.text).toContain("47000 tokens used");
    expect(next?.shown.usage).toBe(previous.usage);
    expect(
      selectTurnNotices({ ...grown, usedTokens: 58_999 }, usage(30), NOW, next!.shown),
    ).toBeUndefined();
    const above = { ...grown, usedTokens: 120_000 };
    const atThreshold = selectTurnNotices(above, undefined, NOW, next!.shown)!;
    expect(selectTurnNotices(above, undefined, NOW, atThreshold.shown)?.text).toBe(
      "This thread's context is 120,000 tokens, at the ideal compaction threshold of 120,000 tokens. Consider compacting.",
    );
  });

  it("names a needs-attention mark once per conversation and again after a new mark", () => {
    const previous = selectTurnNotices(CONTEXT, undefined, NOW, {})!.shown;
    const mark = { reason: "Sign in to the bank", at: "2026-12-05T08:00:00.000Z" };
    const first = selectTurnNotices(CONTEXT, undefined, NOW, previous, mark);
    expect(first?.text).toContain('"Sign in to the bank"');
    expect(first?.text).toContain("needsAttention: null");
    const reworded = { ...mark, reason: "Sign in" };
    expect(selectTurnNotices(CONTEXT, undefined, NOW, first!.shown, reworded)).toBeUndefined();
    expect(selectTurnNotices(CONTEXT, undefined, NOW, first!.shown, null)).toBeUndefined();
    const again = { ...mark, at: "2026-12-05T08:30:00.000Z" };
    expect(selectTurnNotices(CONTEXT, undefined, NOW, first!.shown, again)?.text).toBe(first?.text);
  });

  it("reminds on every personal reply while a mark remains, even after an earlier notice", () => {
    const mark = { reason: "Reset announced.", at: "2026-12-05T08:00:00.000Z" };
    const prior = selectTurnNotices(CONTEXT, undefined, NOW, {}, mark)!;
    const first = selectTurnNotices(CONTEXT, undefined, NOW, prior.shown, mark, true)!;
    expect(first.text).toBe(
      'The user wrote this while the thread is marked as needing them: "Reset announced." If their message acknowledges or settles that (a plain "ack" or "ok" does), clear the mark in this turn with t3_thread_configure (needsAttention: null), unless they still have to do something.',
    );
    expect(selectTurnNotices(CONTEXT, undefined, NOW, first.shown, mark, true)?.text).toBe(
      first.text,
    );
    expect(selectTurnNotices(CONTEXT, undefined, NOW, first.shown, mark)).toBeUndefined();
    expect(selectTurnNotices(CONTEXT, undefined, NOW, first.shown, null, true)).toBeUndefined();
  });

  it.effect("records only submitted notices and reintroduces them after completed compaction", () =>
    Effect.gen(function* () {
      const notices = yield* TurnNotices;
      const thread = {
        threadId: ThreadId.make("test-thread"),
        providerThreadId: ProviderThreadId.make("test-conversation"),
        nativeThreadId: "native-id",
      };
      const prepare = notices.prepare(thread, CONTEXT);
      const dropped = yield* prepare;
      const accepted = yield* prepare;
      expect(accepted?.text).toBe(dropped?.text);
      yield* accepted!.markSubmitted;
      expect(yield* prepare).toBeUndefined();

      yield* notices.compacted(thread.threadId, ProviderThreadId.make("other-conversation"));
      expect(yield* prepare).toBeUndefined();
      yield* notices.compacted(thread.threadId, thread.providerThreadId);
      expect((yield* prepare)?.text).toBe(accepted?.text);
    }).pipe(
      Effect.provide(
        layer.pipe(
          Layer.provide(
            Layer.merge(
              Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
              Layer.mock(UsageLimitSources.UsageLimitSources)({ current: Effect.succeed([]) }),
            ),
          ),
        ),
      ),
    ),
  );
});
