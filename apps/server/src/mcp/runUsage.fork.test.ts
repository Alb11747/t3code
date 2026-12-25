import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import {
  NodeId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { TurnTokenUsage } from "@t3tools/contracts/providerRuntime";

import { summarizeRunUsage } from "./runUsage.fork.ts";

const run = RunId.make("run-1");
const at = (ms: number) => DateTime.makeUnsafe(ms);
const attempt = (
  ordinal: number,
  reason: "initial" | "retry" | "steering_restart" | "provider_recovery",
  completedAt: number | null = 2_000 * ordinal,
) => ({
  id: RunAttemptId.make(`attempt-${ordinal}`),
  runId: run,
  rootNodeId: NodeId.make("root"),
  providerThreadId: ProviderThreadId.make("pt"),
  providerInstanceId: ProviderInstanceId.make("codex"),
  nativeThreadId: "native-thread",
  reason,
  providerTurnId: ProviderTurnId.make(`turn-of-${ordinal}`),
  startedAt: at(1_000 * ordinal),
  completedAt: completedAt === null ? null : at(completedAt),
});
const complete = (input: number, output: number, extra: Partial<TurnTokenUsage> = {}) =>
  ({
    usageScope: "main_agent",
    hasSubagents: false,
    usageStatus: "complete",
    inputTokens: input,
    outputTokens: output,
    ...extra,
  }) as TurnTokenUsage;
const turn = (
  id: string,
  attemptOrdinal: number,
  turnTokenUsage: TurnTokenUsage | undefined,
  options: { nativeTurn?: string; nodeId?: string } = {},
) => ({
  id: ProviderTurnId.make(id),
  runAttemptId: RunAttemptId.make(`attempt-${attemptOrdinal}`),
  nodeId: NodeId.make(options.nodeId ?? "root"),
  providerThreadId: ProviderThreadId.make("pt"),
  nativeTurnRef:
    options.nativeTurn === undefined
      ? null
      : { driver: "codex" as never, nativeId: options.nativeTurn, strength: "strong" as const },
  ...(turnTokenUsage === undefined ? {} : { turnTokenUsage }),
});

describe("summarizeRunUsage", () => {
  it("sums each attempt's root turns once and keeps unattributable work out", () => {
    const summary = summarizeRunUsage(
      {
        attempts: [attempt(1, "initial"), attempt(2, "retry"), attempt(3, "steering_restart")],
        providerTurns: [
          turn("t1", 1, complete(10, 4, { cachedInputTokens: 6 })),
          turn("t2", 2, complete(10, 4, { cachedInputTokens: 2 })),
          // A steered attempt reporting the same native turn again is not new work.
          turn("t2-dup", 3, undefined, { nativeTurn: "n2" }),
          turn("t3", 3, complete(5, 1, { otherUsage: { inputTokens: 99, outputTokens: 9 } }), {
            nativeTurn: "n2",
          }),
          turn("child", 2, complete(500, 50), { nodeId: "native-child" }),
          turn("local", 1, complete(1, 1, { localCommand: true })),
          turn("other-run", 9, complete(1_000, 1_000)),
        ],
      },
      run,
    );
    expect(summary).toEqual({
      runId: run,
      coverage: "complete",
      inputTokens: 25,
      outputTokens: 9,
      measuredTurns: 3,
      unmeasuredTurns: 0,
      attempts: 3,
      retries: 1,
      elapsedMs: 5_000,
      excludesNativeWork: true,
    });
  });

  it("marks missing counts partial or unknown and leaves a running run's elapsed time open", () => {
    const partial = summarizeRunUsage(
      {
        attempts: [attempt(1, "initial"), attempt(2, "provider_recovery", null)],
        providerTurns: [
          turn("t1", 1, complete(10, 4, { cachedInputTokens: 3 })),
          turn("t2", 2, { usageScope: "main_agent", hasSubagents: false, usageStatus: "partial" }),
        ],
      },
      run,
    );
    expect(partial).toMatchObject({
      coverage: "partial",
      inputTokens: 10,
      cachedInputTokens: 3,
      unmeasuredTurns: 1,
      retries: 1,
      elapsedMs: null,
    });
    expect(
      summarizeRunUsage(
        { attempts: [attempt(1, "initial")], providerTurns: [turn("t", 1, undefined)] },
        run,
      ),
    ).toMatchObject({ coverage: "unknown", inputTokens: null, outputTokens: null });
    expect(
      summarizeRunUsage({ attempts: [attempt(1, "initial")], providerTurns: [] }, run),
    ).toMatchObject({ coverage: "unknown", unmeasuredTurns: 1, inputTokens: null });
    // Claude's zero ledger difference is no native work; a root that ran subagents is.
    const flagged = (usage: TurnTokenUsage) =>
      summarizeRunUsage(
        { attempts: [attempt(1, "initial")], providerTurns: [turn("t", 1, usage)] },
        run,
      )?.excludesNativeWork;
    expect(flagged(complete(1, 1, { otherUsage: { inputTokens: 0, outputTokens: 0 } }))).toBe(
      false,
    );
    expect(flagged(complete(1, 1, { hasSubagents: true }))).toBe(true);
    expect(summarizeRunUsage({ attempts: [], providerTurns: [] }, run)).toBeNull();
  });
});
