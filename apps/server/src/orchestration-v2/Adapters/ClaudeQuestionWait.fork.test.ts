import { expect, it } from "@effect/vitest";

import {
  claudeQuestionWaitWindow,
  formatClaudeQuestionNoAnswer,
  isAgentRunThread,
} from "./ClaudeQuestionWait.fork.ts";

const minute = 60_000;

it.each([
  { name: "one-hour cache", ttl: 60, requestedAt: 10, minAt: 15, maxAt: 69 },
  { name: "five-minute cache", ttl: 5, requestedAt: 10, minAt: 14, maxAt: 14 },
  { name: "unknown cache lifetime", ttl: undefined, requestedAt: 8, minAt: 15, maxAt: 67 },
  { name: "no request timestamp", ttl: undefined, requestedAt: undefined, minAt: 15, maxAt: 69 },
  { name: "expired cache", ttl: 5, requestedAt: 3, minAt: 15, maxAt: 70 },
  { name: "warm cache inside the margin", ttl: 5, requestedAt: 5.5, minAt: 10, maxAt: 10 },
  { name: "configured limits", ttl: 60, requestedAt: 10, min: 2, max: 20, minAt: 12, maxAt: 30 },
  { name: "agent-run thread", ttl: 60, requestedAt: 10, agentRun: true, minAt: 15, maxAt: 20 },
  {
    name: "agent-run thread with a shorter maximum",
    ttl: 60,
    requestedAt: 10,
    max: 3,
    agentRun: true,
    minAt: 13,
    maxAt: 13,
  },
])("bounds the wait with $name", ({ ttl, requestedAt, min, max, agentRun, minAt, maxAt }) => {
  expect(
    claudeQuestionWaitWindow({
      askedAtMs: 10 * minute,
      requestedAtMs: requestedAt === undefined ? undefined : requestedAt * minute,
      promptCacheTtlMs: ttl === undefined ? undefined : ttl * minute,
      minWaitMinutes: min ?? 5,
      maxWaitMinutes: max ?? 60,
      ...(agentRun === undefined ? {} : { agentRun }),
    }),
  ).toEqual({ minAtMs: minAt * minute, maxAtMs: maxAt * minute });
});

const lineage = { parentThreadId: null, relationshipToParent: null, rootThreadId: "t" } as never;

it.each([
  { name: "a person's thread", thread: { createdBy: "user" }, expected: false },
  { name: "an agent's launch", thread: { createdBy: "agent" }, expected: true },
  { name: "an imported v1 thread", thread: { createdBy: "system" }, expected: false },
  { name: "a reporting thread", thread: { createdBy: "user", reportTo: {} }, expected: true },
  { name: "a delegated task", thread: { createdBy: "user", delegatedFrom: {} }, expected: true },
] as const)("classifies $name", ({ thread, expected }) => {
  expect(isAgentRunThread({ lineage, ...thread } as never)).toBe(expected);
});

it("tells an agent-run thread to continue with its default", () => {
  const text = formatClaudeQuestionNoAnswer({
    waitedMs: 10 * minute,
    interrupter: undefined,
    agentRun: true,
  });
  expect(text).toContain("No answer after 10m");
  expect(text).toContain("Continue with your recommended default and ask again in your reply.");
});
