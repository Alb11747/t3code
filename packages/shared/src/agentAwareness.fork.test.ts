import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId, ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import { projectThreadAwarenessV2, type ProjectThreadAwarenessV2Input } from "./agentAwareness.ts";

const at = (minute: number) => `2026-12-22T15:0${minute}:00.000Z`;

describe("needs-attention marks", () => {
  const project = (overrides: Partial<ProjectThreadAwarenessV2Input["thread"]>) =>
    projectThreadAwarenessV2({
      environmentId: EnvironmentId.make("env-1"),
      project: { title: "t3code" },
      thread: {
        id: ThreadId.make("thread-1"),
        lineage: {
          rootThreadId: ThreadId.make("thread-1"),
          parentThreadId: null,
          relationshipToParent: null,
        },
        title: "Marked",
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
        status: "running",
        pendingRuntimeRequest: null,
        settledOverride: null,
        latestRunRequestedAt: DateTime.makeUnsafe(at(0)),
        updatedAt: DateTime.makeUnsafe(at(5)),
        needsAttention: { reason: "Sign in", at: at(1) },
        ...overrides,
      },
    });

  it("asks for input at the time of the mark, so later updates don't alert again", () => {
    const marked = { phase: "waiting_for_input", updatedAt: at(1) };
    expect(project({})).toMatchObject(marked);
    expect(project({ status: "completed" })).toMatchObject(marked);
  });

  it("reports a failure and the end of a later run as usual", () => {
    expect(project({ status: "failed" })).toMatchObject({ phase: "failed", updatedAt: at(5) });
    const later = { latestRunRequestedAt: DateTime.makeUnsafe(at(2)) };
    expect(project({ ...later, status: "completed" })).toMatchObject({
      phase: "completed",
      updatedAt: at(5),
    });
  });
});
