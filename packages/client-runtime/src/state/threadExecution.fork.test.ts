import { MessageId, NodeId, RunId, ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2RunStatus } from "@t3tools/contracts/orchestrationV2";
import { usageLimitNoticeResetAt } from "@t3tools/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import { v2Projection } from "./orchestrationV2TestFixtures.ts";
import {
  deriveLatestThreadRun,
  deriveResumableRunId,
  deriveThreadRuntime,
  presentPendingBackgroundWork,
} from "./threadExecution.ts";

const now = DateTime.makeUnsafe("2026-07-28T10:00:00.000Z");

function run(id: string, ordinal: number, status: OrchestrationV2RunStatus) {
  return {
    id: RunId.make(id),
    threadId: v2Projection.thread.id,
    ordinal,
    providerInstanceId: v2Projection.thread.providerInstanceId,
    modelSelection: v2Projection.thread.modelSelection,
    providerThreadId: null,
    userMessageId: MessageId.make(`message-${id}`),
    rootNodeId: null,
    activeAttemptId: null,
    status,
    requestedAt: now,
    startedAt: status === "queued" ? null : now,
    completedAt: null,
    checkpointId: null,
    contextHandoffId: null,
  };
}

describe("thread execution presentation (fork)", () => {
  it("keeps an idle watched thread observable without app-owned runs", () => {
    const projection = {
      ...v2Projection,
      thread: {
        ...v2Projection.thread,
        issueWatches: [
          {
            host: "github.com",
            repository: "acme/app",
            number: 7,
            url: "https://github.com/acme/app/issues/7",
            startedAt: "2026-07-28T10:00:00.000Z",
            commentsThrough: "2026-07-28T10:00:00.000Z",
            commentIds: [],
            wakes: 0,
          },
        ],
      },
    };
    expect(deriveThreadRuntime(projection)).toMatchObject({ status: "idle", activeRunId: null });
    expect(
      deriveThreadRuntime({
        ...projection,
        thread: { ...projection.thread, issueWatches: [] },
      }),
    ).toBeNull();
  });

  it("leaves a thread idle while its only run is a passive FYI", () => {
    const fyi = { ...run("fyi", 1, "queued"), inboxOnly: true } as const;
    const projection = { ...v2Projection, runs: [fyi], updatedAt: now };
    expect(deriveLatestThreadRun(projection)).toBeNull();
    expect(deriveThreadRuntime(projection)).toBeNull();
  });

  it("offers no recovery for a usage limit that only T3's own compaction hit", () => {
    const limited = (userMessageId: string) => {
      const failed = {
        ...run("limited", 1, "failed"),
        rootNodeId: NodeId.make("root"),
        userMessageId: MessageId.make(userMessageId),
      };
      const projection = {
        ...v2Projection,
        runs: [failed],
        turnItems: [
          {
            id: TurnItemId.make("limit-error"),
            threadId: v2Projection.thread.id,
            runId: failed.id,
            nodeId: failed.rootNodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            type: "error" as const,
            status: "failed" as const,
            title: "Usage limit reached",
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            failure: {
              class: "usage_limit" as const,
              message: "Plan limit reached",
              code: "usageLimitExceeded",
              retryable: null,
              resetAt: "2026-07-28T12:00:00.000Z",
            },
          },
        ],
      };
      const runtime = deriveThreadRuntime(projection);
      return {
        error: [runtime?.status, runtime?.lastError],
        limit: [runtime?.lastErrorClass, runtime?.usageLimitResetAt],
        resumes: deriveResumableRunId(projection, runtime),
      };
    };
    const error = ["failed", "Plan limit reached"];
    for (const id of ["idle-compact:turn-end:run-1", "idle-compact:thread-1:run-1"]) {
      expect(limited(id)).toEqual({ error, limit: [null, null], resumes: null });
    }
    expect(limited("message-1")).toEqual({
      error,
      limit: ["usage_limit", "2026-07-28T12:00:00.000Z"],
      resumes: "limited",
    });
  });
});

describe("presentPendingBackgroundWork", () => {
  it("names a held subagent's stall instead of the wait", () => {
    const child = ThreadId.make("child");
    const review = {
      taskId: "review",
      kind: "subagent" as const,
      description: "Review",
      childThreadId: child,
      awaited: true as const,
    };
    const lint = {
      ...review,
      taskId: "lint",
      description: "Lint",
      childThreadId: ThreadId.make("lint"),
    };
    expect(presentPendingBackgroundWork([review])?.title).toBe("Waiting · Review");
    expect(presentPendingBackgroundWork([review], undefined, [child])).toMatchObject({
      title: "Stalled or held · Review",
      stalledCount: 1,
    });
    expect(presentPendingBackgroundWork([review, lint], undefined, [child])?.title).toBe(
      "Waiting on 2 subagents · 1 stalled or held",
    );
  });
});

it("does not offer a quota probe as a reset deadline", () => {
  const runId = RunId.make("limited");
  expect(
    usageLimitNoticeResetAt({
      runId,
      resetAt: null,
      stoppedAtMs: DateTime.toEpochMillis(now),
      recovery: {
        runId,
        resetAt: "2026-07-28T10:15:00.000Z",
        autoResume: true,
        resetUnknown: true,
        snooze: false,
      },
      snoozedUntilMs: null,
      nowMs: DateTime.toEpochMillis(now),
    }),
  ).toBeNull();
});
