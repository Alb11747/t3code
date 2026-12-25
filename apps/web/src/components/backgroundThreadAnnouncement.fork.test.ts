import { RunId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import { expect, it } from "vite-plus/test";

import {
  type BackgroundThreadMemory,
  nextBackgroundThreadAnnouncement,
  resolveBackgroundThreadRequest,
  resolveBackgroundThreadRunStatus,
} from "./backgroundThreadAnnouncement";

const at = (minute: number) => `2026-12-22T15:0${minute}:00.000Z`;

it("speaks a needs-attention mark in place of its own run's ending", () => {
  let memory: BackgroundThreadMemory = new Map();
  const speak = (
    run: {
      id: string;
      requestedAt?: string;
      startedAt: string | null;
      status: "queued" | "running" | "completed";
    },
    markedAt: string | null,
  ) => {
    const latestRunStartedAt = run.startedAt === null ? null : DateTime.makeUnsafe(run.startedAt);
    const thread = {
      hasPendingApprovals: false,
      hasPendingUserInput: false,
      pendingSubagentRequest: null,
      pendingBackgroundTasks: [],
      latestRun: { status: run.status },
      source: {
        status: run.status,
        latestRunRequestedAt: DateTime.makeUnsafe(run.requestedAt ?? at(0)),
        latestRunStartedAt,
        pendingRuntimeRequest: null,
        pendingBackgroundTasks: [],
        needsAttention: markedAt === null ? null : { reason: "Sign in", at: markedAt },
      },
    };
    const next = nextBackgroundThreadAnnouncement(
      memory,
      [
        {
          key: "env:thread",
          title: "Export",
          ...resolveBackgroundThreadRequest(thread),
          runId: RunId.make(run.id),
          runStatus: resolveBackgroundThreadRunStatus(thread),
          activeRunId: null,
          snoozed: false,
        },
      ],
      null,
    );
    memory = next.memory;
    return next.announcement;
  };

  const first = { id: "run-1", startedAt: at(0) };
  expect(speak({ ...first, status: "running" }, null)).toBeNull();
  expect(speak({ ...first, status: "running" }, at(1))).toBe("Needs your input: Export");
  expect(speak({ ...first, status: "completed" }, at(1))).toBeNull();
  expect(speak({ ...first, status: "completed" }, null)).toBeNull();

  // A message queued before the mark runs after it, so its run reports its own end.
  expect(speak({ id: "run-2", startedAt: null, status: "queued" }, at(2))).toBe(
    "Needs your input: Export",
  );
  const second = { id: "run-2", startedAt: at(3) };
  expect(speak({ ...second, status: "running" }, at(2))).toBeNull();
  expect(speak({ ...second, status: "completed" }, at(2))).toBe("Done: Export");

  // A message sent after the mark doesn't bring the old mark back while it waits.
  const third = { id: "run-3", requestedAt: at(4), startedAt: null };
  expect(speak({ ...third, status: "queued" }, at(2))).toBeNull();
});
