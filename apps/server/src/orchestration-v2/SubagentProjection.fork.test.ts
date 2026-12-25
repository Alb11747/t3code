import { assert, it } from "@effect/vitest";
import {
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  RunAttemptId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  IDLE_COMPACTION_MESSAGE_PREFIX,
  TURN_END_COMPACTION_MESSAGE_PREFIX,
} from "@t3tools/contracts/idleCompactionRun.fork";
import type { OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  delegatedTaskProgress,
  delegatedTaskReportRuns,
  makeSubagentConversationArtifacts,
  subagentResultForRun,
} from "@t3tools/provider-core/server/subagentProjection";
import * as DateTime from "effect/DateTime";

import * as ProjectionStore from "./ProjectionStore.ts";
import { delegatedTaskResultRun } from "./RestartBackgroundNote.ts";

const threadId = ThreadId.make("thread:delegated-idle-compaction-child");
const instanceId = ProviderInstanceId.make("claudeAgent");
const modelSelection = { instanceId, model: "claude-opus-5-5" };
const at = (minute: number) =>
  DateTime.makeUnsafe(`2026-12-11T10:${String(minute).padStart(2, "0")}:00.000Z`);

function child() {
  const projection = ProjectionStore.emptyProjection({
    type: "thread.created",
    id: EventId.make("event:delegated-idle-compaction"),
    threadId,
    occurredAt: at(0),
    payload: {
      createdBy: "agent",
      creationSource: "server",
      id: threadId,
      projectId: ProjectId.make("project:delegated-idle-compaction"),
      title: "Delegated child",
      providerInstanceId: instanceId,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: ProviderThreadId.make("provider-thread:child"),
      lineage: {
        parentThreadId: ThreadId.make("thread:parent"),
        relationshipToParent: "subagent",
        rootThreadId: ThreadId.make("thread:parent"),
      },
      forkedFrom: null,
      createdAt: at(0),
      updatedAt: at(0),
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      snoozedUntil: null,
      snoozedAt: null,
      deletedAt: null,
    },
  });
  const run = (id: string, ordinal: number, overrides: Partial<OrchestrationV2Run> = {}) =>
    ({
      id: RunId.make(id),
      threadId,
      ordinal,
      providerInstanceId: instanceId,
      modelSelection,
      providerThreadId: null,
      userMessageId: MessageId.make(`message:${id}`),
      rootNodeId: NodeId.make(`node:${id}`),
      activeAttemptId: RunAttemptId.make(`attempt:${id}`),
      status: "completed",
      requestedAt: at(ordinal * 10),
      startedAt: at(ordinal * 10),
      completedAt: at(ordinal * 10 + 1),
      checkpointId: null,
      contextHandoffId: null,
      ...overrides,
    }) satisfies OrchestrationV2Run;
  // The report run backgrounds a native subagent and ends its turn with the report.
  const report = run("report", 1);
  const artifacts = makeSubagentConversationArtifacts({
    messageId: MessageId.make("report-text"),
    turnItemId: TurnItemId.make("report-text"),
    threadId,
    rootNodeId: report.rootNodeId!,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    role: "assistant",
    text: "REPORT-OK",
    ordinal: 1,
    now: at(11),
  });
  // T3's idle compaction of the waiting child, before its prompt cache expires.
  const compaction = run("compaction", 2, {
    userMessageId: MessageId.make(`${IDLE_COMPACTION_MESSAGE_PREFIX}${threadId}:report`),
  });
  return {
    projection: {
      ...projection,
      messages: [{ ...artifacts.message, runId: report.id }],
      turnItems: [{ ...artifacts.turnItem, runId: report.id }],
    },
    run,
    report,
    compaction,
  };
}

// An idle delegated child waiting on a backgrounded native subagent paid a full cold rewrite on the
// wake, because idle compaction skipped it so the /compact could not become its result (backlog
// finding 5, Dec 10, 2026 held-subagent design). Its compaction now runs, and the result picks
// keep the report whatever the compaction's outcome.
it("keeps a delegated child's report across its idle compaction", () => {
  const { projection, run, report, compaction } = child();
  for (const status of ["failed", "interrupted", "cancelled"] as const) {
    const unfinished = { ...compaction, status };
    const progress = delegatedTaskProgress({ ...projection, runs: [report, unfinished] });
    assert.equal(progress.state, "result_available", status);
    assert.equal(progress.resultRun?.id, report.id, status);
    assert.equal(
      subagentResultForRun({ ...projection, runs: [report, unfinished] }, progress.resultRun!).text,
      "REPORT-OK",
    );
    // A follow-up task's pick passes over it the same way.
    assert.equal(delegatedTaskResultRun([report, unfinished], [])?.id, report.id, status);
    // A later wake that says nothing still walks back to the report.
    const wake = run("wake", 3);
    assert.deepEqual(
      delegatedTaskReportRuns(
        { runs: [report, unfinished, wake], messages: projection.messages },
        wake,
      ).map((candidate) => candidate.id),
      [report.id],
      status,
    );
  }
  // A completed compaction may have answered a wake it absorbed, so it stays the result run, and
  // a silent one reads as the report before it.
  const completed = delegatedTaskProgress({ ...projection, runs: [report, compaction] });
  assert.equal(completed.resultRun?.id, compaction.id);
  assert.equal(
    subagentResultForRun({ ...projection, runs: [report, compaction] }, compaction).text,
    "REPORT-OK",
  );
  // While the subagent still runs, the task waits for it.
  assert.equal(
    delegatedTaskProgress({
      ...projection,
      runs: [report, { ...compaction, status: "failed" }],
      providerThreads: [{ pendingBackgroundTasks: [{ taskId: "native", kind: "subagent" }] }],
    }).state,
    "waiting_for_children",
  );
  // Another run that did not finish keeps its own outcome.
  const failedTurn = run("failed-turn", 2, { status: "failed" });
  assert.equal(
    delegatedTaskProgress({ ...projection, runs: [report, failedTurn] }).resultRun?.id,
    failedTurn.id,
  );
});

it("does not hold a delegated child's report for the compaction after its turn", () => {
  const { projection, report, compaction } = child();
  const compacting = { ...compaction, status: "running" as const, completedAt: null };
  const afterTurn = {
    ...compacting,
    userMessageId: MessageId.make(`${TURN_END_COMPACTION_MESSAGE_PREFIX}${report.id}`),
  };
  const progress = (run: OrchestrationV2Run) =>
    delegatedTaskProgress({ ...projection, runs: [report, run] });
  assert.equal(progress(afterTurn).state, "result_available");
  assert.equal(progress(afterTurn).resultRun?.id, report.id);
  assert.equal(delegatedTaskResultRun([report, afterTurn], [])?.id, report.id);
  // One before a cache expires runs while the child waits for work of its own.
  assert.equal(progress(compacting).state, "working");
});

// A parent's passive FYI queued behind a delegated child's report kept the child "working",
// so the parent stayed on "Waiting on a subagent" with the result already written.
it("unread FYIs alone never keep a delegated child working", () => {
  const { projection, run, report } = child();
  const fyi = (id: string, ordinal: number, overrides: Partial<OrchestrationV2Run> = {}) =>
    run(id, ordinal, {
      status: "queued",
      startedAt: null,
      completedAt: null,
      activeAttemptId: null,
      inboxOnly: true,
      ...overrides,
    });
  const progress = (...runs: ReadonlyArray<OrchestrationV2Run>) =>
    delegatedTaskProgress({ ...projection, runs: [report, ...runs] }, { unsettled: true });
  assert.equal(progress().state, "result_available");
  for (const unread of [
    [fyi("fyi-1", 2)],
    [fyi("fyi-1", 2), fyi("fyi-2", 3)],
    // A timed FYI is just as passive until its deadline flushes it into a turn.
    [fyi("fyi-timed", 2, { inboxFlushAt: at(59) })],
  ]) {
    const result = progress(...unread);
    assert.equal(result.state, "result_available", unread.map((r) => r.id).join());
    assert.equal(result.resultRun?.id, report.id);
  }
  // Delivery that may already have reached the provider is still the child's work.
  assert.equal(progress(fyi("fyi-uncertain", 2, { deliveryUncertain: true })).state, "working");
  // So is an ordinary queued follow-up, whether or not an FYI sits beside it.
  const queued = fyi("queued", 3, { inboxOnly: undefined });
  assert.equal(progress(fyi("fyi-1", 2), queued).state, "working");
  // A child's own unfinished subagent still holds the parent.
  assert.equal(
    delegatedTaskProgress(
      {
        ...projection,
        runs: [report, fyi("fyi-1", 2)],
        providerThreads: [{ pendingBackgroundTasks: [{ taskId: "native", kind: "subagent" }] }],
      },
      { unsettled: true },
    ).state,
    "waiting_for_children",
  );
});
