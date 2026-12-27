import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ProviderThreadId, RunId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2RunStatus,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { describe, expect, it } from "vite-plus/test";
import { resolvePendingHandoff } from "./handoff.ts";
import { applyOrchestrationV2ProjectionEvent } from "./state/orchestrationV2Projection.ts";
import { v2Projection, v2ThreadId } from "./state/orchestrationV2TestFixtures.ts";

// Fork: the footer must name the handoff the server would run for a send now, which the
// server decides from the thread's active provider conversation, not from which run started.
const claude = ProviderInstanceId.make("claude_max");
const astra = ProviderInstanceId.make("codex_personal");
const claudeThread = ProviderThreadId.make("provider-thread:claude");
const astraThread = ProviderThreadId.make("provider-thread:astra");
const pickClaude = { instanceId: claude, model: "claude-opus" };
const pickAstra = { instanceId: astra, model: "gpt-astra" };

type RunShape = {
  readonly ordinal: number;
  readonly instanceId: ProviderInstanceId;
  readonly model: string;
  readonly providerThreadId: ProviderThreadId | null;
  readonly status: OrchestrationV2RunStatus;
  readonly startedAt: string | null;
  readonly contextHandoffId?: string | null;
  readonly queueHeld?: boolean;
  readonly queuePosition?: number;
  readonly inboxOnly?: boolean;
};

const makeRun = (shape: RunShape) => ({
  id: RunId.make(`run:${shape.ordinal}`),
  ordinal: shape.ordinal,
  providerInstanceId: shape.instanceId,
  modelSelection: { instanceId: shape.instanceId, model: shape.model },
  providerThreadId: shape.providerThreadId,
  status: shape.status,
  startedAt: shape.startedAt,
  contextHandoffId: shape.contextHandoffId ?? null,
  queuePosition: shape.queuePosition,
  inboxOnly: shape.inboxOnly,
  ...(shape.queueHeld === undefined ? {} : { queueHeld: shape.queueHeld }),
});

const providerThread = (id: ProviderThreadId, instanceId: ProviderInstanceId) => ({
  id,
  providerInstanceId: instanceId,
  status: "idle",
  firstRunOrdinal: 1,
  nativeThreadRef: "native",
  providerSessionId: null,
});

const claudeCompleted = makeRun({
  ordinal: 1,
  instanceId: claude,
  model: "claude-opus",
  providerThreadId: claudeThread,
  status: "completed",
  startedAt: "2026-12-12T00:00:00Z",
});

function project(input: {
  readonly active: ProviderThreadId | null;
  readonly runs: ReadonlyArray<ReturnType<typeof makeRun>>;
  readonly providerThreads?: ReadonlyArray<ReturnType<typeof providerThread>>;
}) {
  return {
    thread: { activeProviderThreadId: input.active },
    runs: input.runs,
    providerThreads: input.providerThreads ?? [
      providerThread(claudeThread, claude),
      providerThread(astraThread, astra),
    ],
    visibleTurnItems: [{ item: { type: "user_message" } }],
  } as unknown as OrchestrationV2ThreadProjection;
}

// The Claude → Astra handoff run after dispatch: the server committed its handoff row, moved the
// active conversation to Astra, and released the composer pick to the thread's Astra selection.
const handoffRun = (status: OrchestrationV2RunStatus, extra: Partial<RunShape> = {}) =>
  makeRun({
    ordinal: 2,
    instanceId: astra,
    model: "gpt-astra",
    providerThreadId: astraThread,
    status,
    startedAt: null,
    contextHandoffId: "handoff:1",
    ...extra,
  });

describe("pending handoff follows the active provider conversation", () => {
  it.each(["immediate", "queue"] as const)(
    "uses the newest scheduled session for a person's %s reply after an older chat",
    (delivery) => {
      const daily = {
        ...handoffRun("completed", { startedAt: "2026-12-13T00:00:00Z", contextHandoffId: null }),
        id: RunId.make("run:3"),
        ordinal: 3,
        freshContext: true,
      };
      const thread = project({
        active: astraThread,
        runs: [claudeCompleted, { ...claudeCompleted, id: RunId.make("run:2"), ordinal: 2 }, daily],
      });
      const scheduled = {
        ...thread,
        providerThreads: thread.providerThreads.map((session) =>
          session.id === astraThread
            ? { ...session, firstRunOrdinal: 3, lastRunOrdinal: 3 }
            : { ...session, lastRunOrdinal: 2 },
        ),
        runs: thread.runs.map((run) => (run.ordinal === 1 ? { ...run, freshContext: true } : run)),
        visibleTurnItems: thread.runs.map((run) => ({
          item: {
            type: "user_message",
            runId: run.id,
            createdBy: "user",
            ...(run.ordinal === 2 ? { text: "ok" } : { scheduledTaskId: "task" }),
          },
        })),
      } as unknown as OrchestrationV2ThreadProjection;
      expect(resolvePendingHandoff(scheduled, pickAstra, [], false, delivery)).toBeNull();
      expect(resolvePendingHandoff(scheduled, pickClaude, [], false, delivery)?.from).toEqual([
        pickAstra,
      ]);
    },
  );

  it.each([
    ["starting", {}],
    ["queued", { queueHeld: true }],
    ["failed", {}],
    ["cancelled", {}],
    ["interrupted", {}],
  ] as const)(
    "a %s handoff run that never started does not repeat its committed row",
    (status, extra) => {
      const projection = project({
        active: astraThread,
        runs: [claudeCompleted, handoffRun(status, extra)],
      });
      expect(resolvePendingHandoff(projection, pickAstra, [])).toBeNull();
      // Going back to Claude, the server hands the Astra conversation back.
      expect(resolvePendingHandoff(projection, pickClaude, [])).toEqual({
        from: [pickAstra],
        to: pickClaude,
      });
    },
  );

  it("follows a realistic running sequence", () => {
    // Claude finished; the user picks Astra.
    const idle = project({ active: claudeThread, runs: [claudeCompleted] });
    expect(resolvePendingHandoff(idle, pickAstra, [])).toEqual({
      from: [pickClaude],
      to: pickAstra,
    });
    // Out of order: the thread's Astra selection arrives before run.created, and the
    // provider conversation has not moved yet. The send's handoff is still upcoming.
    expect(resolvePendingHandoff(idle, pickAstra, [])).not.toBeNull();
    for (const status of ["starting", "running", "waiting", "completed"] as const) {
      const run = handoffRun(status, {
        startedAt: status === "starting" ? null : "2026-12-12T00:01:00Z",
      });
      const projection = project({ active: astraThread, runs: [claudeCompleted, run] });
      expect(resolvePendingHandoff(projection, pickAstra, [])).toBeNull();
      expect(resolvePendingHandoff(projection, pickClaude, [])?.from).toEqual([pickAstra]);
    }
  });

  it("keeps an older queued choice pending until it starts", () => {
    // Claude runs; a message for Astra queues behind it on a placeholder that owns nothing yet.
    const projection = project({
      active: claudeThread,
      runs: [
        { ...claudeCompleted, status: "running", completedAt: null } as never,
        makeRun({
          ordinal: 2,
          instanceId: astra,
          model: "gpt-astra",
          providerThreadId: null,
          status: "queued",
          startedAt: null,
        }),
      ],
    });
    expect(resolvePendingHandoff(projection, pickAstra, [])?.from).toEqual([pickClaude]);
    // Reversed: a send for Claude now joins Claude's conversation; the queued message hands off
    // on its own when it starts.
    expect(resolvePendingHandoff(projection, pickClaude, [])).toBeNull();
  });

  it.each(["queued", "cancelled"] as const)(
    "ignores a %s unstarted handoff when promoting a queued send",
    (status) => {
      const projection = project({
        active: astraThread,
        runs: [claudeCompleted, handoffRun(status, { queueHeld: status === "queued" })],
      });
      expect(resolvePendingHandoff(projection, pickClaude, [], false, "queue")).toBeNull();
      expect(resolvePendingHandoff(projection, pickAstra, [], false, "queue")?.from).toEqual([
        pickClaude,
      ]);
    },
  );

  it("uses delivery order for queued sends and compaction, ignoring held choices and passive FYIs", () => {
    const queued = { ...handoffRun("queued", { contextHandoffId: null }), queuePosition: 2 };
    const earlier = {
      ...claudeCompleted,
      id: RunId.make("run:3"),
      ordinal: 3,
      status: "queued" as const,
      startedAt: null,
      queuePosition: 1,
    };
    const projection = project({
      active: claudeThread,
      runs: [
        claudeCompleted,
        queued,
        earlier,
        { ...earlier, id: RunId.make("run:4"), ordinal: 4, queuePosition: 3, queueHeld: true },
        { ...earlier, id: RunId.make("run:5"), ordinal: 5, queuePosition: 4, inboxOnly: true },
      ],
    });
    expect(resolvePendingHandoff(projection, pickClaude, [], false, "queue")).toEqual({
      from: [pickAstra],
      to: pickClaude,
    });
    expect(resolvePendingHandoff(projection, pickAstra, [], false, "queue")).toBeNull();
    expect(resolvePendingHandoff(projection, pickClaude, [])).toBeNull();
  });

  it("does not name an unsent model as the source of a switch", () => {
    const queued = makeRun({
      ordinal: 2,
      instanceId: claude,
      model: "claude-sonnet",
      providerThreadId: null,
      status: "queued",
      startedAt: null,
    });
    const projection = project({ active: claudeThread, runs: [claudeCompleted, queued] });
    expect(resolvePendingHandoff(projection, pickAstra, [])?.from).toEqual([pickClaude]);
  });

  // The shape of pingdotgg/t3code#44962: a windowed snapshot holds only the running run, and an
  // update for an older run (a delegated task finishing) is appended after it.
  it("ignores an older run appended after the running one", () => {
    const running = handoffRun("running", { ordinal: 7, startedAt: "2026-12-12T00:01:00Z" });
    const older = { ...claudeCompleted, id: RunId.make("run:5"), ordinal: 5 };
    expect(
      resolvePendingHandoff(
        project({ active: astraThread, runs: [running, older] }),
        pickAstra,
        [],
      ),
    ).toBeNull();
    // Without the active conversation loaded, the run order decides.
    expect(
      resolvePendingHandoff(
        project({ active: null, runs: [running, older], providerThreads: [] }),
        pickAstra,
        [],
      ),
    ).toBeNull();
  });

  it("names the active instance without borrowing another instance's model", () => {
    // Only Claude runs are loaded, but the conversation is already on Astra.
    const projection = project({
      active: astraThread,
      runs: [claudeCompleted],
      providerThreads: [
        providerThread(claudeThread, claude),
        { ...providerThread(astraThread, astra), lastRunOrdinal: 3 } as never,
      ],
    });
    expect(resolvePendingHandoff(projection, pickClaude, [])).toEqual({
      from: [{ instanceId: astra, model: undefined }],
      to: pickClaude,
    });
  });

  it("trusts a newer run over an active conversation that has not caught up", () => {
    const projection = project({
      active: claudeThread,
      runs: [claudeCompleted, handoffRun("running", { startedAt: "2026-12-12T00:01:00Z" })],
      providerThreads: [
        { ...providerThread(claudeThread, claude), lastRunOrdinal: 1 } as never,
        providerThread(astraThread, astra),
      ],
    });
    expect(resolvePendingHandoff(projection, pickAstra, [])).toBeNull();
  });

  it("shows no handoff for an account switch that shares the conversation", () => {
    const sibling = ProviderInstanceId.make("claude_other");
    const providers = [claude, sibling].map((instanceId) => ({
      instanceId,
      driver: "claudeAgent",
      continuation: { groupKey: "claude:shared" },
    })) as never;
    const projection = project({ active: claudeThread, runs: [claudeCompleted] });
    expect(
      resolvePendingHandoff(projection, { instanceId: sibling, model: "claude-opus" }, providers),
    ).toBeNull();
  });

  it("falls back to the runs when the active conversation is not loaded", () => {
    const failed = handoffRun("failed");
    expect(
      resolvePendingHandoff(
        project({ active: null, runs: [claudeCompleted, failed], providerThreads: [] }),
        pickAstra,
        [],
      ),
    ).toBeNull();
    expect(
      resolvePendingHandoff(
        project({ active: astraThread, runs: [claudeCompleted], providerThreads: [] }),
        pickAstra,
        [],
      )?.from,
    ).toEqual([pickClaude]);
  });

  // The projection moves the active pointer on any non-placeholder update, so a late update to the
  // old conversation (a background task settling, or its session released) points it back.
  it("keeps the started switch when the old conversation's update arrives last", () => {
    const providerThreadRow = (
      id: ProviderThreadId,
      instanceId: ProviderInstanceId,
      last: number,
    ) =>
      ({
        id,
        driver: instanceId === claude ? "claudeAgent" : "codex",
        providerInstanceId: instanceId,
        providerSessionId: null,
        appThreadId: v2ThreadId,
        ownerNodeId: null,
        nativeThreadRef: `native:${id}`,
        nativeConversationHeadRef: null,
        status: "not_loaded",
        firstRunOrdinal: last,
        lastRunOrdinal: last,
        handoffIds: [],
        forkedFrom: null,
        createdAt: v2Projection.updatedAt,
        updatedAt: v2Projection.updatedAt,
      }) as never;
    const update = (projection: OrchestrationV2ThreadProjection, payload: never, id: string) =>
      applyOrchestrationV2ProjectionEvent(projection, {
        id,
        type: "provider-thread.updated",
        threadId: v2ThreadId,
        occurredAt: v2Projection.updatedAt,
        payload,
      } as never)!;
    const base = {
      ...v2Projection,
      runs: [claudeCompleted],
      visibleTurnItems: [{ item: { type: "user_message" } }],
    } as unknown as OrchestrationV2ThreadProjection;
    const onClaude = update(base, providerThreadRow(claudeThread, claude, 1), "a");
    const onAstra = {
      ...update(onClaude, providerThreadRow(astraThread, astra, 2), "b"),
      runs: [claudeCompleted, handoffRun("running", { startedAt: "2026-12-12T00:01:00Z" })],
    } as unknown as OrchestrationV2ThreadProjection;
    expect(resolvePendingHandoff(onAstra, pickAstra, [])).toBeNull();
    const stale = update(onAstra, providerThreadRow(claudeThread, claude, 1), "late-a");
    expect(stale.thread.activeProviderThreadId).toBe(claudeThread);
    expect(resolvePendingHandoff(stale, pickAstra, [])).toBeNull();
    expect(resolvePendingHandoff(stale, pickClaude, [])?.from).toEqual([pickAstra]);
    // Before B starts, a queued B owns nothing yet, so the late A update changes nothing.
    const queued = {
      ...stale,
      runs: [
        claudeCompleted,
        handoffRun("queued", { contextHandoffId: null, providerThreadId: null }),
      ],
    } as unknown as OrchestrationV2ThreadProjection;
    expect(resolvePendingHandoff(queued, pickAstra, [])?.from).toEqual([pickClaude]);
  });

  it("orders queued runs by ordinal, not by list position", () => {
    const queued = (ordinal: number, instanceId: ProviderInstanceId) =>
      makeRun({
        ordinal,
        instanceId,
        model: instanceId === claude ? "claude-opus" : "gpt-astra",
        providerThreadId: null,
        status: "queued",
        startedAt: null,
      });
    const running = makeRun({
      ordinal: 2,
      instanceId: claude,
      model: "claude-opus",
      providerThreadId: claudeThread,
      status: "running",
      startedAt: "2026-12-12T00:01:00Z",
    });
    const projection = project({
      active: claudeThread,
      runs: [queued(4, astra), claudeCompleted, queued(3, claude), running],
    });
    expect(resolvePendingHandoff(projection, pickAstra, [])?.from).toEqual([pickClaude]);
    expect(resolvePendingHandoff(projection, pickClaude, [])).toBeNull();
  });
});
