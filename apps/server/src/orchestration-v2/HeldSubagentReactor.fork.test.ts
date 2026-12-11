import { describe, expect, it } from "@effect/vitest";
import {
  type ClaudeHeldSubagentMove,
  EventId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ServerCommand,
  ProviderTurnId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import {
  heldSubagentActAt,
  heldSubagentNoteText,
  heldSubagentRestartText,
} from "./Adapters/ClaudeHeldSubagentGuard.fork.ts";
import * as HeldSubagentReactor from "./HeldSubagentReactor.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const threadId = ThreadId.make("parent-thread");
const runId = RunId.make("run-parent");
const at = DateTime.makeUnsafe(Date.parse("2026-12-10T01:00:00.000Z"));

const move = (outcome: ClaudeHeldSubagentMove["outcome"]): ClaudeHeldSubagentMove => ({
  outcome,
  toolUseId: "toolu-held",
  description: "Run /deploy checks",
  kind: "stall",
  account: "max@example.com",
});

const noticeEvent = (
  heldSubagent: ClaudeHeldSubagentMove,
): Extract<OrchestrationV2DomainEvent, { type: "turn-item.updated" }> =>
  ({
    id: EventId.make("event-held"),
    type: "turn-item.updated",
    threadId,
    runId,
    occurredAt: at,
    payload: {
      id: TurnItemId.make("item-held"),
      threadId,
      runId,
      providerTurnId: ProviderTurnId.make("provider-turn-parent"),
      type: "system_notice",
      status: "completed",
      message: "moved",
      heldSubagent,
    },
  }) as unknown as Extract<OrchestrationV2DomainEvent, { type: "turn-item.updated" }>;

const dispatches = (outcome: ClaudeHeldSubagentMove["outcome"], runStatus: string) =>
  Effect.gen(function* () {
    const commands: Array<OrchestrationV2ServerCommand> = [];
    const layer = HeldSubagentReactor.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(Orchestrator.OrchestratorV2)({
            dispatch: (command) =>
              Effect.sync(() => {
                commands.push(command);
                return { sequence: 1, storedEvents: [] };
              }),
          }),
          Layer.mock(ProjectionStore.ProjectionStoreV2)({
            getThreadRecords: () =>
              Effect.succeed({ runs: [{ id: runId, status: runStatus }] } as never),
          }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const reactor = yield* HeldSubagentReactor.HeldSubagentReactor;
      // A repeated event dispatches the same command id, which the receipt store dedupes.
      yield* reactor.handle(noticeEvent(move(outcome)));
    }).pipe(Effect.provide(layer));
    return commands;
  });

describe("held subagent guard (router rule 1.7)", () => {
  it("acts 5 minutes before a 1-hour cache, 2 before a 5-minute one, at once when unknown or late", () => {
    const nowMs = 0;
    expect(heldSubagentActAt({ expiresAtMs: 3_600_000, ttlMs: 3_600_000, nowMs })).toBe(3_300_000);
    expect(heldSubagentActAt({ expiresAtMs: 300_000, ttlMs: 300_000, nowMs })).toBe(180_000);
    expect(heldSubagentActAt({ expiresAtMs: undefined, ttlMs: undefined, nowMs: 5 })).toBe(5);
    expect(heldSubagentActAt({ expiresAtMs: 3_600_000, ttlMs: 3_600_000, nowMs: 3_590_000 })).toBe(
      3_590_000,
    );
  });

  it("keeps slash commands out of the model-facing text", () => {
    for (const text of [
      heldSubagentNoteText(move("moved")),
      heldSubagentRestartText(move("failed")),
    ]) {
      expect(text).not.toContain("/deploy");
      expect(text).toContain("max@example.com");
    }
  });

  it.effect("steers an informational note into the parent after a move", () =>
    Effect.gen(function* () {
      const commands = yield* dispatches("moved", "running");
      expect(commands).toMatchObject([
        {
          type: "message.dispatch",
          commandId: "server:held-subagent:parent-thread:run-parent:toolu-held",
          threadId,
          text: heldSubagentNoteText(move("moved")),
          dispatchMode: { type: "steer_active", targetRunId: runId },
          createdBy: "agent",
          creationSource: "server",
        },
      ]);
    }),
  );

  it.effect("restarts the parent's turn once when the move failed", () =>
    Effect.gen(function* () {
      const commands = yield* dispatches("failed", "running");
      expect(commands).toMatchObject([
        {
          commandId: "server:held-subagent-restart:parent-thread:run-parent",
          text: heldSubagentRestartText(move("failed")),
          dispatchMode: { type: "restart_active", targetRunId: runId },
        },
      ]);
    }),
  );

  it.effect.each(["completed", "interrupted"] as const)(
    "sends nothing once the parent's run is %s",
    (status) =>
      Effect.gen(function* () {
        expect(yield* dispatches("moved", status)).toEqual([]);
        expect(yield* dispatches("failed", status)).toEqual([]);
      }),
  );
});
