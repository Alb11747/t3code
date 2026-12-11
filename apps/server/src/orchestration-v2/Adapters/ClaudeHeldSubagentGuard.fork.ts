import type { ClaudeHeldSubagentMove, ClaudeKeepWarmHold } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import type * as Scope from "effect/Scope";

/**
 * Router rule 1.7: a parent blocked in a foreground Agent call whose native subagent the quota
 * router holds or stalls gets nothing that keeps its own prompt cache warm. Before the parent's
 * cache expires, T3 moves the subagent to the background (Claude Code's Ctrl+B), so the parent's
 * Agent call returns and its next request reuses the cache while the subagent keeps waiting.
 */

// How long the move may take before T3 counts it as failed and restarts the turn instead.
export const HELD_SUBAGENT_MOVE_BUDGET_MS = 30_000;

/** When to move: 5 minutes before a 1-hour cache expires, 2 minutes before a 5-minute one. */
export function heldSubagentActAt(input: {
  readonly expiresAtMs: number | undefined;
  readonly ttlMs: number | undefined;
  readonly nowMs: number;
}): number {
  // Unknown expiry: a verified foreground wait on a held subagent has no safe delay.
  if (input.expiresAtMs === undefined || !Number.isFinite(input.expiresAtMs)) return input.nowMs;
  const marginMs = input.ttlMs !== undefined && input.ttlMs <= 5 * 60_000 ? 2 * 60_000 : 5 * 60_000;
  return Math.max(input.nowMs, input.expiresAtMs - marginMs);
}

/** The earlier of the turn's own reading and the router's entry, when both are known. */
export const earlierExpiry = (left: number | undefined, right: number | undefined) =>
  left === undefined ? right : right === undefined ? left : Math.min(left, right);

// A `/name` in model-facing text can expand a Claude skill; titles are the agent's own words.
const safeTitle = (title: string | undefined) =>
  title === undefined || title.trim() === "" ? undefined : title.replaceAll("/", " ").trim();

// The router names the waiting conversation, not which subagent, so only the move names one.
const describeWait = (move: ClaudeHeldSubagentMove) => {
  const state = move.kind === "stall" ? "stalled" : "held";
  const where = move.account === undefined ? "" : ` on ${move.account}`;
  const why = move.reason === undefined ? "" : ` (${move.reason})`;
  return `the quota router ${state} a subagent of this thread${where}${why}`;
};

const movedSubject = (move: ClaudeHeldSubagentMove) => {
  const title = safeTitle(move.description);
  return title === undefined ? "the foreground subagent" : `the foreground subagent "${title}"`;
};

/** The informational note a parent gets after a move; nothing depends on it being read. */
export const heldSubagentNoteText = (move: ClaudeHeldSubagentMove) =>
  `[T3: ${describeWait(move)}. To keep your prompt cache from expiring, T3 moved ${movedSubject(move)} to the background; it keeps running and will report through a task notification. Don't wait on it synchronously.]`;

/** The message of the restart T3 sends when it could not move the subagent. */
export const heldSubagentRestartText = (move: ClaudeHeldSubagentMove) =>
  `[T3: ${describeWait(move)}. T3 could not move ${movedSubject(move)} to the background, so it stopped this turn to keep your prompt cache from expiring. Start the subagent again in the background (run_in_background: true), or continue it with SendMessage to the id in the restart note, and do not block on it.]`;

const capitalized = (text: string) => text.charAt(0).toUpperCase() + text.slice(1);

/** The visible notice on the parent's turn. */
export const describeHeldSubagentMove = (move: ClaudeHeldSubagentMove) =>
  move.outcome === "moved"
    ? `${capitalized(describeWait(move))}. T3 moved ${movedSubject(move)} to the background to keep this thread's prompt cache warm.`
    : `${capitalized(describeWait(move))}. T3 could not move ${movedSubject(move)} to the background and restarts this turn to keep its prompt cache warm.`;

/** Whether two holds name the same subagent-only wait (or both are root waits). */
export const sameSubagentWait = (left: ClaudeKeepWarmHold, right: ClaudeKeepWarmHold) =>
  left.subagentWait?.kind === right.subagentWait?.kind &&
  left.subagentWait?.account === right.subagentWait?.account &&
  left.subagentWait?.reason === right.subagentWait?.reason;

export interface HeldSubagentForeground {
  readonly taskId: string;
  readonly toolUseId: string;
  readonly title: string | undefined;
}

export interface HeldSubagentGuardTurn {
  readonly providerTurnId: string;
  /** The hold the latest router poll showed, while this turn is still the active one. */
  readonly currentHold: Effect.Effect<ClaudeKeepWarmHold | null>;
  /** Running foreground subagents launched by the root. */
  readonly foreground: Effect.Effect<ReadonlyArray<HeldSubagentForeground>>;
  /** The root's cache expiry and TTL from its latest request, and the router's entry. */
  readonly expiry: Effect.Effect<{
    readonly expiresAtMs: number | undefined;
    readonly ttlMs: number | undefined;
  }>;
  /** Moves the foreground subagents, waiting until `deadlineMs`; returns the moved task ids. */
  readonly move: (deadlineMs: number) => Effect.Effect<ReadonlySet<string>>;
  readonly report: (move: ClaudeHeldSubagentMove) => Effect.Effect<void>;
}

/**
 * One timer per root turn, armed by router polls that show a subagent-only wait. It rechecks the
 * turn, the wait and the foreground subagents when it fires, so a stale timer does nothing.
 */
export const makeHeldSubagentGuard = (scope: Scope.Scope) => {
  let armed: { readonly providerTurnId: string; readonly fiber: Fiber.Fiber<void> } | null = null;
  // Subagents already reported in the current turn: each is moved, or restarted, once.
  let handled: { readonly providerTurnId: string; readonly toolUseIds: Set<string> } | null = null;

  const act = Effect.fnUntraced(function* (turn: HeldSubagentGuardTurn) {
    const hold = yield* turn.currentHold;
    const wait = hold?.subagentWait;
    if (hold === null || wait === undefined) return;
    if (handled?.providerTurnId !== turn.providerTurnId)
      handled = { providerTurnId: turn.providerTurnId, toolUseIds: new Set() };
    const done = handled.toolUseIds;
    const foreground = (yield* turn.foreground).filter((subagent) => !done.has(subagent.toolUseId));
    if (foreground.length === 0) return;
    for (const subagent of foreground) done.add(subagent.toolUseId);
    const moved = yield* turn.move((yield* Clock.currentTimeMillis) + HELD_SUBAGENT_MOVE_BUDGET_MS);
    for (const subagent of foreground) {
      yield* turn.report({
        outcome: moved.has(subagent.taskId) ? "moved" : "failed",
        toolUseId: subagent.toolUseId,
        ...(subagent.title === undefined ? {} : { description: subagent.title }),
        kind: wait.kind,
        ...((wait.account ?? hold.account) === undefined
          ? {}
          : { account: wait.account ?? hold.account }),
        ...(wait.reason === undefined ? {} : { reason: wait.reason }),
        ...(hold.resetUnknown ? {} : { resetAt: hold.resetAt }),
      });
    }
  });

  const observe = Effect.fnUntraced(function* (
    turn: HeldSubagentGuardTurn,
    hold: ClaudeKeepWarmHold | null,
  ) {
    if (hold?.subagentWait === undefined) return;
    // A fired timer arms again: a later subagent of the same turn can be held too.
    if (armed?.providerTurnId === turn.providerTurnId && armed.fiber.pollUnsafe() === undefined)
      return;
    if (armed !== null) yield* Fiber.interrupt(armed.fiber);
    const { expiresAtMs, ttlMs } = yield* turn.expiry;
    const nowMs = yield* Clock.currentTimeMillis;
    const actAt = heldSubagentActAt({ expiresAtMs, ttlMs, nowMs });
    const fiber = yield* Effect.sleep(Duration.millis(actAt - nowMs)).pipe(
      Effect.andThen(act(turn)),
      Effect.catchCause((cause) =>
        Effect.logWarning("orchestration-v2.claude-held-subagent-guard-failed", { cause }),
      ),
      Effect.forkIn(scope),
    );
    armed = { providerTurnId: turn.providerTurnId, fiber };
  });

  return { observe };
};
