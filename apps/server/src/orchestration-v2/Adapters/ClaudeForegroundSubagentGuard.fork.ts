import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import type * as Scope from "effect/Scope";

/**
 * Router rule 1.7: a root blocked in a foreground Agent call sends no request, so its cache goes
 * cold. Just before it expires, T3 moves the foreground subagents to the background (Ctrl+B).
 * Later blocking waits on a background task (TaskOutput, Monitor) are not covered.
 */

// How long the move may take; a move still unanswered then is only logged.
export const FOREGROUND_MOVE_BUDGET_MS = 30_000;

/** 5 minutes before a 1-hour cache expires, 2 minutes before a 5-minute one. */
export function foregroundMoveAt(expiresAtMs: number, ttlMs: number | undefined): number {
  return expiresAtMs - (ttlMs !== undefined && ttlMs <= 5 * 60_000 ? 2 * 60_000 : 5 * 60_000);
}

export interface ForegroundSubagentGuardSession {
  /** The root's latest prompt cache expiry and TTL, or undefined when unknown or no turn runs. */
  readonly rootCache: Effect.Effect<
    { readonly expiresAt: string; readonly ttlMs?: number } | undefined
  >;
  /** Whether the active turn has a running foreground subagent of the root. */
  readonly hasForeground: Effect.Effect<boolean>;
  /** Moves the root's foreground subagents, waiting until `deadlineMs`. */
  readonly move: (deadlineMs: number) => Effect.Effect<void>;
}

/**
 * One timer per session, armed whenever a root request reports its cache expiry. A root request
 * since arming means the root is not blocked and its cache is fresh, so the timer re-arms instead.
 */
export const makeForegroundSubagentGuard = (
  scope: Scope.Scope,
  session: ForegroundSubagentGuardSession,
) => {
  let armed: { readonly expiresAt: string; readonly fiber: Fiber.Fiber<void> } | null = null;

  const fire = Effect.fnUntraced(function* (expiresAt: string) {
    // A later root request re-armed for its own expiry.
    if ((yield* session.rootCache)?.expiresAt !== expiresAt) return;
    if (!(yield* session.hasForeground)) return;
    yield* session.move((yield* Clock.currentTimeMillis) + FOREGROUND_MOVE_BUDGET_MS);
  });

  /** Arms the timer for the root's current cache expiry; call after each root request. */
  const observe = Effect.fnUntraced(function* () {
    const cache = yield* session.rootCache;
    if (cache === undefined) return;
    if (armed?.expiresAt === cache.expiresAt && armed.fiber.pollUnsafe() === undefined) return;
    if (armed !== null) yield* Fiber.interrupt(armed.fiber);
    const expiresAtMs = Date.parse(cache.expiresAt);
    if (!Number.isFinite(expiresAtMs)) {
      armed = null;
      return;
    }
    const delayMs = Math.max(
      0,
      foregroundMoveAt(expiresAtMs, cache.ttlMs) - (yield* Clock.currentTimeMillis),
    );
    const fiber = yield* Effect.sleep(Duration.millis(delayMs)).pipe(
      Effect.andThen(fire(cache.expiresAt)),
      Effect.catchCause((cause) =>
        Effect.logWarning("orchestration-v2.claude-foreground-subagent-guard-failed", { cause }),
      ),
      Effect.forkIn(scope),
    );
    armed = { expiresAt: cache.expiresAt, fiber };
  });

  return { observe };
};
