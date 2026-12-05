import {
  ClaudeKeepWarmActionError,
  CommandId,
  DEFAULT_CLAUDE_HOLD_OVERRIDE_MINUTES,
  IDLE_COMPACTION_TEXT,
  MessageId,
  hasHoldAccountAlternative,
  threadAccountChoiceFor,
  threadAccountChoiceStalls,
  type ClaudeKeepWarmActionInput,
  isStalledClaudeHold,
  claudeHoldWaitStatus,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as ClaudeKeepWarm from "../provider/ClaudeKeepWarm.fork.ts";
import * as ThreadAccountService from "../usage/ThreadAccountService.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";

const HOUR_MS = 60 * 60 * 1_000;

const releaseExpiry = Effect.fn("ClaudeKeepWarmActions.releaseExpiry")(function* (
  input: ClaudeKeepWarmActionInput,
  hold: NonNullable<ClaudeKeepWarm.ClaudeKeepWarmTurn["hold"]>,
) {
  const now = yield* Clock.currentTimeMillis;
  if (input.untilReset || (!hold.usageHoldOverride && input.forMinutes === undefined)) {
    if (hold.resetUnknown || !(Date.parse(hold.resetAt) > now)) {
      return yield* new ClaudeKeepWarmActionError({
        threadId: input.threadId,
        detail: "The router has no upcoming reset time for this hold.",
      });
    }
    return hold.resetAt;
  }
  const minutes = input.forMinutes ?? DEFAULT_CLAUDE_HOLD_OVERRIDE_MINUTES;
  return DateTime.formatIso(DateTime.makeUnsafe(now + minutes * 60_000));
});

/**
 * Fork: the composer actions for a turn the quota router holds, to keep Claude's cache warm,
 * because the thread's pin waits for its account, or because its account hit a short-session cap.
 */
export const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const keepWarm = yield* ClaudeKeepWarm.ClaudeKeepWarm;
  const threadAccounts = yield* ThreadAccountService.ThreadAccounts;

  const run = Effect.fn("ClaudeKeepWarmActions.run")(function* (
    requested: ClaudeKeepWarmActionInput,
  ) {
    // `allow_fallback` is the agent-facing name; clients still send `stop_waiting`.
    const input: ClaudeKeepWarmActionInput & {
      readonly action: Exclude<ClaudeKeepWarmActionInput["action"], "allow_fallback">;
    } =
      requested.action === "allow_fallback"
        ? { ...requested, action: "stop_waiting" }
        : { ...requested, action: requested.action };
    const { threadId } = input;
    const failWith = (cause: { readonly message: string }) =>
      new ClaudeKeepWarmActionError({ threadId, detail: cause.message });
    const timed = input.forMinutes !== undefined || input.untilReset === true;
    if (
      (timed && input.action !== "release") ||
      (input.forMinutes !== undefined && input.untilReset)
    ) {
      return yield* failWith({ message: "Use either forMinutes or untilReset on release." });
    }
    const stalled = yield* keepWarm.find(threadId);
    const hold = stalled?.turn.hold;
    if (
      hold !== undefined &&
      (input.action === "release" || input.action === "pause") &&
      claudeHoldWaitStatus(hold) === "waiting"
    ) {
      return yield* failWith({
        message:
          "The cache is still warm and the router cannot refresh it. Wait or switch to an account with quota.",
      });
    }
    // Older clients use release as an alias for allowing fallback on a waiting pin.
    if (
      input.action === "release" &&
      (hold?.accountSpent ||
        hold?.releaseBlocked ||
        (hold?.kind === "pin" &&
          hold.waitingForAccount &&
          !hold.paced &&
          !hold.protectedReserve &&
          hold.reason === undefined)) &&
      (hold.kind !== "pin" || hold.usageHoldOverride || !hold.waitingForAccount)
    ) {
      return yield* failWith({
        message: hold.accountSpent
          ? "The held account is out of quota. Wait or switch to another account with quota."
          : "The router cannot run this request now. Wait or switch to another account with quota.",
      });
    }
    if (
      stalled?.turn.hold.usageHoldOverride &&
      (input.action === "release" || input.action === "restore")
    ) {
      const { session, turn } = stalled;
      const restoring = input.action === "restore";
      if (!keepWarm.overrideUsageHold) {
        return yield* new ClaudeKeepWarmActionError({
          threadId,
          detail: "The router's usage hold override is unavailable.",
        });
      }
      if ((turn.hold.released === true) !== restoring) {
        return yield* new ClaudeKeepWarmActionError({
          threadId,
          detail: restoring
            ? "This usage hold has no active override."
            : "This usage hold is already overridden.",
        });
      }
      if (restoring) {
        yield* keepWarm.overrideUsageHold(turn, null).pipe(Effect.mapError(failWith));
        yield* session.restore(turn);
        return;
      }
      const overrideUntil = yield* releaseExpiry(input, turn.hold);
      // Mark before the request can wake and finish the turn.
      yield* session.show(turn, { ...turn.hold, released: true, overrideUntil });
      yield* keepWarm.overrideUsageHold(turn, overrideUntil).pipe(
        Effect.tapError(() => session.restore(turn, true)),
        Effect.mapError(failWith),
      );
      return;
    }
    if (stalled?.turn.hold.kind === "pin" && stalled.turn.hold.released !== true) {
      if (timed)
        return yield* failWith({ message: "This router cannot override this usage hold." });
      return yield* runPinHold(input, stalled, failWith);
    }
    if (input.action === "stop_waiting") {
      return yield* new ClaudeKeepWarmActionError({
        threadId,
        detail: "This thread is not waiting for its chosen account.",
      });
    }
    // A released hold only takes `restore`; a live one takes everything else.
    if (
      stalled === null ||
      (stalled.turn.hold.released === true) !== (input.action === "restore")
    ) {
      return yield* new ClaudeKeepWarmActionError({
        threadId,
        detail:
          input.action === "restore"
            ? "This thread has no active usage hold override."
            : "The quota router is no longer holding this thread.",
      });
    }
    const { session, turn } = stalled;
    switch (input.action) {
      case "release": {
        const until = yield* releaseExpiry(input, turn.hold);
        // Marked first: the released request's response can end the notice before the router
        // answers, and an ended notice can no longer take the mark.
        yield* session.show(turn, { ...turn.hold, released: true, overrideUntil: until });
        yield* keepWarm.release(turn.session, until).pipe(
          Effect.tapError(() => session.restore(turn, true)),
          Effect.mapError(failWith),
        );
        return;
      }
      case "switch":
        yield* keepWarm
          .release(turn.session, turn.hold.resetAt, true)
          .pipe(Effect.mapError(failWith));
        yield* session.show(turn, null);
        return;
      case "restore":
        yield* keepWarm.release(turn.session, null).pipe(Effect.mapError(failWith));
        yield* session.restore(turn);
        return;
      case "pause":
        yield* session.pause(turn, turn.hold).pipe(Effect.mapError(failWith));
        return;
      case "compact": {
        if (turn.hold.accountSpent || turn.hold.releaseBlocked || !isStalledClaudeHold(turn.hold)) {
          return yield* failWith({
            message:
              "The router cannot run a compaction on the held account. Switch accounts or pause instead.",
          });
        }
        // No release: the proxy sends the compaction itself unheld to the warm account, which
        // reads the cache, and ends the stopped turn's hold. The held request never reached
        // Anthropic, so stopping loses no work. The small compacted context can move accounts.
        const compactId = `keep-warm-compact:${turn.runId}`;
        // Queue maintenance before releasing the turn, so a child wake cannot win the gap.
        yield* Effect.forEach(
          [
            {
              type: "message.dispatch",
              commandId: CommandId.make(compactId),
              messageId: MessageId.make(compactId),
              threadId,
              text: IDLE_COMPACTION_TEXT,
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "user",
              creationSource: "server",
            },
            {
              type: "message.dispatch",
              commandId: CommandId.make(`keep-warm-continue:${turn.runId}`),
              messageId: MessageId.make(`keep-warm-continue:${turn.runId}`),
              threadId,
              afterCompactionMessageId: MessageId.make(compactId),
              text: "Continue where you left off.",
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "user",
              creationSource: "server",
            },
            {
              type: "run.interrupt",
              commandId: CommandId.make(`${compactId}:stop`),
              threadId,
              runId: turn.runId,
              preserveDelegatedTasks: true,
              reason: "Stopped to compact and continue on an account with quota.",
            },
          ] as const,
          (command) => orchestrator.dispatch(command).pipe(Effect.mapError(failWith)),
          { discard: true },
        );
      }
    }
  });

  // The router re-places a held request as soon as its pin changes, so nothing here stops the turn.
  const runPinHold = Effect.fn("ClaudeKeepWarmActions.runPinHold")(function* (
    input: ClaudeKeepWarmActionInput,
    stalled: NonNullable<Effect.Success<ReturnType<typeof keepWarm.find>>>,
    failWith: (cause: { readonly message: string }) => ClaudeKeepWarmActionError,
  ) {
    const { threadId } = input;
    const { session, turn } = stalled;
    const refuse = (detail: string) =>
      Effect.fail(new ClaudeKeepWarmActionError({ threadId, detail }));
    // The router holds any standard thread on a capped account, pinned or not.
    const capped = turn.hold.reason === "short_cap";
    const heldAccount = turn.hold.account ?? "This account";
    switch (input.action) {
      case "release":
      case "stop_waiting": {
        // Only a waiting pin can fall back; an override router lifts the other holds itself.
        if (
          turn.hold.usageHoldOverride &&
          (turn.hold.protectedReserve || capped || !turn.hold.waitingForAccount)
        ) {
          return yield* refuse("Use release to override this usage hold.");
        }
        if (turn.hold.protectedReserve) {
          return yield* refuse(
            `The router's usage reserve is holding ${heldAccount}. This router cannot run this held request now. Choose another account or pause until reset.`,
          );
        }
        if (capped) {
          return yield* refuse(
            `${heldAccount} reached its short-session cap, which holds this thread whether or not it waits for the account. Switch accounts or pause until it resets instead.`,
          );
        }
        if (!turn.hold.waitingForAccount) {
          return yield* refuse(
            `The pin does not wait for ${heldAccount}. Choose another account or pause until the hold ends.`,
          );
        }
        const account = turn.hold.account;
        if (account === undefined) {
          return yield* refuse("The router did not say which account this thread waits for.");
        }
        const { thread } = yield* orchestrator
          .getThreadRecords(threadId, [])
          .pipe(Effect.mapError(failWith));
        const modelSelection = thread.modelSelection;
        const state = yield* threadAccounts
          .state({ threadId, modelSelection })
          .pipe(Effect.mapError(failWith));
        const now = yield* Clock.currentTimeMillis;
        const switchExplicitly =
          "This conversation is bound to its account. Use Switch account to confirm a move that may drop earlier thinking.";
        if (state?.owner) return yield* refuse(switchExplicitly);
        if (!hasHoldAccountAlternative(state, account, modelSelection.model, now)) {
          return yield* refuse(
            "No other account is available for automatic fallback. Choose another account or pause until reset.",
          );
        }
        // Restore the wait after the reset, or after an hour when the router has no reset time.
        const stallResumesAt = turn.hold.resetUnknown
          ? DateTime.formatIso(DateTime.makeUnsafe(now + HOUR_MS))
          : turn.hold.resetAt;
        // Stopping the wait keeps the thread's own choice: a router pin T3 did not set, or one left
        // from an earlier choice, must not replace it (2026-12-03). A stop already in force keeps
        // its scheduled resume, and a choice that never waited stays that way.
        const chosen = threadAccountChoiceFor(thread.accountChoice, modelSelection.instanceId);
        const resumesAt =
          chosen === null || threadAccountChoiceStalls(chosen, now)
            ? stallResumesAt
            : chosen.stallResumesAt;
        yield* threadAccounts
          .set({
            threadId,
            account: chosen ? (yield* threadAccounts.describeChoice(chosen)).account : account,
            stall: false,
            ...(resumesAt === undefined ? {} : { stallResumesAt: resumesAt }),
          })
          .pipe(
            // The agent's dropThinking confirmation has no place here; the picker asks for it.
            Effect.mapError((error) =>
              error.requiresDropThinking === true
                ? new ClaudeKeepWarmActionError({
                    threadId,
                    detail: switchExplicitly,
                  })
                : failWith(error),
            ),
          );
        return;
      }
      case "pause":
        if (turn.hold.resetUnknown === true) {
          return yield* refuse(
            "The router does not know when this account resets. You can switch accounts.",
          );
        }
        yield* session.pause(turn, turn.hold).pipe(Effect.mapError(failWith));
        return;
      case "switch":
        return yield* refuse(
          "Choose the account to switch to: pick one in the account picker, or pass `account`.",
        );
      case "restore":
        return yield* refuse(
          capped || turn.hold.paced || turn.hold.protectedReserve
            ? "This thread's hold was not released."
            : "This thread waits for its chosen account; it was not released.",
        );
      case "compact":
        return yield* refuse(
          capped
            ? `${heldAccount} reached its short-session cap, so a compaction would wait too. Switch accounts or pause until it resets instead.`
            : turn.hold.protectedReserve
              ? "The router's usage reserve would hold a compaction too. Choose another account or pause until reset."
              : turn.hold.paced
                ? `${heldAccount} is ahead of its usage pace, so a compaction would wait too. Switch accounts or pause until it is back on pace instead.`
                : "This thread waits for its chosen account, which is out, so a compaction would wait too. Switch accounts or allow fallback until reset instead.",
        );
    }
  });

  return { run };
});
