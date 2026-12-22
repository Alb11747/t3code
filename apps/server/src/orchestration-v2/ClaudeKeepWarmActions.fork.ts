import {
  ClaudeKeepWarmAccountReleaseError,
  ClaudeKeepWarmActionError,
  CommandId,
  IDLE_COMPACTION_TEXT,
  MessageId,
  hasHoldAccountAlternative,
  stalledOnUsedUpAccount,
  threadAccountChoiceFor,
  threadAccountChoiceStalls,
  waitsForPinnedAccount,
  type ClaudeKeepWarmAccountReleaseInput,
  type ClaudeKeepWarmAccountReleaseResult,
  type ClaudeKeepWarmActionInput,
  type ClaudeKeepWarmHold,
  type ThreadId,
  type UsageLimitSourceAccount,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as ClaudeKeepWarm from "../provider/ClaudeKeepWarm.fork.ts";
import * as ThreadAccountService from "../usage/ThreadAccountService.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";

const HOUR_MS = 60 * 60 * 1_000;
// The router applies its own switch only at a new user prompt, never to a waiting tool result.
const CHOOSE_SWITCH_ACCOUNT =
  "Choose the account to switch to: pick one in the account picker, or pass `account`.";

const releaseExpiry = Effect.fn("ClaudeKeepWarmActions.releaseExpiry")(function* (
  input: ClaudeKeepWarmActionInput,
  hold: NonNullable<ClaudeKeepWarm.ClaudeKeepWarmTurn["hold"]>,
) {
  const now = yield* Clock.currentTimeMillis;
  if (input.permanent) return hold.resetAt;
  if (input.expiresAt !== undefined) {
    if (Date.parse(input.expiresAt) > now) return input.expiresAt;
    return yield* new ClaudeKeepWarmActionError({
      threadId: input.threadId,
      detail: "Choose a future expiry.",
    });
  }
  if (input.forMinutes === undefined) {
    if (hold.resetUnknown || !(Date.parse(hold.resetAt) > now)) {
      return yield* new ClaudeKeepWarmActionError({
        threadId: input.threadId,
        detail: "The router has no upcoming reset time for this hold.",
      });
    }
    return hold.resetAt;
  }
  const minutes = input.forMinutes;
  return DateTime.formatIso(DateTime.makeUnsafe(now + minutes * 60_000));
});

/**
 * Fork: the composer actions for a turn the quota router holds, to keep Claude's cache warm,
 * because the thread's pin waits for its account, or because its account hit a short-session cap.
 */
export const hasReleaseOptions = (input: ClaudeKeepWarmActionInput) =>
  [
    input.forMinutes,
    input.untilReset,
    input.permanent,
    input.expiresAt,
    input.tier,
    input.maxUsedPercent,
    input.scope,
    input.requestId,
  ].some((value) => value !== undefined);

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
    const timed = hasReleaseOptions(input);
    if (input.requestId && input.forMinutes !== undefined)
      return yield* failWith({
        message: "Use an absolute expiresAt instead of forMinutes with a retry request ID.",
      });
    if (
      (timed && input.action !== "release") ||
      [
        input.permanent === true,
        input.untilReset === true,
        input.forMinutes !== undefined,
        input.expiresAt !== undefined,
      ].filter(Boolean).length > 1 ||
      (input.scope !== undefined && input.maxUsedPercent === undefined)
    )
      return yield* failWith({
        message: "Choose one release expiry. A usage scope requires a percentage.",
      });
    const threadSessions = orchestrator.getThreadRecords(threadId, ["attempts"]).pipe(
      Effect.map(({ attempts }) => attempts.flatMap((attempt) => attempt.nativeThreadId ?? [])),
      Effect.mapError(failWith),
    );
    const stalled = yield* keepWarm.find(threadId);
    // Between turns no hold is shown, but a release still covers the next turn.
    if (stalled === null && input.action === "restore" && keepWarm.endReleases) {
      const ended = yield* keepWarm
        .endReleases(yield* threadSessions)
        .pipe(Effect.mapError(failWith));
      if (ended > 0) return;
      return yield* failWith({ message: "Run now is not on for this thread." });
    }
    if (
      stalled &&
      (stalled.turn.hold.activeRelease ||
        stalled.turn.hold.usageHoldOverride ||
        stalled.turn.hold.kind !== "pin") &&
      (input.action === "release" || input.action === "restore")
    ) {
      if (
        !stalled.turn.hold.usageHoldOverride &&
        (input.tier || input.maxUsedPercent !== undefined)
      )
        return yield* failWith({ message: "The router does not support usage overrides." });
      const { session, turn } = stalled;
      const restoring = input.action === "restore";
      if (!keepWarm.overrideUsageHold) {
        return yield* new ClaudeKeepWarmActionError({
          threadId,
          detail: "The router's usage hold override is unavailable.",
        });
      }
      if (!!(turn.hold.released || turn.hold.activeRelease) !== restoring) {
        return yield* new ClaudeKeepWarmActionError({
          threadId,
          detail: restoring
            ? "This usage hold has no active override."
            : "This usage hold is already overridden.",
        });
      }
      if (restoring) {
        yield* keepWarm
          .overrideUsageHold(turn, null, undefined, yield* threadSessions)
          .pipe(Effect.mapError(failWith));
        if (turn.hold.activeRelease) {
          const {
            activeRelease: _active,
            maxUsedPercent: _max,
            scope: _scope,
            ...wait
          } = turn.hold;
          yield* session.show(turn, wait);
        } else yield* session.restore(turn);
        return;
      }
      const overrideUntil = yield* releaseExpiry(input, turn.hold);
      // The reply can end the turn before management returns. Roll the mark back on refusal.
      const mark = {
        ...turn.hold,
        released: true,
        ...(input.permanent ? { permanent: true as const } : { overrideUntil }),
        ...(turn.hold.usageHoldOverride ? { tier: input.tier ?? "full" } : {}),
        ...(input.maxUsedPercent === undefined
          ? {}
          : { maxUsedPercent: input.maxUsedPercent, scope: input.scope ?? "account" }),
      };
      yield* session.show(turn, mark);
      const confirmed = yield* keepWarm
        .overrideUsageHold(turn, overrideUntil, {
          ...input,
          requestId: input.requestId ?? (yield* ClaudeKeepWarm.newRequestId),
        })
        .pipe(
          Effect.tapError(() => session.restore(turn, true)),
          Effect.mapError(failWith),
        );
      if (confirmed && Date.parse(confirmed) !== Date.parse(overrideUntil))
        yield* session.show(turn, { ...mark, overrideUntil: confirmed });
      return;
    }
    if (stalled?.turn.hold.kind === "pin" && stalled.turn.hold.released !== true) {
      if (
        timed ||
        (input.action === "release" &&
          !stalled.turn.hold.protectedReserve &&
          !stalled.turn.hold.reason)
      )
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
            ? "This thread's turn was not released from keep-warm holds."
            : "This thread is no longer held to keep Claude's prompt cache warm.",
      });
    }
    const { session, turn } = stalled;
    switch (input.action) {
      case "release":
        return yield* failWith({ message: "The router does not support reset-scoped releases." });
      case "switch":
        return yield* failWith({ message: CHOOSE_SWITCH_ACCOUNT });
      case "restore":
        yield* keepWarm.release(turn.session, null).pipe(Effect.mapError(failWith));
        yield* session.restore(turn);
        return;
      case "pause":
        yield* session.pause(turn, turn.hold).pipe(Effect.mapError(failWith));
        return;
      case "compact": {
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
    const reserved = turn.hold.protectedReserve || turn.hold.routerReason === "worker_cap";
    const heldAccount = turn.hold.account ?? "This account";
    switch (input.action) {
      case "release":
      case "stop_waiting": {
        // Only a waiting pin can fall back; an override router lifts the other holds itself.
        if (turn.hold.usageHoldOverride && (reserved || capped || !turn.hold.waitingForAccount)) {
          return yield* refuse("Use release to override this usage hold.");
        }
        if (reserved) {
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
        return yield* threadAccounts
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
        return yield* refuse(CHOOSE_SWITCH_ACCOUNT);
      case "restore":
        return yield* refuse(
          capped || reserved
            ? "This thread's hold was not released."
            : "This thread waits for its chosen account; it was not released.",
        );
      case "compact":
        return yield* refuse(
          capped
            ? `${heldAccount} reached its short-session cap, so a compaction would wait too. Switch accounts or pause until it resets instead.`
            : reserved
              ? "The router's usage reserve would hold a compaction too. Choose another account or pause until reset."
              : "This thread waits for its chosen account, which is out, so a compaction would wait too. Switch accounts or allow fallback until reset instead.",
        );
    }
  });

  // Run now for one hub account: per-turn `release`, so each turn keeps its own reset and checks.
  // Only live held turns qualify, so no idle thread wakes, and nothing account-wide persists.
  const releaseAccount = Effect.fn("ClaudeKeepWarmActions.releaseAccount")(function* (
    input: ClaudeKeepWarmAccountReleaseInput,
  ) {
    if (!keepWarm.refresh)
      return yield* new ClaudeKeepWarmAccountReleaseError({
        detail: "Keep-warm control is unavailable.",
      });
    // Holds shown in clients can be up to a poll old; act only on what the routers report now.
    const { read, turns: held } = yield* keepWarm.refresh;
    if (!read.includes(input.sourceId))
      return yield* new ClaudeKeepWarmAccountReleaseError({
        detail: "Could not read this hub's held requests. Nothing was released.",
      });
    // Agents name accounts by email; the routing view by the router's alias.
    const named = input.account.toLowerCase();
    const turns = held.filter(
      ({ hub, hold }) =>
        hub?.sourceId === input.sourceId &&
        (hub.alias === input.account || hold.account?.toLowerCase() === named),
    );
    const now = yield* Clock.currentTimeMillis;
    // One read serves every turn: they wait on the same hub's account.
    let accounts: ReadonlyArray<UsageLimitSourceAccount> | undefined;
    const usedUp = Effect.fnUntraced(
      function* (threadId: ThreadId, hold: ClaudeKeepWarmHold) {
        if (hold.kind === "pin") return false;
        const { modelSelection } = (yield* orchestrator.getThreadRecords(threadId, [])).thread;
        accounts ??= (yield* threadAccounts.state({ threadId, modelSelection }))?.accounts ?? [];
        return stalledOnUsedUpAccount(hold, accounts, modelSelection.model, now);
      },
      Effect.orElseSucceed(() => false),
    );
    const released: Array<ThreadId> = [];
    const skipped: Array<{ threadId: ThreadId; reason: string }> = [];
    const failed: Array<{ threadId: ThreadId; detail: string }> = [];
    for (const { threadId, hold } of turns) {
      if (hold.released || hold.activeRelease) {
        skipped.push({ threadId, reason: "Already released." });
        continue;
      }
      if (waitsForPinnedAccount(hold)) {
        skipped.push({
          threadId,
          reason: "This pin waits for its spent account. Allow fallback or switch it instead.",
        });
        continue;
      }
      if (hold.kind === "pin" && !hold.usageHoldOverride) {
        skipped.push({
          threadId,
          reason: "The router cannot override this hold without changing the thread's account.",
        });
        continue;
      }
      if (yield* usedUp(threadId, hold)) {
        skipped.push({
          threadId,
          reason:
            "This account is at its limit. Running now would move the thread and rewrite its cache. Switch its account or wait for the reset.",
        });
        continue;
      }
      const { sourceId: _source, account: _account, ...options } = input;
      const outcome = yield* run({ threadId, action: "release", ...options }).pipe(Effect.result);
      if (outcome._tag === "Success") released.push(threadId);
      else failed.push({ threadId, detail: outcome.failure.detail });
    }
    return {
      sourceId: input.sourceId,
      account: input.account,
      released,
      skipped,
      failed,
    } satisfies ClaudeKeepWarmAccountReleaseResult;
  });

  return { run, releaseAccount };
});
