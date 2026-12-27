import {
  ClaudeKeepWarmAccountReleaseError,
  ClaudeKeepWarmActionError,
  ROUTER_WORK_QUOTA_PAUSE,
  canRunRefusedNow,
  hasHoldAccountAlternative,
  waitsForPinnedAccount,
  type ClaudeKeepWarmAccountReleaseInput,
  type ClaudeKeepWarmAccountReleaseResult,
  type ClaudeKeepWarmActionInput,
  type ClaudeKeepWarmHold,
} from "@t3tools/contracts/claudeKeepWarm.fork";
import { CommandId, MessageId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { IDLE_COMPACTION_TEXT } from "@t3tools/contracts/orchestrationV2";
import {
  threadAccountChoiceFor,
  threadAccountChoiceStalls,
  threadAccountMoveSent,
} from "@t3tools/contracts/threadAccount.fork";
import {
  latestExecutedRun,
  latestRootProviderFailure,
  usageLimitBlockedRun,
} from "@t3tools/shared/orchestrationV2ThreadError";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as ClaudeKeepWarm from "../provider/ClaudeKeepWarm.fork.ts";
import { ACCOUNT_SPENT, HOLD_MOVED } from "../usage/cliproxyApi.ts";
import * as ThreadAccountService from "../usage/ThreadAccountService.fork.ts";
import * as Orchestrator from "./Orchestrator.ts";

const HOUR_MS = 60 * 60 * 1_000;
// The router applies its own switch only at a new user prompt, never to a waiting tool result.
const CHOOSE_SWITCH_ACCOUNT =
  "Choose the account to switch to: pick one in the account picker, or pass `account`.";

const releaseExpiry = Effect.fn("ClaudeKeepWarmActions.releaseExpiry")(function* (
  input: ClaudeKeepWarmActionInput,
  hold: Pick<ClaudeKeepWarmHold, "resetAt" | "resetUnknown">,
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

/** The hold without the end and limits of the release on it. */
const withoutRelease = ({
  released: _released,
  activeRelease: _active,
  overrideUntil: _until,
  permanent: _permanent,
  tier: _tier,
  maxUsedPercent: _max,
  scope: _scope,
  ...hold
}: ClaudeKeepWarmHold): ClaudeKeepWarmHold => hold;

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

  type ExpectedHold = { readonly session: string; readonly hub: ClaudeKeepWarm.ClaudeKeepWarmHub };
  const runAction = Effect.fn("ClaudeKeepWarmActions.run")(function* (
    requested: ClaudeKeepWarmActionInput,
    expected?: ExpectedHold,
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
    if (
      expected &&
      (stalled?.turn.session !== expected.session ||
        stalled.hub?.sourceId !== expected.hub.sourceId ||
        stalled.hub.url !== expected.hub.url ||
        stalled.hub.alias !== expected.hub.alias ||
        stalled.turn.hold.released ||
        stalled.turn.hold.activeRelease)
    )
      return yield* failWith({ message: HOLD_MOVED });
    const releasedHold = !!(stalled?.turn.hold.released || stalled?.turn.hold.activeRelease);
    // Between turns no hold is shown, but a release still covers the next turn. A running turn can
    // also miss one that only the thread's earlier session has.
    if (input.action === "restore" && !releasedHold && keepWarm.endReleases) {
      const ended = yield* keepWarm
        .endReleases(yield* threadSessions)
        .pipe(Effect.mapError(failWith));
      if (ended > 0) return;
      return yield* failWith({ message: "Run now is not on for this thread." });
    }
    if (
      stalled &&
      (input.action === "restore" ||
        (input.action === "release" &&
          (stalled.turn.hold.activeRelease ||
            stalled.turn.hold.usageHoldOverride ||
            stalled.turn.hold.kind !== "pin")))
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
      if (restoring && !releasedHold)
        return yield* failWith({ message: "This usage hold has no active override." });
      if (restoring) {
        yield* keepWarm
          .overrideUsageHold(turn, null, undefined, yield* threadSessions)
          .pipe(Effect.mapError(failWith));
        if (turn.hold.activeRelease) yield* session.show(turn, withoutRelease(turn.hold));
        else yield* session.restore(turn);
        return;
      }
      // The router lists no row while it re-places a request, so its own check can miss this one.
      if (turn.hold.accountSpent) return yield* failWith({ message: ACCOUNT_SPENT });
      if (releasedHold) {
        if (!turn.hold.usageHoldOverride)
          return yield* failWith({ message: "This router cannot change a running Run now." });
        // A running thread often has no blocking reset, and the router then refuses one.
        if (!input.permanent && input.expiresAt === undefined && input.forMinutes === undefined)
          return yield* failWith({
            message:
              "Run now is already on for this thread. To change it, choose expiresAt, forMinutes or permanent.",
          });
      }
      const overrideUntil = yield* releaseExpiry(input, turn.hold);
      const mark = {
        ...withoutRelease(turn.hold),
        released: true,
        ...(input.permanent ? { permanent: true as const } : { overrideUntil }),
        ...(turn.hold.usageHoldOverride ? { tier: input.tier ?? "full" } : {}),
        ...(input.maxUsedPercent === undefined
          ? {}
          : { maxUsedPercent: input.maxUsedPercent, scope: input.scope ?? "account" }),
      };
      const release = {
        ...input,
        requestId: input.requestId ?? (yield* ClaudeKeepWarm.newRequestId),
      };
      if (releasedHold) {
        // The router replaces the release in one step, so until it confirms, the old one stands.
        const confirmed = yield* keepWarm
          .overrideUsageHold(turn, overrideUntil, release, yield* threadSessions)
          .pipe(Effect.mapError(failWith));
        yield* session.show(turn, confirmed ? { ...mark, overrideUntil: confirmed } : mark);
        return;
      }
      // The reply can end the turn before management returns. Roll the mark back on refusal.
      yield* session.show(turn, mark);
      const confirmed = yield* keepWarm
        .overrideUsageHold(turn, overrideUntil, release, [], expected?.hub)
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
    if (stalled === null && input.action === "release" && (yield* runRefused(input, failWith)))
      return;
    if (stalled === null || stalled.turn.hold.released === true) {
      return yield* new ClaudeKeepWarmActionError({
        threadId,
        detail: "This thread is no longer held to keep Claude's prompt cache warm.",
      });
    }
    const { session, turn } = stalled;
    switch (input.action) {
      case "switch":
        return yield* failWith({ message: CHOOSE_SWITCH_ACCOUNT });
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

  const run = (input: ClaudeKeepWarmActionInput, expected?: ExpectedHold) => {
    const action = runAction(input, expected);
    return keepWarm.withReleaseLock && (input.action === "restore" || input.action === "release")
      ? keepWarm.withReleaseLock(input.threadId, action)
      : action;
  };

  /**
   * Run now for a delegate's turn the router refused with a cold cache: that ended the turn, so no
   * request waits for a release. False when the thread's latest run was not refused this way.
   */
  const runRefused = Effect.fn("ClaudeKeepWarmActions.runRefused")(function* (
    input: ClaudeKeepWarmActionInput,
    failWith: (cause: { readonly message: string }) => ClaudeKeepWarmActionError,
  ) {
    const { threadId } = input;
    const { thread, runs, turnItems } = yield* orchestrator
      .getThreadRecords(threadId, ["runs", "turnItems"], { turnItemTypes: ["error"] })
      .pipe(Effect.mapError(failWith));
    const refused = usageLimitBlockedRun(runs, turnItems, null);
    const failure = latestRootProviderFailure(refused, turnItems);
    if (refused === null || failure?.code !== ROUTER_WORK_QUOTA_PAUSE || failure.resetAt == null)
      return false;
    if (!canRunRefusedNow(failure.code, failure.message))
      return yield* failWith({ message: ACCOUNT_SPENT });
    if (thread.archivedAt !== null || thread.settledOverride === "settled")
      return yield* failWith({ message: "Un-settle or unarchive the thread to run it now." });
    const { modelSelection } = thread;
    const session = (yield* orchestrator
      .resolveMessageProviderThread(threadId, modelSelection)
      .pipe(Effect.mapError(failWith)))?.nativeThreadRef?.nativeId;
    if (session == null || !keepWarm.releaseIdleSession)
      return yield* failWith({ message: "This turn can't run now. It resumes at the reset." });
    const account = yield* threadAccounts
      .state({ threadId, modelSelection })
      .pipe(Effect.mapError(failWith));
    // Without a waiting request the router knows no blocking reset, so the end is always explicit.
    const until = yield* releaseExpiry(input, { resetAt: failure.resetAt });
    const { untilReset: _reset, forMinutes: _minutes, expiresAt: _expiry, ...options } = input;
    const requestId = input.requestId ?? (yield* ClaudeKeepWarm.newRequestId);
    yield* keepWarm
      .releaseIdleSession({
        threadId,
        session,
        sourceId: account?.sourceId,
        expiresAt: until,
        release: { ...options, requestId, ...(input.permanent ? {} : { expiresAt: until }) },
      })
      .pipe(Effect.mapError(failWith));
    // Limit recovery continues the run once. When it cannot, the release must not outlive this
    // call, unless another continuation was faster and now runs under it.
    const endUnusedRelease = Effect.gen(function* () {
      const now = yield* orchestrator.getThreadRecords(threadId, ["runs"]);
      if (keepWarm.endReleases && latestExecutedRun(now.runs)?.id === refused.id)
        yield* keepWarm.endReleases([session]);
    }).pipe(Effect.ignoreCause({ log: true }));
    yield* orchestrator
      .dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make(`router-refusal-run-now:${refused.id}:${requestId}`),
        threadId,
        limitRecovery: {
          runId: refused.id,
          resetAt: failure.resetAt,
          nextCheckAt: DateTime.formatIso(yield* DateTime.now),
          autoResume: true,
          snooze: false,
        },
      })
      .pipe(
        Effect.tapError(() => endUnusedRelease),
        Effect.mapError(failWith),
      );
    // Recovery waits out a snooze the user set, even past the release's end.
    if (thread.snoozedUntil != null)
      yield* orchestrator
        .dispatch({
          type: "thread.unsnooze",
          commandId: CommandId.make(`router-refusal-wake:${refused.id}:${requestId}`),
          threadId,
          reason: "user",
        })
        .pipe(Effect.mapError(failWith));
    return true;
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
    // At its own limit, the account's reserve and cap no longer decide anything.
    const spent = turn.hold.accountSpent === true;
    // The router holds any standard thread on a capped account, pinned or not.
    const capped = !spent && turn.hold.reason === "short_cap";
    const reserved =
      !spent && (turn.hold.protectedReserve || turn.hold.routerReason === "worker_cap");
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
        // A one-time move already sent is over; choosing its account again would send another.
        const chosen = threadAccountMoveSent(thread.accountChoice)
          ? null
          : threadAccountChoiceFor(thread.accountChoice, modelSelection.instanceId);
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
          .pipe(Effect.mapError(failWith));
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
    const onAccount = ({
      hub,
      hold,
    }: {
      readonly hub?: ClaudeKeepWarm.ClaudeKeepWarmHub | undefined;
      readonly hold: ClaudeKeepWarmHold;
    }) =>
      hub?.sourceId === input.sourceId &&
      (hub.alias === input.account || hold.account?.toLowerCase() === named);
    const turns = held.filter(onAccount);
    const released: Array<ThreadId> = [];
    const skipped: Array<{ threadId: ThreadId; reason: string }> = [];
    const failed: Array<{ threadId: ThreadId; detail: string }> = [];
    for (const { threadId, session, hub } of turns) {
      // Each release before this one waited for the router, so the hold can have moved or ended.
      const current = yield* keepWarm.find(threadId);
      if (
        !hub?.alias ||
        current === null ||
        !onAccount({ hub: current.hub, hold: current.turn.hold })
      ) {
        skipped.push({ threadId, reason: HOLD_MOVED });
        continue;
      }
      const { hold } = current.turn;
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
      if (hold.accountSpent) {
        skipped.push({ threadId, reason: ACCOUNT_SPENT });
        continue;
      }
      const { sourceId: _source, account: _account, ...options } = input;
      const outcome = yield* run(
        { threadId, action: "release", ...options },
        { session, hub },
      ).pipe(Effect.result);
      if (outcome._tag === "Success") released.push(threadId);
      else if (outcome.failure.detail === HOLD_MOVED)
        skipped.push({ threadId, reason: HOLD_MOVED });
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
