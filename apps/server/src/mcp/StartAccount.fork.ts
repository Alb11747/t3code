import {
  CommandId,
  type EnvironmentId,
  MessageId,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestratorMcpRunStartOutcome } from "@t3tools/contracts/orchestratorMcp";
import { RouterAccountAlias } from "@t3tools/contracts/providerUsageLimits";
import * as Cause from "effect/Cause";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";

import { startAccountNoticeId } from "../orchestration-v2/StartAccountNotice.fork.ts";
import type { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import type * as PeerForwarding from "../peer/PeerForwarding.ts";
import {
  isAskedAccount,
  type ServingAccount,
  type ThreadAccounts,
} from "../usage/ThreadAccountService.fork.ts";
import type { McpInvocationScope } from "./McpInvocationContext.ts";
import { ThreadToolkit } from "./toolkits/thread/tools.ts";

type Outcome = OrchestratorMcpRunStartOutcome;
type Started = Exclude<Outcome, { readonly state: "failed" }>;
/** `unsure`: nothing tells whether it is the account asked for. */
type Found = Pick<ServingAccount, "serving" | "other"> & { readonly unsure?: true };
/** Passed in: read from the fiber, a service that captured its layer would get the empty default. */
type Accounts = Pick<(typeof ThreadAccounts)["Service"], "serving">;

/** On top of the start wait, for every start in a batch at once; most need one short read. */
const ACCOUNT_WAIT = "3 seconds";
const FIRST_CHECK_MS = 2_000;
const MAX_CHECK_MS = 30_000;
/** A run that failed before an answer, as at a quota pause, can resume as the thread's next one. */
const AFTER_FAILURE_MS = 60_000;
/** The router records a response just after it ends, so a run's last one needs a later read. */
const AFTER_RUN = "10 seconds";
const FOLLOW_LIMIT = Duration.hours(24);

const isRouterAccountAlias = Schema.is(RouterAccountAlias);

const MOVE_HINT =
  "Move it with t3_thread_configure `account`, with `waitWhenOut: true` on Claude to keep it waiting for that account.";

/** Adds the account, and says a wrong, awaited or unknown one in the reason, which agents read. */
function describeStartAccount(outcome: Started, found: ServingAccount): Outcome {
  const { requested, serving, waitingFor, other } = found;
  if (found.untracked) {
    return requested === undefined
      ? outcome
      : {
          ...outcome,
          reason: `${outcome.reason} T3 cannot confirm that it runs on ${requested}: the router does not report the account of a Codex thread.`,
        };
  }
  const reason = other
    ? `${serving === null ? `It waits for ${waitingFor}, not for` : `It runs on ${serving}, not on`} the ${requested} you asked for. ${MOVE_HINT} ${outcome.reason}`
    : serving === null && waitingFor === undefined
      ? `${outcome.reason} Its account is not known yet.`
      : found.forecast
        ? `${outcome.reason} The router reports no room on ${waitingFor} until ${found.until ?? "an unknown time"}, so it is probably waiting for that.`
        : outcome.reason;
  return {
    ...outcome,
    reason,
    account: {
      serving,
      ...(requested === undefined ? {} : { requested }),
      ...(waitingFor === undefined ? {} : { waitingFor }),
    },
  };
}

/** The start outcome with its thread's account. A failed or slow lookup never fails the start. */
export const withStartAccount = Effect.fn("StartAccount.withStartAccount")(function* (
  accounts: Accounts,
  input: {
    readonly threadId: ThreadId;
    readonly outcome: Outcome | undefined;
    /** What the call named, not the thread's stored choice, which a fork can inherit. */
    readonly requested: string | null | undefined;
    /** One read, for a call that already waited for the thread's work. */
    readonly once?: boolean;
  },
) {
  const { threadId, outcome } = input;
  if (outcome === undefined || outcome.state === "failed") return outcome;
  const requested = input.requested ?? undefined;
  const started = outcome.state === "started";
  // Undefined until a read answers: an unread account is unknown, never a plain success.
  const latest = yield* Ref.make<ServingAccount | null | undefined>(undefined);
  yield* accounts
    .serving({
      threadId,
      evidence: started ? "started" : "none",
      requested,
      heldOn: outcome.state === "held" ? outcome.hold?.account : undefined,
    })
    .pipe(
      Effect.tap((found) => Ref.set(latest, found)),
      Effect.repeat({
        while: (found) =>
          started && input.once !== true && found?.serving === null && !found.untracked,
        schedule: Schedule.spaced("1 second"),
      }),
      Effect.timeoutOption(ACCOUNT_WAIT),
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.interrupt
          : Effect.logWarning("Could not read a started thread's account", { threadId, cause }),
      ),
    );
  const found = yield* Ref.get(latest);
  if (found === null && requested === undefined) return outcome;
  return describeStartAccount(outcome as Started, found ?? { serving: null, requested });
});

type Threads = Pick<
  ThreadManagementService["Service"],
  "dispatch" | "getThreadRecords" | "getThreadShell"
>;

interface StartedThread {
  readonly callerId: ThreadId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly link?: string | undefined;
}

/**
 * When the outcome has no confirmed account yet, tells the calling thread once the router has one.
 * Only a wrong account wakes it; other news waits in its inbox. In memory, like the launch notice:
 * a restart ends the watch, and t3_thread_configure still shows the account.
 */
const follow = Effect.fn("StartAccount.follow")(function* <E1, E2>(
  threads: Threads,
  started: StartedThread,
  outcome: Outcome | undefined,
  source: {
    readonly environmentId?: EnvironmentId;
    readonly account: Effect.Effect<Found | null, E1>;
    readonly status: Effect.Effect<string | undefined, E2>;
  },
) {
  const account = outcome?.state === "failed" ? undefined : outcome?.account;
  if (outcome === undefined || account === undefined || account.serving !== null) return outcome;
  const { requested, waitingFor } = account;
  const watch = Effect.gen(function* () {
    let delayMs = FIRST_CHECK_MS;
    while (true) {
      yield* Effect.sleep(delayMs);
      const status = yield* source.status;
      if (
        status === undefined ||
        status === "cancelled" ||
        status === "interrupted" ||
        status === "rolled_back"
      )
        return "stopped" as const;
      if (status === "completed") yield* Effect.sleep(AFTER_RUN);
      const found = yield* source.account.pipe(Effect.orElseSucceed(() => null));
      if (found !== null && found.serving !== null) {
        // The lookup (or the final response grace period) can span a new start.
        return (yield* source.status) === undefined ? ("stopped" as const) : found;
      }
      if (status === "completed") return null;
      delayMs = status === "failed" ? AFTER_FAILURE_MS : Math.min(delayMs * 2, MAX_CHECK_MS);
    }
  });
  const tell = Effect.fnUntraced(function* (found: Found | "stopped" | null) {
    if (found === "stopped") return;
    const serving = found?.serving ?? null;
    // Nothing new, or nothing the caller asked about.
    if (serving === null ? requested === undefined : serving === waitingFor) return;
    const wrong = found?.other === true;
    const caller = yield* threads.getThreadShell(started.callerId);
    if (caller === null || caller.deletedAt !== null || caller.archivedAt !== null) return;
    const thread = started.link ?? started.threadId;
    const key = `${source.environmentId ?? "here"}:${started.threadId}:${started.runId}`;
    yield* threads.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`server:start-account:${key}`),
      messageId: MessageId.make(startAccountNoticeId(key)),
      threadId: started.callerId,
      text:
        serving === null
          ? `T3 could not confirm which account served the thread you started, ${thread}. You asked for ${requested}.`
          : wrong
            ? `The thread you started, ${thread}, runs on ${serving}, not on the ${requested} you asked for. ${MOVE_HINT}`
            : `The thread you started, ${thread}, runs on ${serving}${requested === undefined ? "" : found?.unsure ? `. You asked for ${requested}` : ", the account you asked for"}.`,
      ...(wrong ? {} : { inboxOnly: true as const }),
      notification: {
        source: { kind: "system" },
        outcome: "updated",
        summary:
          serving === null
            ? "Started thread's account not confirmed"
            : wrong
              ? `Started thread runs on another account: ${serving}`
              : `Started thread runs on ${serving}`,
      },
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "server",
    });
  });
  yield* watch.pipe(
    // Delegating forks it from an uninterruptible region, where the limit could not end it.
    Effect.interruptible,
    Effect.timeoutOption(FOLLOW_LIMIT),
    Effect.map(Option.getOrNull),
    Effect.catch((error) =>
      Effect.logWarning("Stopped following a started thread's account", {
        threadId: started.threadId,
        error,
      }).pipe(Effect.as(null)),
    ),
    Effect.flatMap(tell),
    Effect.ignoreCause({ log: true }),
    Effect.forkDetach,
  );
  return waitingFor === undefined
    ? {
        ...outcome,
        reason: `${outcome.reason} T3 messages you when it is; t3_thread_configure shows it too.`,
      }
    : outcome;
});

/** Follows a thread started here; without a calling thread there is nobody to tell. */
export const followStartAccount = Effect.fn("StartAccount.followStartAccount")(function* (
  accounts: Accounts,
  threads: Threads,
  started: Omit<StartedThread, "callerId"> & { readonly callerId: ThreadId | undefined },
  outcome: Outcome | undefined,
) {
  const { callerId, threadId, runId } = started;
  if (callerId === undefined) return outcome;
  const requested = outcome?.state === "failed" ? undefined : outcome?.account?.requested;
  let watched = runId;
  let target: Parameters<Accounts["serving"]>[0]["attempt"];
  return yield* follow(threads, { ...started, callerId }, outcome, {
    account: Effect.suspend(() =>
      target
        ? accounts.serving({ threadId, evidence: "response", requested, attempt: target })
        : Effect.succeed(null),
    ),
    status: Effect.gen(function* () {
      const shell = yield* threads.getThreadShell(threadId);
      if (!shell || shell.deletedAt !== null || shell.archivedAt !== null) return;
      const id = shell.activeRunId ?? shell.latestRunId ?? watched;
      const { runs, attempts } = yield* threads.getThreadRecords(threadId, ["runs", "attempts"], {
        runIds: [id],
      });
      const run = runs.find((row) => row.id === id);
      if (
        !run ||
        (id !== watched &&
          run.usageLimitContinuationOfRunId !== watched &&
          run.restartContinuationOfRunId !== watched &&
          run.manualContinuationOfRunId !== watched)
      )
        return;
      watched = id;
      const attempt = attempts
        .filter((row) => row.runId === id)
        .toSorted((a, b) => b.attemptOrdinal - a.attemptOrdinal)[0];
      target = attempt && {
        modelSelection: { ...run.modelSelection, instanceId: attempt.providerInstanceId },
        session: attempt.nativeThreadId,
      };
      return run.status;
    }),
  });
});

/** Follows a thread started on a linked machine, which reported its account the same way. */
export const followLinkedStartAccount = (
  forwarding: Pick<PeerForwarding.PeerForwarding["Service"], "call" | "readThread">,
  scope: McpInvocationScope,
  environmentId: EnvironmentId,
  threads: Threads,
  started: Omit<StartedThread, "runId"> & { readonly runId: RunId | null },
  outcome: Outcome | undefined,
) => {
  const { threadId, runId } = started;
  if (runId === null) return Effect.succeed(outcome);
  const requested = outcome?.state === "failed" ? undefined : outcome?.account?.requested;
  return follow(threads, { ...started, runId }, outcome, {
    environmentId,
    account: forwarding
      .call(scope, ThreadToolkit.tools.t3_thread_configure, environmentId, { threadId })
      .pipe(
        Effect.map((read) => {
          if (!("accounts" in read)) return null;
          const accounts = read.accounts ?? [];
          const listed = accounts.map(({ account }) => account);
          const serving = accounts.find((account) => account.current)?.account ?? null;
          if (serving === null || requested === undefined) return { serving };
          // An alias the machine does not list says nothing itself. The choice stored there names
          // its account, unless someone cleared it.
          const asked =
            isRouterAccountAlias(requested) && !listed.includes(requested)
              ? read.account?.account
              : requested;
          if (asked === undefined) return { serving, unsure: true as const };
          return isAskedAccount(asked, serving, listed)
            ? { serving }
            : { serving, other: true as const };
        }),
      ),
    // The machine can be away for a while; a thread that is gone never comes back.
    status: forwarding
      .readThread(scope, environmentId, { threadId, limit: 1, maxCharsPerItem: 1, runLimit: 50 })
      .pipe(
        Effect.map(({ thread, recentRuns }) => {
          // Peers expose the current account but no continuation or session identity.
          if (thread.archived || (thread.activeRunId ?? thread.latestRunId) !== runId) return;
          const run = recentRuns.find((row) => row.runId === runId);
          return run?.providerInstanceId === thread.providerInstanceId ? run.status : undefined;
        }),
        Effect.retry({
          while: (error) => error.code === "orchestration_error",
          schedule: Schedule.spaced("30 seconds").pipe(Schedule.upTo({ duration: FOLLOW_LIMIT })),
        }),
      ),
  });
};
