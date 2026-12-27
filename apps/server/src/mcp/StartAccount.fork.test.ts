import { EnvironmentId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestratorMcpRunStartOutcome } from "@t3tools/contracts/orchestratorMcp";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2ServerCommand,
} from "@t3tools/contracts/orchestrationV2";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";

import { isBatchableAgentMessage } from "../orchestration-v2/AgentMessageBatch.fork.ts";
import type { ServingAccount } from "../usage/ThreadAccountService.fork.ts";
import {
  followLinkedStartAccount,
  followStartAccount,
  withStartAccount,
} from "./StartAccount.fork.ts";

const threadId = ThreadId.make("thread:child");
const callerId = ThreadId.make("thread:caller");
const runId = RunId.make("run:child");
const max = "max@example.com (Max 5x)";
const pro = "pro@example.com (Pro)";
const alias = "account-1111111111111111";
const started: OrchestratorMcpRunStartOutcome = {
  state: "started",
  reason: "The provider accepted the turn.",
};
const held: OrchestratorMcpRunStartOutcome = {
  state: "held",
  reason: "Held on max@example.com until its 5-hour window resets.",
  until: "2026-12-24T18:00:00.000Z",
  hold: {
    kind: "account_hold",
    account: "max@example.com",
    reason: "Held",
    resetAt: "2026-12-24T18:00:00.000Z",
    releaseAt: "2026-12-24T18:00:00.000Z",
    action: "stop_waiting",
  },
};

/** The account the router reports at each evidence level, and what the calling thread then gets. */
const start = (input: {
  readonly outcome?: OrchestratorMcpRunStartOutcome;
  readonly requested?: string | undefined;
  readonly now: ServingAccount;
  readonly later?: string;
  readonly endsAs?: string;
  readonly superseded?: boolean;
  readonly recovered?: boolean;
}) =>
  Effect.gen(function* () {
    const sent: Array<Extract<OrchestrationV2ServerCommand, { type: "message.dispatch" }>> = [];
    const threads = {
      getThreadShell: () =>
        Effect.succeed({
          deletedAt: null,
          archivedAt: null,
          latestRunId: input.superseded || input.recovered ? RunId.make("other") : runId,
        }),
      getThreadRecords: (_id: ThreadId, _fields: unknown, filter: { runIds: RunId[] }) =>
        Effect.succeed({
          thread: { deletedAt: null, archivedAt: null },
          runs: [
            {
              id: filter.runIds[0],
              ...(input.recovered ? { usageLimitContinuationOfRunId: runId } : {}),
              modelSelection: { instanceId: "claude" },
              status: input.endsAs ?? "running",
            },
          ],
          attempts: [
            {
              runId: filter.runIds[0],
              nativeThreadId: "session",
              providerInstanceId: "claude",
            },
          ],
        }),
      dispatch: (command: (typeof sent)[number]) => Effect.sync(() => void sent.push(command)),
    } as unknown as Parameters<typeof followStartAccount>[1];
    const accounts: Parameters<typeof withStartAccount>[0] = {
      serving: ({ evidence, requested }) =>
        Effect.succeed(
          evidence === "response"
            ? {
                serving: input.later ?? null,
                ...(requested !== undefined && requested !== input.later ? { other: true } : {}),
              }
            : input.now,
        ),
    };
    const outcome = yield* withStartAccount(accounts, {
      threadId,
      outcome: input.outcome ?? started,
      requested: input.requested,
    }).pipe(
      Effect.flatMap((found) =>
        followStartAccount(accounts, threads, { callerId, threadId, runId }, found),
      ),
      Effect.forkChild,
    );
    yield* TestClock.adjust("1 minute");
    return { outcome: yield* Fiber.join(outcome), sent };
  });

it.effect("names the account and sends nothing when it is the one asked for", () =>
  Effect.gen(function* () {
    const { outcome, sent } = yield* start({
      requested: "max",
      now: { serving: max, requested: max },
    });
    assert.deepEqual(outcome, { ...started, account: { serving: max, requested: max } });
    assert.isEmpty(sent);
  }),
);

it.effect("leads with a different account instead of a plain success", () =>
  Effect.gen(function* () {
    const { outcome, sent } = yield* start({
      requested: "max",
      now: { serving: pro, requested: max, other: true },
    });
    assert.isTrue(
      outcome?.reason.startsWith(`It runs on ${pro}, not on the ${max} you asked for.`),
      outcome?.reason,
    );
    assert.isEmpty(sent);
  }),
);

it.effect.each([
  { later: max, tells: undefined },
  { later: pro, tells: `runs on ${pro}, not on the ${max} you asked for` },
])("a held thread names its account, then speaks up only if $later is another", (row) =>
  Effect.gen(function* () {
    const { outcome, sent } = yield* start({
      outcome: held,
      requested: "max",
      now: { serving: null, requested: max, waitingFor: max },
      later: row.later,
    });
    assert.deepEqual(outcome, {
      ...held,
      account: { serving: null, requested: max, waitingFor: max },
    });
    assert.equal(sent.length, row.tells === undefined ? 0 : 1);
    if (row.tells !== undefined) assert.include(sent[0]?.text, row.tells);
  }),
);

it.effect.each([
  { name: "automatic", requested: undefined, later: pro, says: `runs on ${pro}.`, wakes: false },
  { name: "matching", requested: max, later: max, says: "the account you asked for", wakes: false },
  { name: "different", requested: max, later: pro, says: `not on the ${max}`, wakes: true },
  {
    name: "never confirmed",
    requested: max,
    endsAs: "completed",
    says: "could not confirm",
    wakes: false,
  },
  { name: "cancelled", requested: max, later: pro, endsAs: "cancelled" },
  { name: "ended on automatic", requested: undefined, endsAs: "failed" },
] as const)("tells the caller later when not known in time: $name", (row) =>
  Effect.gen(function* () {
    const { outcome, sent } = yield* start({
      ...row,
      now: { serving: null, requested: row.requested },
    });
    assert.include(outcome?.reason, "Its account is not known yet. T3 messages you when it is");
    if (!("says" in row)) return assert.isEmpty(sent);
    assert.equal(sent.length, 1);
    const [message] = sent;
    assert.equal(message?.threadId, callerId);
    assert.include(message?.text, row.says);
    assert.equal(message?.inboxOnly, row.wakes ? undefined : true);
    // Without this, an inbox message never joins the caller's next prompt.
    assert.isTrue(
      isBatchableAgentMessage({
        ...message,
        id: message?.messageId,
      } as unknown as OrchestrationV2ConversationMessage),
    );
  }),
);

it.effect.each([
  {
    name: "a later choice there",
    requested: max,
    chosen: pro,
    serving: pro,
    says: `not on the ${max}`,
  },
  {
    name: "an alias it chose",
    requested: alias,
    chosen: max,
    serving: max,
    says: ", the account you asked for.",
  },
  {
    name: "an alias it did not serve",
    requested: alias,
    chosen: max,
    serving: pro,
    says: `not on the ${alias}`,
  },
  {
    name: "an alias no longer chosen",
    requested: alias,
    chosen: null,
    serving: pro,
    says: `. You asked for ${alias}.`,
  },
])("judges a linked thread by what the call asked for: $name", (row) =>
  Effect.gen(function* () {
    const texts: Array<string> = [];
    yield* followLinkedStartAccount(
      {
        call: () =>
          Effect.succeed({
            account: row.chosen === null ? null : { account: row.chosen, waitWhenOut: false },
            accounts: [max, pro].map((account) => ({
              account,
              ...(account === row.serving ? { current: true } : {}),
            })),
          }),
        readThread: () =>
          Effect.succeed({
            thread: { archived: false, latestRunId: runId, providerInstanceId: "claude" },
            recentRuns: [{ runId, status: "running", providerInstanceId: "claude" }],
          }),
      } as unknown as Parameters<typeof followLinkedStartAccount>[0],
      {} as never,
      EnvironmentId.make("environment:box"),
      {
        getThreadShell: () => Effect.succeed({ deletedAt: null, archivedAt: null }),
        dispatch: (command: { readonly text: string }) =>
          Effect.sync(() => void texts.push(command.text)),
      } as unknown as Parameters<typeof followLinkedStartAccount>[3],
      { callerId, threadId, runId },
      { ...started, account: { serving: null, requested: row.requested } },
    );
    yield* TestClock.adjust("2 seconds");
    assert.equal(texts.length, 1);
    assert.include(texts[0], row.says);
  }),
);

it.effect("a quota wait without a hold names the account and when it has room", () =>
  Effect.gen(function* () {
    const { outcome } = yield* start({
      outcome: { state: "still-starting", reason: "Not confirmed yet." },
      requested: "max",
      now: {
        serving: null,
        requested: max,
        waitingFor: max,
        forecast: true,
        until: "2026-12-24T18:00:00.000Z",
      },
    });
    assert.deepEqual(outcome, {
      state: "still-starting",
      reason: `Not confirmed yet. The router reports no room on ${max} until 2026-12-24T18:00:00.000Z, so it is probably waiting for that.`,
      account: { serving: null, requested: max, waitingFor: max },
    });
  }),
);

it.effect("keeps watching a start that failed at a quota pause until its next run is served", () =>
  Effect.gen(function* () {
    const { sent } = yield* start({
      requested: max,
      now: { serving: null, requested: max },
      endsAs: "failed",
      later: pro,
    });
    assert.include(sent[0]?.text, `not on the ${max}`);
  }),
);

it.effect.each([
  { name: "fails", serving: Effect.die("router down") },
  { name: "hangs", serving: Effect.never },
])("a lookup that $name keeps the start and says the account is unknown", ({ serving }) =>
  Effect.gen(function* () {
    const outcome = yield* withStartAccount(
      { serving: () => serving },
      { threadId, outcome: started, requested: max },
    ).pipe(Effect.forkChild);
    yield* TestClock.adjust("3 seconds");
    assert.deepEqual(yield* Fiber.join(outcome), {
      ...started,
      reason: `${started.reason} Its account is not known yet.`,
      account: { serving: null, requested: max },
    });
  }),
);

it.effect("follows an identified quota continuation on a new run", () =>
  Effect.gen(function* () {
    const { sent } = yield* start({
      requested: max,
      now: { serving: null, requested: max },
      recovered: true,
      later: pro,
    });
    assert.include(sent[0]?.text, `not on the ${max}`);
  }),
);

it.effect("does not wake the caller about unrelated work after a failed start", () =>
  Effect.gen(function* () {
    const { sent } = yield* start({
      requested: max,
      now: { serving: null, requested: max },
      endsAs: "failed",
      superseded: true,
      later: pro,
    });
    assert.deepEqual(sent, []);
  }),
);
