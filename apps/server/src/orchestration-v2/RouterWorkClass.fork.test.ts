import { assert, it } from "@effect/vitest";
import { MessageId, NodeId, RunId, ScheduledTaskId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";

import {
  type BackgroundRun,
  type BackgroundThread,
  isRouterWorkerRun,
} from "./RouterWorkClass.fork.ts";

const scheduledTaskId = ScheduledTaskId.make("task-nightly");

/** Runs of one thread, each started by a message that a scheduled task may have sent. */
const thread = (...starts: ReadonlyArray<"user" | "scheduled" | "agent-reply">) => {
  const runs = starts.map((_, index): BackgroundRun => ({
    id: RunId.make(`run-${index + 1}`),
    ordinal: index + 1,
    userMessageId: MessageId.make(`message-${index + 1}`),
  }));
  const worker = (
    origin: BackgroundThread,
    run: BackgroundRun,
    options?: { readonly delegate?: boolean; readonly all?: ReadonlyArray<BackgroundRun> },
  ) =>
    isRouterWorkerRun(
      (ids) =>
        Effect.succeed(
          ids.flatMap((id) => {
            const index = Number(id.split("-")[1]) - 1;
            return starts[index] === "scheduled" ? [{ scheduledTaskId }] : [{}];
          }),
        ),
      origin,
      options?.all ?? runs,
      run,
      options?.delegate ?? false,
    );
  return { runs, worker };
};

const userThread: BackgroundThread = {
  createdBy: "user",
  lineage: { relationshipToParent: null },
};
const agentThread: BackgroundThread = { ...userThread, createdBy: "agent" };
const delegateChild: BackgroundThread = {
  ...userThread,
  lineage: { relationshipToParent: "subagent" },
};

it.effect("classifies runs for the quota router by who started the thread and run", () =>
  Effect.gen(function* () {
    // An agent's thread is worker on every run, even one a user message starts.
    const agentMade = thread("user", "user");
    assert.isTrue(yield* agentMade.worker(agentThread, agentMade.runs[1]!));

    // A user's thread is worker only for the run a scheduled task started.
    const userMade = thread("user", "scheduled", "user", "agent-reply");
    const [, scheduled, later, reply] = userMade.runs;
    assert.isTrue(yield* userMade.worker(userThread, scheduled!));
    assert.isFalse(yield* userMade.worker(userThread, later!));
    // An agent's steer or report reply does not make the user's thread worker.
    assert.isFalse(yield* userMade.worker(userThread, reply!));
    // Restart and usage-limit continuations inherit from their source run.
    const continuation = {
      id: RunId.make("run-5"),
      ordinal: 5,
      userMessageId: MessageId.make("message-5"),
      usageLimitContinuationOfRunId: scheduled!.id,
    };
    assert.isTrue(
      yield* userMade.worker(userThread, continuation, {
        all: [...userMade.runs, continuation],
      }),
    );

    // A thread a scheduled task opened stays worker when the user writes in it.
    const scheduledMade = thread("scheduled", "user");
    assert.isTrue(yield* scheduledMade.worker(userThread, scheduledMade.runs[1]!));

    // Delegated work is worker too: a delegate's runs, and a follow-up on a user's thread.
    const delegated = thread("agent-reply");
    assert.isTrue(yield* delegated.worker(delegateChild, delegated.runs[0]!));
    assert.isTrue(yield* delegated.worker(userThread, delegated.runs[0]!, { delegate: true }));
    const followUp = { ...delegated.runs[0]!, delegatedTaskId: NodeId.make("task-follow-up") };
    assert.isTrue(yield* delegated.worker(userThread, followUp, { all: [followUp] }));

    // A coordinator is never worker, however it or its run started.
    const coordinator = { routerCoordinator: true };
    assert.isFalse(yield* agentMade.worker({ ...agentThread, ...coordinator }, agentMade.runs[1]!));
    assert.isFalse(yield* userMade.worker({ ...userThread, ...coordinator }, scheduled!));
    assert.isFalse(
      yield* delegated.worker({ ...delegateChild, ...coordinator }, followUp, {
        delegate: true,
        all: [followUp],
      }),
    );
  }),
);
