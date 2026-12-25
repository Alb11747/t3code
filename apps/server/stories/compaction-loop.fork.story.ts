import { describe, it } from "@effect/vitest";
import { MessageId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";

import { CODEX_COMPACTION_LOOP_CODE } from "../src/orchestration-v2/Adapters/CodexCompactionLoop.fork.ts";
import { compactionLoopContinuationId } from "../src/orchestration-v2/CompactionLoopRecovery.fork.ts";
import { Provider, Story, Thread } from "../testkit/story/Story.ts";
import type { CommandBuilder } from "../testkit/story/ThreadCommands.ts";

const loopFailure = Provider.turnFailed;

/** The server's verified continuation: only its marked message passes the loop hold. */
const continuation = (builder: CommandBuilder, marked = true): CommandBuilder =>
  builder.peerId === undefined
    ? {
        ...builder,
        build: (ctx, threadId) =>
          builder.build(ctx, threadId).pipe(
            Effect.map((command) =>
              command.type === "message.dispatch"
                ? {
                    ...command,
                    messageId: marked
                      ? compactionLoopContinuationId(threadId, "run:loop" as never)
                      : MessageId.make(`unmarked:${command.messageId}`),
                  }
                : command,
            ),
          ),
      }
    : builder;

/** An agent's Send now, as the MCP queue tool sends it. */
const agentStart = (builder: CommandBuilder): CommandBuilder =>
  builder.peerId === undefined
    ? {
        ...builder,
        build: (ctx, threadId) =>
          builder
            .build(ctx, threadId)
            .pipe(
              Effect.map((command) =>
                command.type === "queued-run.start"
                  ? { ...command, requestedBy: "agent" as const }
                  : command,
              ),
            ),
      }
    : builder;

// rules.md#compaction-loop
describe("Spec: Compaction loop hold", () => {
  it.effect("holds agent and scheduled work until the marked continuation runs", () => {
    const story = Story.make({ name: "compaction-loop-hold" });
    const t1 = Thread.ref("compaction-loop-hold");
    return story(
      Story.runningTurn(t1, "active"),
      Story.when(Thread.queue(t1, "queued-agent", { createdBy: "agent", creationSource: "mcp" })),
      Story.emit(loopFailure(t1, { message: "Codex is stuck", code: CODEX_COMPACTION_LOOP_CODE })),
      Story.runs(t1, ["failed", "queued:held"]),
      // An agent's or the server's own new work waits; so does an agent's explicit start.
      Story.when(Thread.send(t1, "tick", { createdBy: "agent", creationSource: "server" })),
      Story.when(Thread.send(t1, "ping", { createdBy: "agent", creationSource: "mcp" })),
      Story.runs(t1, ["failed", "queued:held", "queued:held", "queued:held"]),
      Story.when(agentStart(Thread.startQueued(t1, 0))),
      Story.rejected("OrchestratorDispatchError", /compaction loop/),
      Story.runs(t1, ["failed", "queued:held", "queued:held", "queued:held"]),
      Story.when(
        continuation(
          Thread.send(t1, "unmarked", { createdBy: "agent", creationSource: "server" }),
          false,
        ),
      ),
      Story.runs(t1, ["failed", "queued:held", "queued:held", "queued:held", "queued:held"]),
      // The verified continuation starts; its completion releases only unattended holds.
      Story.when(
        continuation(
          Thread.send(t1, "Continue where you left off.", {
            createdBy: "agent",
            creationSource: "server",
          }),
        ),
      ),
      Story.turnStarts(t1, "Continue where you left off."),
      Story.emit(Provider.turnCompleted(t1)),
      // Released work keeps its order.
      Story.turnStarts(t1, /queued-agent/),
    );
  });

  it.effect("lets a person's own message start after a loop", () => {
    const story = Story.make({ name: "compaction-loop-person" });
    const t1 = Thread.ref("compaction-loop-person");
    return story(
      Story.runningTurn(t1, "active"),
      Story.emit(loopFailure(t1, { message: "Codex is stuck", code: CODEX_COMPACTION_LOOP_CODE })),
      Story.when(Thread.send(t1, "tick", { createdBy: "agent", creationSource: "server" })),
      Story.runs(t1, ["failed", "queued:held"]),
      Story.when(Thread.send(t1, "please continue")),
      Story.turnStarts(t1, "please continue"),
    );
  });

  it.effect("keeps a person's held message held after the continuation", () => {
    const story = Story.make({ name: "compaction-loop-person-held" });
    const t1 = Thread.ref("compaction-loop-person-held");
    return story(
      Story.runningTurn(t1, "active"),
      Story.when(Thread.queue(t1, "my next step")),
      Story.emit(loopFailure(t1, { message: "Codex is stuck", code: CODEX_COMPACTION_LOOP_CODE })),
      Story.runs(t1, ["failed", "queued:held"]),
      Story.when(
        continuation(
          Thread.send(t1, "Continue where you left off.", {
            createdBy: "agent",
            creationSource: "server",
          }),
        ),
      ),
      Story.turnStarts(t1, "Continue where you left off."),
      Story.emit(Provider.turnCompleted(t1)),
      Story.resumeQueuedRuns(),
      Story.runs(t1, ["failed", "queued:held", "completed"]),
    );
  });

  it.effect("starts an agent's work as before after an ordinary provider failure", () => {
    const story = Story.make({ name: "compaction-loop-other-failure" });
    const t1 = Thread.ref("compaction-loop-other-failure");
    return story(
      Story.runningTurn(t1, "active"),
      Story.emit(loopFailure(t1, { message: "Provider failed", code: "provider_failed" })),
      Story.when(Thread.send(t1, "tick", { createdBy: "agent", creationSource: "server" })),
      Story.turnStarts(t1, "tick"),
    );
  });
});
