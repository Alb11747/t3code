import { assert, describe, expect, it } from "@effect/vitest";
import type { AgentWork } from "@t3tools/contracts/agentWork.fork";
import {
  CommandId,
  MessageId,
  RunId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ServerCommand } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { Provider, Story, Thread } from "../../testkit/story/Story.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import {
  createWatchingThread,
  layerTest,
  send,
} from "../orchestration-v2/ThreadStop.fork.testkit.ts";
import {
  AgentWorkHook,
  type AgentWorkQuestion,
  type AgentWorkVerdict,
  askBeforeTurn,
  CurrentAgentWork,
  rejectionReasonOf,
} from "./agentWork.fork.ts";

const stubHook = (
  verdict: AgentWorkVerdict,
  { onlyFor }: { readonly onlyFor?: AgentWorkQuestion["trigger"] } = {},
) => {
  const asked: Array<AgentWorkQuestion> = [];
  const reported = new Set<string>();
  return {
    asked,
    hook: {
      enabled: Effect.succeed(true),
      ask: (question: AgentWorkQuestion) =>
        Effect.sync(() => {
          asked.push(question);
          return onlyFor === undefined || onlyFor === question.trigger ? verdict : {};
        }),
      firstReport: (problem: string) => !reported.has(problem) && !!reported.add(problem),
    },
  };
};
const refusal = "The user's work hook refused this on test: keep the rest.";
const byAgent = { createdBy: "agent", creationSource: "mcp" } as const;
const byServer = { createdBy: "agent", creationSource: "server" } as const;
const notification = {
  source: { kind: "command" },
  outcome: "completed",
  summary: "child finished",
} as const;

describe("the work hook at turn start", () => {
  const story = Story.make({ name: "work-hook" });
  // A story fails when a provider call stays unanswered, so it also proves what did not start.

  it.effect("ends a refused turn and starts the person's message behind it", () => {
    const t1 = Thread.ref("work-hook-refused");
    const { hook, asked } = stubHook({ refusal });
    return Effect.gen(function* () {
      yield* story(
        Story.runningTurn(t1, "first"),
        Story.when(Thread.queue(t1, "from an agent", byAgent)),
        Story.when(Thread.queue(t1, "mine")),
        Story.emit(Provider.turnCompleted(t1)),
        // The text opens with a handoff, because the refused turn never reached the provider.
        Story.turnStarts(t1, /mine/),
        Story.emit(Provider.turnCompleted(t1)),
        Story.runs(t1, ["completed", "failed", "completed"]),
        Story.projection(t1, (projection) => {
          const failures = projection.turnItems.flatMap((item) =>
            item.type === "error" ? [item.failure] : [],
          );
          expect(failures).toMatchObject([
            { class: "validation_error", code: "work_hook_refused", message: refusal },
          ]);
        }),
      );
      expect(asked).toHaveLength(1);
      expect(asked[0]).toMatchObject({ trigger: "agent", thread: { id: t1, isNew: false } });
    }).pipe(Effect.provideService(AgentWorkHook, hook));
  });

  it.effect("asks about a schedule a person created", () => {
    const t1 = Thread.ref("work-hook-schedule");
    const { hook, asked } = stubHook({ refusal });
    return Effect.gen(function* () {
      yield* story(
        Story.runningTurn(t1, "first"),
        Story.emit(Provider.turnCompleted(t1)),
        Story.when(Thread.send(t1, "tick", { scheduledTaskId: ScheduledTaskId.make("task:1") })),
        Story.runs(t1, ["completed", "failed"]),
      );
      expect(asked.map(({ trigger }) => trigger)).toEqual(["schedule"]);
    }).pipe(Effect.provideService(AgentWorkHook, hook));
  });

  it.effect("counts a resume as the turn it goes on with, and never asks about a notice", () => {
    const t1 = Thread.ref("work-hook-resume");
    const { hook, asked } = stubHook({});
    const resume = "Continue where you left off.";
    const turn = (text: string, options = {}) => [
      Story.when(Thread.send(t1, text, options)),
      Story.turnStarts(t1, new RegExp(text)),
      Story.emit(Provider.turnCompleted(t1)),
    ];
    return Effect.gen(function* () {
      yield* story(
        Story.when(Thread.create(t1)),
        ...turn("mine"),
        ...turn(resume, byServer),
        Story.when(Thread.queue(t1, "child finished", { ...byServer, notification })),
        Story.turnStarts(t1, /child finished/),
        Story.emit(Provider.turnCompleted(t1)),
      );
      expect(asked).toEqual([]);
      yield* story(
        Story.when(Thread.create(t1)),
        ...turn("from an agent", byAgent),
        ...turn(resume, byServer),
      );
      expect(asked.map(({ trigger }) => trigger)).toEqual(["agent", "resume"]);
    }).pipe(Effect.provideService(AgentWorkHook, hook));
  });

  it.effect("brings a finished child's result to an agent's thread without asking", () => {
    const parent = Thread.ref("work-hook-parent");
    const child = Thread.ref("work-hook-child");
    const { hook, asked } = stubHook({ refusal }, { onlyFor: "resume" });
    return Effect.gen(function* () {
      yield* story(
        Story.when(Thread.create(parent)),
        Story.when(Thread.send(parent, "delegate a review", byAgent)),
        Story.turnStarts(parent, /delegate a review/),
        Story.when(Thread.delegate(parent, "review diff", { as: child })),
        Story.turnStarts(child),
        Story.emit(Provider.turnCompleted(parent)),
        Story.emit(Provider.assistantMessage(child, "DIFF_REVIEWED")),
        Story.emit(Provider.turnCompleted(child)),
        Story.turnStarts(parent, /DIFF_REVIEWED/),
        Story.emit(Provider.turnCompleted(parent)),
      );
      expect(asked.map(({ trigger }) => trigger)).toEqual(["agent", "agent"]);
    }).pipe(Effect.provideService(AgentWorkHook, hook));
  });

  it.effect.each([
    ["a person's turn after a restart", "web", "restartContinuationOfRunId", "failed", []],
    ["an agent's turn after a restart", "mcp", "restartContinuationOfRunId", "failed", ["resume"]],
    ["what a restart stopped after a turn", "mcp", "restartContinuationOfRunId", "completed", []],
    ["an agent's turn after a limit", "mcp", "usageLimitContinuationOfRunId", "failed", ["resume"]],
  ] as const)("knows %s from new work", ([, creationSource, link, status, triggers]) => {
    const threadId = ThreadId.make("thread:linked");
    const earlier = { id: RunId.make("run:1"), ordinal: 1, status, startedAt: 1 };
    const next = {
      id: RunId.make("run:2"),
      ordinal: 2,
      status: "starting",
      startedAt: null,
      userMessageId: "message:2",
      [link]: earlier.id,
    };
    const createdBy = creationSource === "web" ? "user" : "agent";
    const read = (_threadId: unknown, _fields: unknown, filter: Record<string, unknown>) =>
      Effect.succeed({
        thread: { id: threadId },
        runs: [earlier, next].filter(({ id }) => (filter.runIds as Array<string>)?.includes(id)),
        messages:
          filter.messageRunIds === undefined
            ? [{ ...byServer, notification }]
            : [{ createdBy, creationSource }],
      });
    const { hook, asked } = stubHook({});
    return Effect.gen(function* () {
      yield* askBeforeTurn(hook, read as never, threadId, next.id);
      expect(asked.map(({ trigger }) => trigger)).toEqual(triggers);
    });
  });

  it.effect("starts the work and says once why the hook did not decide", () => {
    const t1 = Thread.ref("work-hook-broken");
    const { hook } = stubHook({ problem: "It is broken." });
    const turn = (text: string) => [
      Story.when(Thread.send(t1, text, byAgent)),
      Story.turnStarts(t1, new RegExp(text)),
      Story.emit(Provider.turnCompleted(t1)),
    ];
    return story(
      Story.when(Thread.create(t1)),
      ...turn("one"),
      ...turn("two"),
      Story.projection(t1, (projection) => {
        assert.deepEqual(
          projection.turnItems.flatMap((item) =>
            item.type === "system_notice" ? [item.message] : [],
          ),
          ["It is broken."],
        );
      }),
    ).pipe(Effect.provideService(AgentWorkHook, hook));
  });
});

describe("the work hook when work is asked for", () => {
  const parentId = ThreadId.make("thread:work-hook-parent");
  const work: AgentWork = { kind: "plan", importance: "high" };
  const modelSelection = {
    instanceId: ProviderInstanceId.make("codex"),
    model: "gpt-5.1-codex",
  };
  const withHook = (verdict: AgentWorkVerdict) => {
    const { hook, asked } = stubHook(verdict);
    return { asked, layer: layerTest.pipe(Layer.provide(Layer.succeed(AgentWorkHook, hook))) };
  };
  const delegation = Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* createWatchingThread(parentId, 1);
    yield* send(parentId, "go", "start_immediately");
    const parentRun = (yield* orchestrator.getThreadProjection(parentId)).runs[0]!;
    return {
      type: "delegated_task.request",
      commandId: CommandId.make("command:work-hook:delegate"),
      parentThreadId: parentId,
      parentRunId: parentRun.id,
      parentNodeId: parentRun.rootNodeId!,
      task: "Review the plan",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      completionWake: "always",
      createdBy: "agent",
      creationSource: "mcp",
    } satisfies OrchestrationV2ServerCommand;
  });

  it.effect("refuses before anything exists, with the hook's text", () => {
    const { layer, asked } = withHook({ refusal });
    return Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const error = yield* threads.dispatch(yield* delegation).pipe(Effect.flip);
      expect(rejectionReasonOf(error)).toBe(refusal);
      expect((yield* threads.getThreadProjection(parentId)).subagents).toEqual([]);
      expect(asked).toMatchObject([{ trigger: "agent", replaceableIn: "full-access" }]);
    }).pipe(Effect.provide(layer));
  });

  it.effect("uses the hook's model and keeps what the agent said for the turn's start", () => {
    const { layer, asked } = withHook({
      modelSelection: { ...modelSelection, model: "gpt-5.1-codex-mini" },
    });
    return Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const command = yield* delegation;
      yield* threads.dispatch(command).pipe(Effect.provideService(CurrentAgentWork, work));
      const { subagents } = yield* threads.getThreadProjection(parentId);
      const child = yield* threads.getThreadProjection(subagents[0]!.childThreadId!);
      expect(child.thread.modelSelection.model).toBe("gpt-5.1-codex-mini");
      expect(child.messages[0]?.agentWork).toEqual(work);
      expect(asked[0]?.messages[0]?.agentWork).toEqual(work);

      // A replay of the accepted command is not asked again.
      yield* threads.dispatch(command);
      expect(asked).toHaveLength(1);
    }).pipe(Effect.provide(layer));
  });

  it.effect("lets a person, a notice and a steer pass", () => {
    const { layer, asked } = withHook({ refusal });
    return Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      yield* createWatchingThread(parentId, 1);
      const message = (id: string, extra: object) =>
        ({
          type: "message.dispatch",
          commandId: CommandId.make(`command:${id}`),
          messageId: MessageId.make(`message:${id}`),
          threadId: parentId,
          text: id,
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
          ...extra,
        }) as OrchestrationV2ServerCommand;
      yield* threads.dispatch(message("mine", {}));
      yield* threads.dispatch(
        message("notice", {
          ...byServer,
          notification,
        }),
      );
      const targetRunId = RunId.make("run:none");
      yield* threads
        .dispatch(
          message("steer", { ...byAgent, dispatchMode: { type: "steer_active", targetRunId } }),
        )
        .pipe(Effect.exit);
      expect(asked).toEqual([]);
      const error = yield* threads.dispatch(message("agent", byAgent)).pipe(Effect.flip);
      expect(rejectionReasonOf(error)).toBe(refusal);
    }).pipe(Effect.provide(layer));
  });
});
