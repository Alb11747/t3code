import { assert, it } from "@effect/vitest";
import { ScheduledTaskId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";

import { withSummary } from "../src/orchestration-v2/CompactionSummary.fork.ts";
import { Provider, Story, Thread } from "../testkit/story/Story.ts";

const source = { instanceId: ProviderInstanceId.make("claude"), model: "claude-sonnet-4-6" };
const target = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
const daily = { freshContext: true, scheduledTaskId: ScheduledTaskId.make("task:daily") };
const story = Story.make({
  name: "reply-handoff",
  defaultModel: source,
  providers: { claude: { driver: "claudeAgent" }, codex: { driver: "codex" } },
});
const { claude, codex } = story.providers;
const compact = (threadId: ThreadId, text: string) =>
  Story.emit(
    Provider.turnItem(
      threadId,
      withSummary(
        {
          id: "compact-" + text.split("_")[0],
          type: "compaction" as const,
          driver: ProviderDriverKind.make("claudeAgent"),
          status: "completed" as const,
        },
        text,
      ),
    ),
  );

// context-handoff and scheduled sessions must agree on which conversation the reply continues.
it.effect.each([false, true])(
  "hands over the latest schedule for a personal reply (queued=%s)",
  (queued) => {
    const t = Thread.ref("daily");
    return story(
      Story.when(Thread.create(t)),
      Story.when(Thread.send(t, "first daily", daily)),
      Story.turnStarts(t, /first daily/, { provider: claude }),
      Story.emit(Provider.turnCompleted(t)),
      Story.when(Thread.send(t, "discuss first")),
      Story.turnStarts(t, /discuss first/, { provider: claude }),
      compact(t, "OLD_PRIVATE"),
      Story.emit(Provider.turnCompleted(t)),
      Story.when(Thread.send(t, "next daily", daily)),
      Story.turnStarts(t, /next daily/, { provider: claude }),
      compact(t, "NEW_PRIVATE"),
      Story.emit(Provider.assistantMessage(t, "NEW_TAIL")),
      ...(queued ? [Story.when(Thread.queue(t, "reply", { modelSelection: target }))] : []),
      Story.emit(Provider.turnCompleted(t)),
      ...(queued ? [] : [Story.when(Thread.send(t, "reply", { modelSelection: target }))]),
      Story.call(claude.unloadThread, { threadId: t }),
      Story.succeed(claude.unloadThread),
      Story.call(claude.unloadThread, { threadId: t }),
      Story.succeed(claude.unloadThread),
      Story.turnStarts(t, /NEW_TAIL[\s\S]*reply/, { provider: codex }),
      Story.emit(Provider.turnCompleted(t)),
      Story.projection(t, (p) => {
        assert.notInclude(JSON.stringify(p.turnItems), "_PRIVATE");
        const history = p.contextHandoffs
          .at(-1)
          ?.history?.messages.map((m) => m.text)
          .join("\n");
        assert.deepEqual(history?.match(/\w+_PRIVATE/g), ["NEW_PRIVATE"]);
      }),
    );
  },
);

it.effect("keeps a fresh schedule summary out of a regular conversation after switching", () => {
  const t = Thread.ref("regular");
  return story(
    Story.runningTurn(t, "plan"),
    compact(t, "MAIN_PRIVATE"),
    Story.emit(Provider.turnCompleted(t)),
    Story.when(Thread.send(t, "daily", daily)),
    Story.turnStarts(t, /daily/, { provider: claude }),
    compact(t, "SIDE_PRIVATE"),
    Story.emit(Provider.turnCompleted(t)),
    Story.when(Thread.send(t, "continue", { modelSelection: target })),
    Story.call(claude.unloadThread, { threadId: t }),
    Story.succeed(claude.unloadThread),
    Story.call(claude.unloadThread, { threadId: t }),
    Story.succeed(claude.unloadThread),
    Story.turnStarts(t, /MAIN_PRIVATE[\s\S]*continue/, { provider: codex }),
    Story.emit(Provider.turnCompleted(t)),
    Story.projection(t, (p) => {
      assert.notInclude(JSON.stringify(p.turnItems), "_PRIVATE");
      assert.notInclude(JSON.stringify(p.contextHandoffs), "SIDE_PRIVATE");
    }),
  );
});
