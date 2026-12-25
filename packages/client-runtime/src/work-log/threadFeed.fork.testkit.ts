import { MessageId, RunId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ProjectedTurnItem,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { describe, expect, it } from "vite-plus/test";
import {
  buildThreadFeed,
  deriveThreadFeedPresentation,
  type ThreadFeedEntry,
} from "./threadFeed.ts";

export function runThreadFeedForkSuite({
  base,
  projected,
  userMessage,
  command,
  assistantMessage,
  runId,
}: {
  runId: RunId;
  base: (
    id: string,
    time: string,
    ordinal: number,
  ) => Pick<
    Extract<OrchestrationV2TurnItem, { type: "notification" }>,
    | "id"
    | "threadId"
    | "runId"
    | "nodeId"
    | "providerThreadId"
    | "providerTurnId"
    | "nativeItemRef"
    | "parentItemId"
    | "ordinal"
    | "status"
    | "title"
    | "startedAt"
    | "completedAt"
    | "updatedAt"
  >;
  projected: (item: OrchestrationV2TurnItem, position: number) => OrchestrationV2ProjectedTurnItem;
  userMessage: () => Extract<OrchestrationV2TurnItem, { type: "user_message" }>;
  assistantMessage: () => Extract<OrchestrationV2TurnItem, { type: "assistant_message" }>;
  command: () => OrchestrationV2TurnItem;
}) {
  it("words a router account switch notice from its accounts", () => {
    const item = {
      ...base("switch", "2026-08-29T00:00:00.000Z", 1),
      type: "system_notice" as const,
      message: "server_notice",
      level: "info" as const,
      accountSwitch: { from: "work@example.com", to: "spare@example.com (Pro)" },
    };
    const activity = buildThreadFeed([projected(item, 0)]).flatMap((entry) =>
      entry.type === "activity-group" ? entry.activities : [],
    )[0];
    expect(activity?.icon).toBe("zap");
    expect(activity?.summary).toBe(
      "Switched from work@example.com to spare@example.com (Pro): work@example.com ran out of usage.",
    );
  });

  describe("buildThreadFeed", () => {
    it.each(["commentary", undefined] as const)(
      "keeps confirmed final answers visible across continuations ending with %s",
      (trailingPhase) => {
        const reply = (id: string, phase?: "final_answer" | "commentary") => ({
          ...assistantMessage(),
          id: TurnItemId.make(id),
          messageId: MessageId.make(id),
          ...(phase === undefined ? {} : { phase }),
        });
        const items: OrchestrationV2TurnItem[] = [
          userMessage(),
          command(),
          reply("first-answer", "final_answer"),
          {
            ...base("wake", "2026-06-20T00:00:04.000Z", 4),
            type: "notification",
            source: { kind: "system" },
            outcome: "completed",
            summary: "task_complete",
          },
          reply("progress", "commentary"),
          {
            ...userMessage(),
            id: TurnItemId.make("steer"),
            messageId: MessageId.make("steer"),
            inputIntent: "steer",
          },
          reply("second-answer", "final_answer"),
          reply("trailing", trailingPhase),
        ];
        const present = (turnItems: typeof items, expanded = false) =>
          deriveThreadFeedPresentation(
            buildThreadFeed(turnItems.map((item, position) => projected(item, position))),
            null,
            expanded ? new Set([runId, RunId.make(`${runId}:steer:steer`)]) : new Set(),
          );
        const assistantIds = (entries: ThreadFeedEntry[]) =>
          entries.flatMap((entry) =>
            entry.type === "message" && entry.message.role === "assistant" ? [entry.id] : [],
          );
        expect(assistantIds(present(items.slice(0, 3)))).toEqual(["first-answer"]);
        expect(assistantIds(present(items))).toEqual([
          "first-answer",
          "second-answer",
          ...(trailingPhase === undefined ? ["trailing"] : []),
        ]);
        expect(
          assistantIds(
            present(
              items.map((item) =>
                item.id === "first-answer"
                  ? { ...item, status: "interrupted", completedAt: null }
                  : item,
              ),
            ),
          ),
        ).not.toContain("first-answer");
        expect(assistantIds(present(items, true))).toEqual([
          "first-answer",
          "progress",
          "second-answer",
          "trailing",
        ]);
      },
    );
  });
}
