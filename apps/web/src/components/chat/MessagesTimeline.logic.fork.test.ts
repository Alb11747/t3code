import { TurnItemId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import { deriveTimelineEntriesFromVisibleTurnItems } from "../../session-logic";
import { makeStreamingTimelineFixture } from "../../test-fixtures";
import { describe, expect, it } from "vite-plus/test";
import { workEntryDisplayLabel } from "./MessagesTimeline.logic";
import { workEntryIconName } from "@t3tools/client-runtime/work-log/entry-icon";

describe("deriveMessagesTimelineRows", () => {
  it("words a router account switch notice from its accounts", () => {
    const fixture = makeStreamingTimelineFixture();
    const id = TurnItemId.make("account-switch-notice");
    const [notice] = deriveTimelineEntriesFromVisibleTurnItems({
      visibleTurnItems: [
        {
          ...fixture.visibleTurnItems[0]!,
          sourceItemId: id,
          item: {
            id,
            threadId: fixture.threadId,
            runId: null,
            nodeId: null,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 0,
            startedAt: DateTime.makeUnsafe(fixture.time(1)),
            completedAt: DateTime.makeUnsafe(fixture.time(1)),
            updatedAt: DateTime.makeUnsafe(fixture.time(1)),
            type: "system_notice",
            message: "server-authored English",
            level: "info",
            accountSwitch: { from: "work@example.com", to: "spare@example.com (Pro)" },
            title: "Account switched",
            status: "completed",
          },
        },
      ],
      optimisticMessages: [],
    });
    if (notice?.kind !== "work") throw new Error("Expected a notice work entry");
    expect(workEntryIconName(notice.entry)).toBe("zap");
    expect(workEntryDisplayLabel(notice.entry, undefined)).toBe(
      "Switched from work@example.com to spare@example.com (Pro): work@example.com ran out of usage.",
    );
  });
});
