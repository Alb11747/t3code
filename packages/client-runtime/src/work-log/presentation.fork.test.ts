import { expect, it } from "vite-plus/test";
import { mSource } from "gt-i18n";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { formatMessageTimestamp } from "@t3tools/shared/messageTimestamp";
import {
  contextCompactionLabel,
  reportingThreadNoticePresentation,
  systemNoticeLabel,
} from "./presentation.js";

it("explains a skipped idle compaction distinctly from a stopped compaction", () => {
  expect(contextCompactionLabel({ status: "cancelled" })).toBe("Context compaction stopped");
  expect(
    contextCompactionLabel({
      status: "cancelled",
      skipped: true,
      summary: "The warm account was unavailable.",
    }),
  ).toBe("Idle compaction skipped · The warm account was unavailable.");
});

it("words a router account switch from its accounts, not the server's text", () => {
  expect(
    systemNoticeLabel({
      message: "server-authored English",
      accountSwitch: { from: "work", to: "spare (Pro)" },
    }),
  ).toBe("Switched from work to spare (Pro): work ran out of usage.");
  expect(systemNoticeLabel({ message: "Other notice" })).toBe("Other notice");
});

it("shows a router wait's times in the reader's zone", () => {
  const resetAt = "2026-12-22T19:10:00.000Z";
  const label = systemNoticeLabel({
    message: `Stalled on work@example.com. The 5-hour usage window resets at ${resetAt}.`,
    keepWarm: { resetAt, releaseAt: resetAt },
  });
  expect(label).toBe(
    `Stalled on work@example.com. The 5-hour usage window resets at ${formatMessageTimestamp(resetAt)}.`,
  );
  expect(label).not.toContain("T19:10");
});

it("localizes the compaction warning and retains the router's reason", () => {
  const labels: Parameters<typeof mSource>[0][] = [];
  expect(
    systemNoticeLabel(
      { message: "Automatic compaction was skipped. The warm cache expired." },
      (label) => {
        labels.push(label);
        return mSource(label);
      },
    ),
  ).toBe("Automatic compaction was skipped. The warm cache expired.");
  expect(labels).toEqual(["Automatic compaction was skipped."]);
});

it("recovers the reporter title and summary from an older notification without exposing its ID", () => {
  const childThreadId = ThreadId.make("reporter:from:another:project");
  const notice = {
    source: { kind: "reporting_thread" as const, childThreadId },
    outcome: "updated" as const,
    summary: `Thread "Quota watch" (${childThreadId}) needs input`,
  };
  expect(reportingThreadNoticePresentation(notice, undefined)).toEqual({
    title: "Quota watch",
    detail: "needs input",
    status: null,
    statusLabel: "Updated",
  });
  expect(reportingThreadNoticePresentation(notice, "Current title")?.title).toBe("Current title");
  expect(
    reportingThreadNoticePresentation(
      {
        ...notice,
        outcome: "completed",
        summary: `Thread "Quota watch" (${childThreadId}) finished`,
      },
      undefined,
    ),
  ).toMatchObject({ title: "Quota watch", detail: null, statusLabel: "Finished" });
  expect(
    reportingThreadNoticePresentation(
      { ...notice, summary: `Thread ${childThreadId} is held` },
      undefined,
    ),
  ).toMatchObject({ title: "Reporting thread", detail: "is held" });
});
