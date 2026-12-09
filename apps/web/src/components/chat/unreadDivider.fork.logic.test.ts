import { describe, expect, it } from "vite-plus/test";

import { resolveUnreadAnchorAt, resolveUnreadBoundary } from "./unreadDivider.fork.logic";

const row = (id: string, createdAt: string, kind = "message", role = "assistant") => ({
  id,
  kind,
  createdAt,
  message: { role },
});
const rows = [
  row("reply-0", "2026-12-01T09:30:00.000Z"),
  row("reply-1", "2026-12-01T10:00:05.000Z"),
  row("user-2", "2026-12-01T11:00:00.000Z", "message", "user"),
  row("reply-2", "2026-12-01T11:00:05.000Z"),
  row("work-2", "2026-12-01T11:00:07.000Z", "work"),
  row("working", "2026-12-01T11:00:09.000Z", "working"),
];

describe("resolveUnreadAnchorAt", () => {
  const latestRun = {
    requestedAt: "2026-12-01T11:00:00.000Z",
    startedAt: "2026-12-01T11:00:01.000Z",
    completedAt: "2026-12-01T11:00:10.000Z",
  };

  it.each([
    ["never visited", null, null],
    ["a visit", "2026-12-01T10:30:00.000Z", "2026-12-01T10:30:00.000Z"],
    // Mark unread rewinds to 1 ms before completion; the rule goes above that run instead.
    ["a mark-unread rewind", "2026-12-01T11:00:09.999Z", "2026-12-01T10:59:59.999Z"],
  ])("anchors %s", (_, lastVisitedAt, expected) => {
    expect(resolveUnreadAnchorAt({ lastVisitedAt, latestRun })).toBe(expected);
  });
});

describe("resolveUnreadBoundary", () => {
  it.each([
    [
      "nothing when caught up",
      6,
      "2026-12-01T12:00:00.000Z",
      "2026-12-01T12:00:00.000Z",
      false,
      null,
    ],
    [
      "the first new row after the user's own message, past placeholders",
      6,
      "2026-12-01T09:45:00.000Z",
      "2026-12-01T11:00:08.000Z",
      false,
      { kind: "row", rowId: "reply-2", index: 3 },
    ],
    [
      "nothing when the new rows arrived after the open",
      6,
      "2026-12-01T11:00:02.000Z",
      "2026-12-01T11:00:04.000Z",
      false,
      null,
    ],
    [
      "the first row when every loaded row is new",
      2,
      "2026-12-01T09:00:00.000Z",
      "2026-12-01T10:00:06.000Z",
      false,
      { kind: "row", rowId: "reply-0", index: 0 },
    ],
    [
      "unloaded history",
      2,
      "2026-12-01T09:00:00.000Z",
      "2026-12-01T10:00:06.000Z",
      true,
      { kind: "before-loaded" },
    ],
  ])("finds %s", (_, rowCount, anchorAt, seenUntil, hasMoreHistory, expected) => {
    expect(
      resolveUnreadBoundary(rows.slice(0, rowCount), { anchorAt, seenUntil }, hasMoreHistory),
    ).toEqual(expected);
  });
});
