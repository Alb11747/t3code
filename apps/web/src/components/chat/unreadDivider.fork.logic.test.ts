import { describe, expect, it } from "vite-plus/test";

import { resolveUnreadAnchorAt, resolveUnreadBoundary } from "./unreadDivider.fork.logic";

const row = (
  id: string,
  createdAt: string,
  kind = "message",
  role = "assistant",
  createdBy?: "user" | "agent",
  creationSource?: "web" | "server",
) => ({ id, kind, createdAt, message: { role, createdBy, creationSource } });
const rows = [
  row("reply-0", "2026-12-01T09:30:00.000Z"),
  row("reply-1", "2026-12-01T10:00:05.000Z"),
  row("user-2", "2026-12-01T11:00:00.000Z", "message", "user"),
  row("reply-2", "2026-12-01T11:00:05.000Z"),
  row("work-2", "2026-12-01T11:00:07.000Z", "work"),
  row("working", "2026-12-01T11:00:09.000Z", "working"),
];
// A steer or report another agent sent is role "user" but still new to the person.
const agentSentRows = [
  rows[0]!,
  row("reply-a", "2026-12-01T10:00:00.000Z"),
  row("steer", "2026-12-01T10:00:01.000Z", "message", "user", "agent"),
  row("reply-b", "2026-12-01T10:00:02.000Z"),
];
// A server resend is createdBy "user" but nobody typed it.
const serverSentRows = [
  rows[0]!,
  row("resend", "2026-12-01T10:00:00.000Z", "message", "user", "user", "server"),
  row("reply-c", "2026-12-01T10:00:02.000Z"),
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
      rows,
      "2026-12-01T12:00:00.000Z",
      "2026-12-01T12:00:00.000Z",
      false,
      null,
    ],
    [
      "the first new row after a message the user typed, past placeholders",
      rows,
      "2026-12-01T10:30:00.000Z",
      "2026-12-01T11:00:08.000Z",
      false,
      { kind: "row", rowId: "reply-2", index: 3 },
    ],
    [
      "the first new row before an agent-sent message",
      agentSentRows,
      "2026-12-01T09:45:00.000Z",
      "2026-12-01T10:00:03.000Z",
      false,
      { kind: "row", rowId: "reply-a", index: 1 },
    ],
    [
      "the first new row above a later message the user typed",
      rows,
      "2026-12-01T09:45:00.000Z",
      "2026-12-01T11:00:08.000Z",
      false,
      { kind: "row", rowId: "reply-1", index: 1 },
    ],
    [
      "a server resend as the first new row",
      serverSentRows,
      "2026-12-01T09:45:00.000Z",
      "2026-12-01T10:00:03.000Z",
      false,
      { kind: "row", rowId: "resend", index: 1 },
    ],
    [
      "nothing when the new rows arrived after the open",
      rows,
      "2026-12-01T11:00:02.000Z",
      "2026-12-01T11:00:04.000Z",
      false,
      null,
    ],
    [
      "the first row when every loaded row is new",
      rows.slice(0, 2),
      "2026-12-01T09:00:00.000Z",
      "2026-12-01T10:00:06.000Z",
      false,
      { kind: "row", rowId: "reply-0", index: 0 },
    ],
    [
      "unloaded history",
      rows.slice(0, 2),
      "2026-12-01T09:00:00.000Z",
      "2026-12-01T10:00:06.000Z",
      true,
      { kind: "before-loaded" },
    ],
  ])("finds %s", (_, timeline, anchorAt, seenUntil, hasMoreHistory, expected) => {
    expect(resolveUnreadBoundary(timeline, { anchorAt, seenUntil }, hasMoreHistory)).toEqual(
      expected,
    );
  });
});
