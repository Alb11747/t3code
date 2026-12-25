import {
  ThreadNeedsAttention,
  ThreadNeedsAttentionInput,
} from "@t3tools/contracts/threadNeedsAttention.fork";
import { mSource } from "gt-i18n";
import * as Schema from "effect/Schema";
import { expect, it } from "vite-plus/test";

import {
  needsAttentionTimeLeft,
  rowNeedsAttentionDeadline,
} from "./needsAttentionDeadline.fork.ts";

const deadline = "2026-12-25T17:00:00.000Z";
const mark = { reason: "Sign in", at: "2026-12-24T09:00:00.000Z" };

it("shows the time left on the mark's own status, then overdue", () => {
  const label = (now: string) => needsAttentionTimeLeft(deadline, Date.parse(now), mSource);
  expect(label("2026-12-23T12:00:00Z")).toBe("· 2d left");
  expect(label("2026-12-25T11:30:00Z")).toBe("· 5h left");
  expect(label("2026-12-25T16:59:30Z")).toBe("· 1m left");
  expect(label(deadline)).toBe("· Overdue");

  const thread = { source: { needsAttention: { ...mark, deadline } } };
  expect(rowNeedsAttentionDeadline("action", thread)).toBe(deadline);
  expect(rowNeedsAttentionDeadline("approval", thread)).toBeNull();
  expect(rowNeedsAttentionDeadline("action", { source: { needsAttention: mark } })).toBeNull();
});

it("keeps marks without a deadline and rejects a deadline without an offset", () => {
  const decodeMark = Schema.decodeUnknownSync(ThreadNeedsAttention);
  expect(decodeMark(mark)).toEqual(mark);
  expect(decodeMark({ ...mark, deadline })).toEqual({ ...mark, deadline });

  const accepts = Schema.is(ThreadNeedsAttentionInput);
  expect(accepts("Sign in")).toBe(true);
  expect(accepts({ reason: "Sign in", deadline: "2026-12-25T12:00:00-05:00" })).toBe(true);
  expect(accepts({ reason: "Sign in", deadline: "2026-12-25T12:00:00" })).toBe(false);
  expect(accepts({ reason: "Sign in", deadline: "tomorrow" })).toBe(false);
});
