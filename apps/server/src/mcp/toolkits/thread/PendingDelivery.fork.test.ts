import { PendingDeliveryPage, ThreadId, type OrchestrationV2Run } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";
import { expect, it } from "vite-plus/test";
import { pendingDeliveryPage } from "./PendingDelivery.fork.ts";

const isPendingDeliveryPage = Schema.is(PendingDeliveryPage);

it("keeps the next unread ID when a 77-record queue drains between pages", () => {
  const target = ThreadId.make("target");
  const now = DateTime.makeUnsafe("2026-12-19T00:01:00Z");
  const runs = Array.from({ length: 77 }, (_, i) => ({
    id: "run-" + i,
    userMessageId: "message-" + i,
    ordinal: i + 1,
    requestedAt: DateTime.subtract(now, { seconds: 60 }),
    status: "queued",
    ...(i < 14 ? { inboxOnly: true } : {}),
    ...(i === 0 ? { deliveryUncertain: true } : {}),
    ...(i === 14 ? { queueHeld: true } : {}),
    ...(i === 15 ? { afterCompactionMessageId: "compact" } : {}),
  })).reverse() as unknown as ReadonlyArray<OrchestrationV2Run>;
  const first = pendingDeliveryPage(target, runs, now);
  expect(isPendingDeliveryPage(first)).toBe(true);
  expect(first.pending.filter((row) => row.lane === "inbox")).toHaveLength(14);
  expect(first.pending[0]).toMatchObject({ state: "uncertain", ageMs: 60000 });
  expect(first.pending[14]?.state).toBe("held");
  expect(first.pending[15]?.afterCompaction).toBe("compact");
  const expiring = runs.map((run) => ({ ...run, inboxExpiresAt: now }));
  const expired = pendingDeliveryPage(target, expiring, now, 2, 13);
  expect(expired).toMatchObject({ pending: [], nextCursor: 15 });
  expect(pendingDeliveryPage(target, expiring, now, 1, 1).pending[0]).toMatchObject({
    state: "uncertain",
    expiresAt: DateTime.formatIso(now),
  });
  const remaining = runs.filter((run) => run.ordinal > 20);
  const next = pendingDeliveryPage(target, remaining, now, first.nextCursor!, 100);
  expect(next.nextCursor).toBeNull();
  expect([...first.pending, ...next.pending].map((row) => row.messageId)).toEqual(
    Array.from({ length: 77 }, (_, i) => "message-" + i),
  );
});
