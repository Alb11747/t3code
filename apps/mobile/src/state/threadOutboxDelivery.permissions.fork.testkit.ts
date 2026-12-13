import { expect, it } from "vite-plus/test";
import {
  composerOutboxDelivery,
  decodeQueuedThreadMessage,
  encodeQueuedThreadMessage,
  type QueuedThreadMessage,
} from "./thread-outbox-model";

export function runThreadOutboxDeliveryPermissionsForkSuite({
  setOperateGrant,
  message,
  enqueue,
  runDrain,
  remaining,
  startInputs,
}: {
  setOperateGrant: (environmentId: string, granted: boolean) => void;
  message: (overrides: Partial<QueuedThreadMessage>) => QueuedThreadMessage;
  enqueue: (queued: QueuedThreadMessage) => Promise<unknown>;
  runDrain: () => Promise<void>;
  remaining: () => readonly QueuedThreadMessage[];
  startInputs: () => readonly unknown[];
}) {
  it.each([
    { action: "auto", deferSteerForCompaction: true, expected: "auto" },
    { action: "auto", deferSteerForCompaction: false, expected: "start" },
    { action: "queue", deferSteerForCompaction: true, expected: "queue" },
  ] as const)(
    "delivers $expected for a composer $action (compaction deferral: $deferSteerForCompaction)",
    async ({ action, deferSteerForCompaction, expected }) => {
      setOperateGrant("secondary", true);
      const queued = message(composerOutboxDelivery(action, deferSteerForCompaction));
      await enqueue(decodeQueuedThreadMessage(encodeQueuedThreadMessage(queued)));
      await runDrain();

      expect(startInputs()).toEqual([
        expect.objectContaining({ creationSource: "mobile", dispatchMode: expected }),
      ]);
      expect(remaining()).toEqual([]);
    },
  );
}
