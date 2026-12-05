import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import { queuedRunsInDeliveryOrder } from "./QueuedRunOrder.ts";

const at = (time: string) => DateTime.makeUnsafe(`2026-01-01T${time}Z`);
const delegatedCompletion = {
  generation: 1,
  parentRunId: "run:parent",
  taskIds: ["task:child"],
};

describe("queued run delivery order", () => {
  it("delivers completions and queued messages in request order, keeping manual queue order", () => {
    const projection = {
      messages: [
        { id: "message:old", text: "old", attachments: [] },
        { id: "message:moved", text: "moved", attachments: [] },
        {
          id: "message:earlier-completion",
          delegatedCompletion,
          text: "Task completed",
          attachments: [],
        },
        {
          id: "message:later-completion",
          delegatedCompletion,
          text: "Task completed",
          attachments: [],
        },
      ],
      runs: [
        {
          id: "run:old",
          ordinal: 3,
          queuePosition: 2,
          requestedAt: at("10:00:00"),
          status: "queued",
          userMessageId: "message:old",
        },
        {
          id: "run:moved",
          ordinal: 4,
          queuePosition: 1,
          requestedAt: at("10:02:00"),
          status: "queued",
          userMessageId: "message:moved",
        },
        {
          id: "run:earlier-completion",
          ordinal: 2,
          queuePosition: 3,
          requestedAt: at("09:59:00"),
          status: "queued",
          userMessageId: "message:earlier-completion",
        },
        {
          id: "run:later-completion",
          ordinal: 5,
          queuePosition: 4,
          requestedAt: at("10:03:00"),
          status: "queued",
          userMessageId: "message:later-completion",
        },
      ],
    } as never;

    expect(queuedRunsInDeliveryOrder(projection).map((run) => run.id)).toEqual([
      "run:earlier-completion",
      "run:moved",
      "run:old",
      "run:later-completion",
    ]);
  });
  it("keeps steers ahead of request-ordered completions and compaction follow-ups next", () => {
    const projection = {
      messages: [
        { id: "message:completion", text: "Done", delegatedCompletion },
        { id: "message:steer", text: "Update" },
        { id: "message:compact", text: "/compact" },
        { id: "message:follow-up", text: "Continue" },
      ],
      runs: [
        {
          id: "run:completion",
          ordinal: 1,
          requestedAt: at("09:00:00"),
          status: "queued",
          userMessageId: "message:completion",
        },
        {
          id: "run:steer",
          ordinal: 2,
          requestedAt: at("10:00:00"),
          status: "queued",
          userMessageId: "message:steer",
          deliveryIntent: "steer",
        },
        {
          id: "run:compact",
          ordinal: 3,
          requestedAt: at("10:01:00"),
          status: "running",
          userMessageId: "message:compact",
        },
        {
          id: "run:follow-up",
          ordinal: 4,
          requestedAt: at("10:02:00"),
          status: "queued",
          userMessageId: "message:follow-up",
          afterCompactionMessageId: "message:compact",
        },
      ],
    } as never;
    expect(queuedRunsInDeliveryOrder(projection).map((run) => run.id)).toEqual([
      "run:follow-up",
      "run:steer",
      "run:completion",
    ]);
  });

  it("orders an agent's compaction with its Now prompt and uses the original send time for requeued steers", () => {
    const messages = [
      { id: "queued", text: "Separate turn", createdAt: at("10:00:00") },
      { id: "unread", text: "An unread steer", createdAt: at("10:01:00") },
      { id: "compact", text: "/compact", createdBy: "agent", createdAt: at("10:02:00") },
      { id: "after", text: "Resume after compaction", createdAt: at("10:02:01") },
      { id: "later", text: "Later update", createdAt: at("10:03:00") },
    ];
    const runs = messages.map((message, index) => ({
      id: "run:" + message.id,
      userMessageId: message.id,
      ordinal: index + 1,
      status: "queued",
      requestedAt: message.id === "unread" ? at("10:04:00") : message.createdAt,
      ...(message.id === "queued" ? { explicitQueue: true } : {}),
      ...(message.id !== "queued" && message.id !== "compact" ? { nowDelivery: true } : {}),
      ...(message.id === "after" ? { afterCompactionMessageId: "compact" } : {}),
    }));
    const order = queuedRunsInDeliveryOrder({ runs, messages } as never);
    expect(order.map(({ userMessageId }) => userMessageId)).toEqual([
      "unread",
      "compact",
      "after",
      "later",
      "queued",
    ]);
  });

  it("keeps an account move's system compaction ahead of a waiting Now message", () => {
    const messages = [
      { id: "now", text: "An update", createdAt: at("10:00:00") },
      {
        id: "compact",
        text: "/compact",
        createdBy: "user",
        creationSource: "server",
        createdAt: at("10:01:00"),
      },
      {
        id: "continue",
        text: "Continue after the account move",
        creationSource: "server",
        createdAt: at("10:01:01"),
      },
    ];
    const runs = messages.map((message, index) => ({
      id: "run:" + message.id,
      userMessageId: message.id,
      ordinal: index + 1,
      status: "queued",
      requestedAt: message.createdAt,
      ...(message.id === "now" ? { nowDelivery: true } : {}),
      ...(message.id === "continue" ? { afterCompactionMessageId: "compact" } : {}),
    }));
    const order = queuedRunsInDeliveryOrder({ runs, messages } as never);
    expect(order.map(({ userMessageId }) => userMessageId)).toEqual(["compact", "continue", "now"]);
  });
});
