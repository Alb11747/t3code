import { EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PROVIDER_SEND_TURN_MAX_INPUT_CHARS } from "@t3tools/contracts/chatAttachment";
import { serializeAssistantCitation } from "@t3tools/shared/assistantCitations";
import { backgroundWorkNotification } from "@t3tools/provider-core/server/notification";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import { batchItemText } from "./AgentMessageBatch.fork.ts";
import {
  queuedAgentReportBatch,
  queuedBatchDelivery,
  queuedRunsInDeliveryOrder,
  waitingNowSteerIds,
} from "./QueuedRunOrder.ts";
import { coalesceInboxReports } from "./ReportInboxBatch.fork.ts";

const reportNotification = {
  source: { kind: "reporting_thread", childThreadId: "sender" },
  outcome: "completed",
  summary: "Report ready",
};

it.each([
  { label: "follows the reordered queue", text: "Earlier report", expected: ["earlier"] },
  {
    label: "joins a report that follows the thread's model while the models match",
    text: "Earlier report",
    followsThreadSelection: true,
    expected: ["earlier"],
  },
  { label: "stops before inline skills", text: "Please $review the diff", expected: [] },
  {
    label: "keeps inline skill-like text literal in generated reports",
    text: "[T3 Code: Reporter finished.]\n\nIts final message:\nPlease $review the diff",
    expected: ["earlier"],
  },
  {
    label: "stops before quotes make the batch too long",
    text:
      "x".repeat(15_000) +
      serializeAssistantCitation({
        version: 1,
        environmentId: EnvironmentId.make("env"),
        threadId: ThreadId.make("thread"),
        messageId: MessageId.make("assistant"),
        text: "\u0001".repeat(8_000),
        start: 0,
        end: 8_000,
        prefix: "",
        suffix: "",
      }),
    expected: [],
  },
])("$label when batching queued reports", ({ text, expected, followsThreadSelection }) => {
  const messages = [
    { id: "earlier", text, followsThreadSelection },
    { id: "later", text: "y".repeat(65_000) },
  ].map((message) => ({
    ...message,
    createdBy: "agent",
    creationSource: "server",
    notification: reportNotification,
    senderThreadId: "sender",
    attachments: [],
  }));
  const runs = messages.map((message, index) => ({
    id: message.id,
    userMessageId: message.id,
    threadId: "receiver",
    providerThreadId: "provider",
    ordinal: index + 1,
    queuePosition: 2 - index,
    startedAt: null,
    requestedAt: DateTime.makeUnsafe("2026-01-01T00:00:00Z"),
    modelSelection: { instanceId: "claude", model: "model" },
    status: "queued",
  }));

  const batch = queuedAgentReportBatch(
    { runs, messages } as never,
    runs[1] as never,
    messages[1] as never,
  );
  expect(batch.map(({ message }) => message.id)).toEqual(expected);
});

it.each([
  { label: "a delegated completion notice", message: { delegatedCompletion: {} }, joins: true },
  { label: "a reportTo notice", joins: true },
  {
    label: "a command progress notice",
    message: { notification: { source: { kind: "command" }, outcome: "updated" } },
    joins: false,
  },
  {
    label: "a buffered provider wake as a member",
    message: { creationSource: "provider" },
    joins: false,
  },
  {
    label: "a buffered provider wake as a lead",
    leadMessage: { creationSource: "provider" },
    joins: false,
  },
  {
    label: "an ordinary agent message",
    message: { creationSource: "mcp", notification: undefined },
    joins: true,
  },
  {
    label: "a text wake for a finished background command",
    message: {
      notification: backgroundWorkNotification([{ kind: "command", outcome: "completed" }]),
    },
    joins: true,
  },
  { label: "a scheduled prompt", message: { scheduledTaskId: "task" }, joins: false },
  {
    label: "a scheduled Auto prompt",
    message: { scheduledTaskId: "task", notification: undefined },
    run: { queueIntent: "auto" },
    joins: false,
  },
  {
    label: "a PR watch notice",
    message: { notification: { source: { kind: "monitor", pullRequest: {} } } },
    joins: false,
  },
  {
    label: "a human lead",
    leadMessage: { createdBy: "user", creationSource: "web", notification: undefined },
    joins: false,
  },
  {
    label: "a person's message from a client without recorded intent",
    message: { createdBy: "user", creationSource: "web", notification: undefined },
    run: { deliveryIntent: "auto" },
    joins: false,
  },
  {
    label: "a person's Auto message from a capable client",
    message: { createdBy: "user", creationSource: "mobile", notification: undefined },
    run: { queueIntent: "auto" },
    joins: false,
  },
  {
    label: "a person's explicit Queue",
    message: { createdBy: "user", creationSource: "web", notification: undefined },
    run: { queueIntent: "queue" },
    joins: false,
  },
  {
    label: "a person's steer",
    message: { createdBy: "user", creationSource: "web", notification: undefined },
    run: { queueIntent: "auto", deliveryIntent: "steer" },
    joins: false,
  },
  { label: "an explicitly queued agent message", run: { explicitQueue: true }, joins: true },
  { label: "a slash command", message: { text: "/review" }, joins: false },
  { label: "a message with attachments", message: { attachments: [{ id: "a" }] }, joins: false },
  { label: "a fresh-context message", run: { freshContext: true }, joins: false },
] as const)("$label joins a shared turn: $joins", ({ message, run, leadMessage, joins }) => {
  const messages = [
    { id: "lead", text: "Lead report", ...leadMessage },
    { id: "next", text: "Next item", ...message },
  ].map((row) => ({
    createdBy: "agent",
    creationSource: "server",
    senderThreadId: "sender",
    notification: reportNotification,
    attachments: [],
    ...row,
  }));
  const runs = messages.map((row, index) => ({
    id: row.id,
    userMessageId: row.id,
    threadId: "receiver",
    providerThreadId: "provider",
    ordinal: index + 1,
    queuePosition: index + 1,
    startedAt: null,
    requestedAt: DateTime.makeUnsafe("2026-01-01T00:00:00Z"),
    modelSelection: { instanceId: "claude", model: "model" },
    status: "queued",
    ...(index === 1 ? run : {}),
  }));
  const batch = queuedAgentReportBatch(
    { runs, messages } as never,
    runs[0] as never,
    messages[0] as never,
  );
  expect(batch.map(({ message }) => message.id)).toEqual(joins ? ["next"] : []);
});

it("delivers pending steering before completion notices while explicit Queue keeps its order", () => {
  const projection = {
    messages: [
      { id: "queue-first", text: "First" },
      { id: "completion", text: "Completed", delegatedCompletion: { taskIds: ["child"] } },
      { id: "auto", text: "Auto" },
      { id: "steer", text: "Steer" },
      { id: "queue-last", text: "Last" },
      { id: "goal", text: "/goal finish the work", attachments: [] },
    ],
    runs: [
      { id: "queue-first", userMessageId: "queue-first", ordinal: 1, status: "queued" },
      { id: "completion", userMessageId: "completion", ordinal: 2, status: "queued" },
      { id: "auto", userMessageId: "auto", ordinal: 3, status: "queued", deliveryIntent: "auto" },
      {
        id: "steer",
        userMessageId: "steer",
        ordinal: 4,
        status: "queued",
        deliveryIntent: "steer",
      },
      { id: "queue-last", userMessageId: "queue-last", ordinal: 5, status: "queued" },
      { id: "goal", userMessageId: "goal", ordinal: 6, status: "queued", queuePosition: 1 },
    ].map((run) => ({ ...run, requestedAt: DateTime.makeUnsafe("2026-01-01T00:00:00Z") })),
  } as never;

  expect(queuedRunsInDeliveryOrder(projection).map((run) => run.id)).toEqual([
    "goal",
    "auto",
    "steer",
    // Requested in the same millisecond: commit order.
    "queue-first",
    "completion",
    "queue-last",
  ]);
});

it.each([
  { label: "queued message", earlier: {} },
  { label: "wake notice", earlier: { notification: { source: { kind: "background_task" } } } },
])("starts a steer that missed its tool boundary ahead of an older $label", ({ earlier }) => {
  const projection = {
    messages: [
      { id: "queued", text: "Queued earlier", ...earlier },
      { id: "steer", text: "Missed the boundary", atToolBoundary: true },
    ],
    runs: [
      { id: "queued", userMessageId: "queued", ordinal: 1, status: "queued" },
      { id: "steer", userMessageId: "steer", ordinal: 2, status: "queued" },
    ].map((run, index) => ({
      ...run,
      requestedAt: DateTime.makeUnsafe(`2026-01-01T00:00:0${index}Z`),
    })),
  } as never;

  expect(queuedRunsInDeliveryOrder(projection).map((run) => run.id)).toEqual(["steer", "queued"]);
});

it.each([
  {
    middle: "an explicitly queued message",
    run: { explicitQueue: true },
    joins: ["first", "last"],
  },
  { middle: "a held message", run: { queueHeld: true }, joins: ["first", "last"] },
  { middle: "a message that asks for data", run: { outputSchema: {} }, joins: ["first"] },
  {
    middle: "a message for another model",
    run: { modelSelection: { instanceId: "claude", model: "other" } },
    joins: ["first"],
  },
  {
    middle: "a message that named no model before the thread's model changed",
    run: { modelSelection: { instanceId: "claude", model: "other" } },
    message: { followsThreadSelection: true },
    joins: ["first", "middle", "last"],
  },
  {
    middle: "a message that waits for a tool boundary",
    run: {},
    message: { atToolBoundary: true },
    joins: ["first"],
  },
  {
    middle: "a parked message that the provider can take at any time",
    run: {},
    message: { atToolBoundary: true },
    steersAnytime: true,
    joins: ["first", "middle", "last"],
  },
  {
    middle: "a message sent while the turn started",
    run: { deliveryIntent: "auto" },
    joins: ["first", "last"],
  },
  {
    middle: "a command sent while the turn started",
    run: { deliveryIntent: "auto" },
    message: { text: "/deploy" },
    joins: ["first"],
  },
  {
    middle: "a message for another model sent while the turn started",
    run: { deliveryIntent: "auto", modelSelection: { instanceId: "claude", model: "other" } },
    joins: ["first"],
  },
])("waiting agent steers join the running turn around $middle", (row) => {
  const { run, message, joins, steersAnytime = false } = row;
  const modelSelection = { instanceId: "claude", model: "model" };
  const runs = ["first", "middle", "last"].map((id, index) => ({
    id,
    userMessageId: id,
    status: "queued",
    ordinal: index + 1,
    queuePosition: index + 1,
    startedAt: null,
    requestedAt: DateTime.makeUnsafe(index),
    nowDelivery: true,
    modelSelection,
    ...(id === "middle" ? run : {}),
  }));
  const messages = runs.map(({ id }) => ({
    id,
    text: id,
    attachments: [],
    createdBy: "agent",
    ...(id === "middle" ? message : {}),
  }));
  expect([
    ...waitingNowSteerIds({ runs, messages } as never, { modelSelection } as never, steersAnytime),
  ]).toEqual(joins);
});

it.each([
  { older: "an agent's message", run: { nowDelivery: true }, message: {}, restartAt: 1 },
  {
    older: "a report",
    run: {},
    message: { notification: { source: { kind: "reporting_thread" } } },
    restartAt: 1,
  },
  { older: "a message moved above it", run: { nowDelivery: true }, message: {}, restartAt: 2 },
])("a restart's message keeps its place beside $older", ({ run, message, restartAt }) => {
  const runs = [
    { id: "older", queuePosition: 3 - restartAt, ...run },
    { id: "restart", queuePosition: restartAt, startsNext: true },
  ].map((row, index) => ({
    ...row,
    userMessageId: row.id,
    status: "queued",
    ordinal: index + 1,
    requestedAt: DateTime.makeUnsafe(index),
  }));
  const messages = [
    { id: "older", text: "Older", ...message },
    { id: "restart", text: "Restart" },
  ];
  expect(queuedRunsInDeliveryOrder({ runs, messages } as never)[0]?.id).toBe(
    restartAt === 1 ? "restart" : "older",
  );
});

it("breaks a same-millisecond tie between a message and a completion by commit order", () => {
  const projection = {
    messages: [
      { id: "steer", text: "Steer", atToolBoundary: true },
      {
        id: "completion",
        text: "Completed",
        atToolBoundary: true,
        delegatedCompletion: { taskIds: ["child"] },
      },
    ],
    runs: [
      { id: "steer", userMessageId: "steer", ordinal: 1, status: "queued" },
      { id: "completion", userMessageId: "completion", ordinal: 2, status: "queued" },
    ].map((run) => ({ ...run, requestedAt: DateTime.makeUnsafe("2026-01-01T00:00:00Z") })),
  } as never;

  expect(queuedRunsInDeliveryOrder(projection).map((run) => run.id)).toEqual([
    "steer",
    "completion",
  ]);
});

it("lifts a missed-boundary steer past older messages without moving a completion past them", () => {
  const projection = {
    messages: [
      { id: "queued", text: "Queued first" },
      { id: "completion", text: "Completed", delegatedCompletion: { taskIds: ["child"] } },
      { id: "steer", text: "Missed the boundary", atToolBoundary: true },
    ],
    runs: [
      { id: "queued", userMessageId: "queued", ordinal: 1, status: "queued" },
      { id: "completion", userMessageId: "completion", ordinal: 2, status: "queued" },
      { id: "steer", userMessageId: "steer", ordinal: 3, status: "queued" },
    ].map((run, index) => ({
      ...run,
      requestedAt: DateTime.makeUnsafe(`2026-01-01T00:00:0${index}Z`),
    })),
  } as never;

  expect(queuedRunsInDeliveryOrder(projection).map((run) => run.id)).toEqual([
    "steer",
    "queued",
    "completion",
  ]);
});

it.each([
  { label: "takes every report whose shortened text fits", threads: 3, perThread: 30, all: true },
  {
    label: "leaves the newest reports queued when the shortened text is too long",
    threads: 60,
    perThread: 3,
    all: false,
  },
])("$label", ({ threads, perThread, all }) => {
  const count = threads * perThread;
  const messages = Array.from({ length: count + 1 }, (_, index) => ({
    id: index === 0 ? "lead" : `report-${index}`,
    text:
      index === 0
        ? "Continue"
        : `[T3 Code: Reporter finished.]\n\nIts final message:\n${"Checked one more file. ".repeat(100)}`,
    createdBy: "agent",
    creationSource: index === 0 ? "mcp" : "server",
    createdAt: DateTime.makeUnsafe(index),
    attachments: [],
    ...(index === 0
      ? {}
      : {
          notification: {
            source: {
              kind: "reporting_thread",
              childThreadId: `reporter-${Math.floor((index - 1) / perThread)}`,
            },
            outcome: "completed",
            summary: "Reporter finished",
          },
        }),
  }));
  const runs = messages.map((message, index) => ({
    id: message.id,
    userMessageId: message.id,
    threadId: "receiver",
    status: "queued",
    ordinal: index + 1,
    requestedAt: message.createdAt,
    inboxOnly: index > 0,
  }));
  const batch = queuedAgentReportBatch(
    { runs, messages } as never,
    runs[0] as never,
    messages[0] as never,
  );
  const deliveredLength = (count: number) =>
    coalesceInboxReports(messages.slice(0, count + 1) as never[], MessageId.make("lead"))
      .map(batchItemText)
      .join("\n\n").length;

  expect(batch.map(({ message }) => message.id)).toEqual(
    messages.slice(1, batch.length + 1).map(({ id }) => id),
  );
  expect(deliveredLength(batch.length)).toBeLessThanOrEqual(PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
  if (all) expect(batch).toHaveLength(count);
  else
    expect(deliveredLength(batch.length + 1)).toBeGreaterThan(PROVIDER_SEND_TURN_MAX_INPUT_CHARS);
});

// A Codex turn paused after it took reports has them in its lead text.
it.each([
  { label: "keeps the lead of a held turn that already took reports", taken: ["other"], length: 2 },
  { label: "merges a new report into the lead of a fresh turn", taken: undefined, length: 1 },
])("$label", ({ taken, length }) => {
  const [lead, later] = ["lead", "later"].map((id, index) => ({
    message: {
      id,
      text: "[T3 Code: Reporter finished.]\n\nIts final message:\nDone.",
      createdBy: "agent",
      creationSource: "server",
      createdAt: DateTime.makeUnsafe(index),
      attachments: [],
      notification: {
        source: { kind: "reporting_thread", childThreadId: "reporter" },
        outcome: "completed",
        summary: "Reporter finished",
      },
    },
    run: { id, ordinal: index + 1, inboxOnly: index > 0, queuedReportMessageIds: taken },
  }));
  const delivery = queuedBatchDelivery(
    lead!.run as never,
    lead!.message as never,
    [later] as never,
  )!;

  expect(delivery).toHaveLength(length);
  expect(delivery.includes(lead!.message as never)).toBe(taken !== undefined);
});

it("admits passive messages on either side of a Claude skill lead", () => {
  const messages = ["early", "lead", "late"].map((id, index) => ({
    id,
    text: id === "lead" ? "Please $review the change." : "FYI " + id,
    createdBy: "agent",
    creationSource: "mcp",
    createdAt: DateTime.makeUnsafe(index),
    attachments: [],
  }));
  const runs = messages.map((message, index) => ({
    id: message.id,
    userMessageId: message.id,
    threadId: "receiver",
    status: "queued",
    ordinal: index + 1,
    requestedAt: message.createdAt,
    inboxOnly: message.id !== "lead",
  }));
  const batch = queuedAgentReportBatch(
    { runs, messages } as never,
    runs[1] as never,
    messages[1] as never,
  );
  expect(batch.map(({ message }) => message.id)).toEqual(["early", "late"]);
});
const at = (time: string) => DateTime.makeUnsafe(`2026-01-01T${time}Z`);
const delegatedCompletion = {
  generation: 1,
  parentRunId: "run:parent",
  taskIds: ["task:child"],
};

describe("queued run delivery order", () => {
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
