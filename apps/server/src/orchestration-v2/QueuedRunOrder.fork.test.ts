import { EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts";
import { serializeAssistantCitation } from "@t3tools/shared/assistantCitations";
import { backgroundWorkNotification } from "@t3tools/provider-core/server/notification";
import * as DateTime from "effect/DateTime";
import { expect, it } from "vite-plus/test";

import {
  inboxOverflowLead,
  queuedAgentReportBatch,
  queuedRunsInDeliveryOrder,
} from "./QueuedRunOrder.ts";

const reportNotification = {
  source: { kind: "reporting_thread", childThreadId: "sender" },
  outcome: "completed",
  summary: "Report ready",
};

it.each([
  { label: "uses arrival order for Now reports", text: "Earlier report", expected: ["earlier"] },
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
    ordinal: 2 - index,
    queuePosition: index + 1,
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
    label: "a person's Now message",
    message: { createdBy: "user", creationSource: "web", notification: undefined },
    run: { nowDelivery: true },
    joins: true,
  },
  {
    label: "a person's Auto message from a capable client",
    message: { createdBy: "user", creationSource: "mobile", notification: undefined },
    run: { queueIntent: "auto" },
    joins: false,
  },
  {
    label: "an agent's explicit Queue",
    message: { creationSource: "mcp", notification: undefined },
    run: { explicitQueue: true },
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

it("starts a steer that missed its tool boundary ahead of an older queued message", () => {
  const projection = {
    messages: [
      { id: "queued", text: "Queued earlier" },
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

it("admits only passive messages sent before a Claude skill lead", () => {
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
    inboxOnly: message.id !== "lead",
  }));
  const batch = queuedAgentReportBatch(
    { runs, messages } as never,
    runs[1] as never,
    messages[1] as never,
  );
  expect(batch.map(({ message }) => message.id)).toEqual(["early"]);
});

it("selects only older passive overflow with a pending trigger", () => {
  const messages = [
    { id: "early", text: "build result ".repeat(6_000) },
    { id: "prompt", text: "Next question ".repeat(4_000) },
    { id: "late", text: "late detail ".repeat(7_000) },
  ].map((message, index) => ({
    ...message,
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
    inboxOnly: message.id !== "prompt",
  }));
  const projection = { runs, messages } as never;
  const trigger = { run: runs[1]!, message: messages[1]! } as never;
  expect(inboxOverflowLead(projection, messages[1]!.text.length, trigger)?.id).toBe("early");
  expect(inboxOverflowLead(projection, 100, trigger)).toBeUndefined();
});

it("admits every earlier report when their coalesced input fits the waiting prompt", () => {
  const reports = Array.from({ length: 45 }, (_, index) => ({
    id: `completion:${index}`,
    text:
      "[T3 Code: Reporter finished.]\n\nIts final message:\n" + "Validation complete. ".repeat(155),
    notification: { ...reportNotification, summary: "Reporter finished" },
    createdBy: "agent",
    creationSource: "server",
    createdAt: DateTime.makeUnsafe(index),
    attachments: [],
  }));
  const prompt = {
    id: "prompt",
    text: "Review these results.",
    createdBy: "user",
    creationSource: "web",
    createdAt: DateTime.makeUnsafe(reports.length),
    attachments: [],
  };
  const messages = [...reports, prompt];
  const runs = messages.map((message, index) => ({
    id: message.id,
    userMessageId: message.id,
    threadId: "receiver",
    status: "queued",
    ordinal: index + 1,
    inboxOnly: message !== prompt,
  }));
  const lead = runs.at(-1)!;
  const projection = { runs, messages } as never;
  expect(
    inboxOverflowLead(projection, prompt.text.length, { run: lead, message: prompt } as never),
  ).toBeUndefined();
  expect(
    queuedAgentReportBatch(projection, lead as never, prompt as never).map(
      ({ message }) => message.id,
    ),
  ).toEqual(reports.map(({ id }) => id));
});
