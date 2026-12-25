import { MessageId, RunId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import { expect, it } from "vite-plus/test";

import { modelSwitchSince } from "./modelSwitch.ts";

type Runs = OrchestrationV2ThreadProjection["runs"];
type Items = OrchestrationV2ThreadProjection["turnItems"];

const selection = (model: string) => ({ instanceId: ProviderInstanceId.make("codex"), model });
const at = (second: number) => DateTime.makeUnsafe(Date.UTC(2026, 0, 1, 0, 0, second));
const run = (id: string, ordinal: number, model: string, end: number, extra: object = {}) => ({
  id: RunId.make(id),
  ordinal,
  status: "completed",
  startedAt: at(end - 5),
  completedAt: at(end),
  contextHandoffId: null,
  userMessageId: MessageId.make(id),
  modelSelection: selection(model),
  ...extra,
});
const prompt = (messageId: string, runId: string, extra: object = {}) => ({
  type: "user_message",
  runId: RunId.make(runId),
  messageId: MessageId.make(messageId),
  inputIntent: "turn_start",
  status: "completed",
  text: messageId,
  attachments: [],
  ...extra,
});
const since = (runs: ReadonlyArray<object>, turnItems: ReadonlyArray<object>, model: string) =>
  modelSwitchSince(
    { runs: runs as unknown as Runs, turnItems: turnItems as unknown as Items },
    selection(model),
  );
const steered = { inputIntent: "promoted_queued_to_steer" };
const neverStarted = { status: "cancelled", startedAt: null };

// regression: https://github.com/Alb11747/t3code/issues/199
it("does not measure from a queued message steered into another run", () => {
  expect(
    since(
      [
        run("first", 1, "a", 10),
        run("queued", 2, "a", 30, neverStarted),
        run("hidden-switch", 3, "b", 25, { status: "failed", contextHandoffId: "handoff" }),
        run("hidden-resume", 4, "b", 40),
      ],
      [prompt("first", "first"), prompt("queued", "hidden-resume", steered)],
      "b",
    ),
  ).toEqual({});
});

it("measures from a run that a promoted message restarted on another model", () => {
  expect(
    since(
      [
        run("first", 1, "a", 10),
        // The restart replaced the hidden prompt of this run.
        run("hidden", 2, "b", 40, { userMessageId: MessageId.make("queued") }),
        run("queued", 3, "b", 30, neverStarted),
      ],
      [prompt("first", "first"), prompt("queued", "hidden", steered)],
      "b",
    ),
  ).toEqual({});
});

it("still shows a switch that a hidden run made and only a plain steer followed", () => {
  expect(
    since(
      [run("first", 1, "a", 10), run("hidden", 2, "b", 40)],
      [prompt("first", "first"), prompt("steer", "hidden", { inputIntent: "steer" })],
      "b",
    ),
  ).toEqual({ modelSwitch: { from: selection("a"), to: selection("b") } });
});
