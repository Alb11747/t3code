import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ThreadUsage } from "@t3tools/contracts/threadUsage.fork";
import * as Effect from "effect/Effect";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { mSource } from "gt-i18n";
import { expect, it, vi } from "vite-plus/test";

import { composerRunsDraftLocally } from "./state/composerDispatch.ts";
import {
  createThreadUsageRequest,
  mobileUsagePanelHeight,
  mobileUsagePanelLayout,
  threadUsageAction,
  threadUsageSections,
} from "./threadUsage.fork.ts";

const self = {
  input: 20,
  output: 10,
  cached: 8,
  written: 0,
  reasoning: 2,
  measured: 1,
  missing: 0,
  partial: 0,
  usd: 2.5,
  priced: 30,
  points: 1.25,
  calibrated: 30,
  otherInput: 0,
  otherOutput: 0,
  unknownInput: false,
  unknownOutput: false,
  unknownOther: false,
  unknownCache: false,
};
const descendants = {
  ...self,
  input: 50,
  output: 0,
  missing: 1,
  partial: 1,
  unknownOutput: true,
  usd: 0,
  priced: 0,
  points: 0,
  calibrated: 0,
  otherInput: 11,
};
const data: ThreadUsage = {
  self,
  descendants,
  total: { ...self, measured: 2, input: 70, missing: 1, partial: 1, otherInput: 11 },
  models: [],
  children: [],
  childCount: 2,
  deletedWithoutReceipts: 1,
  remote: 2,
  truncated: true,
};

it("fits the entire report above a docked keyboard and keeps the action row when space runs out", () => {
  const phone = {
    screenHeight: 568,
    headerHeight: 64,
    keyboardHeight: 290,
    composerHeight: 72,
    gap: 12,
  };
  expect(mobileUsagePanelHeight(phone)).toBe(118);
  const landscape = {
    screenHeight: 375,
    headerHeight: 44,
    keyboardHeight: 190,
    composerHeight: 60,
    gap: 6,
  };
  expect(mobileUsagePanelHeight(landscape)).toBe(69);
  expect(mobileUsagePanelLayout(landscape).dismissKeyboard).toBe(false);
  // The queued 72 pt image and its strip padding stay in the composer after Send.
  const retained = { ...landscape, composerHeight: landscape.composerHeight + 72 + 12 + 2 };
  expect(threadUsageAction("/thread-usage", true, true)).toBe("preserve");
  expect(mobileUsagePanelLayout(retained).dismissKeyboard).toBe(true);
  expect(mobileUsagePanelLayout({ ...retained, keyboardHeight: 0 })).toEqual({
    maxHeight: 150,
    fits: true,
    dismissKeyboard: false,
  });
  expect(mobileUsagePanelHeight({ ...landscape, composerHeight: 110 })).toBe(44);
  expect(mobileUsagePanelHeight({ ...landscape, keyboardHeight: 0 })).toBe(150);
});

it("only dismisses on opening and keeps the report through refocus, typing and restoring space", () => {
  const run = vi.fn(() => Effect.succeed(data));
  const command = { label: "usage", run };
  const open = () =>
    createThreadUsageRequest(command, EnvironmentId.make("local"), ThreadId.make("draft"));
  const request = open();
  const registry = AtomRegistry.make();
  using _cleanup = { [Symbol.dispose]: () => registry.dispose() };
  registry.mount(request.atom);
  let dismissals = 0;
  const show = (report: typeof request, keyboardHeight: number, composerHeight: number) => {
    const layout = mobileUsagePanelLayout({
      screenHeight: 375,
      headerHeight: 44,
      gap: 6,
      keyboardHeight,
      composerHeight,
    });
    report.onPanelLayout(layout.dismissKeyboard, () => {
      dismissals++;
    });
    return layout.fits;
  };
  expect(show(request, 190, 146)).toBe(false);
  expect(dismissals).toBe(1);
  expect(show(request, 0, 146)).toBe(true);
  expect(show(request, 190, 146)).toBe(false);
  expect(show(request, 190, 160)).toBe(false);
  expect(show(request, 0, 160)).toBe(true);
  expect(run).toHaveBeenCalledTimes(1);
  expect(threadUsageSections(registry.get(request.atom), true, mSource)[0]?.title).toBe(
    "This thread",
  );
  const initiallyFits = open();
  expect(show(initiallyFits, 190, 60)).toBe(true);
  expect(show(initiallyFits, 190, 130)).toBe(false);
  expect(dismissals).toBe(1);
  expect(show(open(), 190, 146)).toBe(false);
  expect(dismissals).toBe(2);
});

it("reserves exactly /thread-usage, even with an attachment or while editing a queued message", () => {
  const text = "  /thread-usage\n";
  expect(
    composerRunsDraftLocally({
      text,
      holdsOnlyText: true,
      threadUsage: true,
      usageLimits: false,
      codexFeedback: false,
      sideChat: false,
      fork: false,
      freshSession: false,
    }),
  ).toBe(true);
  expect(threadUsageAction(text, false, false)).toBe("consume");
  expect(threadUsageAction(text, true, false)).toBe("preserve");
  expect(threadUsageAction(text, false, true)).toBe("preserve");
  for (const other of ["/usage", "/usage-limits", "/thread-usage extra", "about /thread-usage"])
    expect(threadUsageAction(other, false, false)).toBeNull();
});

it("uses server totals, indicates partial coverage and distinguishes unreported tokens from zero", () => {
  const sections = threadUsageSections(AsyncResult.success(data), true, mSource);
  expect(sections.slice(0, 3)).toEqual([
    { title: "This thread", body: "Input 20 · Output 10\nAPI USD $2.5\nPro pp 1.25" },
    { title: "Subagents (2) · Partial", body: "Input 50 · Output –\nAPI USD –\nPro pp –" },
    {
      title: "Total · Partial",
      body: "Input 70 · Output 10\nAPI USD $2.5 (Partial)\nPro pp 1.25 (Partial)",
    },
  ]);
  const text = sections.map((s) => s.title + " " + s.body).join("\n");
  for (const line of [
    "1 deleted subagents",
    "Read limit reached",
    "2 tasks on another machine excluded",
    "outside totals and unpriced",
    "11 input",
    "50 known tokens unpriced",
    "30 / 80 known tokens covered",
  ])
    expect(text).toContain(line);
});

it("routes refreshes to the linked environment, keeps late results separate and reports an unsupported host locally", () => {
  const registry = AtomRegistry.make();
  const linked = EnvironmentId.make("linked");
  const local = EnvironmentId.make("local");
  const id = ThreadId.make("same-thread-id");
  const run = vi.fn(
    (_registry: AtomRegistry.AtomRegistry, target: { environmentId: EnvironmentId }) =>
      target.environmentId === linked ? Effect.succeed(data) : Effect.fail("unsupported"),
  );
  const command = { label: "usage", run };
  const other = createThreadUsageRequest(command, local, id);
  const selected = createThreadUsageRequest(command, linked, id);
  const empty = createThreadUsageRequest(command, linked, null);
  try {
    expect(run).not.toHaveBeenCalled();
    expect(threadUsageSections(registry.get(empty.atom), true, mSource)[0]?.body).toBe(
      "No usage yet.",
    );
    expect(run).not.toHaveBeenCalled();
    registry.mount(selected.atom);
    registry.refresh(selected.atom);
    expect(run).toHaveBeenCalledTimes(2);
    expect(run).toHaveBeenLastCalledWith(registry, {
      environmentId: linked,
      input: { threadId: id },
    });
    expect(threadUsageSections(registry.get(other.atom), true, mSource)[0]?.body).toBe(
      "Could not read thread usage.",
    );
    expect(threadUsageSections(registry.get(selected.atom), true, mSource)[0]?.title).toBe(
      "This thread",
    );
    expect(threadUsageSections(registry.get(selected.atom), false, mSource)[0]?.body).toBe(
      "Thread read access required.",
    );
  } finally {
    registry.dispose();
  }
});
