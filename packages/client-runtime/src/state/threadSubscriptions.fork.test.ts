import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { expect, it } from "vite-plus/test";

import type { EnvironmentThreadShell } from "./models.ts";
import {
  deriveThreadSubscriptions,
  editSources,
  pastedSubscription,
  subscriptionCandidates,
  subscriptionDeadlineChoices,
  subscriptionDeadlineLabel,
} from "./threadSubscriptions.fork.ts";

const shell = (id: string, extra: object = {}) =>
  ({
    id: ThreadId.make(id),
    title: id,
    archivedAt: null,
    deletedAt: null,
    lineage: { relationshipToParent: null },
    runtimeMode: "full-access",
    interactionMode: "default",
    ...extra,
  }) as OrchestrationV2ThreadShell;

it("shows sources, why one is blocked, and the threads subscribed to this one", () => {
  const listener = shell("reviewer", {
    runtimeMode: "approval-required",
    subscribeTo: ["peer", "coordinator", "gone"].map((id) => ({ threadId: ThreadId.make(id) })),
    subscriptionDeliverWithinMinutes: 60,
  });
  const view = deriveThreadSubscriptions(listener.id, [
    listener,
    shell("peer", { runtimeMode: "approval-required" }),
    shell("coordinator", { runtimeMode: "full-access" }),
    shell("watcher", { subscribeTo: [{ threadId: listener.id }] }),
  ]);
  expect(view).toMatchObject({ loaded: true, deliverWithinMinutes: 60 });
  expect(view.sources).toEqual([
    { threadId: "peer", title: "peer", blocked: undefined },
    {
      threadId: "coordinator",
      title: "coordinator",
      blocked: "The source exceeds the listener's permission mode.",
    },
    { threadId: "gone", title: null, blocked: undefined },
  ]);
  expect(view.subscribers).toEqual([{ threadId: "watcher", title: "watcher" }]);
});

it("offers active threads of the same environment that are not subscribed to yet", () => {
  const here = EnvironmentId.make("here");
  const candidate = (id: string, extra: Partial<EnvironmentThreadShell> = {}) =>
    ({
      id: ThreadId.make(id),
      environmentId: here,
      projectId: ProjectId.make("project"),
      title: `${id} notes`,
      updatedAt: "2026-12-10T00:00:00.000Z",
      archivedAt: null,
      lineage: { relationshipToParent: null },
      ...extra,
    }) as EnvironmentThreadShell;
  const offered = (query: string) =>
    subscriptionCandidates(
      [
        candidate("reviewer"),
        candidate("worker"),
        candidate("older", { updatedAt: "2026-12-01T00:00:00.000Z" }),
        candidate("newer", { title: "Café notes", updatedAt: "2026-12-20T00:00:00.000Z" }),
        candidate("archived", { archivedAt: "2026-12-10T00:00:00.000Z" }),
        candidate("elsewhere", { environmentId: EnvironmentId.make("remote") }),
      ],
      { environmentId: here, threadId: ThreadId.make("reviewer") },
      [{ threadId: ThreadId.make("worker") }],
      query,
      () => "Website",
    ).map((thread) => thread.id);
  expect(offered("")).toEqual(["newer", "older"]);
  expect(offered("notes cafe")).toEqual(["newer"]);
  expect(offered("website older")).toEqual(["older"]);
});

it("keeps a deadline set elsewhere among the choices", () => {
  expect(subscriptionDeadlineChoices(60)).toEqual([null, 15, 60, 240, 1440]);
  expect(subscriptionDeadlineChoices(90).at(-1)).toBe(90);
  expect([null, 0, 90, 240].map((minutes) => subscriptionDeadlineLabel(minutes))).toEqual([
    "Next turn",
    "Within 0 min",
    "Within 90 min",
    "Within 4 h",
  ]);
});

it("keeps a linked source distinct from the local thread with the same id", () => {
  const here = EnvironmentId.make("here");
  const local = { threadId: ThreadId.make("worker") };
  const link = "[Worker](t3-thread://v2/away/worker)";
  const remote = pastedSubscription(link, here, [local]);
  expect(remote).toEqual({ ...local, environmentId: "away" });
  const both = editSources([local], remote!).subscribeTo!;
  const listener = shell("reviewer", { subscribeTo: both });
  const view = deriveThreadSubscriptions(listener.id, [listener, shell("worker")]);
  expect(view.sources.map((row) => row.title)).toEqual(["worker", "away / worker"]);
  expect(pastedSubscription(link, here, both)).toBeUndefined();
  expect(editSources(both, local, true).subscribeTo).toEqual([remote]);
  expect(editSources(both, remote!, true).subscribeTo).toEqual([local]);
});
