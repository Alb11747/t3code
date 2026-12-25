import { EnvironmentId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import { presentThreadShell, type EnvironmentThreadShell } from "./models.ts";
import { v2ThreadShell } from "./orchestrationV2TestFixtures.ts";
import { groupThreadsByReportTo, reportStaysTopLevel } from "./reportFolders.fork.ts";
import {
  nearestLead,
  ownerKeyUnderSnoozedLeads,
  placeThreadLeads,
  planLeadReorder,
  sortLeads,
} from "./threadLeads.fork.ts";
import { canMarkThreadUnread } from "./threadSelection.ts";
import * as ThreadShellUpdates from "./threadShellUpdates.ts";
import { hasUnseenCompletion } from "./threadStatus.ts";

const environmentId = EnvironmentId.make("env");
const at = (time: string) => DateTime.makeUnsafe(`2026-12-25T${time}:00.000Z`);
const iso = (time: string) => DateTime.formatIso(at(time));
const key = (id: string) => `${environmentId}:${id}`;

const shell = (
  id: string,
  extra: Partial<OrchestrationV2ThreadShell> = {},
  owner?: string,
): OrchestrationV2ThreadShell => ({
  ...v2ThreadShell,
  id: ThreadId.make(id),
  title: id,
  createdAt: at("08:00"),
  ...(owner === undefined ? {} : { reportTo: { threadId: ThreadId.make(owner) } }),
  ...extra,
});
const thread = (...args: Parameters<typeof shell>) =>
  presentThreadShell(environmentId, shell(...args));

const lead = { lead: true } as const;
const running = {
  latestRunId: RunId.make("run"),
  status: "running",
  activityRunStatus: "running",
} as const;
const completed = (time: string) =>
  ({
    latestRunId: RunId.make("run"),
    status: "completed",
    latestRunRequestedAt: at(time),
    latestRunCompletedAt: at(time),
  }) as const;

const ids = (threads: ReadonlyArray<EnvironmentThreadShell>) => threads.map(({ id }) => id);

const place = (
  open: ReadonlyArray<EnvironmentThreadShell>,
  options: {
    readonly settled?: ReadonlyArray<EnvironmentThreadShell>;
    readonly hidden?: ReadonlyArray<EnvironmentThreadShell>;
  } = {},
) => {
  const { settled = [], hidden = [] } = options;
  const placement = placeThreadLeads({
    open,
    settled,
    loaded: [...open, ...settled, ...hidden],
    foldWorkers: true,
  });
  return {
    needsYou: placement.needsYou.map((item) => [
      item.thread.id,
      item.lead?.id ?? null,
      item.inLeads,
    ]),
    leads: placement.leads.map((folder) => [
      folder.lead.id,
      ids(folder.workers),
      folder.runningCount,
    ]),
    rest: ids([...open, ...settled].filter(({ id }) => !placement.placedKeys.has(key(id)))),
  };
};

describe("placeThreadLeads", () => {
  it("gives each thread one place, and a lead's own item a second row in Needs you", () => {
    const mark = { needsAttention: { reason: "Sign in", at: iso("09:00") } };
    expect(
      place(
        [
          thread("lead", lead),
          thread("sub-lead", lead, "lead"),
          thread("worker", completed("09:00"), "lead"),
          thread("nested", running, "worker"),
          thread("blocked", mark, "sub-lead"),
          thread("plain", mark),
          thread("other"),
        ],
        { settled: [thread("old", { ...completed("08:30"), settledOverride: "settled" }, "lead")] },
      ),
    ).toEqual({
      needsYou: [
        ["blocked", "sub-lead", true],
        ["plain", null, false],
      ],
      leads: [
        ["lead", ["nested", "worker", "old"], 1],
        ["sub-lead", ["blocked"], 0],
      ],
      rest: ["other"],
    });
  });

  it("leaves the workers of a lead that is hidden or does not fold in the list", () => {
    const hidden = thread("settled-lead", lead);
    expect(
      place(
        [
          thread("main", { ...lead, foldChildren: false }),
          thread("shown", {}, "main"),
          thread("left", {}, "settled-lead"),
        ],
        { hidden: [hidden] },
      ),
    ).toEqual({ needsYou: [], leads: [["main", [], 0]], rest: ["shown", "left"] });
  });

  it("takes a snoozed lead's finished workers along from any depth", () => {
    const threads = [
      thread("lead", lead),
      thread("finished", completed("09:00"), "lead"),
      thread("working", running, "lead"),
      thread("nested", completed("09:00"), "working"),
      thread("open", completed("09:00"), "working"),
      thread("pinned", { ...completed("09:00"), pinnedAt: at("09:00") }, "lead"),
      thread("blocked", { needsAttention: { reason: "Sign in", at: iso("09:00") } }, "lead"),
      thread("other", completed("09:00")),
    ];
    const group = (shelfOpen: boolean, snoozedLead = threads[0]!) =>
      groupThreadsByReportTo({
        threads: [snoozedLead, ...threads.slice(1)],
        isOwnerShown: (owner) => shelfOpen || owner !== snoozedLead,
        isOwnerSnoozed: (owner) => owner === snoozedLead,
        staysTopLevel: reportStaysTopLevel,
        ownerKeyOf: ownerKeyUnderSnoozedLeads({
          loaded: [snoozedLead, ...threads.slice(1)],
          snoozed: [snoozedLead],
        }),
        expandedOwnerKeys: new Set(),
        keepVisibleKey: key("open"),
      });
    const closed = group(false);
    expect([...closed.nestedKeys]).toEqual([key("finished"), key("nested")]);
    expect(closed.folderByOwnerKey.size).toBe(0);

    const shown = group(true);
    expect([...shown.nestedKeys]).toEqual([key("finished"), key("nested"), key("open")]);
    expect(ids(shown.folderByOwnerKey.get(key("lead"))?.children ?? [])).toEqual([
      "finished",
      "working",
      "nested",
      "open",
      "pinned",
      "blocked",
    ]);

    // A lead that does not fold leaves every worker where it would be without the lead.
    const unfolded = group(false, thread("lead", { ...lead, foldChildren: false }));
    expect([...unfolded.nestedKeys]).toEqual([key("nested"), key("open")]);
  });

  it("hides a mark while the user's reply is unanswered and shows a later mark at once", () => {
    const marked = (markedAt: string, repliedAt: string, completedAt: string | null) =>
      place([
        thread("marked", {
          needsAttention: { reason: "Choose a date", at: iso(markedAt) },
          latestUserAuthoredMessageAt: at(repliedAt),
          latestUserMessageRun: {
            status: completedAt === null ? "running" : "completed",
            sentAt: at(repliedAt),
            completedAt: completedAt === null ? null : at(completedAt),
          },
        }),
      ]).needsYou.length;
    expect(marked("10:00", "10:05", null)).toBe(0);
    expect(marked("10:00", "10:05", "10:06")).toBe(1);
    expect(marked("10:06", "10:05", null)).toBe(1);
    // A message queued after the mark and cancelled again leaves the running turn's older one.
    const cancelled = thread("cancelled", {
      needsAttention: { reason: "Choose a date", at: iso("10:06") },
      latestUserAuthoredMessageAt: at("10:07"),
      latestUserMessageRun: { status: "running", sentAt: at("10:05"), completedAt: null },
    });
    expect(place([cancelled]).needsYou).toHaveLength(1);
  });

  it("lists the soonest deadline first, then the longest wait", () => {
    const mark = (id: string, markedAt: string, deadline?: string) =>
      thread(id, {
        needsAttention: {
          reason: id,
          at: iso(markedAt),
          ...(deadline === undefined ? {} : { deadline: iso(deadline) }),
        },
      });
    const { needsYou } = place([
      mark("late", "09:30"),
      mark("due-later", "09:00", "20:00"),
      mark("early", "09:10"),
      mark("due-soon", "09:40", "18:00"),
    ]);
    expect(needsYou.map(([id]) => id)).toEqual(["due-soon", "due-later", "early", "late"]);
  });
});

it("nearestLead stops at a cycle and at an owner that is not loaded", () => {
  const threads = [
    thread("a", {}, "b"),
    thread("b", {}, "a"),
    thread("orphan", {}, "gone"),
    thread("self", {}, "self"),
  ];
  const byKey = new Map(threads.map((candidate) => [key(candidate.id), candidate]));
  expect(threads.map((candidate) => nearestLead(candidate, byKey))).toEqual([
    null,
    null,
    null,
    null,
  ]);
});

describe("lead order", () => {
  const leads = [
    thread("new", { ...lead, ...completed("11:00"), createdAt: at("09:00") }),
    thread("old", { ...lead, createdAt: at("07:00") }),
    thread("mid", { ...lead, createdAt: at("08:00") }),
  ];
  const drag = (
    threads: ReadonlyArray<EnvironmentThreadShell>,
    order: ReadonlyArray<string>,
    moved: string,
  ) => {
    const writes = new Map(
      planLeadReorder({ orderedKeys: order.map(key), movedKey: key(moved), threads }).map(
        ({ id, orderKey }) => [id, orderKey],
      ),
    );
    return {
      written: writes.size,
      threads: threads.map((candidate) => {
        const leadOrderKey = writes.get(key(candidate.id)) ?? candidate.leadOrderKey;
        return leadOrderKey === undefined ? candidate : { ...candidate, leadOrderKey };
      }),
    };
  };

  it("starts oldest first, whatever ran last", () => {
    expect(ids(sortLeads(leads))).toEqual(["old", "mid", "new"]);
  });

  it("keeps a dragged order and writes only the leads down to the drop", () => {
    const first = drag(leads, ["new", "old", "mid"], "new");
    expect(first.written).toBe(1);
    expect(ids(sortLeads(first.threads))).toEqual(["new", "old", "mid"]);
    const second = drag(first.threads, ["old", "new", "mid"], "new");
    expect(ids(sortLeads(second.threads))).toEqual(["old", "new", "mid"]);
    const third = drag(second.threads, ["new", "mid", "old"], "old");
    expect(ids(sortLeads(third.threads))).toEqual(["new", "mid", "old"]);
  });

  it("separates two leads that share a key", () => {
    const tied = leads.map((candidate) => ({ ...candidate, leadOrderKey: "V" }));
    const { threads } = drag(tied, ["mid", "old", "new"], "old");
    expect(ids(sortLeads(threads))).toEqual(["mid", "old", "new"]);
  });
});

describe("a lead's unread answer", () => {
  // Answered at 10:00; a worker's report started a turn that ended at 10:05.
  const answered = (visitedAt: string) =>
    shell("lead", {
      ...lead,
      ...completed("10:05"),
      latestUserMessageRun: { status: "completed", sentAt: at("09:55"), completedAt: at("10:00") },
      lastVisitedAt: at(visitedAt),
    });
  const unread = (value: OrchestrationV2ThreadShell) =>
    hasUnseenCompletion(presentThreadShell(environmentId, value));

  it("survives a later agent run, clears on a visit and comes back with Mark unread", () => {
    expect(unread(answered("09:50"))).toBe(true);
    // Read before the report ran, so the report alone does not raise it.
    expect(unread(answered("10:02"))).toBe(false);
    const read = answered("10:06");
    expect(unread(read)).toBe(false);
    const marked = ThreadShellUpdates.markUnread(read, at("10:07"), false);
    expect(marked.lastVisitedAt).toEqual(DateTime.subtract(at("10:00"), { milliseconds: 1 }));
    expect(unread(marked)).toBe(true);
  });

  it("offers Mark unread for a finished answer, also while a later run works", () => {
    const offered = (extra: Partial<OrchestrationV2ThreadShell>) =>
      canMarkThreadUnread(thread("lead", { ...lead, ...extra }));
    expect(offered(completed("10:05"))).toBe(false);
    expect(
      offered({
        ...running,
        latestUserMessageRun: {
          status: "completed",
          sentAt: at("09:55"),
          completedAt: at("10:00"),
        },
      }),
    ).toBe(true);
    expect(
      offered({
        ...running,
        latestUserMessageRun: { status: "running", sentAt: at("09:55"), completedAt: null },
      }),
    ).toBe(false);
  });
});

it("unmarking a lead drops its place, so it returns to the ordinary list order", () => {
  const marked = shell("lead", { ...lead, leadOrderKey: "V", activeOrderKey: "M" });
  const unmarked = ThreadShellUpdates.updateLead({ lead: false })(marked, at("10:00"), false);
  expect(unmarked).not.toHaveProperty("lead");
  expect(unmarked).not.toHaveProperty("leadOrderKey");
  expect(unmarked.activeOrderKey).toBe("M");
});
