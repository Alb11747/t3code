import { EnvironmentId, ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import { describe, expect, it } from "vite-plus/test";

import type { SidebarSection } from "../Sidebar.logic";
import { splitReportFolder } from "./useSidebarReportFolders.fork";

const runtime = {
  status: "idle" as const,
  activeRunId: null,
  providerInstanceId: ProviderInstanceId.make("codex"),
  providerName: "Codex",
  lastError: null,
  updatedAt: "2026-03-09T10:05:00.000Z",
};

function child(
  id: string,
  overrides: { status?: "completed" | "failed"; lastVisitedAt?: string } = {},
): EnvironmentThreadShell {
  const status = overrides.status ?? "completed";
  return {
    environmentId: EnvironmentId.make("env-1"),
    id: ThreadId.make(id),
    hasActionableProposedPlan: false,
    hasPendingApprovals: false,
    hasPendingUserInput: false,
    interactionMode: "default",
    latestRun: {
      runId: `${id}-run` as never,
      status,
      assistantMessageId: null,
      requestedAt: "2026-03-09T10:00:00.000Z",
      startedAt: "2026-03-09T10:00:00.000Z",
      completedAt: "2026-03-09T10:05:00.000Z",
    },
    lastVisitedAt: overrides.lastVisitedAt ?? "2026-03-09T10:06:00.000Z",
    runtime: status === "failed" ? { ...runtime, status: "failed" as const } : null,
  } as unknown as EnvironmentThreadShell;
}

function split(
  children: EnvironmentThreadShell[],
  sections: Record<string, SidebarSection>,
  visibleChildren: EnvironmentThreadShell[] = children,
) {
  return splitReportFolder(
    { children, visibleChildren },
    {
      sectionOf: (thread) => sections[thread.id],
      routeThreadKey: null,
      doneExpanded: false,
      localLastVisitedAtById: {},
    },
  );
}

describe("splitReportFolder", () => {
  it("folds a failure the user has already opened into done", () => {
    const seenFailure = child("seen-failure", { status: "failed" });
    const unseenFailure = child("unseen-failure", {
      status: "failed",
      lastVisitedAt: "2026-03-09T10:04:00.000Z",
    });

    const result = split([seenFailure, unseenFailure], {
      "seen-failure": "settled",
      "unseen-failure": "active",
    });

    expect(result.done).toEqual([seenFailure]);
    expect(result.current).toEqual([unseenFailure]);
  });

  it("lights the dot only for an unopened child that is not settled", () => {
    const unopened = { lastVisitedAt: "2026-03-09T10:04:00.000Z" };
    const settledUnopened = child("settled-unopened", unopened);
    const activeUnopened = child("active-unopened", unopened);
    const activeOpened = child("active-opened");

    expect(split([settledUnopened], { "settled-unopened": "settled" }).dot).toBeNull();
    expect(split([activeOpened], { "active-opened": "active" }).dot).toBeNull();
    expect(split([activeUnopened], { "active-unopened": "active" }).dot).toBe("unread");
    // Children past the folder's visible limit count too.
    expect(
      split([activeOpened, activeUnopened], { "active-unopened": "active" }, [activeOpened]).dot,
    ).toBe("unread");
  });
});
