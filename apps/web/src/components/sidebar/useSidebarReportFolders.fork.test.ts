import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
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
  overrides: {
    status?: "completed" | "failed" | "running" | "interrupted";
    lastVisitedAt?: string | null;
    serverVisits?: false;
  } = {},
): EnvironmentThreadShell {
  const status = overrides.status ?? "completed";
  const running = status === "running";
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
      completedAt: running ? null : "2026-03-09T10:05:00.000Z",
    },
    lastVisitedAt:
      overrides.serverVisits === false
        ? undefined
        : overrides.lastVisitedAt === undefined
          ? "2026-03-09T10:06:00.000Z"
          : overrides.lastVisitedAt,
    runtime:
      status === "failed"
        ? { ...runtime, status: "failed" as const }
        : running
          ? { ...runtime, status: "running" as const }
          : null,
  } as unknown as EnvironmentThreadShell;
}

function split(
  children: EnvironmentThreadShell[],
  sections: Record<string, SidebarSection>,
  visibleChildren: EnvironmentThreadShell[] = children,
  localLastVisitedAtById: Record<string, string> = {},
) {
  return splitReportFolder(
    { children, visibleChildren },
    {
      sectionOf: (thread) => sections[thread.id],
      routeThreadKey: null,
      doneExpanded: false,
      localLastVisitedAtById,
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
    // Opening a failure does not settle it, but it still folds away.
    expect(split([seenFailure], { "seen-failure": "active" }).done).toEqual([seenFailure]);
    // Older servers omit visits, so the local visit counts as opening it.
    const localSeen = child("local-seen", { status: "failed", serverVisits: false });
    expect(
      split([localSeen], { "local-seen": "active" }, [localSeen], {
        [scopedThreadKey(scopeThreadRef(localSeen.environmentId, localSeen.id))]:
          "2026-03-09T10:06:00.000Z",
      }).done,
    ).toEqual([localSeen]);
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

  it("counts never-opened children and ignores opened working ones", () => {
    const shown = child("shown");
    const hiddenBehind = (thread: EnvironmentThreadShell) =>
      split([shown, thread], {}, [shown]).dot;
    expect(hiddenBehind(child("never-opened", { lastVisitedAt: null }))).toBe("unread");
    expect(hiddenBehind(child("opened-working", { status: "running" }))).toBeNull();
    expect(
      hiddenBehind(
        child("unopened-working", { status: "running", lastVisitedAt: "2026-03-09T09:00:00.000Z" }),
      ),
    ).toBe("working");
    // An interrupted run stays quiet, as it does on its own row.
    expect(
      hiddenBehind(
        child("interrupted", { status: "interrupted", lastVisitedAt: "2026-03-09T09:00:00.000Z" }),
      ),
    ).toBeNull();
  });
});
