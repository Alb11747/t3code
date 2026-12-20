import "~/index.css";
import {
  EnvironmentId,
  NodeId,
  ProviderDriverKind,
  ThreadId,
  type ServerProvider,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { expect, it } from "vite-plus/test";
import { render } from "../../../test/render";
import { makeThreadFixture, makeThreadProjectionFixture } from "../../test-fixtures";
import { ThreadRelationshipsPanel } from "./ThreadRelationshipsControl";

export function runThreadRelationshipsControlBrowserForkSuite({
  setup,
  environmentId,
  state,
}: {
  setup: () => void;
  environmentId: EnvironmentId;
  state: {
    family: unknown;
    projection: unknown;
    relatedShells: unknown[];
    providers: Map<EnvironmentId, readonly ServerProvider[]>;
  };
}) {
  const shell = (id: ThreadId, title: string, parent?: ThreadId) =>
    makeThreadFixture({
      id,
      title,
      ...(parent
        ? {
            lineage: {
              parentThreadId: parent,
              rootThreadId: parent,
              relationshipToParent: "subagent" as const,
            },
          }
        : {}),
    }).source;

  it("retires stale local running tasks but keeps a newer active follow-up", async () => {
    setup();
    const projection = makeThreadProjectionFixture();
    const at = (minute: number) => DateTime.makeUnsafe(`2026-12-17T12:${minute}:00Z`);
    const task = (title: string, minute: number, status = "running") => ({
      id: NodeId.make(`${title}-${minute}`),
      threadId: projection.thread.id,
      childThreadId: ThreadId.make(title),
      origin: "app_owned",
      driver: "claudeAgent",
      title,
      prompt: title,
      status,
      startedAt: at(minute),
      completedAt: status === "completed" ? at(minute + 1) : null,
      updatedAt: at(minute),
      result: null,
    });
    state.projection = {
      ...projection,
      subagents: [
        task("Omitted", 10),
        task("Superseded", 20, "completed"),
        task("Superseded", 10),
        task("Followup", 30),
        task("Waiting", 10, "waiting"),
        task("Visible", 10),
      ],
    };
    const finished = (title: string) => ({
      ...shell(ThreadId.make(title), title, projection.thread.id),
      activeRunId: null,
      activityRunStatus: null,
      latestRunStartedAt: at(20),
      latestRunCompletedAt: at(21),
      status: "completed",
    });
    state.relatedShells = [finished("Visible"), finished("Waiting")];
    state.family = { threads: [finished("Omitted"), finished("Followup")] };
    await using screen = await render(
      <ThreadRelationshipsPanel
        environmentId={environmentId}
        threadId={projection.thread.id}
        showLineage
        showSideChats={false}
      />,
    );
    expect(screen.getByText("Lineage · 1 running").all()).toHaveLength(1);
    await expect.element(screen.getByRole("button", { name: /^Followup/ })).toBeVisible();
    await expect.element(screen.getByRole("button", { name: /^Waiting/ })).toBeVisible();
    await screen.getByRole("button", { name: /Previous agents/ }).click();
    for (const name of [/^Omitted/, /^Visible/]) {
      const row = screen.getByRole("button", { name });
      await expect.element(row.getByText("1m")).toBeVisible();
      expect(row.element().querySelector(".bg-success")).not.toBeNull();
    }
    await expect.element(screen.getByRole("button", { name: /^Superseded/ })).toBeVisible();
  });

  it("uses agent icons, timing, and separate status counts for reporting relationships", async () => {
    setup();
    const owner = shell(ThreadId.make("owner"), "Reporting owner");
    const fixture = makeThreadProjectionFixture();
    const projection = {
      ...fixture,
      thread: { ...fixture.thread, reportTo: { threadId: owner.id } },
    };
    state.projection = projection;
    const provider: ServerProvider = {
      instanceId: projection.thread.providerInstanceId,
      driver: ProviderDriverKind.make("codex"),
      enabled: true,
      installed: true,
      version: null,
      status: "ready",
      auth: { status: "authenticated" },
      checkedAt: DateTime.formatIso(projection.thread.updatedAt),
      models: [],
      slashCommands: [],
      skills: [],
    };
    state.providers.set(environmentId, [provider]);
    const reporter = (title: string, status: "running" | "failed") => ({
      ...makeThreadFixture({ id: ThreadId.make(title), title }).source,
      providerInstanceId: provider.instanceId,
      reportTo: { threadId: projection.thread.id },
      activityRunStatus: status,
      activityRunStartedAt:
        status === "running" ? DateTime.makeUnsafe("2026-01-01T00:00:00Z") : null,
    });
    state.relatedShells = [
      { ...owner, activityRunStatus: "running" },
      reporter("Running reporter", "running"),
      reporter("Failed reporter", "failed"),
    ];
    await using screen = await render(
      <ThreadRelationshipsPanel
        environmentId={environmentId}
        threadId={projection.thread.id}
        showLineage
        showSideChats={false}
      />,
    );

    const heading = screen.getByRole("button", { name: /Reporting threads.*1 running.*1 failed/ });
    await expect.element(heading.getByText("Reporting threads", { exact: true })).toBeVisible();
    await expect.element(heading.getByText("1 running", { exact: true })).toBeVisible();
    expect(
      heading.element().querySelector(".text-destructive-foreground + .lucide-chevron-down")
        ?.previousElementSibling?.textContent,
    ).toBe("1 failed");
    const ownerRow = screen.getByRole("button", { name: "Reporting owner Running" });
    await expect.element(ownerRow).toBeVisible();
    expect(ownerRow.element().querySelector(".isolate svg")).not.toBeNull();
    expect(ownerRow.element().querySelector(".bg-info")).not.toBeNull();
    expect(
      ownerRow.element().querySelector(".lucide-corner-left-up, .lucide-arrow-right"),
    ).toBeNull();
    const running = screen.getByRole("button", { name: /Running reporter/ });
    await expect.element(running.getByText(/^\d+(?:\.\d+)?[smh]$/)).toBeVisible();
    expect(
      running.element().querySelector(".lucide-corner-down-right, .lucide-arrow-right"),
    ).toBeNull();
  });

  it("orders subagents before Reports to and Reporting threads in Lineage", async () => {
    setup();
    const projection = makeThreadProjectionFixture();
    const ownerId = ThreadId.make("report-owner");
    const runningSubagentId = ThreadId.make("running-subagent");
    const finishedSubagentId = ThreadId.make("finished-subagent");
    const reportingThreadId = ThreadId.make("reporting-worker");
    state.projection = {
      ...projection,
      thread: {
        ...projection.thread,
        reportTo: { threadId: ownerId },
      },
    };
    state.relatedShells = [
      shell(ownerId, "Main coordinator"),
      {
        ...shell(runningSubagentId, "Running worker", projection.thread.id),
        status: "running" as const,
        activityRunStatus: "running" as const,
      },
      {
        ...shell(finishedSubagentId, "Finished worker", projection.thread.id),
        status: "completed" as const,
        activityRunStatus: null,
      },
      {
        ...shell(reportingThreadId, "Reporting worker"),
        reportTo: { threadId: projection.thread.id },
      },
    ];

    await using screen = await render(
      <ThreadRelationshipsPanel
        environmentId={environmentId}
        threadId={projection.thread.id}
        showLineage
        showSideChats={false}
      />,
    );

    const ordered = [
      screen.getByRole("button", { name: /^Running worker/ }),
      screen.getByRole("button", { name: /^Previous agents/ }),
      screen.getByRole("button", { name: /^Reports to/ }),
      screen.getByRole("button", { name: /^Main coordinator/ }),
      screen.getByRole("button", { name: /^Reporting threads/ }),
      screen.getByRole("button", { name: /^Reporting worker/ }),
    ];
    for (const locator of ordered) {
      await expect.element(locator).toBeVisible();
    }
    for (let index = 0; index < ordered.length - 1; index += 1) {
      const current = ordered[index]!.element();
      const next = ordered[index + 1]!.element();
      expect(current.compareDocumentPosition(next) & Node.DOCUMENT_POSITION_FOLLOWING).not.toBe(0);
    }
  });

  it("sorts running rows to the top then newest-first inside a Lineage section", async () => {
    setup();
    const projection = makeThreadProjectionFixture();
    state.projection = projection;
    state.relatedShells = [
      {
        ...shell(ThreadId.make("idle-newer"), "Idle newer"),
        status: "completed" as const,
        activityRunStatus: null,
        latestRunCompletedAt: DateTime.makeUnsafe("2026-12-04T10:30:00.000Z"),
        reportTo: { threadId: projection.thread.id },
      },
      {
        ...shell(ThreadId.make("running-older"), "Running older"),
        status: "running" as const,
        activityRunStatus: "running" as const,
        activityRunStartedAt: DateTime.makeUnsafe("2026-12-04T10:10:00.000Z"),
        reportTo: { threadId: projection.thread.id },
      },
      {
        ...shell(ThreadId.make("idle-older"), "Idle older"),
        status: "completed" as const,
        activityRunStatus: null,
        latestRunCompletedAt: DateTime.makeUnsafe("2026-12-04T10:05:00.000Z"),
        reportTo: { threadId: projection.thread.id },
      },
      {
        ...shell(ThreadId.make("running-newer"), "Running newer"),
        status: "running" as const,
        activityRunStatus: "running" as const,
        activityRunStartedAt: DateTime.makeUnsafe("2026-12-04T10:20:00.000Z"),
        reportTo: { threadId: projection.thread.id },
      },
    ];

    await using screen = await render(
      <ThreadRelationshipsPanel
        environmentId={environmentId}
        threadId={projection.thread.id}
        showLineage
        showSideChats={false}
      />,
    );

    const ordered = [
      screen.getByRole("button", { name: /^Running newer/ }),
      screen.getByRole("button", { name: /^Running older/ }),
      screen.getByRole("button", { name: /^Idle newer/ }),
      screen.getByRole("button", { name: /^Idle older/ }),
    ];
    for (const locator of ordered) {
      await expect.element(locator).toBeVisible();
    }
    for (let index = 0; index < ordered.length - 1; index += 1) {
      const current = ordered[index]!.element();
      const next = ordered[index + 1]!.element();
      expect(current.compareDocumentPosition(next) & Node.DOCUMENT_POSITION_FOLLOWING).not.toBe(0);
    }
  });
}
