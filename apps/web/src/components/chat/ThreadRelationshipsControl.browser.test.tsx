import "~/index.css";
import {
  EnvironmentId,
  NodeId,
  ProviderDriverKind,
  ThreadId,
  type OrchestrationV2ThreadFamily,
  type ServerProvider,
  type SideThreadOpenTarget,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import { AsyncResult } from "effect/reactivity";
import { expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

const state = vi.hoisted(() => ({
  projection: null as unknown,
  commandSucceeds: false,
  relatedShells: [] as unknown[],
  remoteShells: new Map<string, { title: string }>(),
  connectedEnvironment: null as EnvironmentId | null,
  family: null as OrchestrationV2ThreadFamily | null,
  familyQuery: {},
  providers: new Map<EnvironmentId, ReadonlyArray<ServerProvider>>(),
  threadTitles: {} as Record<string, string>,
  archivedThreads: [] as unknown[],
}));

vi.mock(import("../../state/query"), async (original) => ({
  ...(await original()),
  useEnvironmentQuery: ((atom: unknown) =>
    atom === null
      ? { data: null, isSuccess: false, isPending: false }
      : {
          data: atom === state.familyQuery ? state.family : state.threadTitles,
          isSuccess: true,
          isPending: false,
        }) as never,
}));

vi.mock(import("../../state/orchestration"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    orchestrationEnvironment: {
      ...actual.orchestrationEnvironment,
      threadFamily: () => state.familyQuery as never,
    },
  };
});

vi.mock(import("@effect/atom-react"), async (original) => ({
  ...(await original()),
  useAtomValue: (() => false) as never,
}));

vi.mock(import("../../state/entities"), () => ({
  useReopenedRemoteTasks: () => new Set(),
  useQuietThreadShell: ((ref: { environmentId: EnvironmentId; threadId: ThreadId } | null) =>
    ref ? (state.remoteShells.get(`${ref.environmentId}/${ref.threadId}`) ?? null) : null) as never,
  useQuietThreadProjection: ((ref: unknown) =>
    ref === null ? null : { projection: state.projection }) as never,
  useThreadRelationshipShells: (() =>
    state.projection === null
      ? []
      : [(state.projection as { thread: unknown }).thread, ...state.relatedShells]) as never,
  useProjects: (() => []) as never,
  useHiddenThreadKeys: (() => new Set()) as never,
  useAnyEnvironmentHiding: (() => false) as never,
}));
vi.mock(import("../../state/nestedSubagents.fork"), async (original) => ({
  ...(await original()),
  useNestedSubagentTree: (() => ({ runningCount: 0, rowsByChild: new Map() })) as never,
}));
vi.mock(import("../../state/environments"), () => ({
  // The click rule reads the client setting, whose module asks for these.
  useEnvironments: (() => []) as never,
  usePrimaryEnvironment: (() => null) as never,
  useEnvironment: ((id: EnvironmentId | null) =>
    id !== null && id === state.connectedEnvironment
      ? { label: "Linked machine", connection: { phase: "connected" } }
      : null) as never,
  useEnvironmentProviders: () => state.providers,
}));
vi.mock(import("../../state/peerLinks"), () => ({
  peerLinkEnvironment: { readThread: {} } as never,
  useLinkedEnvironments: (() => new Map()) as never,
}));
vi.mock(import("../../lib/archivedThreadsState"), () => ({
  useArchivedThreadSnapshots: (() => ({
    snapshots: [{ environmentId: "environment", snapshot: { threads: state.archivedThreads } }],
  })) as never,
}));
vi.mock(import("../../state/use-atom-command"), () => ({
  useAtomCommand: (() => async () =>
    state.commandSucceeds
      ? AsyncResult.success(undefined)
      : AsyncResult.failure(Cause.fail(new Error("Connection lost")))) as never,
}));

import { scopeThreadRef } from "@t3tools/client-runtime/environment";

import { render } from "../../../test/render";
import { __setClientSettingsForTests, getClientSettings } from "../../hooks/useSettings";
import { isMacPlatform } from "../../lib/utils";
import { selectThreadRightPanelState, useRightPanelStore } from "../../rightPanelStore";
import { makeThreadFixture, makeThreadProjectionFixture } from "../../test-fixtures";
import { ToastProvider } from "../ui/toast";
import { ThreadRelationshipsPanel } from "./ThreadRelationshipsControl";

const environmentId = EnvironmentId.make("environment");
const threadId = ThreadId.make("fork");

function withSideThreadOpenTarget(sideThreadOpenTarget: SideThreadOpenTarget) {
  const previous = getClientSettings();
  __setClientSettingsForTests({ ...previous, sideThreadOpenTarget });
  return {
    [Symbol.dispose]() {
      __setClientSettingsForTests(previous);
    },
  };
}

function setup() {
  useRightPanelStore.setState(useRightPanelStore.getInitialState());
  state.commandSucceeds = false;
  state.relatedShells = [];
  state.remoteShells.clear();
  state.connectedEnvironment = null;
  state.family = null;
  state.providers = new Map();
  state.threadTitles = { source: "Source" };
  state.archivedThreads = [];
  state.projection = {
    thread: {
      id: threadId,
      title: "Fork",
      activeProviderThreadId: null,
      lineage: { parentThreadId: ThreadId.make("source"), relationshipToParent: "fork" },
      forkedFrom: null,
    },
    runs: [{ id: "run", ordinal: 1, status: "completed" }],
    subagents: [],
    contextTransfers: [],
    providerThreads: [],
    providerSessions: [{ id: "session", status: "ready" }],
  };
}

it.each([["merge", "Could not merge back"]])(
  "clears the previous %s error after a successful retry",
  async (action, title) => {
    setup();
    await using screen = await render(
      <ToastProvider timeout={0}>
        <ThreadRelationshipsPanel
          environmentId={environmentId}
          threadId={threadId}
          showLineage
          showSideChats
        />
      </ToastProvider>,
      { router: "/environment/fork" },
    );

    const runAction = async () => {
      if (action === "merge") {
        await screen.getByRole("button", { name: "Merge back to source conversation" }).click();
      } else {
        await screen.getByRole("button", { name: "More thread actions" }).click();
        await page.getByRole("menuitem", { name: "Disconnect agent session" }).click();
      }
    };

    await runAction();
    await expect.element(page.getByText(title, { exact: true })).toBeVisible();
    expect(screen.router?.state.location.pathname).toBe("/environment/fork");

    state.commandSucceeds = true;
    await runAction();

    await expect.element(page.getByText(title, { exact: true })).not.toBeInTheDocument();
    await vi.waitFor(() => {
      expect(screen.router?.state.location.pathname).toBe(
        action === "merge" ? "/environment/source" : "/environment/fork",
      );
    });
    if (action === "disconnect") {
      await expect
        .element(screen.getByRole("button", { name: "More thread actions" }))
        .toBeEnabled();
    }
  },
);

it.each(["panel", "main"] as const)(
  "opens an idle child beside the thread or in its place with the %s preference",
  async (target) => {
    setup();
    using _settings = withSideThreadOpenTarget(target);
    const projection = makeThreadProjectionFixture();
    const childId = ThreadId.make("omitted-child");
    const environmentId = EnvironmentId.make("local");
    state.projection = {
      ...projection,
      subagents: [
        {
          id: NodeId.make("agent"),
          threadId: projection.thread.id,
          runId: null,
          parentNodeId: NodeId.make("parent"),
          origin: "app_owned",
          createdBy: "agent",
          driver: "codex",
          providerInstanceId: projection.thread.providerInstanceId,
          providerThreadId: null,
          childThreadId: childId,
          nativeTaskRef: null,
          prompt: "Inspect the change",
          title: "Idle child",
          model: null,
          status: "completed",
          result: null,
          startedAt: null,
          completedAt: projection.thread.updatedAt,
          updatedAt: projection.thread.updatedAt,
        },
      ],
    };
    await using screen = await render(
      <ThreadRelationshipsPanel
        environmentId={environmentId}
        threadId={projection.thread.id}
        showLineage
        showSideChats
      />,
    );
    await screen.getByRole("button", { name: /Previous agents/ }).click();
    const child = screen.getByRole("button", { name: /Idle child/ });
    await expect.element(child).toBeEnabled();
    const panelRef = scopeThreadRef(environmentId, projection.thread.id);
    const panel = () =>
      selectThreadRightPanelState(useRightPanelStore.getState().byThreadKey, panelRef);
    const modifier = isMacPlatform(navigator.platform) ? "Meta" : "Control";
    await child.click(target === "panel" ? undefined : { modifiers: [modifier] });
    expect(panel()).toMatchObject({
      isOpen: true,
      activeSurfaceId: "thread:omitted-child",
      surfaces: [{ kind: "thread", threadId: childId }],
    });
    expect(screen.router?.state.location.pathname).toBe("/");
    // Idle children can be omitted from the shell; the route loads the child's own detail.
    await child.click(target === "main" ? undefined : { modifiers: [modifier] });
    await vi.waitFor(() =>
      expect(screen.router?.state.location.pathname).toBe("/local/omitted-child"),
    );
    expect(panel().surfaces).toHaveLength(1);
  },
);

it("uses agent icons, timing, and separate status counts for reporting relationships", async () => {
  setup();
  const owner = makeThreadFixture({ id: ThreadId.make("owner"), title: "Reporting owner" }).source;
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
    activityRunStartedAt: status === "running" ? DateTime.makeUnsafe("2026-01-01T00:00:00Z") : null,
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

it("shows a remote subagent's current title and falls back when disconnected", async () => {
  setup();
  using _settings = withSideThreadOpenTarget("panel");
  const longTitle = "Investigate a remote subagent issue across linked environments";
  const remoteEnvId = EnvironmentId.make("remote-env");
  const remoteThreadId = ThreadId.make("remote-thread");
  const now = DateTime.makeUnsafe("2026-10-31T20:00:00.000Z");
  const agent = {
    id: NodeId.make("remote-agent"),
    threadId,
    runId: null,
    parentNodeId: NodeId.make("parent"),
    origin: "app_owned",
    createdBy: "agent",
    driver: "codex",
    providerInstanceId: "provider",
    providerThreadId: null,
    childThreadId: null,
    nativeTaskRef: null,
    prompt: "Run remote task",
    title: longTitle,
    model: null,
    status: "completed",
    result: null,
    startedAt: now,
    completedAt: null,
    updatedAt: now,
    remoteChild: {
      environmentId: remoteEnvId,
      threadId: remoteThreadId,
      label: "Remote VM with a long machine name in the office",
    },
  };
  state.projection = {
    ...(state.projection as Record<string, unknown>),
    subagents: [
      agent,
      {
        ...agent,
        id: NodeId.make("older-remote-task"),
        title: "Previous prompt",
        status: "running",
        startedAt: DateTime.makeUnsafe("2026-10-30"),
      },
    ],
  };
  const panel = () => (
    <div style={{ width: 320 }}>
      <ThreadRelationshipsPanel
        environmentId={environmentId}
        threadId={threadId}
        showLineage
        showSideChats={false}
      />
    </div>
  );
  await using screen = await render(panel(), { router: "/environment/fork" });

  await expect.element(screen.getByText("Previous prompt")).not.toBeInTheDocument();
  // A finished remote task sits with the other finished agents, not in its own list.
  await expect
    .element(screen.getByRole("button", { name: new RegExp(longTitle) }))
    .not.toBeInTheDocument();
  await screen.getByRole("button", { name: /Previous agents/ }).click();
  const row = screen.getByRole("button", { name: new RegExp(longTitle) });
  // A long environment label must not squeeze the title out of the row.
  expect(
    page.getByText(longTitle, { exact: true }).element().getBoundingClientRect().width,
  ).toBeGreaterThan(0);
  await userEvent.hover(row);
  await vi.waitFor(() =>
    expect(document.querySelector('[data-slot="tooltip-popup"]')?.textContent).toContain(longTitle),
  );
  // This client is not connected there, so the row reads the thread through this environment.
  expect(document.querySelector('[data-slot="tooltip-popup"]')?.textContent).toContain(
    "Read the thread on Remote VM with a long machine name in the office",
  );

  await expect.element(row).toBeEnabled();
  await row.click({ force: true });
  expect(screen.router?.state.location.pathname).toBe("/environment/fork");
  expect(
    selectThreadRightPanelState(
      useRightPanelStore.getState().byThreadKey,
      scopeThreadRef(environmentId, threadId),
    ),
  ).toMatchObject({
    isOpen: true,
    activeSurfaceId: "linked-thread:environment:remote-env:remote-thread",
    surfaces: [
      {
        kind: "linked-thread",
        viaEnvironmentId: environmentId,
        environmentId: remoteEnvId,
        threadId: remoteThreadId,
        title: longTitle,
      },
    ],
  });

  const renamed = "Renamed remote child";
  state.connectedEnvironment = remoteEnvId;
  state.remoteShells.set(`${remoteEnvId}/${remoteThreadId}`, { title: renamed });
  await screen.rerender(panel());
  const renamedRow = screen.getByRole("button", { name: new RegExp(renamed) });
  await expect.element(renamedRow).toBeVisible();
  await userEvent.hover(screen.getByRole("button", { name: /Previous agents/ }));
  await userEvent.hover(renamedRow);
  await vi.waitFor(() =>
    expect(document.querySelector('[data-slot="tooltip-popup"]')?.textContent).toContain(renamed),
  );

  state.remoteShells.clear();
  state.threadTitles[remoteThreadId] = "Renamed idle remote child";
  await screen.rerender(panel());
  await expect
    .element(screen.getByRole("button", { name: /Renamed idle remote child/ }))
    .toBeVisible();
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
    makeThreadFixture({
      id: ownerId,
      title: "Main coordinator",
    }).source,
    {
      ...makeThreadFixture({
        id: runningSubagentId,
        title: "Running worker",
        lineage: {
          parentThreadId: projection.thread.id,
          rootThreadId: projection.thread.id,
          relationshipToParent: "subagent",
        },
      }).source,
      status: "running" as const,
      activityRunStatus: "running" as const,
    },
    {
      ...makeThreadFixture({
        id: finishedSubagentId,
        title: "Finished worker",
        lineage: {
          parentThreadId: projection.thread.id,
          rootThreadId: projection.thread.id,
          relationshipToParent: "subagent",
        },
      }).source,
      status: "completed" as const,
      activityRunStatus: null,
    },
    {
      ...makeThreadFixture({
        id: reportingThreadId,
        title: "Reporting worker",
      }).source,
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
      ...makeThreadFixture({
        id: ThreadId.make("idle-newer"),
        title: "Idle newer",
      }).source,
      status: "completed" as const,
      activityRunStatus: null,
      latestRunCompletedAt: DateTime.makeUnsafe("2026-12-04T10:30:00.000Z"),
      reportTo: { threadId: projection.thread.id },
    },
    {
      ...makeThreadFixture({
        id: ThreadId.make("running-older"),
        title: "Running older",
      }).source,
      status: "running" as const,
      activityRunStatus: "running" as const,
      activityRunStartedAt: DateTime.makeUnsafe("2026-12-04T10:10:00.000Z"),
      reportTo: { threadId: projection.thread.id },
    },
    {
      ...makeThreadFixture({
        id: ThreadId.make("idle-older"),
        title: "Idle older",
      }).source,
      status: "completed" as const,
      activityRunStatus: null,
      latestRunCompletedAt: DateTime.makeUnsafe("2026-12-04T10:05:00.000Z"),
      reportTo: { threadId: projection.thread.id },
    },
    {
      ...makeThreadFixture({
        id: ThreadId.make("running-newer"),
        title: "Running newer",
      }).source,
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
