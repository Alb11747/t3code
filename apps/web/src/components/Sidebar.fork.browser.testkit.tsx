import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import { act, render } from "../../test/render";
import {
  useProjects,
  useQuietThreadShells,
  useServerConfigEnvironmentIds,
} from "../state/entities";
import { useConnectedEnvironmentIds } from "../state/environments";
import { makeThreadFixture } from "../test-fixtures";
import { THREAD_CONTEXT_DROP_EVENT, threadContextDropTargetProps } from "./chat/threadContextDrag";
import Sidebar from "./Sidebar";
import { SidebarProvider } from "./ui/sidebar";

export function runSidebarDragForkSuite() {
  it("drags a Needs you row into the composer", async () => {
    using stack = new DisposableStack();
    const environmentId = EnvironmentId.make("local");
    const projectId = ProjectId.make("web");
    const thread = makeThreadFixture({
      environmentId,
      id: ThreadId.make("waiting"),
      projectId,
    });
    const marked = {
      ...thread,
      source: {
        ...thread.source,
        needsAttention: { reason: "Sign in", at: "2026-01-01T00:00:00.000Z" },
      },
    };
    vi.mocked(useProjects).mockReturnValue([
      {
        id: projectId,
        environmentId,
        title: "web",
        workspaceRoot: "/projects/web",
        repositoryIdentity: null,
        defaultModelSelection: null,
        createdAt: "2026-01-01T00:00:00.000Z",
        updatedAt: "2026-01-01T00:00:00.000Z",
        scripts: [],
      },
    ]);
    vi.mocked(useQuietThreadShells).mockReturnValue([marked]);
    vi.mocked(useServerConfigEnvironmentIds).mockReturnValue(new Set([environmentId]));
    vi.mocked(useConnectedEnvironmentIds).mockReturnValue([environmentId]);
    stack.defer(() => {
      vi.mocked(useProjects).mockRestore();
      vi.mocked(useQuietThreadShells).mockRestore();
      vi.mocked(useServerConfigEnvironmentIds).mockRestore();
      vi.mocked(useConnectedEnvironmentIds).mockRestore();
    });

    await using screen = await render(
      <SidebarProvider style={{ width: 280 }}>
        <Sidebar routeReveal={{ observedKey: null, pendingKey: null }} />
        <div
          {...threadContextDropTargetProps()}
          data-testid="composer"
          style={{ position: "fixed", top: 0, right: 0, width: 100, height: 100, zIndex: 100 }}
        />
      </SidebarProvider>,
      { router: "/" },
    );
    await expect.element(screen.getByTestId("sidebar-needs-you-header")).toBeInTheDocument();
    const key = scopedThreadKey(scopeThreadRef(environmentId, thread.id));
    const row = screen.container.querySelector<HTMLElement>(`[data-sidebar-row="${key}"]`)!;
    await expect.element(page.elementLocator(row)).toBeInTheDocument();
    const composer = screen.getByTestId("composer").element();
    const dropped = vi.fn();
    composer.addEventListener(THREAD_CONTEXT_DROP_EVENT, (event) =>
      dropped((event as CustomEvent).detail),
    );
    const from = row.getBoundingClientRect();
    const to = composer.getBoundingClientRect();
    expect(row.closest("ul")!.getBoundingClientRect().right).toBeLessThan(to.left);
    const pointer = (type: string, x: number, y: number, buttons: number) =>
      new PointerEvent(type, {
        bubbles: true,
        cancelable: true,
        isPrimary: true,
        pointerId: 1,
        button: 0,
        buttons,
        clientX: x,
        clientY: y,
      });

    await act(() => {
      row.dispatchEvent(pointer("pointerdown", from.x + 20, from.y + 5, 1));
      document.dispatchEvent(pointer("pointermove", from.x + 40, from.y + 5, 1));
      document.dispatchEvent(pointer("pointermove", to.x + 50, to.y + 50, 1));
      document.dispatchEvent(pointer("pointerup", to.x + 50, to.y + 50, 0));
    });

    expect(dropped).toHaveBeenCalledExactlyOnceWith([scopeThreadRef(environmentId, thread.id)]);
  });
}
