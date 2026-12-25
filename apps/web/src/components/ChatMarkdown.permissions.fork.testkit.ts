import type { DownloadFixtures } from "./ChatMarkdown.permissions.browser.test.tsx";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { expect, it } from "vite-plus/test";
import { stubGlobal } from "../../test/render";
function captureDownloads() {
  const urls: string[] = [];
  const controller = new AbortController();
  document.addEventListener(
    "click",
    (event) => {
      if (event.target instanceof HTMLAnchorElement) {
        event.preventDefault();
        urls.push(event.target.href);
      }
    },
    { capture: true, signal: controller.signal },
  );
  return { urls, [Symbol.dispose]: () => controller.abort() };
}

export function runChatMarkdownPermissionsBrowserForkSuite({
  setup,
  state,
  renderMarkdown,
  offeredActions,
}: DownloadFixtures) {
  it("offers file downloads only while the connection can read host files", async () => {
    using _setup = setup();
    state.canReadFiles = false;
    await using screen = await renderMarkdown("[Readme](docs/readme.md)");
    await screen.openContextMenu();
    expect(offeredActions()).not.toContain("download");
  });

  it("downloads the workspace file a bare filename link resolves to", async () => {
    using _setup = setup();
    using navigation = captureDownloads();
    // The mocked query runner serves both the workspace lookup and the asset URL.
    state.search
      .mockResolvedValueOnce(
        AsyncResult.success({ entries: [{ path: "docs/nested/report.pdf", kind: "file" }] }),
      )
      .mockResolvedValueOnce(AsyncResult.success({ relativeUrl: "/api/assets/report" }));
    state.choose.mockResolvedValue("download");
    await using screen = await renderMarkdown("[Report](report.pdf)");
    await screen.openContextMenu();
    expect(navigation.urls).toEqual(["http://host/api/assets/report"]);
    expect(state.search).toHaveBeenLastCalledWith(
      expect.objectContaining({
        input: {
          resource: expect.objectContaining({
            path: "/work/docs/nested/report.pdf",
            disposition: "attachment",
          }),
        },
      }),
    );
  });

  it("sends a minted file URL to the desktop download command without navigating", async () => {
    using _setup = setup();
    const downloads: string[] = [];
    const downloadFile = async (url: string) => {
      downloads.push(url);
      return true;
    };
    using _bridge = stubGlobal("desktopBridge", { downloadFile });
    state.search
      .mockResolvedValueOnce(
        AsyncResult.success({ entries: [{ path: "docs/nested/report.pdf", kind: "file" }] }),
      )
      .mockResolvedValueOnce(AsyncResult.success({ relativeUrl: "/api/assets/report" }));
    state.choose.mockResolvedValue("download");
    await using screen = await renderMarkdown("[Report](report.pdf)");
    using navigation = captureDownloads();
    await screen.openContextMenu();
    expect(downloads).toEqual(["http://host/api/assets/report"]);
    expect(navigation.urls).toEqual([]);
  });
}
