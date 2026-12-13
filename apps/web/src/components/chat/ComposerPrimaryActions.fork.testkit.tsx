import type { CompactionActionFixtures } from "./ComposerPrimaryActions.browser.test.tsx";
import { isMacPlatform } from "~/lib/utils";
import "~/index.css";
import { expect, it } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";
import { act, render } from "../../../test/render";
import { ComposerPrimaryActions } from "./ComposerPrimaryActions";

export function runComposerPrimaryActionsBrowserForkSuite({ setup }: CompactionActionFixtures) {
  it.each([
    { followUpBehavior: "steer", primary: "Send after compaction", alternate: "Queue message" },
    { followUpBehavior: "queue", primary: "Queue message", alternate: "Send after compaction" },
  ] as const)(
    "labels both send actions during compaction with $followUpBehavior preferred",
    async ({ followUpBehavior, primary, alternate }) => {
      const mac = isMacPlatform(navigator.platform);
      const modifier = mac ? "⌘" : "Ctrl";
      const key = mac ? "Meta" : "Control";
      await using screen = await render(
        <ComposerPrimaryActions
          {...setup()}
          followUpBehavior={followUpBehavior}
          hasSendableContent
          canSteer={false}
          deferSteerForCompaction
        />,
      );
      const primaryButton = screen.getByRole("button", { name: primary });
      await expect.element(primaryButton).toBeVisible();
      await userEvent.hover(primaryButton);
      const tooltip =
        followUpBehavior === "steer"
          ? `Click to send after compaction, ${modifier}-click to queue`
          : `Click to queue, ${modifier}-click to send after compaction`;
      await expect.element(page.getByText(tooltip, { exact: true })).toBeVisible();
      await act(() => {
        window.dispatchEvent(new KeyboardEvent("keydown", { key, bubbles: true }));
      });
      await expect.element(screen.getByRole("button", { name: alternate })).toBeVisible();
      await act(() => {
        window.dispatchEvent(new KeyboardEvent("keyup", { key, bubbles: true }));
      });
    },
  );
}
