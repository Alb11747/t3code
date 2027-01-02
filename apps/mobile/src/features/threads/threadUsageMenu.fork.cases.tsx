import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vite-plus/test";

import { getComposerDraftSnapshot } from "../../state/use-composer-drafts";

import {
  buildComposerSlashCommandItems,
  useComposerCommandMenu,
} from "./use-composer-command-menu";

export function testThreadUsageMenu() {
  it("lists one local command alongside provider /usage and reserves its name on older hosts", () => {
    const items = buildComposerSlashCommandItems({
      query: "usage",
      atMessageStart: true,
      hasThread: true,
      offersThreadUsage: true,
      selectedProviderStatus: {
        driver: ProviderDriverKind.make("codex"),
        slashCommands: [{ name: "usage" }, { name: "thread-usage" }],
      },
    });
    expect(items.map((item) => [item.label, item.type])).toEqual([
      ["/thread-usage", "slash-command"],
      ["/usage", "provider-slash-command"],
    ]);
  });

  it("removes just the selected command, refuses stale taps", async () => {
    (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
    const text = "Keep these notes /thread-u";
    const onChangeDraftMessage = vi.fn();
    const open = vi.fn();
    let menu: ReturnType<typeof useComposerCommandMenu> | undefined;
    function Probe() {
      menu = useComposerCommandMenu({
        draftMessage: text,
        ownerKey: "draft",
        environmentId: null,
        projectCwd: null,
        selectedProviderStatus: null,
        hasThread: true,
        hasCompactableConversation: false,
        onOpenModelPicker: vi.fn(),
        onThreadUsage: open,
        onChangeDraftMessage,
      });
      return null;
    }
    const container = document.createElement("div");
    const root = createRoot(container);
    try {
      await act(async () => root.render(<Probe />));
      const item = menu?.items.find((entry) => entry.id === "cmd:thread-usage");
      if (!item) throw new Error("Missing thread usage command");
      vi.mocked(getComposerDraftSnapshot).mockReturnValue({ text: text + "!", attachments: [] });
      await act(async () => menu?.onSelect(item));
      expect(open).not.toHaveBeenCalled();
      expect(onChangeDraftMessage).not.toHaveBeenCalled();
      vi.mocked(getComposerDraftSnapshot).mockReturnValue({ text, attachments: [] });
      await act(async () => menu?.onSelect(item));
      expect(onChangeDraftMessage).toHaveBeenCalledWith("Keep these notes ");
      expect(open).toHaveBeenCalledOnce();
    } finally {
      await act(async () => root.unmount());
    }
  });
}
