import { assert, describe, it } from "vite-plus/test";
import { DEFAULT_RESOLVED_KEYBINDINGS } from "@t3tools/shared/keybindings";
import { resolveShortcutCommand, type ShortcutEventLike } from "./keybindings";
function event(overrides: Partial<ShortcutEventLike> = {}): ShortcutEventLike {
  return {
    key: "j",
    metaKey: false,
    ctrlKey: false,
    shiftKey: false,
    altKey: false,
    ...overrides,
  };
}

describe("resolveShortcutCommand", () => {
  it.each(["MacIntel", "Linux"])("routes mod+alt+e by terminal focus on %s", (platform) => {
    // macOS reports Option+E as the dead key "´", so the physical key decides.
    const mac = platform === "MacIntel";
    const shortcut = event({
      key: mac ? "´" : "e",
      code: "KeyE",
      metaKey: mac,
      ctrlKey: !mac,
      altKey: true,
    });
    assert.strictEqual(
      resolveShortcutCommand(shortcut, DEFAULT_RESOLVED_KEYBINDINGS, {
        platform,
        context: { terminalFocus: false },
      }),
      "composer.increaseEffort",
    );
    assert.strictEqual(
      resolveShortcutCommand(shortcut, DEFAULT_RESOLVED_KEYBINDINGS, {
        platform,
        context: { terminalFocus: true },
      }),
      "rightPanel.toggleMaximized",
    );
  });
});
