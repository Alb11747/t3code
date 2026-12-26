import type { ClientSettings } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";
import * as Ref from "effect/Ref";

import * as DesktopState from "../app/DesktopState.ts";
import * as DesktopAppSettings from "../settings/DesktopAppSettings.ts";

// Consume the old Windows opt-in so turning off the new switch stays off after a restart.
export function normalizeTraySetting(settings: ClientSettings): ClientSettings {
  return settings.closeToTray
    ? { ...settings, closeToTray: false, keepRunningInTray: true }
    : settings;
}

export const makeRestoreTrayVisibility = Effect.gen(function* () {
  const state = yield* DesktopState.DesktopState;
  const appSettings = yield* DesktopAppSettings.DesktopAppSettings;
  return Effect.gen(function* () {
    // Never restore a hidden window unless the tray icon was successfully created.
    const enabled = yield* Ref.get(state.closeToTray);
    const settings = yield* appSettings.get;
    yield* Ref.set(state.mainWindowHiddenToTray, enabled && settings.mainWindowHiddenToTray);
  });
});
