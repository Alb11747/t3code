import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { DEFAULT_CLIENT_SETTINGS } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";

import * as Electron from "electron";
import { vi } from "vite-plus/test";

const trays = vi.hoisted(() => [] as Array<{ icon: string; destroy: () => void }>);

vi.mock("electron", async (importOriginal) => ({
  ...(await importOriginal<typeof import("electron")>()),
  Menu: { buildFromTemplate: vi.fn(() => ({})) },
  Tray: vi.fn(function (this: Record<string, unknown>, icon: string) {
    Object.assign(this, {
      icon,
      destroy: vi.fn(),
      on: vi.fn(),
      setContextMenu: vi.fn(),
      setToolTip: vi.fn(),
    });
    trays.push(this as unknown as (typeof trays)[number]);
  }),
}));

import * as DesktopAssets from "../app/DesktopAssets.ts";
import * as DesktopConfig from "../app/DesktopConfig.ts";
import * as DesktopEnvironment from "../app/DesktopEnvironment.ts";
import * as DesktopState from "../app/DesktopState.ts";
import * as ElectronApp from "../electron/ElectronApp.ts";
import { applyLanguage } from "../i18n/messages.ts";
import * as DesktopClientSettings from "../settings/DesktopClientSettings.ts";
import * as DesktopAppSettings from "../settings/DesktopAppSettings.ts";
import * as ElectronWindow from "../electron/ElectronWindow.ts";
import { normalizeTraySetting } from "./DesktopTray.fork.ts";
import * as DesktopTray from "./DesktopTray.ts";
import * as DesktopWindow from "./DesktopWindow.ts";

const layerTest = (ico: Option.Option<string>, enabled = false) =>
  DesktopTray.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.succeed(DesktopAssets.DesktopAssets, {
          iconPaths: Effect.succeed({ ico, icns: Option.none(), png: Option.none() }),
          resolveResourcePath: () => Effect.succeedNone,
        }),
        Layer.mock(DesktopClientSettings.DesktopClientSettings)({
          get: Effect.succeedSome(normalizeTraySetting(closeToTray(enabled))),
        }),
        DesktopAppSettings.layerTest({
          ...DesktopAppSettings.DEFAULT_DESKTOP_SETTINGS,
          mainWindowHiddenToTray: true,
        }),
        Layer.mock(ElectronWindow.ElectronWindow)({ currentMainOrFirst: Effect.succeedNone }),
        Layer.mock(DesktopWindow.DesktopWindow)({ activate: Effect.void }),
      ),
    ),
    Layer.provideMerge(DesktopState.layer),
    Layer.provideMerge(
      DesktopEnvironment.layer({
        dirname: "C:\\T3\\resources\\app\\dist-electron",
        homeDirectory: "C:\\Users\\alice",
        platform: "win32",
        processArch: "x64",
        appVersion: "1.2.3",
        appPath: "C:\\T3\\resources\\app",
        isPackaged: true,
        resourcesPath: "C:\\T3\\resources",
        runningUnderArm64Translation: false,
      }).pipe(Layer.provide(Layer.mergeAll(NodeServices.layer, DesktopConfig.layerTest({})))),
    ),
    Layer.provideMerge(
      Layer.mock(ElectronApp.ElectronApp)({
        quit: Effect.void,
        preferredSystemLanguages: Effect.succeed(["en-US"]),
      }),
    ),
  );

const closeToTray = (enabled: boolean) => ({ ...DEFAULT_CLIENT_SETTINGS, closeToTray: enabled });

describe("DesktopTray", () => {
  it.effect("hides on close only while its tray icon exists", () =>
    Effect.gen(function* () {
      trays.length = 0;
      const tray = yield* DesktopTray.DesktopTray;
      const state = yield* DesktopState.DesktopState;

      yield* tray.initialize;
      assert.isTrue(yield* Ref.get(state.mainWindowHiddenToTray));

      yield* tray.configure(true);
      assert.isTrue(yield* Ref.get(state.closeToTray));
      assert.deepEqual(
        trays.map((created) => created.icon),
        ["C:\\T3\\resources\\icon.ico"],
      );

      yield* tray.configure(false);
      assert.isFalse(yield* Ref.get(state.closeToTray));
      assert.equal(vi.mocked(trays[0]!.destroy).mock.calls.length, 1);
    }).pipe(Effect.provide(layerTest(Option.some("C:\\T3\\resources\\icon.ico"), true))),
  );

  it.effect("keeps closing the window when no tray icon is available", () =>
    Effect.gen(function* () {
      trays.length = 0;
      const tray = yield* DesktopTray.DesktopTray;
      const state = yield* DesktopState.DesktopState;

      yield* tray.initialize;
      assert.isFalse(yield* Ref.get(state.mainWindowHiddenToTray));
      yield* tray.configure(true);
      assert.isFalse(yield* Ref.get(state.closeToTray));
      assert.equal(trays.length, 0);
    }).pipe(Effect.provide(layerTest(Option.none(), true))),
  );

  it.effect("updates the existing tray menu when the UI language changes", () =>
    Effect.gen(function* () {
      trays.length = 0;
      const tray = yield* DesktopTray.DesktopTray;
      const { displayName } = yield* DesktopEnvironment.DesktopEnvironment;
      const menuLabels = () =>
        vi.mocked(Electron.Menu.buildFromTemplate).mock.lastCall?.[0].map((item) => item.label);

      yield* applyLanguage("en");
      yield* tray.initialize;
      assert.deepEqual(menuLabels(), [`Open ${displayName}`, undefined, `Quit ${displayName}`]);

      yield* applyLanguage("fr");
      assert.deepEqual(menuLabels(), [
        `Ouvrir ${displayName}`,
        undefined,
        `Quitter ${displayName}`,
      ]);
      assert.lengthOf(trays, 1);
    }).pipe(
      Effect.ensuring(applyLanguage("en")),
      Effect.provide(layerTest(Option.some("C:\\T3\\resources\\icon.ico"), true)),
    ),
  );

  it.effect("ignores a saved tray state when close to tray is disabled", () =>
    Effect.gen(function* () {
      trays.length = 0;
      const tray = yield* DesktopTray.DesktopTray;
      const state = yield* DesktopState.DesktopState;
      yield* tray.initialize;
      assert.isFalse(yield* Ref.get(state.mainWindowHiddenToTray));
      assert.equal(trays.length, 0);
    }).pipe(Effect.provide(layerTest(Option.some("C:\\T3\\resources\\icon.ico")))),
  );
});
