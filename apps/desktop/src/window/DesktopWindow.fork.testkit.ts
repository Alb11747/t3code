import type { DesktopWindowFixtures } from "./DesktopWindow.test.ts";
import { assert, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Electron from "electron";
import * as DesktopState from "../app/DesktopState.ts";
import * as DesktopAppSettings from "../settings/DesktopAppSettings.ts";
import * as DesktopWindow from "./DesktopWindow.ts";
export function runTrayAndDownloadCases({
  makeFakeBrowserWindow,
  layerTest,
}: DesktopWindowFixtures) {
  it.effect("hides the main window on close to tray until quitting starts", () =>
    Effect.gen(function* () {
      const fakeWindow = makeFakeBrowserWindow();
      const hiddenToTrayUpdates: boolean[] = [];
      const layer = layerTest({
        window: fakeWindow.window,
        createCount: yield* Ref.make(0),
        mainWindow: yield* Ref.make<Option.Option<Electron.BrowserWindow>>(Option.none()),
        hiddenToTrayUpdates,
      });

      yield* Effect.gen(function* () {
        const desktopWindow = yield* DesktopWindow.DesktopWindow;
        const state = yield* DesktopState.DesktopState;
        yield* desktopWindow.handleBackendReady(new URL("http://127.0.0.1:3773"));
        const close = fakeWindow.windowListeners.get("close");
        if (!close) {
          return yield* Effect.die("window close listener was not registered");
        }

        yield* Ref.set(state.closeToTray, true);
        let prevented = 0;
        const userClose = {
          preventDefault: () => {
            prevented++;
          },
        };
        close(userClose);
        assert.equal(prevented, 1);
        assert.equal(fakeWindow.hide.mock.calls.length, 1);
        yield* desktopWindow.flushMainWindowBounds;
        assert.deepEqual(hiddenToTrayUpdates, [true]);

        fakeWindow.windowListeners.get("show")!();
        yield* desktopWindow.flushMainWindowBounds;
        assert.deepEqual(hiddenToTrayUpdates, [true, false]);

        close(userClose);
        yield* desktopWindow.flushMainWindowBounds;
        assert.deepEqual(hiddenToTrayUpdates, [true, false, true]);

        yield* Ref.set(state.quitting, true);
        let quitPrevented = 0;
        const quitClose = {
          preventDefault: () => {
            quitPrevented++;
          },
        };
        close(quitClose);
        assert.equal(quitPrevented, 0);
        assert.equal(fakeWindow.hide.mock.calls.length, 2);
        fakeWindow.windowListeners.get("show")!();
        yield* desktopWindow.flushMainWindowBounds;
        assert.deepEqual(hiddenToTrayUpdates, [true, false, true]);
      }).pipe(Effect.provide(layer));
    }),
  );

  it.effect.each([
    { maximized: false, localEnvironmentEnabled: true, eagerStartup: false, reopen: "reveal" },
    { maximized: true, localEnvironmentEnabled: true, eagerStartup: true, reopen: "activate" },
    { maximized: true, localEnvironmentEnabled: true, eagerStartup: true, reopen: "show" },
    { maximized: false, localEnvironmentEnabled: false, eagerStartup: false, reopen: "activate" },
  ])(
    "restores a tray-hidden window without revealing main or splash (%o)",
    ({ maximized, localEnvironmentEnabled, eagerStartup, reopen }) =>
      Effect.gen(function* () {
        const fakeWindow = makeFakeBrowserWindow();
        const createCount = yield* Ref.make(0);
        const revealed: Electron.BrowserWindow[] = [];
        const maximizedUpdates: boolean[] = [];
        const layer = layerTest({
          window: fakeWindow.window,
          createCount,
          mainWindow: yield* Ref.make<Option.Option<Electron.BrowserWindow>>(Option.none()),
          desktopSettings: {
            ...DesktopAppSettings.DEFAULT_DESKTOP_SETTINGS,
            localEnvironmentEnabled,
            mainWindowHiddenToTray: true,
            mainWindowMaximized: maximized,
          },
          mainWindowMaximizedUpdates: maximizedUpdates,
          onReveal: (window) => {
            revealed.push(window);
            fakeWindow.windowListeners.get("show")!();
          },
        });

        yield* Effect.gen(function* () {
          const windows = yield* DesktopWindow.DesktopWindow;
          const state = yield* DesktopState.DesktopState;
          yield* Ref.set(state.mainWindowHiddenToTray, true);
          yield* windows.showConnectingSplash;
          assert.equal(yield* Ref.get(createCount), 0);
          if (eagerStartup) {
            yield* windows.ensureMain;
          } else if (localEnvironmentEnabled) {
            yield* windows.handleBackendReady(new URL("http://127.0.0.1:3773"));
          } else {
            yield* windows.createMainIfBackendReady;
          }
          assert.equal(yield* Ref.get(createCount), 1);
          fakeWindow.windowListeners.get("ready-to-show")!();
          assert.deepEqual(revealed, []);
          if (eagerStartup) {
            yield* windows.handleBackendReady(new URL("http://127.0.0.1:3773"));
            assert.equal(yield* Ref.get(createCount), 1);
            assert.deepEqual(revealed, []);
          }
          assert.equal(fakeWindow.maximize.mock.calls.length, 0);
          yield* windows.flushMainWindowBounds;
          assert.deepEqual(maximizedUpdates, [maximized]);

          if (reopen === "show") {
            fakeWindow.windowListeners.get("show")!();
          } else {
            if (reopen === "reveal") yield* windows.revealOrCreateMain;
            else yield* windows.activate;
            assert.deepEqual(revealed, [fakeWindow.window]);
          }
          assert.isFalse(yield* Ref.get(state.mainWindowHiddenToTray));
          assert.equal(fakeWindow.maximize.mock.calls.length, maximized ? 1 : 0);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "opens the connecting splash when activated from the tray before the backend is ready",
    () =>
      Effect.gen(function* () {
        const splash = makeFakeBrowserWindow();
        const main = makeFakeBrowserWindow();
        const createCount = yield* Ref.make(0);
        const mainWindow = yield* Ref.make<Option.Option<Electron.BrowserWindow>>(Option.none());
        const layer = layerTest({
          window: splash.window,
          nextWindow: main.window,
          createCount,
          mainWindow,
        });

        yield* Effect.gen(function* () {
          const windows = yield* DesktopWindow.DesktopWindow;
          const state = yield* DesktopState.DesktopState;
          yield* Ref.set(state.mainWindowHiddenToTray, true);
          yield* windows.activate;
          assert.isFalse(yield* Ref.get(state.mainWindowHiddenToTray));
          assert.equal(yield* Ref.get(createCount), 1);
          yield* windows.handleBackendReady(new URL("http://127.0.0.1:3773"));
          assert.equal(Option.getOrThrow(yield* Ref.get(mainWindow)), main.window);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect("keeps marked asset links under the existing external navigation policy", () =>
    Effect.gen(function* () {
      const fakeWindow = makeFakeBrowserWindow();
      const createCount = yield* Ref.make(0);
      const mainWindow = yield* Ref.make<Option.Option<Electron.BrowserWindow>>(Option.none());
      const openedExternalUrls: unknown[] = [];
      yield* Effect.gen(function* () {
        const desktopWindow = yield* DesktopWindow.DesktopWindow;
        yield* desktopWindow.handleBackendReady(new URL("http://127.0.0.1:3773"));
        const willNavigate = fakeWindow.webContentsListeners.get("will-navigate");
        if (!willNavigate) return yield* Effect.die("will-navigate listener was not registered");
        const origins = [
          "http://127.0.0.1:3773",
          "https://remote.example.com",
          "https://attacker.example",
        ];
        for (const origin of origins) {
          const url = `${origin}/api/assets/signed-token/archive.zip#download`;
          let prevented = 0;
          const preventDefault = () => {
            prevented++;
          };
          willNavigate({ preventDefault }, url);
          assert.equal(prevented, 1);
        }
        expect(fakeWindow.downloadURL).not.toHaveBeenCalled();
        // Ordinary asset links still follow the existing external-navigation policy.
        willNavigate(
          { preventDefault: () => {} },
          "https://remote.example.com/api/assets/token/report.html",
        );
        yield* Effect.promise(() => Promise.resolve());
        expect(fakeWindow.downloadURL).not.toHaveBeenCalled();
        expect(openedExternalUrls).toEqual([
          ...origins.map((origin) => `${origin}/api/assets/signed-token/archive.zip#download`),
          "https://remote.example.com/api/assets/token/report.html",
        ]);
      }).pipe(
        Effect.provide(
          layerTest({ window: fakeWindow.window, createCount, mainWindow, openedExternalUrls }),
        ),
      );
    }),
  );
}
