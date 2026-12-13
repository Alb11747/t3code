import { assert, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Electron from "electron";
import * as ElectronWindow from "../../electron/ElectronWindow.ts";
import { downloadFile } from "./window.ts";

export function runWindowForkSuite() {
  it.effect("downloads local and remote assets through the desktop command", () =>
    Effect.gen(function* () {
      const downloads: string[] = [];
      const downloadURL = (url: string) => {
        downloads.push(url);
      };
      const window = {
        isDestroyed: () => false,
        webContents: { downloadURL },
      } as unknown as Electron.BrowserWindow;
      const urls = [
        "http://127.0.0.1:3773/api/assets/signed-token/archive.zip",
        "https://remote.example.com/api/assets/signed-token/archive.zip",
      ];
      const windows = yield* ElectronWindow.make.pipe(
        Effect.provideService(HostProcess.Platform, "linux"),
      );
      yield* windows.setMain(window);
      for (const url of urls) {
        const result = yield* downloadFile
          .handler(url)
          .pipe(Effect.provideService(ElectronWindow.ElectronWindow, windows));
        assert.strictEqual(result, true);
      }
      assert.deepEqual(downloads, urls);
    }),
  );

  it.effect("rejects non-asset and non-HTTP download URLs", () =>
    Effect.gen(function* () {
      for (const url of [
        "file:///tmp/file.zip",
        "javascript:alert(1)",
        "https://example.com/archive.zip",
        "not a URL",
      ]) {
        const result = yield* downloadFile
          .handler(url)
          .pipe(
            Effect.provide(
              ElectronWindow.layer.pipe(
                Layer.provide(Layer.succeed(HostProcess.Platform, "linux")),
              ),
            ),
          );
        assert.strictEqual(result, false);
      }
    }),
  );
}
