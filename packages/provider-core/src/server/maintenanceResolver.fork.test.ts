import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { expect, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import {
  createProviderVersionAdvisory,
  makePackageManagedProviderMaintenanceResolver,
  normalizeCommandPath,
  resolveProviderMaintenanceCapabilitiesEffect,
} from "./maintenanceResolver.ts";

const driver = (value: string) => ProviderDriverKind.make(value);
const packageToolUpdate = makePackageManagedProviderMaintenanceResolver({
  provider: driver("packageTool"),
  npmPackageName: "@example/package-tool",
  nativeUpdate: null,
});
const noSpawn = ChildProcessSpawner.make(() =>
  Effect.die("maintenance resolution should not spawn a process here"),
);
it.layer(
  Layer.mergeAll(
    NodeServices.layer,
    NodeCrypto.layer,
    Layer.succeed(HostProcess.Environment, { PATH: "" }),
  ),
)("providerMaintenance", (it) => {
  it.effect("recognizes Windows native binaries inside npm's platform package", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const prefix = yield* fs.makeTempDirectoryScoped({ prefix: "t3-npm-native-capabilities" });
      const packageDir = path.join(prefix, "node_modules", "@example", "package-tool");
      const binary = path.join(
        packageDir,
        "node_modules",
        "@example",
        "package-tool-win32-x64",
        "vendor",
        "bin",
        "package-tool.exe",
      );
      yield* fs.makeDirectory(path.dirname(binary), { recursive: true });
      yield* fs.writeFileString(binary, "");
      yield* fs.writeFileString(path.join(packageDir, "package.json"), "{}");
      yield* fs.writeFileString(path.join(prefix, "npm.cmd"), "@echo off\r\n");
      const resolve = resolveProviderMaintenanceCapabilitiesEffect(packageToolUpdate, {
        binaryPath: binary,
        env: { PATH: prefix, PATHEXT: ".EXE;.CMD" },
      }).pipe(
        Effect.provideService(HostProcess.Platform, "win32"),
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, noSpawn),
      );

      // A project dependency without a global root shim remains manual-only.
      expect((yield* resolve).update).toBeNull();
      yield* fs.writeFileString(path.join(prefix, "package-tool.cmd"), "@echo off\r\n");
      const capabilities = yield* resolve;
      expect(capabilities.update).toMatchObject({
        executable: "npm",
        args: [
          "install",
          "-g",
          "--prefix",
          prefix,
          expect.any(String),
          "@example/package-tool@latest",
        ],
        lockKey: `npm-global:${normalizeCommandPath(prefix)}`,
      });
      expect(
        createProviderVersionAdvisory({
          driver: driver("packageTool"),
          currentVersion: "1.0.0",
          latestVersion: "1.0.1",
          maintenanceCapabilities: capabilities,
        }),
      ).toMatchObject({ canUpdate: true, updateCommand: expect.any(String) });
    }),
  );
});
