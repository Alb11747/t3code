import { resolveServerConfigVersionMismatch } from "./versionSkew";
import { EnvironmentId } from "@t3tools/contracts";
import { beforeEach, describe, expect, it, vi } from "vite-plus/test";

const branding = vi.hoisted(() => ({ APP_VERSION: "0.0.34" }));
vi.mock("./branding", () => branding);

import {
  manualServerUpdateCommand,
  resolveVersionMismatch,
  serverUpdateTargetVersion,
} from "./versionSkew";

const MISMATCH_HINT =
  "Version mismatch. Try syncing the client and server to the same T3 Code version.";

describe("versionSkew", () => {
  it("keeps fork versions for desktop feeds and upstream versions for server installs", () => {
    const upstream = "0.0.46-nightly.20261015.3176";
    const fork = `${upstream}.fork.1`;
    expect(serverUpdateTargetVersion(fork, "desktop-managed")).toBe(fork);
    expect(serverUpdateTargetVersion(fork, "boot-service")).toBe(upstream);
    expect(serverUpdateTargetVersion(`${upstream}.fork`, "respawn")).toBe(upstream);
    expect(serverUpdateTargetVersion(upstream)).toBe(upstream);
    expect(serverUpdateTargetVersion("0.0.46")).toBe("0.0.46");
    expect(manualServerUpdateCommand(fork)).toBe(`npx t3@${upstream}`);
    expect(manualServerUpdateCommand(fork, { kind: "npm-global", prefix: "/opt/node" })).toBe(
      `npm install --global --prefix '/opt/node' t3@${upstream}`,
    );
  });

  it.each([".fork", ".fork.1"])("keeps a standalone %s server on fork releases", (suffix) => {
    const fork = "0.0.46-nightly.20261015.3176.fork.3";
    const olderFork = `0.0.46-nightly.20261014.3132${suffix}`;
    expect(serverUpdateTargetVersion(fork, "boot-service", olderFork)).toBe(fork);
    expect(serverUpdateTargetVersion(fork, null, olderFork)).toBe(fork);
    const launcher = { kind: "t3-launcher", launcher: "t3", baseDir: "/home/u/.t3" } as const;
    expect(manualServerUpdateCommand(fork, launcher, olderFork)).toBe(
      `'t3' update --base-dir '/home/u/.t3' ${fork}`,
    );
    expect(manualServerUpdateCommand(fork, launcher, "0.0.46-nightly.20261014.3132")).toBe(
      "'t3' update --base-dir '/home/u/.t3' 0.0.46-nightly.20261015.3176",
    );
    expect(
      manualServerUpdateCommand(fork, { kind: "npm-global", prefix: "/opt/node" }, olderFork),
    ).toBeNull();
    expect(manualServerUpdateCommand(fork, undefined, olderFork)).toBeNull();
    branding.APP_VERSION = fork;
    const environment = {
      environmentId: EnvironmentId.make("server"),
      label: "server",
      platform: { os: "linux", arch: "x64" } as const,
      serverVersion: olderFork,
      capabilities: { repositoryIdentity: true, serverSelfUpdate: "boot-service" as const },
    };
    expect(resolveServerConfigVersionMismatch({ environment })).toMatchObject({
      clientVersion: fork,
    });
    expect(
      resolveServerConfigVersionMismatch({
        environment: { ...environment, serverVersion: "0.0.46-nightly.20261015.3176.fork.2" },
      }),
    ).toMatchObject({ clientVersion: fork });
    expect(
      resolveServerConfigVersionMismatch({ environment: { ...environment, serverVersion: fork } }),
    ).toBeNull();
  });

  it("does not keep offering an upstream server its client's fork-only patches", () => {
    const upstream = "0.0.46-nightly.20261015.3176";
    branding.APP_VERSION = `${upstream}.fork.1`;
    const environment = {
      environmentId: EnvironmentId.make("server"),
      label: "server",
      platform: { os: "linux", arch: "x64" } as const,
      serverVersion: upstream,
      capabilities: { repositoryIdentity: true, serverSelfUpdate: "boot-service" as const },
    };
    expect(resolveServerConfigVersionMismatch({ environment })).toBeNull();
    expect(
      resolveServerConfigVersionMismatch({
        environment: { ...environment, serverVersion: "0.0.46-nightly.20261014.3100" },
      }),
    ).toMatchObject({ clientVersion: upstream });
    expect(
      resolveServerConfigVersionMismatch({
        environment: {
          ...environment,
          capabilities: { repositoryIdentity: true, serverSelfUpdate: "desktop-managed" },
        },
      }),
    ).toMatchObject({ clientVersion: branding.APP_VERSION });
  });

  it("updates only the proven install and safely quotes its paths", () => {
    expect(manualServerUpdateCommand("0.0.45", { kind: "npm-global", prefix: "/opt/node" })).toBe(
      "npm install --global --prefix '/opt/node' t3@0.0.45",
    );
    expect(
      manualServerUpdateCommand("0.0.45", { kind: "npm-global", prefix: "/opt/maria's node" }),
    ).toBe("npm install --global --prefix '/opt/maria'\\''s node' t3@0.0.45");
    expect(
      manualServerUpdateCommand("0.0.45", {
        kind: "t3-launcher",
        launcher: "t3",
        baseDir: "/home/u/.t3",
      }),
    ).toBe("'t3' update --base-dir '/home/u/.t3' 0.0.45");
    expect(
      manualServerUpdateCommand("0.0.45", {
        kind: "t3-launcher",
        launcher: "/opt/maria's bin/t3",
        baseDir: "/data/t3 home",
      }),
    ).toBe("'/opt/maria'\\''s bin/t3' update --base-dir '/data/t3 home' 0.0.45");
  });
  beforeEach(() => {
    branding.APP_VERSION = "0.0.34";
  });

  it("returns a mismatch when the server is behind the client", () => {
    expect(resolveVersionMismatch("0.0.33")).toEqual({
      clientVersion: "0.0.34",
      serverVersion: "0.0.33",
      hint: MISMATCH_HINT,
    });
  });

  it("does not warn when the server is ahead of the client", () => {
    expect(resolveVersionMismatch("0.0.35")).toBeNull();
    expect(resolveVersionMismatch("9.9.9")).toBeNull();
  });

  it.each(["0.0.34-nightly.20260823.1124"])(
    "warns when nightly server %s is behind a nightly client on the same release",
    (serverVersion) => {
      branding.APP_VERSION = "0.0.34-nightly.20260824.1125";

      expect(resolveVersionMismatch(serverVersion)).toEqual({
        clientVersion: "0.0.34-nightly.20260824.1125",
        serverVersion,
        hint: MISMATCH_HINT,
      });
    },
  );
});
