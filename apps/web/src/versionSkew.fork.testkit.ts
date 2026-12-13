import { resolveServerConfigVersionMismatch } from "./versionSkew";
import { EnvironmentId } from "@t3tools/contracts";
import { expect, it } from "vite-plus/test";
import { manualServerUpdateCommand, serverUpdateTargetVersion } from "./versionSkew";

export function runVersionSkewForkSuite({ branding }: { branding: { APP_VERSION: string } }) {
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
}
