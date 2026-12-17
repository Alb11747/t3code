import { type Screen } from "../../test/render";
import { expect, it } from "vite-plus/test";

export function runServerUpdateActionBrowserForkSuite({
  setup,
  configure,
  renderAction,
  renderOutdated,
  click,
  updates,
  forgetServerVersion,
  reconnectAs,
}: {
  setup: () => Disposable;
  configure: (target: string, current?: string) => void;
  forgetServerVersion: () => void;
  reconnectAs: (serverVersion: string, selfUpdate: "boot-service" | "desktop-managed") => void;
  renderAction: (input: {
    targetVersion: string;
    selfUpdate?: "boot-service" | "desktop-managed";
    desktopAppUpdate?: boolean;
  }) => Promise<Screen>;
  renderOutdated: (fromVersion: string | undefined, targetVersion: string) => Promise<Screen>;
  click: (screen: Screen, name?: string) => Promise<void>;
  updates: () => readonly unknown[];
}) {
  it("preserves the full fork version when updating a standalone fork server", async () => {
    using _setup = setup();
    const fork = "0.0.46-nightly.20261015.3176.fork.3";
    configure(fork, "0.0.46-nightly.20261014.3132.fork.1");
    await using screen = await renderAction({ targetVersion: fork });
    await click(screen, "Update");
    expect(updates()).toContainEqual({
      environmentId: "env-test",
      input: { targetVersion: fork },
    });
  });

  it("requests the upstream version when updating a standalone server from a fork client", async () => {
    using _setup = setup();
    const upstream = "0.0.46-nightly.20261015.3176";
    configure(upstream);
    await using screen = await renderAction({ targetVersion: `${upstream}.fork.1` });
    await click(screen, "Update");
    expect(updates()).toContainEqual({
      environmentId: "env-test",
      input: { targetVersion: upstream },
    });
  });

  it.each([
    ["0.0.46-nightly.20261014.3132", "0.0.46-nightly.20261015.3176"],
    ["0.0.46-nightly.20261014.3132.fork.1", "0.0.46-nightly.20261015.3176.fork.3"],
  ])("updates an outdated host on its release channel (%s)", async (fromVersion, targetVersion) => {
    using _setup = setup();
    configure(targetVersion);
    await using screen = await renderOutdated(fromVersion, "0.0.46-nightly.20261015.3176.fork.3");
    await click(screen);
    expect(updates()).toContainEqual({
      environmentId: "env-test",
      fromVersion,
      input: { targetVersion },
    });
  });

  // On Dec 17, 2026 a fork desktop moved a fork service host to upstream npm's newer nightly.
  it("sends nothing that would move a fork host to an upstream nightly", async () => {
    using _setup = setup();
    const upstream = "0.1.17-nightly.20261217.6360";
    configure(upstream, "0.1.17-nightly.20261214.6183.fork.1");
    await using screen = await renderAction({ targetVersion: upstream });
    await click(screen, "Update");
    expect(updates()).toEqual([]);
  });

  it("sends nothing while a service host's version is unknown", async () => {
    using _setup = setup();
    const fork = "0.0.46-nightly.20261015.3176.fork.3";
    configure(fork);
    forgetServerVersion();
    await using action = await renderAction({ targetVersion: fork });
    await click(action, "Update");
    await using outdated = await renderOutdated(undefined, fork);
    await click(outdated);
    expect(updates()).toEqual([]);
  });

  it("sends nothing to a host that reconnected as a different kind of server", async () => {
    using _setup = setup();
    const upstream = "0.1.17-nightly.20261217.6360";
    configure(upstream);
    // Offered while a desktop app answered; an older fork service took its place since.
    reconnectAs("0.1.17-nightly.20261214.6183.fork.1", "boot-service");
    await using screen = await renderAction({
      targetVersion: upstream,
      selfUpdate: "desktop-managed",
      desktopAppUpdate: true,
    });
    await click(screen, "Update");
    reconnectAs("0.1.17-nightly.20261214.6183.fork.1", "desktop-managed");
    await click(screen, "Update");
    expect(updates()).toHaveLength(1);
  });
}
