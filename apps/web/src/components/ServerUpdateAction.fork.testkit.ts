import { type Screen } from "../../test/render";
import { expect, it } from "vite-plus/test";

export function runServerUpdateActionBrowserForkSuite({
  setup,
  configure,
  renderAction,
  renderOutdated,
  click,
  updates,
}: {
  setup: () => Disposable;
  configure: (target: string, current?: string) => void;
  renderAction: (input: { targetVersion: string }) => Promise<Screen>;
  renderOutdated: (fromVersion: string, targetVersion: string) => Promise<Screen>;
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
}
