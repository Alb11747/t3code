import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ServerSelfUpdateCapability } from "@t3tools/contracts/environment";
import { describe, expect, it } from "vite-plus/test";
import {
  collectChannelSwitchTargets,
  collectServerUpdateTargets,
  resolveFleetTargetVersion,
  type UpdateEverythingMachine,
} from "./updateEverything.logic";
function machine(
  id: string,
  serverVersion: string,
  selfUpdate: ServerSelfUpdateCapability | undefined,
  overrides: Partial<UpdateEverythingMachine> = {},
): UpdateEverythingMachine {
  return {
    environmentId: EnvironmentId.make(id),
    label: id,
    serverConfig: {
      environment: {
        environmentId: EnvironmentId.make(id),
        label: id,
        platform: { os: "linux", arch: "x64" },
        serverVersion,
        capabilities: {
          repositoryIdentity: true,
          ...(selfUpdate ? { serverSelfUpdate: selfUpdate } : {}),
          ...(selfUpdate === "desktop-managed"
            ? { desktopAppUpdate: true, desktopAppChannelSwitch: true }
            : {}),
        },
      },
      settings: { continueThreadsAfterServerUpdate: false },
    },
    connected: true,
    hostedByThisApp: false,
    canMaintain: true,
    updateState: { status: "idle" },
    ...overrides,
  };
}

describe("collectServerUpdateTargets", () => {
  it.each([".fork", ".fork.1"])(
    "uses upstream server releases for a desktop update ending in %s",
    (suffix) => {
      const upstream = "0.0.46-nightly.20261015.3176";
      const fork = `${upstream}${suffix}`;
      const { targets, skipped } = collectServerUpdateTargets(
        [
          machine("older-service", "0.0.46-nightly.20261014.3100", "boot-service"),
          machine("fork-service", "0.0.46-nightly.20261014.3132.fork.1", "boot-service"),
          machine("current-fork-service", fork, "boot-service"),
          machine("current-service", upstream, "boot-service"),
          machine("newer-service", "0.0.46-nightly.20261015.3177", "boot-service"),
          machine("other-desktop", "0.0.46-nightly.20261014.3100.fork", "desktop-managed"),
        ],
        fork,
      );

      expect(targets.map((target) => [target.serverLabel, target.targetVersion])).toEqual([
        ["older-service", upstream],
        ["fork-service", fork],
        ["other-desktop", fork],
      ]);
      expect(skipped).toEqual([]);
    },
  );
});
// On Dec 17, 2026 npm's newer upstream nightly replaced a fork app's target, so a fork service
// host was moved to the upstream build.
describe("fork fleets and npm releases", () => {
  const forkApp = "0.1.17-nightly.20261214.6183.fork.4";
  const forkHost = "0.1.17-nightly.20261214.6183.fork.1";
  const npmNightly = "0.1.17-nightly.20261217.6360";

  it("keeps a fork fleet on the fork release even with a newer npm nightly", () => {
    const fleet = resolveFleetTargetVersion(forkApp, npmNightly);
    expect(fleet).toBe(forkApp);
    expect(resolveFleetTargetVersion("0.1.17-nightly.20261214.6183", npmNightly)).toBe(npmNightly);
    const { targets } = collectServerUpdateTargets(
      [
        machine("fork-service", forkHost, "boot-service"),
        machine("upstream-service", "0.1.17-nightly.20261210.6100", "boot-service"),
        machine("fork-desktop", forkHost, "desktop-managed"),
      ],
      fleet,
    );
    expect(targets.map((target) => [target.serverLabel, target.targetVersion])).toEqual([
      ["fork-service", forkApp],
      ["upstream-service", "0.1.17-nightly.20261214.6183"],
      ["fork-desktop", forkApp],
    ]);
  });

  it("skips a fork service host for an already upstream target", () => {
    const { targets, skipped } = collectServerUpdateTargets(
      [
        machine("fork-service", forkHost, "boot-service"),
        machine("upstream-service", "0.1.17-nightly.20261210.6100", "boot-service"),
        machine("fork-desktop", forkHost, "desktop-managed"),
      ],
      npmNightly,
    );
    expect(targets.map((target) => [target.serverLabel, target.targetVersion])).toEqual([
      ["upstream-service", npmNightly],
      ["fork-desktop", npmNightly],
    ]);
    expect(skipped).toEqual([
      expect.objectContaining({ label: "fork-service", reason: "runs a fork build" }),
    ]);
  });

  it("never pairs a custom fork release migration with its upstream base", () => {
    const result = collectChannelSwitchTargets(
      [machine("upstream-service", "0.1.17-nightly.20261210.6100", "boot-service")],
      { channel: "nightly", version: forkApp, databaseMigration: 151 },
    );
    expect(result.targets).toEqual([]);
    expect(result.skipped.map((entry) => entry.label)).toEqual(["upstream-service"]);
  });

  it("refuses upstream even when Stable supports the fork database", () => {
    const nightly = { channel: "nightly" as const, version: npmNightly, databaseMigration: 151 };
    const switched = collectChannelSwitchTargets(
      [
        machine("fork-service", forkHost, "boot-service"),
        machine("upstream-service", "0.1.17-nightly.20261210.6100", "boot-service"),
      ],
      nightly,
    );
    expect(switched.targets.map((target) => target.serverLabel)).toEqual(["upstream-service"]);
    expect(switched.skipped).toEqual([
      expect.objectContaining({ label: "fork-service", reason: "runs a fork build" }),
    ]);

    const withMigration = machine("fork-service", forkHost, "boot-service");
    const stable = collectChannelSwitchTargets(
      [
        {
          ...withMigration,
          serverConfig: {
            ...withMigration.serverConfig!,
            environment: { ...withMigration.serverConfig!.environment, databaseMigration: 137 },
          },
        },
      ],
      { channel: "latest", version: "0.1.18", databaseMigration: 151 },
    );
    expect(stable.targets).toEqual([]);
    expect(stable.skipped).toEqual([
      expect.objectContaining({ label: "fork-service", reason: "runs a fork build" }),
    ]);
  });
});
describe("countRestartingThreads", () => {
  it("separates stalling threads from running threads", async () => {
    const { countRestartingThreads } = await import("./updateEverything.logic");
    const { RunId, ThreadId } = await import("@t3tools/contracts/baseSchemas");
    const rootLineage = (id: string) => ({
      rootThreadId: ThreadId.make(id),
      parentThreadId: null,
      relationshipToParent: null,
    });
    const parentId = ThreadId.make("parent-waiting-on-stalled");
    const threads = [
      // Actively running thread -> counted in running.
      {
        id: ThreadId.make("active"),
        lineage: rootLineage("active"),
        status: "running",
        activeRunId: RunId.make("run-1"),
      },
      // Keep-warm stalled thread -> counted in stalled, not running.
      {
        id: ThreadId.make("stalled"),
        lineage: rootLineage("stalled"),
        status: "running",
        activeRunId: RunId.make("run-2"),
        keepWarmStalled: true,
      },
      // Keep-warm stalled subagent -> counted in stalled, not running.
      {
        id: ThreadId.make("stalled-subagent"),
        lineage: {
          rootThreadId: parentId,
          parentThreadId: parentId,
          relationshipToParent: "subagent",
        },
        status: "running",
        activeRunId: RunId.make("run-4"),
        keepWarmStalled: true,
      },
      // Parent blocked waiting on the stalled subagent -> counted in stalled, not running.
      {
        id: parentId,
        lineage: rootLineage(parentId),
        status: "running",
        activeRunId: RunId.make("run-3"),
        blockedOnThreadWait: true,
      },
      // Idle thread -> counted in neither.
      {
        id: ThreadId.make("idle"),
        lineage: rootLineage("idle"),
        status: "completed",
        activeRunId: null,
      },
    ] as const;
    expect(countRestartingThreads(threads, true)).toEqual({ running: 1, stalled: 3 });
    // Without continuing, a stalled turn is cut short too.
    expect(countRestartingThreads(threads, false)).toEqual({ running: 4, stalled: 0 });
  });
});
