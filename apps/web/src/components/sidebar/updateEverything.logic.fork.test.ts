import { EnvironmentId, type ServerSelfUpdateCapability } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";
import { collectServerUpdateTargets, type UpdateEverythingMachine } from "./updateEverything.logic";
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
describe("countRestartingThreads", () => {
  it("separates stalling threads from running threads", async () => {
    const { countRestartingThreads } = await import("./updateEverything.logic");
    const { RunId, ThreadId } = await import("@t3tools/contracts");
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
