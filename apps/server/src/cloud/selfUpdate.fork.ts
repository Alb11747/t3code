import { leavesForkImplicitly } from "@t3tools/shared/cliRelease";

/** Older fork clients and upstream clients can ask a fork host for an upstream build. */
export function forkLineageRefusal(serverVersion: string, targetVersion: string): string | null {
  return leavesForkImplicitly(serverVersion, targetVersion)
    ? `This server runs fork build ${serverVersion}; t3@${targetVersion} is an upstream build. It leaves the fork only by switching to the Stable track in Settings → About → Update track, which checks its database first.`
    : null;
}
