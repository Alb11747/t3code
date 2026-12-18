import { leavesFork } from "@t3tools/shared/releaseLineage.fork";

/** Older fork clients and upstream clients can ask a fork host for an upstream build. */
export function forkLineageRefusal(serverVersion: string, targetVersion: string): string | null {
  return leavesFork(serverVersion, targetVersion)
    ? `This server runs fork build ${serverVersion}; t3@${targetVersion} is an upstream build. Install upstream separately with a different home and launcher.`
    : null;
}
