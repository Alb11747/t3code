// The standalone service launcher must be able to load this without Effect.
const FORK_VERSION_PATTERN = /^(\d+\.\d+\.\d+-(?:nightly|preview)\.\d{8}\.\d+)\.fork(?:\.\d+)?$/;

/** The npm/upstream version corresponding to a fork release. */
export function upstreamCliReleaseVersion(version: string): string {
  return version.replace(FORK_VERSION_PATTERN, "$1");
}

export function isForkCliReleaseVersion(version: string): boolean {
  return upstreamCliReleaseVersion(version) !== version;
}

/** Track selection and downgrade approval never authorize replacing a fork installation. */
export function leavesFork(fromVersion: string, toVersion: string): boolean {
  return isForkCliReleaseVersion(fromVersion) && !isForkCliReleaseVersion(toVersion);
}
