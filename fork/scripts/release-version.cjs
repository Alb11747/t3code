const { readFileSync, writeFileSync } = require("node:fs");

const {
  buildReleaseNotes,
  compareVersions,
  nightlyVersion,
  previousReleaseTag,
  releaseChanges,
  renderReleaseNotes,
} = require("./release-notes.cjs");

// Published fork releases only: a draft is a cancelled publish whose tag the
// next run reuses.
function publishedTags(releases) {
  return releases
    .flat()
    .filter((release) => !release.draft && nightlyVersion(release.tag_name))
    .map((release) => release.tag_name);
}

function newestPublishedTag(releases) {
  return (
    publishedTags(releases).sort((left, right) =>
      compareVersions(nightlyVersion(right), nightlyVersion(left)),
    )[0] ?? null
  );
}

// A manual sync past a released nightly also needs a new suffix to distinguish it.
function nextForkVersion(releases, upstreamTag, hasForkChanges, hasUpstreamChanges = false) {
  const upstream = /^v(\d+\.\d+\.\d+-nightly\.\d{8}\.\d+)$/.exec(upstreamTag)?.[1];
  if (!upstream) throw new Error(`Invalid upstream nightly tag: ${upstreamTag}`);
  const onUpstream = publishedTags(releases)
    .map((tag) => /^v(.+)\.fork(?:\.(\d+))?$/.exec(tag))
    .filter((match) => match?.[1] === upstream);
  const newest = newestPublishedTag(releases);
  if (!hasForkChanges && !hasUpstreamChanges && onUpstream.length > 0) {
    // Nothing would tell this build apart from the last one on this nightly.
    throw new Error(`No upstream or fork changes since ${newest}; nothing to release.`);
  }
  const version =
    onUpstream.length === 0 && !hasForkChanges
      ? `${upstream}.fork`
      : `${upstream}.fork.${Math.max(0, ...onUpstream.map((match) => Number(match[2] ?? 0))) + 1}`;

  // The Nightly updater installs the feed's newest release even when it is a
  // lower version, so a release on an older upstream nightly would roll every
  // install back. Keep the lineage moving forward.
  if (newest && compareVersions(nightlyVersion(`v${version}`), nightlyVersion(newest)) <= 0) {
    throw new Error(
      `Fork version ${version} does not sort above the newest fork release ${newest}; publishing it would roll installed copies back. Sync onto a newer upstream nightly first.`,
    );
  }
  return version;
}

module.exports = { nextForkVersion };

if (require.main === module) {
  const [releasesFile, upstreamTag, repository, upstreamRef, notesFile] = process.argv.slice(2);
  if (!releasesFile || !upstreamTag || !repository || !upstreamRef) {
    throw new Error(
      "Usage: node release-version.cjs <releases.json> <upstream-nightly-tag> <owner/repo> <upstream-ref> [notes-file]",
    );
  }
  const releases = JSON.parse(readFileSync(releasesFile, "utf8"));
  const cwd = process.cwd();
  const previousTag = newestPublishedTag(releases);
  const changes = releaseChanges({ cwd, previousTag, repository, upstreamRef });
  const version = nextForkVersion(
    releases,
    upstreamTag,
    changes.forkChanges.length > 0,
    changes.upstreamChanges.length > 0,
  );
  if (notesFile) {
    const currentTag = `v${version}`;
    const notes =
      previousTag === previousReleaseTag(releases, currentTag)
        ? renderReleaseNotes(changes, previousTag, repository)
        : buildReleaseNotes({ cwd, releases, currentTag, repository, upstreamRef });
    writeFileSync(notesFile, notes);
  }
  process.stdout.write(`${version}\n`);
}
