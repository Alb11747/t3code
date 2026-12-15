const { execFileSync } = require("node:child_process");
const { createHash } = require("node:crypto");
const { readFileSync } = require("node:fs");

// GitHub rejects release bodies over 125,000 characters. Leave room for multibyte text.
const NOTES_BYTE_LIMIT = 100_000;

// Fork releases are `<upstream nightly>.fork` (upstream synced, nothing new) or
// `.fork.<n>` (the nth fork change on that nightly). As in semver, `.fork`
// sorts below `.fork.1` on the same nightly. Other tags are not fork releases.
function nightlyVersion(tag) {
  const match = /^v(\d+)\.(\d+)\.(\d+)-nightly\.(\d+)\.(\d+)\.fork(?:\.(\d+))?$/.exec(tag);
  return match ? match.slice(1).map((part) => Number(part ?? 0)) : null;
}

function compareVersions(left, right) {
  for (let index = 0; index < left.length; index += 1) {
    if (left[index] !== right[index]) return left[index] - right[index];
  }
  return 0;
}

function previousReleaseTag(releases, currentTag) {
  const currentVersion = nightlyVersion(currentTag);
  if (!currentVersion) throw new Error(`Invalid fork nightly tag: ${currentTag}`);
  const candidates = releases.flat().filter((release) => {
    const version = nightlyVersion(release.tag_name);
    return (
      !release.draft &&
      release.published_at &&
      version &&
      compareVersions(version, currentVersion) < 0
    );
  });
  candidates.sort((left, right) =>
    compareVersions(nightlyVersion(right.tag_name), nightlyVersion(left.tag_name)),
  );
  return candidates[0]?.tag_name ?? null;
}

// Upstream and fork changes in HEAD since previousTag (null for the first
// release). Rebased copies of patches already in previousTag don't count.
function releaseChanges({ cwd, previousTag, repository, upstreamRef }) {
  const gitOutput = (...args) =>
    execFileSync("git", args, {
      cwd,
      encoding: "utf8",
      stdio: "pipe",
      maxBuffer: 16 * 1024 * 1024,
    });
  const git = (...args) => gitOutput(...args).trim();
  function patchSignature(sha) {
    // Compare only the actual edit, retaining whitespace that can change code
    // or string behavior. Surrounding context and hunk positions often change
    // during a rebase; git cherry's patch IDs also ignore meaningful whitespace.
    const patch = gitOutput(
      "show",
      "--format=",
      "--no-ext-diff",
      "--no-textconv",
      "--no-renames",
      "--binary",
      "--unified=0",
      sha,
    )
      .split("\n")
      .filter((line) => !line.startsWith("index ") && !line.startsWith("@@"))
      .join("\n");
    return createHash("sha256").update(patch).digest("hex");
  }

  function hunks(from, to, file) {
    const diff = gitOutput(
      "diff",
      "--no-ext-diff",
      "--no-textconv",
      "--unified=0",
      from,
      to,
      "--",
      file,
    );
    return Array.from(diff.matchAll(/^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@/gm), (match) => ({
      oldStart: Number(match[1]),
      oldCount: match[2] === undefined ? 1 : Number(match[2]),
      newCount: match[4] === undefined ? 1 : Number(match[4]),
    }));
  }

  function sameLocations(previous, current) {
    // Identical edits can target different functions. Map their old-file line
    // positions through changes between the parents, so a moved edit is new
    // while an upstream insertion shifting the same edit is still carried.
    const files = gitOutput(
      "diff-tree",
      "--no-commit-id",
      "--name-only",
      "--no-renames",
      "-r",
      "-z",
      current,
    )
      .split("\0")
      .filter(Boolean);
    return files.every((file) => {
      const oldHunks = hunks(`${previous}^`, previous, file);
      const newHunks = hunks(`${current}^`, current, file);
      if (oldHunks.length !== newHunks.length) return false;
      const parentChanges = hunks(`${previous}^`, `${current}^`, file);
      return oldHunks.every((hunk, index) => {
        const boundary = hunk.oldStart + (hunk.oldCount === 0 ? 1 : 0);
        let shift = 0;
        for (const change of parentChanges) {
          const start = change.oldStart + (change.oldCount === 0 ? 1 : 0);
          const end = change.oldStart + (change.oldCount === 0 ? 1 : change.oldCount);
          if (end <= boundary) {
            shift += change.newCount - change.oldCount;
          } else {
            if (start < boundary) return false;
            break;
          }
        }
        return hunk.oldStart + shift === newHunks[index].oldStart;
      });
    });
  }
  // A blobless clone (actions/checkout with sparse-checkout) fetches missing
  // blobs one commit at a time, a network round trip each, so signing every
  // fork patch outlasted the release job. Fetch the blobs they read at once.
  function prefetchPatchBlobs(ranges) {
    let promisors;
    try {
      promisors = git("config", "--get-regexp", "^remote\\..+\\.promisor$");
    } catch {
      return;
    }
    const remote = /^remote\.(.+)\.promisor true$/m.exec(promisors)?.[1];
    if (!remote) return;
    const blobs = new Set();
    for (const range of ranges) {
      const raw = gitOutput(
        "log",
        "--no-merges",
        "--raw",
        "--no-abbrev",
        "--no-renames",
        "--format=",
        range,
      );
      for (const [, oldMode, newMode, oldBlob, newBlob] of raw.matchAll(
        /^:(\d+) (\d+) ([0-9a-f]+) ([0-9a-f]+) /gm,
      )) {
        // Submodule entries (mode 160000) name commits, not blobs.
        if (!/^0+$/.test(oldBlob) && oldMode !== "160000") blobs.add(oldBlob);
        if (!/^0+$/.test(newBlob) && newMode !== "160000") blobs.add(newBlob);
      }
    }
    if (blobs.size === 0) return;
    const missing = execFileSync("git", ["cat-file", "--batch-check"], {
      cwd,
      encoding: "utf8",
      input: `${[...blobs].join("\n")}\n`,
      env: { ...process.env, GIT_NO_LAZY_FETCH: "1" },
      maxBuffer: 16 * 1024 * 1024,
    })
      .split("\n")
      .filter((line) => line.endsWith(" missing"))
      .map((line) => line.split(" ")[0]);
    if (missing.length === 0) return;
    // The request git itself makes for a lazily fetched object. Noop
    // negotiation stops the server from treating blobs reachable from commits
    // we already have as present.
    execFileSync(
      "git",
      [
        "-c",
        "fetch.negotiationAlgorithm=noop",
        "fetch",
        "--no-tags",
        "--no-write-fetch-head",
        "--recurse-submodules=no",
        "--filter=blob:none",
        "--stdin",
        remote,
      ],
      { cwd, input: `${missing.join("\n")}\n`, stdio: ["pipe", "pipe", "pipe"] },
    );
  }

  const head = git("rev-parse", "HEAD");
  const base = git("merge-base", head, upstreamRef);
  let previousBase = null;
  let previousPatches = null;

  if (previousTag) {
    const previousHead = git("rev-parse", `${previousTag}^{commit}`);
    previousBase = git("merge-base", previousHead, upstreamRef);
    // A rewind needs explicit release notes; silently listing a forward range
    // would describe changes that were actually removed.
    git("merge-base", "--is-ancestor", previousBase, base);
    prefetchPatchBlobs([`${previousBase}..${previousHead}`, `${base}..${head}`]);
    previousPatches = new Map();
    for (const sha of git("rev-list", "--no-merges", `${previousBase}..${previousHead}`)
      .split("\n")
      .filter(Boolean)) {
      const signature = patchSignature(sha);
      const matches = previousPatches.get(signature) ?? [];
      matches.push(sha);
      previousPatches.set(signature, matches);
    }
  }

  // Skips merges: upstream syncs merge into the fork, and upstream's own merge
  // commits are noise next to the changes they bring in.
  function changes(from, to, source, commitRepository, include = () => true) {
    const commits = git("log", "--reverse", "--no-merges", "--format=%H%x09%s", `${from}..${to}`);
    if (!commits) return [];
    return commits.split("\n").flatMap((line) => {
      const separator = line.indexOf("\t");
      const sha = line.slice(0, separator);
      const subject = line.slice(separator + 1);
      return include(sha)
        ? [
            `- ${source}: ${subject} ([${sha.slice(0, 9)}](https://github.com/${commitRepository}/commit/${sha}))`,
          ]
        : [];
    });
  }

  const upstreamChanges = previousBase
    ? changes(previousBase, base, "Upstream", "pingdotgg/t3code")
    : [];
  const forkChanges = changes(base, head, "Fork", repository, (sha) => {
    if (previousPatches === null) return true;
    const matches = previousPatches.get(patchSignature(sha)) ?? [];
    return !matches.some((previous) => previous === sha || sameLocations(previous, sha));
  });
  return { head, base, upstreamChanges, forkChanges };
}

function buildReleaseNotes({ cwd, releases, currentTag, repository, upstreamRef }) {
  const previousTag = previousReleaseTag(releases, currentTag);
  const changes = releaseChanges({
    cwd,
    previousTag,
    repository,
    upstreamRef,
  });
  return renderReleaseNotes(changes, previousTag, repository);
}

function renderReleaseNotes({ head, base, upstreamChanges, forkChanges }, previousTag, repository) {
  const lines = [
    previousTag
      ? `### Since [${previousTag}](https://github.com/${repository}/releases/tag/${previousTag})`
      : "### Initial fork release",
    `### Built from upstream [${base.slice(0, 12)}](https://github.com/pingdotgg/t3code/commit/${base})`,
    "",
  ];
  const upstreamHeading = "### Upstream changes";
  const forkHeading = "### New or updated fork patches";
  const comparison = `### [Full comparison](https://github.com/${repository}/compare/${previousTag ?? base}...${head})`;
  const inventory = `### [All carried fork patches](https://github.com/${repository}/blob/${head}/fork/CHANGES.md)`;
  const render = (upstream, fork, truncated = false) =>
    [
      ...lines,
      ...(upstream.length ? [upstreamHeading, ...upstream, ""] : []),
      ...(fork.length ? [forkHeading, ...fork, ""] : []),
      ...(!upstreamChanges.length && !forkChanges.length
        ? ["No new upstream changes or fork patches since the previous release.", ""]
        : []),
      ...(truncated ? [comparison, ""] : []),
      inventory,
      "",
    ].join("\n");

  const full = render(upstreamChanges, forkChanges);
  if (Buffer.byteLength(full) <= NOTES_BYTE_LIMIT) return full;

  let remaining =
    NOTES_BYTE_LIMIT -
    Buffer.byteLength(render([], [], true)) -
    Buffer.byteLength(`${upstreamHeading}\n\n${forkHeading}\n\n`);
  function newest(entries) {
    let start = entries.length;
    while (start > 0) {
      const size = Buffer.byteLength(entries[start - 1]) + 1;
      if (size > remaining) break;
      remaining -= size;
      start--;
    }
    return entries.slice(start);
  }

  // Keep fork entries first in the budget and last in the body, where the desktop popover reads them.
  const fork = newest(forkChanges);
  return render(newest(upstreamChanges), fork, true);
}

module.exports = {
  buildReleaseNotes,
  compareVersions,
  nightlyVersion,
  previousReleaseTag,
  releaseChanges,
  renderReleaseNotes,
};

if (require.main === module) {
  const [releasesFile, currentTag, repository, upstreamRef] = process.argv.slice(2);
  if (!releasesFile || !currentTag || !repository || !upstreamRef) {
    throw new Error(
      "Usage: node release-notes.cjs <releases.json> <current-tag> <owner/repo> <upstream-ref>",
    );
  }
  process.stdout.write(
    buildReleaseNotes({
      cwd: process.cwd(),
      releases: JSON.parse(readFileSync(releasesFile, "utf8")),
      currentTag,
      repository,
      upstreamRef,
    }),
  );
}
