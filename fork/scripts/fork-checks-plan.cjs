// Plans a selected Fork checks run: test jobs, shards, and packages run in full
// or with vitest --changed. A package runs when it changed since the nearest
// passing ancestor and differs from upstream, whose CI covers the rest.
// Rules, soundness and what the weekly full run catches: fork/README.md, Fork checks.

const { execFileSync } = require("node:child_process");
const { appendFileSync } = require("node:fs");

const UPSTREAM = "https://github.com/pingdotgg/t3code";
const WORKFLOW = ".github/workflows/fork-checks.yml";
const CONTEXTS = ["fork-checks", "fork-checks-selected"];
const MAX_BASE_DISTANCE = 100;
// Paths outside packages that no test reads. Any other root change runs everything.
// Workflows are safe: the base already ran this same fork-checks.yml.
const IGNORED = [
  /\.md$/,
  /^docs\//,
  /^evals\//,
  /^fork\//,
  /^\.repos\//,
  /^\.github\//,
  /^\.vite-hooks\//,
  /^knip\.jsonc$/,
];
// Files vitest's import graph follows. Anything else in a package runs it in full.
const GRAPH_FILE = /^(apps|packages)\/[^/]+\/src\/.*\.(?:[cm]?[jt]sx?|json|css)$/;
// Changing these touches most tests, so keep today's shard counts.
const CORE = ["packages/contracts", "packages/shared", "packages/provider-core"];
const SERVER = "apps/server";
const WEB = "apps/web";
// Mobile tests run only on the fork/mobile branch (fork/AGENTS.md mobile rule).
const NOT_IN_TESTS_JOB = [SERVER, WEB, "apps/mobile", "apps/mobile-nitro"];
const FULL_SHARDS = { [SERVER]: 3, [WEB]: 4 };
// Root inputs that reach tests. Root package.json always differs from upstream
// (fork scripts, added devDependencies); a changed dependency version removes a
// lockfile line instead, which the CLI block below checks.
const UPSTREAM_ROOT_INPUTS = [
  /^vite\.config\.ts$/,
  /^tsconfig[^/]*\.json$/,
  /^patches\//,
  /^pnpm-workspace\.yaml$/,
  /^\.node-version$/,
  /^\.nvmrc$/,
];

const packageDir = (file) => /^((?:apps|packages)\/[^/]+)\//.exec(file)?.[1];

// Directories of workspace packages that changed or depend (transitively) on one.
function withDependents(dirs, packages) {
  const hit = new Set(dirs);
  for (let grew = true; grew;) {
    grew = false;
    for (const [dir, { deps }] of packages) {
      if (hit.has(dir)) continue;
      if (deps.some((dep) => hit.has(dep))) {
        hit.add(dir);
        grew = true;
      }
    }
  }
  return hit;
}

// changed: files since the base. upstreamChanged: files differing from the upstream
// merge base. packages: Map dir -> { name, deps: [dir] }. Both sides expand to
// dependents before intersecting: intersecting the file lists first would miss a
// test reaching an upstream change in one file and a fork change in another.
function planSelection({ changed, upstreamChanged, upstreamRootChange, packages }) {
  const fullBecause = changed.find(
    (file) => !packageDir(file) && !IGNORED.some((pattern) => pattern.test(file)),
  );
  if (fullBecause) return { full: `${fullBecause} changed` };
  const changedDirs = new Set(changed.map(packageDir).filter((dir) => packages.has(dir)));
  const inFull = new Set(
    changed
      .filter((file) => packages.has(packageDir(file)))
      .filter((file) => !GRAPH_FILE.test(file) && !file.endsWith("/package.json"))
      .map(packageDir),
  );
  const sinceBase = withDependents(changedDirs, packages);
  const forkDiffers = upstreamRootChange
    ? new Set(packages.keys())
    : withDependents(new Set(upstreamChanged.map(packageDir).filter(Boolean)), packages);
  const run = [...sinceBase].filter((dir) => forkDiffers.has(dir)).sort();
  const core = CORE.some((dir) => changedDirs.has(dir));
  const shards = (dir) =>
    run.includes(dir) ? Array.from({ length: core ? FULL_SHARDS[dir] : 1 }, (_, i) => i + 1) : [];
  const testsJob = run.filter((dir) => !NOT_IN_TESTS_JOB.includes(dir));
  return {
    serverShards: shards(SERVER),
    webShards: shards(WEB),
    serverFull: inFull.has(SERVER),
    webFull: inFull.has(WEB),
    testsFull: testsJob.filter((dir) => inFull.has(dir)).map((dir) => packages.get(dir).name),
    testsChanged: testsJob.filter((dir) => !inFull.has(dir)).map((dir) => packages.get(dir).name),
  };
}

// A base status must name a fork-checks.yml with the same blob as this run's.
function acceptedBase(statuses, workflowBlobAt, currentBlob) {
  return statuses.some((status) => {
    if (!CONTEXTS.includes(status.context) || status.state !== "success") return false;
    const workflowSha = /^checks@([0-9a-f]{40})\b/.exec(status.description ?? "")?.[1];
    return workflowSha !== undefined && workflowBlobAt(workflowSha) === currentBlob;
  });
}

const shellWords = (names) => names.map((name) => `--filter ${name}`).join(" ");

function outputs(sha, base, selection) {
  if (selection.full !== undefined) {
    return { sha, selected: "false", reason: selection.full };
  }
  return {
    sha,
    selected: "true",
    base,
    server_shards: JSON.stringify(selection.serverShards),
    web_shards: JSON.stringify(selection.webShards),
    server_args: selection.serverFull ? "" : `--changed ${base}`,
    web_args: selection.webFull ? "" : `--changed ${base}`,
    tests_full_filters: shellWords(selection.testsFull),
    tests_changed_filters: shellWords(selection.testsChanged),
    reason: `selected since ${base.slice(0, 12)}`,
  };
}

module.exports = { acceptedBase, outputs, planSelection };

if (require.main === module) {
  // Runs in a blobless clone of the checked repository (see fork-checks.yml).
  const { REF, GITHUB_REPOSITORY: repository, GITHUB_SHA: workflowSha } = process.env;
  const git = (...args) =>
    execFileSync("git", args, { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();
  const tryGit = (...args) => {
    try {
      return git(...args);
    } catch {
      return undefined;
    }
  };
  const lines = (text) => text.split("\n").filter(Boolean);
  const write = (values) => {
    for (const [key, value] of Object.entries(values)) {
      console.log(`${key}=${value}`);
      if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `${key}=${value}\n`);
    }
  };

  const sha =
    tryGit("rev-parse", "--verify", `origin/${REF}^{commit}`) ??
    git("rev-parse", "--verify", `${REF}^{commit}`);
  const currentBlob = tryGit("rev-parse", `${workflowSha}:${WORKFLOW}`);
  const workflowBlobAt = (commit) => tryGit("rev-parse", `${commit}:${WORKFLOW}`);
  const statusesOf = (commit) =>
    JSON.parse(
      execFileSync(
        "gh",
        ["api", `repos/${repository}/commits/${commit}/status?per_page=100`, "--jq", ".statuses"],
        { encoding: "utf8" },
      ),
    );
  const base = currentBlob
    ? lines(git("rev-list", "--first-parent", `--max-count=${MAX_BASE_DISTANCE}`, `${sha}^`)).find(
        (commit) => acceptedBase(statusesOf(commit), workflowBlobAt, currentBlob),
      )
    : undefined;
  if (!base) {
    write(outputs(sha, undefined, { full: `no passing base within ${MAX_BASE_DISTANCE} commits` }));
    process.exit(0);
  }

  git("fetch", "--quiet", "--filter=blob:none", UPSTREAM, "main");
  const upstreamBase = git("merge-base", sha, "FETCH_HEAD");
  const upstreamChanged = lines(git("diff", "--name-only", "--no-renames", upstreamBase, sha));
  const lockfileLinesRemoved = git("diff", upstreamBase, sha, "--", "pnpm-lock.yaml")
    .split("\n")
    .some((line) => line.startsWith("-") && !line.startsWith("---"));
  const upstreamRootChange =
    lockfileLinesRemoved ||
    upstreamChanged.some((file) => UPSTREAM_ROOT_INPUTS.some((pattern) => pattern.test(file)));

  const packages = new Map();
  const dirOf = new Map();
  for (const file of lines(git("ls-tree", "--name-only", sha, "apps/", "packages/"))) {
    const json = tryGit("show", `${sha}:${file}/package.json`);
    if (json) packages.set(file, JSON.parse(json));
  }
  for (const [dir, manifest] of packages) dirOf.set(manifest.name, dir);
  for (const [dir, manifest] of packages) {
    const names = Object.keys({
      ...manifest.dependencies,
      ...manifest.devDependencies,
      ...manifest.peerDependencies,
    });
    packages.set(dir, {
      name: manifest.name,
      deps: names.map((name) => dirOf.get(name)).filter(Boolean),
    });
  }

  const changed = lines(git("diff", "--name-only", "--no-renames", base, sha));
  write(
    outputs(sha, base, planSelection({ changed, upstreamChanged, upstreamRootChange, packages })),
  );
}
