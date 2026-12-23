// Plans a selected Fork checks run: test jobs, shards, and packages run in full
// or with vitest --changed. A package runs when it changed since the nearest
// passing ancestor and differs from upstream, whose CI covers the rest.
// Rules, soundness and what the backstop full run catches: fork/README.md, Fork checks.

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
  /^fork\//,
  /^\.repos\//,
  /^\.github\//,
  /^\.vite-hooks\//,
  /^knip\.jsonc$/,
];
// Package-relative files vitest's import graph follows. Anything else, fixtures
// included (some tests read them by path), runs the package in full.
const GRAPH_FILE = /^src\/.*\.(?:[cm]?[jt]sx?|json|css)$/;
const FIXTURE = /(?:^|\/)(?:test)?[Ff]ixtures?\//;
// vitest's forceRerunTriggers: a match anywhere in the diff selects every test.
const SELECTS_ALL = /(?:^|\/)(?:package\.json|(?:vitest|vite)\.config\.[^/]+)$/;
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

// The innermost workspace package containing file.
const packageDir = (file, packages) => {
  let found;
  for (const dir of packages.keys()) {
    if (file.startsWith(`${dir}/`) && (!found || dir.length > found.length)) found = dir;
  }
  return found;
};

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
// merge base. packages: Map dir -> { name, deps: [dir], test: has a test script }. Both sides expand to
// dependents before intersecting: intersecting the file lists first would miss a
// test reaching an upstream change in one file and a fork change in another.
function planSelection({ changed, upstreamChanged, upstreamRootChange, packages }) {
  const dirOf = (file) => packageDir(file, packages);
  // The apps' vite configs import scripts/lib, so a scripts change can select anything.
  const fullBecause = changed.find(
    (file) =>
      (!dirOf(file) || dirOf(file) === "scripts") && !IGNORED.some((pattern) => pattern.test(file)),
  );
  if (fullBecause) return { full: `${fullBecause} changed` };
  const changedDirs = new Set(changed.map(dirOf).filter(Boolean));
  const inFull = new Set(
    changed
      .filter((file) => {
        const dir = dirOf(file);
        if (!dir || file === `${dir}/package.json`) return false;
        const relative = file.slice(dir.length + 1);
        return !GRAPH_FILE.test(relative) || FIXTURE.test(relative);
      })
      .map(dirOf),
  );
  const sinceBase = withDependents(changedDirs, packages);
  const forkDiffers = upstreamRootChange
    ? new Set(packages.keys())
    : withDependents(new Set(upstreamChanged.map(dirOf).filter(Boolean)), packages);
  const run = [...sinceBase].filter((dir) => forkDiffers.has(dir)).sort();
  // One shard only while its package runs a small selection.
  const selectsAll = changed.some((file) => SELECTS_ALL.test(file));
  const small = (dir) =>
    !selectsAll && !inFull.has(dir) && !CORE.some((core) => changedDirs.has(core));
  const shards = (dir) =>
    run.includes(dir)
      ? Array.from({ length: small(dir) ? 1 : FULL_SHARDS[dir] }, (_, i) => i + 1)
      : [];
  const testsJob = run.filter((dir) => !NOT_IN_TESTS_JOB.includes(dir) && packages.get(dir).test);
  return {
    serverShards: shards(SERVER),
    webShards: shards(WEB),
    serverFull: inFull.has(SERVER),
    webFull: inFull.has(WEB),
    testsFull: testsJob.filter((dir) => inFull.has(dir)).map((dir) => packages.get(dir).name),
    testsChanged: testsJob.filter((dir) => !inFull.has(dir)).map((dir) => packages.get(dir).name),
  };
}

// Upstream keeps some packages' `test` task in vite.config.ts, where Vite+ can cache it.
function hasTestTask(manifest, viteConfig) {
  return (
    Boolean(manifest.scripts?.test) || /\btasks: \{\s[^]*?^ {6}test: \{/m.test(viteConfig ?? "")
  );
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

// Daily backstop full run on main. It runs only when main's tree changed since
// the last full pass: on a quiet day once that pass is 3 days old (about two runs
// a week at most), and whatever the load once it is 7 days old.
const BACKSTOP = { minDays: 3, capDays: 7, quietJobs: 50 };
function backstopDecision({ unchanged, ageDays, jobsLast24h }) {
  if (unchanged) return { skip: true, reason: "main is unchanged since the last full pass" };
  if (ageDays === undefined || ageDays >= BACKSTOP.capDays) {
    return { skip: false, reason: `last full pass over ${BACKSTOP.capDays} days ago` };
  }
  if (ageDays < BACKSTOP.minDays) {
    return { skip: true, reason: `last full pass under ${BACKSTOP.minDays} days ago` };
  }
  const jobs = jobsLast24h();
  return jobs < BACKSTOP.quietJobs
    ? { skip: false, reason: `quiet day (${jobs} jobs in 24 hours)` }
    : { skip: true, reason: `busy day (${jobs} jobs in 24 hours)` };
}

// A large sync can overflow either path list, the lockfile diff or a manifest.
// Never select tests using partial output, even for optional package lookups.
function readGit(args, onOverflow, optional = false) {
  try {
    return execFileSync("git", args, {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    }).trim();
  } catch (error) {
    if (error.code === "ENOBUFS") return onOverflow();
    if (optional) return undefined;
    throw error;
  }
}

module.exports = {
  acceptedBase,
  backstopDecision,
  hasTestTask,
  outputs,
  planSelection,
  readGit,
};

if (require.main === module) {
  // Runs in a blobless clone of the checked repository (see fork-checks.yml).
  const { REF, GITHUB_REPOSITORY: repository, GITHUB_SHA: workflowSha } = process.env;
  let sha;
  const onOverflow = () => {
    if (!sha) throw new Error("Git output overflowed while resolving the check target");
    write(outputs(sha, undefined, { full: "Git output too large for selected checks" }));
    process.exit(0);
  };
  const git = (...args) => readGit(args, onOverflow);
  const tryGit = (...args) => readGit(args, onOverflow, true);
  const lines = (text) => text.split("\n").filter(Boolean);
  const write = (values) => {
    for (const [key, value] of Object.entries(values)) {
      console.log(`${key}=${value}`);
      if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `${key}=${value}\n`);
    }
  };

  sha =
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
  if (process.env.BACKSTOP === "true") {
    const fullPass = (commit) =>
      statusesOf(commit).find(
        (status) =>
          status.context === "fork-checks" &&
          status.state === "success" &&
          /^checks@[0-9a-f]{40}$/.test(status.description ?? ""),
      );
    let passCommit;
    let pass;
    for (const commit of lines(git("rev-list", "--first-parent", "--max-count=300", sha))) {
      pass = fullPass(commit);
      if (pass) {
        passCommit = commit;
        break;
      }
    }
    const tree = (commit) => git("rev-parse", `${commit}^{tree}`);
    const decision = backstopDecision({
      unchanged: passCommit !== undefined && tree(passCommit) === tree(sha),
      ageDays: pass && (Date.now() - Date.parse(pass.updated_at)) / 86_400_000,
      // job-budget.sh with an unreachable limit only reports the count.
      jobsLast24h: () => {
        const report = execFileSync("bash", [process.env.JOB_BUDGET_SCRIPT], {
          encoding: "utf8",
          env: { ...process.env, LIMIT: "1000000" },
        });
        const count = /^(\d+) of \d+ jobs used/m.exec(report)?.[1];
        if (count === undefined) throw new Error(`No job count in: ${report}`);
        return Number(count);
      },
    });
    write({ sha, skip: String(decision.skip), reason: decision.reason });
    process.exit(0);
  }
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
  const dirByName = new Map();
  // Workspace globs are plain `dir` or `dir/*` entries (pnpm-workspace.yaml).
  const workspace = git("show", `${sha}:pnpm-workspace.yaml`);
  const globs = lines(/^packages:\n((?:\s+- .*\n)+)/m.exec(workspace)[1]).map((line) =>
    line.replace(/^\s+- /, "").trim(),
  );
  const unsupported = globs.find((glob) => !/^[\w.-]+(?:\/[\w.-]+)*(?:\/\*)?$/.test(glob));
  if (unsupported) {
    write(outputs(sha, undefined, { full: `unsupported workspace glob ${unsupported}` }));
    process.exit(0);
  }
  const dirs = globs.flatMap((glob) =>
    glob.endsWith("/*")
      ? lines(git("ls-tree", "-d", "--name-only", sha, `${glob.slice(0, -2)}/`))
      : [glob],
  );
  for (const dir of dirs) {
    const json = tryGit("show", `${sha}:${dir}/package.json`);
    if (json) packages.set(dir, JSON.parse(json));
  }
  for (const [dir, manifest] of packages) dirByName.set(manifest.name, dir);
  for (const [dir, manifest] of packages) {
    const names = Object.keys({
      ...manifest.dependencies,
      ...manifest.devDependencies,
      ...manifest.peerDependencies,
    });
    packages.set(dir, {
      name: manifest.name,
      test: hasTestTask(manifest, tryGit("show", `${sha}:${dir}/vite.config.ts`)),
      deps: names.map((name) => dirByName.get(name)).filter(Boolean),
    });
  }

  const changed = lines(git("diff", "--name-only", "--no-renames", base, sha));
  write(
    outputs(sha, base, planSelection({ changed, upstreamChanged, upstreamRootChange, packages })),
  );
}
