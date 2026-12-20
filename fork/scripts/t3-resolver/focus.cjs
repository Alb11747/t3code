// Focused regression preflight for previous sync failures. Never substitutes for candidate checks.
const { execFileSync, spawnSync } = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");
const { createHash } = require("node:crypto");

const groups = [
  [
    /^(peer\/|mcp\/linkOrigin|serverRuntimeStartup|mcp\/workerlessReceipt)/,
    ["peer/RemoteDelegation", "peer/PeerForwarding", "mcp/linkOrigin", "serverRuntimeStartup"],
  ],
  [/^mcp\//, ["mcp/OrchestratorMcpService", "mcp/toolkits/pullRequests/handlers"]],
  [/^(scheduledTasks\/|mcp\/.*[Ss]chedule)/, ["scheduledTasks/ScheduledTaskService.fork"]],
  [
    /^orchestration-v2\/(Queued|Queue|EffectOutbox|ThreadMessageIntake|UsageLimitRecovery|DelegateLaunches|PullRequestWatch)/,
    [
      "orchestration-v2/QueuedRunOrder.fork",
      "orchestration-v2/UsageLimitRecoveryWorker.fork",
      "orchestration-v2/DelegateLaunches.fork",
      "orchestration-v2/PullRequestWatchReactor",
    ],
  ],
  [/^vcs\/GitVcsDriverCore/, ["vcs/GitVcsDriverCore.statusPoll.fork"]],
];

function select(files) {
  const sources = files.filter((f) => f.startsWith("apps/server/src/")).map((f) => f.slice(16));
  const all = files.some((f) =>
    /^(pnpm-lock\.yaml|apps\/server\/(vite\.config\.ts|package\.json)|packages\/contracts\/)/.test(
      f,
    ),
  );
  return [
    ...new Set(
      groups.flatMap(([match, tests]) =>
        all || sources.some((f) => match.test(f)) ? tests.map((t) => "src/" + t + ".test.ts") : [],
      ),
    ),
  ];
}
function identity(base, sha, tests, runner) {
  return createHash("sha256")
    .update(JSON.stringify([base, sha, tests, runner]))
    .digest("hex");
}
function run([base, mode]) {
  if (!/^[a-f0-9]{40}$/.test(base) || ![undefined, "--run"].includes(mode))
    throw Error("Usage: node fork/scripts/t3-resolver/focus.cjs <pinned-main-sha> [--run]");
  const git = (...args) =>
    execFileSync("git", args, { encoding: "utf8", maxBuffer: 64 * 1024 * 1024 });
  const sha = git("rev-parse", "HEAD").trim();
  git("merge-base", "--is-ancestor", base, sha);
  const tests = select(git("diff", "--no-renames", "--name-only", "-z", base, sha).split("\0"));
  console.log(JSON.stringify({ base, sha, tests }));
  if (!tests.length || mode !== "--run") return;
  if (git("status", "--porcelain")) throw Error("Commit the candidate first");
  const home =
    process.env.FORK_RESOLVER_HOME ||
    path.resolve(process.env.HOME, "Local/Agents/Work/t3code-fork-resolver");
  const dir = path.join(home, "logs", "focus");
  fs.mkdirSync(dir, { recursive: true });
  const args = [
    "run",
    sha,
    "--",
    "bash",
    "-ec",
    'test "$(git rev-parse HEAD)" = "$1" && cd apps/server && shift && T3_SYNC_DIAGNOSTICS=1 vp test run --reporter=verbose "$@"',
    "focus",
    sha,
    ...tests,
  ];
  const key = identity(base, sha, tests, [args, fs.readFileSync(__filename, "utf8")]);
  const pass = path.join(dir, key + ".pass");
  if (fs.existsSync(pass) && fs.readFileSync(pass, "utf8") === key) {
    console.log("Reused focused pass", key);
    return;
  }
  for (const file of tests) git("cat-file", "-e", sha + ":apps/server/" + file);
  const log = path.join(dir, key + "-" + Date.now() + ".log");
  console.log("Focused evidence", log);
  const fd = fs.openSync(log, "wx", 0o600);
  try {
    fs.writeSync(fd, JSON.stringify({ base, sha, tests }) + "\n");
    const result = spawnSync("t3ci", args, { stdio: ["ignore", fd, fd] });
    if (result.error || result.status !== 0)
      throw result.error || Error("Focused checks failed. Inspect " + log);
  } finally {
    fs.closeSync(fd);
  }
  fs.writeFileSync(pass, key, { mode: 0o600 });
}
module.exports = { select, identity };
if (require.main === module) run(process.argv.slice(2));
