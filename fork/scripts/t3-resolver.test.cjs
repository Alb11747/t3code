const assert = require("node:assert/strict");
const { execFileSync, spawnSync } = require("node:child_process");
const {
  existsSync,
  chmodSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} = require("node:fs");
const { tmpdir } = require("node:os");
const path = require("node:path");
const test = require("node:test");

const bash =
  // oxlint-disable-next-line t3code/no-global-process-runtime -- Standalone shell tests have no Effect runtime.
  process.platform === "win32"
    ? path.join(process.env.ProgramFiles ?? "C:\\Program Files", "Git", "bin", "bash.exe")
    : "bash";
const pathKey = Object.keys(process.env).find((key) => key.toUpperCase() === "PATH") ?? "PATH";
const scripts = path.join(__dirname, "t3-resolver");

function fakeGh() {
  const fs = require("node:fs");
  const state = JSON.parse(fs.readFileSync(process.env.RESOLVER_TEST_STATE, "utf8"));
  const args = process.argv.slice(2);
  if (args[0] === "run" && args[1] === "list") {
    const release = args.includes("fork-release.yml");
    console.log(process.env[release ? "RELEASE_RUNNING" : "SYNC_RUNNING"] ?? "");
  } else if (args[0] === "issue" && args[1] === "list") {
    console.log("open");
  } else if (args[0] === "pr" && args.includes("url")) {
    console.log(process.env.SYNC_REVIEW ?? "");
  } else if (args[0] === "api" && args[1].includes("/compare/")) {
    console.log(process.env.SYNC_RELATION ?? "ahead");
  } else if (args[0] === "api" && args[1].endsWith("/git/ref/heads/main")) {
    console.log(state.main ?? state.sha);
  } else if (args[0] === "pr" && args[1] === "list") {
    const run = state.advanced ? state.run : "100";
    const result = state.advanced ? state.result : state.staleResult;
    console.log(
      JSON.stringify({
        number: 7,
        headRefOid: state.candidate ?? state.sha,
        createdAt: "2026-01-01T00:00:00Z",
        body: `Merged as candidate \`${state.candidate ?? state.sha}\`.\nChecks: **${result}** (https://github.com/Alb11747/t3code/actions/runs/${run})`,
      }),
    );
  } else if (args[0] === "api" && args.includes("--paginate")) {
    console.log(
      `<!-- codex-review-state:v1 ${JSON.stringify({
        code_review: {
          commit_sha: state.candidate ?? state.sha,
          status: "completed",
          has_any_findings: false,
        },
      })} -->`,
    );
  } else if (args[0] === "workflow" && args[1] === "run") {
    state.dispatches.push(args.find((arg) => arg.startsWith("mode=")));
    console.log(`https://github.com/Alb11747/t3code/actions/runs/${state.run}`);
  } else if ((args[0] === "issue" || args[0] === "pr") && args[1] === "comment") {
    if (args.includes("--body-file")) fs.readFileSync(0, "utf8");
  } else {
    throw new Error(`Unexpected gh call: ${JSON.stringify(args)}`);
  }
  fs.writeFileSync(process.env.RESOLVER_TEST_STATE, JSON.stringify(state));
}

function advanceChecks() {
  const fs = require("node:fs");
  const state = JSON.parse(fs.readFileSync(process.env.RESOLVER_TEST_STATE, "utf8"));
  if (state.advanced) throw new Error("The helper did not consume the retry result");
  state.advanced = true;
  fs.writeFileSync(process.env.RESOLVER_TEST_STATE, JSON.stringify(state));
}

function fixture(t, result, staleResult) {
  const root = mkdtempSync(path.join(tmpdir(), "t3-resolver-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const bin = path.join(root, "bin");
  const repo = path.join(root, "repo");
  const remote = path.join(root, "remote.git");
  const statePath = path.join(root, "state.json");
  const ledgerPath = path.join(root, "requests", "1.json");
  const summary = path.join(root, "summary.md");
  for (const directory of [bin, repo, path.dirname(ledgerPath)]) mkdirSync(directory);
  for (const [name, handler] of [
    ["resolver-gh", fakeGh],
    ["gh", fakeGh],
    ["sleep", advanceChecks],
  ]) {
    writeFileSync(path.join(bin, name), `#!/usr/bin/env node\n(${handler.toString()})();\n`, {
      mode: 0o755,
    });
  }
  const globalConfig = path.join(root, "gitconfig");
  writeFileSync(globalConfig, "");
  const env = {
    ...process.env,
    [pathKey]: `${bin}${path.delimiter}${process.env[pathKey]}`,
    GIT_CONFIG_NOSYSTEM: "1",
    GIT_CONFIG_GLOBAL: globalConfig,
    GIT_AUTHOR_NAME: "Resolver test",
    GIT_AUTHOR_EMAIL: "resolver@example.com",
    GIT_COMMITTER_NAME: "Resolver test",
    GIT_COMMITTER_EMAIL: "resolver@example.com",
    FORK_RESOLVER_HOME: root.replaceAll("\\", "/"),
    FORK_PUSH_URL: remote.replaceAll("\\", "/"),
    FORK_GH: "resolver-gh",
    RESOLVER_TEST_STATE: statePath,
  };
  delete env.FORK_SETTLE_TIMEOUT;
  delete env.FORK_FIX_ATTEMPTS;
  const git = (cwd, ...args) =>
    execFileSync("git", args, { cwd, env, encoding: "utf8", stdio: "pipe" }).trim();
  git(repo, "init", "-q", "--initial-branch=main");
  writeFileSync(path.join(repo, "README.md"), "Fixture\n");
  git(repo, "add", "README.md");
  git(repo, "commit", "-qm", "fixture");
  git(root, "init", "-q", "--bare", remote);
  const sha = git(repo, "rev-parse", "HEAD");
  writeFileSync(summary, "Validated fixture.\n");
  writeFileSync(
    ledgerPath,
    JSON.stringify({
      request_run_id: 1,
      run_attempt: 1,
      main_sha: sha,
      upstream_sha: sha,
      stopped_commit: sha,
      stopped_subject: "fixture",
      created_at: "2026-01-01T00:00:00Z",
      status: "published",
      issue_number: 7,
      candidate_sha: sha,
      published_at: 1_800_000_000,
      checks_run_id: "200",
      fix_attempts: 0,
    }),
  );
  writeFileSync(
    statePath,
    JSON.stringify({ sha, run: "200", result, staleResult, advanced: false, dispatches: [] }),
  );
  return {
    advanceMain: (file) => {
      git(repo, "checkout", "-qb", "resolve/1");
      writeFileSync(path.join(repo, "resolved"), "preserved resolution");
      git(repo, "add", "resolved");
      git(repo, "commit", "-qm", "resolve");
      git(repo, "checkout", "-q", "main");
      writeFileSync(path.join(repo, file), "change");
      git(repo, "add", file);
      git(repo, "commit", "-qm", "new main");
      git(repo, "push", remote, "main");
      const main = git(repo, "rev-parse", "HEAD");
      const state = JSON.parse(readFileSync(statePath, "utf8"));
      writeFileSync(statePath, JSON.stringify({ ...state, main }));
      git(repo, "checkout", "-q", "resolve/1");
      git(
        repo,
        "config",
        `url.${env.FORK_PUSH_URL}.insteadOf`,
        "https://github.com/test/upstream.git",
      );
      env.UPSTREAM_REPO = "test/upstream";
      env.UPSTREAM_BRANCH = "main";
      writeFileSync(
        path.join(root, "sync-upstream-1.sh"),
        readFileSync(path.join(__dirname, "sync-upstream.sh")),
      );
      return main;
    },
    check: (base, tip, overrides = {}) =>
      spawnSync(
        bash,
        [path.join(__dirname, "check-sync-request.sh").replaceAll("\\", "/"), base, tip],
        {
          cwd: repo,
          env: { ...env, ...overrides },
          encoding: "utf8",
        },
      ).status,
    setState: (state) => writeFileSync(statePath, JSON.stringify(state)),
    git: (...args) => git(repo, ...args),
    commitRetirement: (sha) =>
      git(
        repo,
        "commit",
        "--allow-empty",
        "-m",
        "revert(fork): retire upstream carry",
        "-m",
        `This reverts commit ${sha}.`,
      ),
    run: (name, ...args) =>
      spawnSync(bash, [path.join(scripts, name).replaceAll("\\", "/"), "1", ...args], {
        cwd: repo,
        env,
        encoding: "utf8",
      }),
    ledger: () => JSON.parse(readFileSync(ledgerPath, "utf8")),
    setLedger: (ledger) => writeFileSync(ledgerPath, JSON.stringify(ledger)),
    state: () => JSON.parse(readFileSync(statePath, "utf8")),
    summary: summary.replaceAll("\\", "/"),
    root,
    repo,
    remote,
  };
}

test("same-SHA retry ignores an old failure and promotes only after its own checks pass", (t) => {
  const f = fixture(t, "success", "failure");
  const result = f.run("settle-candidate.sh");
  assert.equal(result.status, 0, result.stderr);
  assert.equal(f.state().advanced, true);
  assert.deepEqual(f.state().dispatches, ["mode=promote"]);
  assert.equal(f.ledger().status, "published");
  assert.equal(f.ledger().fix_attempts, 0);
});

test("same-SHA retry ignores an old pass and returns its own failed run for repair", (t) => {
  const f = fixture(t, "failure", "success");
  const result = f.run("settle-candidate.sh");
  assert.equal(result.status, 5, result.stderr);
  assert.equal(f.state().advanced, true);
  assert.deepEqual(f.state().dispatches, []);
  assert.equal(f.ledger().status, "claimed");
  assert.equal(f.ledger().fix_attempts, 1);
  assert.match(result.stderr, /actions\/runs\/200/);
});

test("publication pins the dispatched check run even when the candidate SHA is unchanged", (t) => {
  const f = fixture(t, "success", "failure");
  f.setLedger({ ...f.ledger(), status: "claimed", checks_run_id: "100" });
  const result = f.run("publish-candidate.sh", f.summary);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(f.ledger().checks_run_id, "200");
  assert.equal(f.ledger().status, "published");
  assert.deepEqual(f.state().dispatches, ["mode=resume"]);
});

test("publication requires a retirement record for a request stopped on a revert", (t) => {
  const f = fixture(t, "success", "failure");
  const stoppedCommit = "a".repeat(40);
  f.setLedger({ ...f.ledger(), status: "claimed", stopped_commit: stoppedCommit });

  const result = f.run("publish-candidate.sh", f.summary);
  assert.equal(result.status, 1, result.stderr);
  assert.match(result.stderr, new RegExp(`This reverts commit ${stoppedCommit}\\.`));
  assert.deepEqual(f.state().dispatches, []);

  f.commitRetirement(stoppedCommit);
  const resumed = f.run("publish-candidate.sh", f.summary);
  assert.equal(resumed.status, 0, resumed.stderr);
  assert.deepEqual(f.state().dispatches, ["mode=resume"]);
});

test("a publication without validation-run metadata cannot promote or reopen the claim", (t) => {
  const f = fixture(t, "success", "success");
  const { checks_run_id: _checksRunId, ...ledger } = f.ledger();
  f.setLedger(ledger);
  const result = f.run("settle-candidate.sh");
  assert.equal(result.status, 1);
  assert.match(result.stderr, /missing its validation run ID/);
  assert.deepEqual(f.state().dispatches, []);
  assert.equal(f.ledger().status, "published");
  assert.equal(f.ledger().fix_attempts, 0);
});

test("a late docs push is folded into the resolution before validation and publication", (t) => {
  const f = fixture(t, "success", "failure");
  const pinned = f.ledger().main_sha;
  f.setLedger({ ...f.ledger(), status: "claimed" });
  const main = f.advanceMain("README.md");
  const early = f.run("publish-candidate.sh", f.summary);
  assert.notEqual(early.status, 0);
  assert.deepEqual(f.state().dispatches, []);
  const prepared = f.run("prepare-sync.sh", "--continue");
  assert.equal(prepared.status, 0, prepared.stderr);
  assert.equal(f.git("show", "HEAD:README.md"), "change");
  assert.equal(f.git("show", "HEAD:resolved"), "preserved resolution");
  const merged = f.git("rev-parse", "HEAD");
  const repeated = f.run("prepare-sync.sh", "--continue");
  assert.equal(repeated.status, 0, repeated.stderr);
  assert.equal(f.git("rev-parse", "HEAD"), merged);
  const published = f.run("publish-candidate.sh", f.summary);
  assert.equal(published.status, 0, published.stderr);
  assert.equal(f.ledger().main_sha, pinned);
  assert.equal(f.ledger().published_main_sha, main);
  assert.equal(f.ledger().candidate_sha, f.git("rev-parse", "HEAD"));
  f.setState({ ...f.state(), candidate: f.ledger().candidate_sha });
  const settled = f.run("settle-candidate.sh");
  assert.equal(settled.status, 0, settled.stderr);
  assert.deepEqual(f.state().dispatches, ["mode=resume", "mode=promote"]);
});

test("a code advance keeps the stale request out of publication even if merged", (t) => {
  const f = fixture(t, "success", "failure");
  f.setLedger({ ...f.ledger(), status: "claimed" });
  const main = f.advanceMain("code.ts");
  assert.notEqual(f.run("prepare-sync.sh", "--continue").status, 0);
  f.git("merge", "--no-edit", main);
  const result = f.run("publish-candidate.sh", f.summary);
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /outside documentation/);
  assert.deepEqual(f.state().dispatches, []);
});

test("the guard allows only regular docs before checks or publication", (t) => {
  const f = fixture(t, "success", "failure");
  const base = f.ledger().main_sha;
  const docs = f.advanceMain("README.md");
  assert.equal(f.check(base, docs), 0);
  assert.equal(f.check(docs, base), 3);
  assert.equal(f.check(base, docs, { SYNC_RUNNING: "queued" }), 3);
  assert.equal(f.check(base, docs, { RELEASE_RUNNING: "https://example.com/runs/1" }), 3);
  assert.equal(f.check(base, docs, { SYNC_REVIEW: "open" }), 3);
  assert.equal(f.check(base, docs, { SYNC_RELATION: "diverged" }), 3);
  const code = f.git("rev-parse", "HEAD");
  f.git("mv", "resolved", "AGENTS.md");
  f.git("commit", "-qm", "rename code to documentation");
  assert.equal(f.check(code, f.git("rev-parse", "HEAD")), 3);
  f.git("update-index", "--chmod=+x", "README.md");
  f.git("commit", "-qm", "make executable");
  assert.equal(f.check(f.git("rev-parse", "HEAD^"), f.git("rev-parse", "HEAD")), 3);
});

// Request 1 stops merging upstream2 into main; resolve/5 resolved the same
// main against upstream1, where only c.txt's upstream side differs.
function reuseFixture(t) {
  const f = fixture(t, "success", "failure");
  const write = (files) => {
    for (const [name, content] of Object.entries(files)) {
      mkdirSync(path.dirname(path.join(f.repo, name)), { recursive: true });
      writeFileSync(path.join(f.repo, name), content);
    }
    f.git("add", "-A");
  };
  const files = ["a.txt", "b.txt", "c.txt", "markers.txt", "fork/CHANGES.md"];
  const all = (content) => Object.fromEntries(files.map((name) => [name, `${content}\n`]));
  const rev = () => f.git("rev-parse", "HEAD");
  write(all("base"));
  f.git("commit", "-qm", "base");
  f.git("checkout", "-qb", "upstream");
  write(all("upstream"));
  f.git("commit", "-qm", "upstream 1");
  const upstream1 = rev();
  write({ "c.txt": "upstream again\n" });
  f.git("commit", "-qm", "upstream 2");
  const upstream2 = rev();
  write({ "d.txt": "later\n" });
  f.git("commit", "-qm", "upstream 3");
  const upstream3 = rev();
  f.git("checkout", "-q", "main");
  write(all("fork"));
  f.git("commit", "-qm", "fork");
  const main = rev();
  const resolve = (branch, upstream, setup = () => {}) => {
    f.git("checkout", "-qB", branch, main);
    setup();
    try {
      f.git("merge", "-q", "--no-edit", upstream);
    } catch {
      // Conflicts are the point; the resolution below commits the merge.
    }
    write(Object.fromEntries(files.map((name) => [name, `resolved ${name}\n`])));
    write({ "markers.txt": "<<<<<<< unresolved\n" + "x".repeat(256_000) });
    f.git("commit", "-q", "--no-edit");
    return rev();
  };
  const earlier = resolve("resolve/5", upstream1);
  f.git("checkout", "-qb", "resolve/10");
  write({ "b.txt": "review fix\n" });
  f.git("commit", "-qm", "review fix");
  resolve("resolve/6", upstream3);
  resolve("resolve/7", upstream1, () =>
    f.git(
      "commit",
      "-q",
      "--allow-empty",
      "-m",
      "retire",
      "-m",
      `This reverts commit ${"a".repeat(40)}.`,
    ),
  );
  resolve("resolve/8", upstream1, () => f.git("commit", "-q", "--allow-empty", "-m", "newer main"));
  f.git("checkout", "-qB", "resolve/9", main);
  f.git("commit", "-q", "--allow-empty", "-m", "not a merge");
  f.git("checkout", "-qB", "resolve/1", main);
  assert.throws(() => f.git("merge", "-q", "--no-edit", upstream2));
  f.git("push", "-q", f.remote, "main");
  f.setLedger({
    ...f.ledger(),
    status: "claimed",
    main_sha: main,
    upstream_sha: upstream2,
    stopped_commit: upstream2,
  });
  f.setState({ ...f.state(), main });
  const read = (name) => readFileSync(path.join(f.repo, name), "utf8");
  const reusedLog = path.join(f.root, "logs", "1-reused.tsv");
  return { ...f, write, read, earlier, files, reusedLog };
}

test("reuse copies only untouched conflicts with identical inputs and stages nothing", (t) => {
  const f = reuseFixture(t);
  writeFileSync(path.join(f.repo, "b.txt"), "agent edit\n");
  const result = f.run("reuse-resolution.sh", "resolve/5");
  assert.equal(result.status, 0, result.stderr);
  assert.equal(f.read("a.txt"), "resolved a.txt\n");
  assert.equal(f.read("b.txt"), "agent edit\n");
  assert.match(f.read("c.txt"), /^<<<<<<< /m);
  assert.match(f.read("fork/CHANGES.md"), /^<<<<<<< /m);
  assert.match(result.stdout, /b\.txt\tworktree already edited/);
  assert.match(result.stdout, /markers\.txt\tearlier resolution has conflict markers/);
  assert.match(result.stdout, /c\.txt\tdifferent conflict inputs/);
  assert.match(result.stdout, /fork\/CHANGES\.md\texcluded path/);
  assert.notEqual(f.git("ls-files", "-u", "--", "a.txt"), "");
  assert.equal(readFileSync(f.reusedLog, "utf8"), `a.txt\t${f.earlier}\n`);
  assert.equal(existsSync(path.join(f.repo, ".git", "rr-cache")), false);
  assert.deepEqual(
    readdirSync(f.root).filter((name) => name.startsWith("reuse.")),
    [],
  );
});

test("reuse skips changed modes and files edited in later review commits", (t) => {
  const f = reuseFixture(t);
  chmodSync(path.join(f.repo, "a.txt"), 0o755);
  const result = f.run("reuse-resolution.sh", "resolve/10");
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /a\.txt\t.*mode/);
  assert.match(result.stdout, /b\.txt\tchanged after/);
  assert.equal(existsSync(f.reusedLog), false);
});

test("reuse rejects stale, newer-main, differently retired, non-merge and own sources", (t) => {
  const f = reuseFixture(t);
  for (const [branch, reason] of [
    ["resolve/6", /outside this request's pin/],
    ["resolve/7", /retired different fork patches/],
    ["resolve/8", /does not contain/],
    ["resolve/9", /must end at its upstream merge/],
    ["resolve/1", /not this one/],
    ["resolve/2", /No local resolve\/2/],
    ["main", /Usage/],
  ]) {
    const result = f.run("reuse-resolution.sh", branch);
    assert.equal(result.status, 1, branch);
    assert.match(result.stderr, reason, branch);
  }
  assert.match(f.read("a.txt"), /^<<<<<<< /m);
  assert.equal(existsSync(f.reusedLog), false);
});

test("publication requires acknowledging each reused resolution", (t) => {
  const f = reuseFixture(t);
  assert.equal(f.run("reuse-resolution.sh", "resolve/5").status, 0);
  f.write(
    Object.fromEntries(f.files.filter((name) => name !== "a.txt").map((name) => [name, "done\n"])),
  );
  f.git("add", "a.txt");
  f.git("commit", "-q", "--no-edit");
  const missing = f.run("publish-candidate.sh", f.summary);
  assert.equal(missing.status, 1);
  assert.match(missing.stderr, /Missing: a\.txt\nb\.txt/);
  assert.deepEqual(f.state().dispatches, []);
  writeFileSync(f.summary, "Validated fixture.\nReviewed reused resolution: a.txt\n");
  assert.match(f.run("publish-candidate.sh", f.summary).stderr, /Missing: b\.txt$/m);
  writeFileSync(
    f.summary,
    "Validated fixture.\nReviewed reused resolution: a.txt\nReviewed reused resolution: b.txt\n",
  );
  const published = f.run("publish-candidate.sh", f.summary);
  assert.equal(published.status, 0, published.stderr);
  assert.deepEqual(f.state().dispatches, ["mode=resume"]);
});

test("restarting a request saves the stopped attempt's unstaged resolutions first", (t) => {
  const f = reuseFixture(t);
  writeFileSync(path.join(f.repo, "b.txt"), "unstaged resolution\n");
  f.run("prepare-sync.sh");
  const [snapshot] = readdirSync(path.join(f.root, "logs")).filter((name) =>
    /^resolve-1-stopped-\w+\.patch$/.test(name),
  );
  assert.ok(snapshot);
  assert.match(readFileSync(path.join(f.root, "logs", snapshot), "utf8"), /\+unstaged resolution/);
});
