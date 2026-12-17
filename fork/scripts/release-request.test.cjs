const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const { checkReleaseRequest } = require("./release-request.cjs");

const tag = (n) => `v0.1.17-nightly.20261214.6183.fork.${n}`;
const sha = "5a1bd333e1209cfe8a34c5ff12cd1ab10d3f4726";
const request = (overrides) => ({
  repository: "Alb11747/t3code",
  ref: "refs/heads/main",
  sha,
  liveMain: sha,
  actor: "Alb11747",
  releaseSha: sha,
  scope: "#169 #170 #171 #172",
  installedTag: tag(1),
  supersede: "none",
  latestTag: tag(1),
  ...overrides,
});
const rejects = (overrides, pattern) =>
  assert.match(checkReleaseRequest(request(overrides)).join("\n"), pattern);

test("replays the three bare Dec 17 dispatches as rejected", () => {
  // The workflow passes absent inputs as empty strings and the choice default.
  const bare = { releaseSha: "", scope: "", installedTag: "", supersede: "none" };
  for (const [head, latest] of [
    ["5395ee4b3884ad95de7c12f685cccd144737c21a", tag(1)],
    ["18e6baa0e1c04a2d9de97f56196bdaad536d9a71", tag(2)],
    [sha, tag(3)],
  ]) {
    const problems = checkReleaseRequest(
      request({ ...bare, sha: head, liveMain: head, latestTag: latest }),
    );
    assert.match(problems.join("\n"), /release_sha/);
    assert.match(problems.join("\n"), /scope/);
    assert.match(problems.join("\n"), /installed_tag/);
  }
});

test("accepts one completed batch on live main with the latest release installed", () => {
  assert.deepEqual(checkReleaseRequest(request({})), []);
  assert.deepEqual(checkReleaseRequest(request({ scope: "#169, #170" })), []);
});

test("an uninstalled release blocks the next one even with a filled scope", () => {
  // fork.1 installed and fork.2 published: dispatching fork.3 must wait.
  rejects({ installedTag: tag(1), latestTag: tag(2) }, /latest published fork release .*fork\.2/);
  rejects({ installedTag: "", latestTag: tag(2) }, /installed_tag/);
});

test("only a documented reason supersedes an uninstalled release", () => {
  for (const supersede of ["broken", "superseded"]) {
    assert.deepEqual(
      checkReleaseRequest(request({ installedTag: tag(1), latestTag: tag(2), supersede })),
      [],
    );
  }
  rejects({ installedTag: tag(1), latestTag: tag(2), supersede: "urgent" }, /Unknown supersede/);
  rejects({ installedTag: "none", latestTag: tag(2), supersede: "broken" }, /installed_tag/);
  rejects({ installedTag: "fork.1", latestTag: tag(2), supersede: "broken" }, /installed_tag/);
});

test("bootstraps before the first release", () => {
  assert.deepEqual(checkReleaseRequest(request({ installedTag: "none", latestTag: "" })), []);
});

test("rejects stale, short or off-main SHAs", () => {
  const older = "18e6baa0e1c04a2d9de97f56196bdaad536d9a71";
  rejects({ releaseSha: older }, /not the dispatched/);
  rejects({ liveMain: older }, /not live main/);
  rejects({ releaseSha: sha.slice(0, 12) }, /full reviewed main SHA/);
  rejects({ ref: "refs/heads/feature" }, /refs\/heads\/main/);
});

test("scope is public issue and PR numbers only", () => {
  for (const scope of [
    "",
    "done",
    "#169\n#170",
    "#169 /home/user/notes",
    `#1${" #2".repeat(70)}`,
  ]) {
    rejects({ scope }, /scope/);
  }
});

test("Fork sync skips only the installed_tag attestation", () => {
  const scope = `Fork sync run 123 promoted ${sha}`;
  const syncRun = { id: 123, path: ".github/workflows/fork-sync.yml", conclusion: null };
  const sync = {
    actor: "github-actions[bot]",
    scope,
    syncRun,
    installedTag: "",
    latestTag: tag(2),
  };
  assert.deepEqual(checkReleaseRequest(request(sync)), []);
  assert.deepEqual(
    checkReleaseRequest(request({ ...sync, syncRun: { ...syncRun, conclusion: "success" } })),
    [],
  );
  rejects({ ...sync, actor: "Alb11747" }, /scope/);
  rejects({ ...sync, syncRun: { ...syncRun, path: ".github/workflows/other.yml" } }, /Fork sync/);
  rejects({ ...sync, syncRun: { ...syncRun, conclusion: "failure" } }, /Fork sync/);
  rejects({ ...sync, scope: scope.replace(sha, "0".repeat(40)) }, /promoted release_sha/);
  rejects({ ...sync, liveMain: "0".repeat(40) }, /not live main/);
});

test("Labs keeps its budget fallback inputs", () => {
  assert.deepEqual(
    checkReleaseRequest(request({ repository: "Alb11747-Labs/t3code", scope: "" })),
    [],
  );
});

test("the workflow isolates bare requests and never cancels a publisher", () => {
  const workflow = readFileSync(
    path.join(__dirname, "../../.github/workflows/fork-release.yml"),
    "utf8",
  );
  assert.ok(
    workflow.includes(
      "group: ${{ (github.repository != 'Alb11747/t3code' || (github.ref == 'refs/heads/main' && inputs.release_sha == github.sha && inputs.scope != '')) && 'fork-release-v2' || format('fork-release-request-{0}', github.run_id) }}\n  queue: max\n  cancel-in-progress: false\n",
    ),
  );
  const sync = readFileSync(path.join(__dirname, "../../.github/workflows/fork-sync.yml"), "utf8");
  assert.ok(sync.includes('-f scope="Fork sync run $GITHUB_RUN_ID promoted $CANDIDATE_SHA"'));
});
