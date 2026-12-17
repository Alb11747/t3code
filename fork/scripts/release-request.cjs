const { execFileSync } = require("node:child_process");

// Manual primary releases must name a finished, reviewed batch. Bare or stale
// dispatches fail here before any side effect. The workflow's concurrency group
// isolates them, so they never displace an active release (fork/README.md,
// Release lineage).
const primary = "Alb11747/t3code";
const syncActor = "github-actions[bot]";
const syncWorkflow = ".github/workflows/fork-sync.yml";
const supersedeReasons = ["broken", "superseded"];
const scopePattern = /^#\d+(?:[ ,]+#\d+)*$/;
const syncScopePattern = /^Fork sync run (\d+) promoted ([0-9a-f]{40})$/;
const fullSha = /^[0-9a-f]{40}$/;
// Matches the latest-release lookup in fork-release.yml.
const forkTag = /^v\d+\.\d+\.\d+-nightly\.\d+\.\d+\.fork(\.\d+)?$/;

// Placeholders only: each value is a claim the requester must verify.
const command =
  `gh workflow run fork-release.yml -R ${primary} --ref main -f release_sha=<reviewed main SHA> ` +
  `-f scope="<#issue #pr ...>" -f installed_tag=<installed latest fork tag>`;

function syncRunId(request) {
  return request.actor === syncActor ? syncScopePattern.exec(request.scope)?.[1] : undefined;
}

// Returns the problems with a request; an empty list accepts it.
function checkReleaseRequest(request) {
  const {
    repository,
    ref,
    sha,
    actor,
    releaseSha,
    scope,
    installedTag,
    supersede,
    latestTag,
    liveMain,
    syncRun,
  } = request;
  if (repository !== primary) return [];
  const problems = [];
  if (ref !== "refs/heads/main")
    problems.push(`Dispatch from refs/heads/main, not ${JSON.stringify(ref)}.`);
  if (!fullSha.test(releaseSha ?? "")) {
    problems.push("Set release_sha to the full reviewed main SHA.");
  } else {
    if (releaseSha !== sha)
      problems.push(`release_sha ${releaseSha} is not the dispatched ${sha}.`);
    if (releaseSha !== liveMain)
      problems.push(`release_sha ${releaseSha} is not live main ${liveMain}.`);
  }

  const sync = syncScopePattern.exec(scope ?? "");
  if (actor === syncActor && sync) {
    if (sync[2] !== releaseSha) problems.push("The sync scope must name the promoted release_sha.");
    if (
      syncRun?.path !== syncWorkflow ||
      String(syncRun?.id) !== sync[1] ||
      !["success", null, undefined].includes(syncRun?.conclusion)
    ) {
      problems.push(`Run ${sync[1]} is not a live or successful Fork sync.`);
    }
    return problems;
  }

  if ((scope ?? "").length > 200 || !scopePattern.test(scope ?? "")) {
    problems.push(
      "Set scope to the batch's public issue and PR numbers only, such as #169 #170 (200 characters at most).",
    );
  }
  const reason = supersede || "none";
  if (reason !== "none" && !supersedeReasons.includes(reason)) {
    problems.push(`Unknown supersede reason ${reason}.`);
  }
  const expected = latestTag || "none";
  if (installedTag !== expected && (reason === "none" || !forkTag.test(installedTag ?? ""))) {
    problems.push(
      `installed_tag must attest the latest published fork release ${expected}, got ${JSON.stringify(installedTag ?? "")}. ` +
        "Wait until it is installed, or set supersede to broken or superseded when that release is replaced on purpose.",
    );
  }
  return problems;
}

module.exports = { checkReleaseRequest };

if (require.main === module) {
  const env = process.env;
  const request = {
    repository: env.GITHUB_REPOSITORY,
    ref: env.GITHUB_REF,
    sha: env.GITHUB_SHA,
    actor: env.GITHUB_ACTOR,
    releaseSha: env.RELEASE_SHA,
    scope: env.SCOPE,
    installedTag: env.INSTALLED_TAG,
    supersede: env.SUPERSEDE,
    latestTag: env.LATEST_TAG,
  };
  const gh = (path) =>
    JSON.parse(
      execFileSync("gh", ["api", `repos/${request.repository}/${path}`], { encoding: "utf8" }),
    );
  request.liveMain = gh("commits/main").sha;
  const runId = syncRunId(request);
  if (runId) request.syncRun = gh(`actions/runs/${runId}`);
  const problems = checkReleaseRequest(request);
  for (const problem of problems) console.log(`::error::${problem}`);
  if (problems.length > 0) {
    console.log(`::error::After the batch is complete and installation can proceed: ${command}`);
    process.exit(1);
  }
  console.log(`Release request accepted for ${request.releaseSha}: ${request.scope}`);
}
