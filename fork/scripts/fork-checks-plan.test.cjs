const assert = require("node:assert/strict");
const test = require("node:test");
const {
  acceptedBase,
  backstopDecision,
  hasTestTask,
  outputs,
  planSelection,
  readGit,
} = require("./fork-checks-plan.cjs");

const packages = new Map([
  ["packages/contracts", { name: "@t3tools/contracts", deps: [], test: true }],
  ["packages/shared", { name: "@t3tools/shared", deps: ["packages/contracts"], test: true }],
  ["packages/tailscale", { name: "@t3tools/tailscale", deps: ["packages/shared"], test: true }],
  ["apps/web", { name: "@t3tools/web", deps: ["packages/shared"], test: true }],
  ["apps/server", { name: "t3", deps: ["packages/shared", "apps/web"], test: true }],
  ["apps/mobile", { name: "@t3tools/mobile", deps: ["packages/shared"], test: true }],
  ["evals", { name: "@t3tools/evals", deps: ["packages/contracts"], test: true }],
  ["scripts", { name: "@t3tools/scripts", deps: ["packages/shared"], test: true }],
  ["packages/definitions", { name: "@t3tools/definitions", deps: ["packages/shared"] }],
]);
const everywhere = ["packages/contracts/src/a.ts"];
const plan = (changed, upstreamChanged = everywhere, upstreamRootChange = false) =>
  planSelection({ changed, upstreamChanged, upstreamRootChange, packages });

test("workspace packages outside apps and packages run too", () => {
  assert.deepEqual(plan(["evals/src/case.ts"]).testsChanged, ["@t3tools/evals"]);
  assert.deepEqual(plan(["evals/cases/a.ndjson"]).testsFull, ["@t3tools/evals"]);
});

test("a package whose test task lives in vite.config.ts still has tests", () => {
  const { existsSync, readFileSync } = require("node:fs");
  const { join } = require("node:path");
  const read = (dir) => {
    const root = join(__dirname, "../..", dir);
    const config = join(root, "vite.config.ts");
    return hasTestTask(
      JSON.parse(readFileSync(join(root, "package.json"), "utf8")),
      existsSync(config) ? readFileSync(config, "utf8") : undefined,
    );
  };
  for (const dir of ["packages/shared", "apps/desktop", "evals", "infra/relay", "apps/server"]) {
    assert.equal(read(dir), true, dir);
  }
  assert.equal(read("packages/terminal-ghostty"), false);
  // Vitest's own `test` settings are not a task.
  assert.equal(hasTestTask({}, "export default {\n  test: {\n      test: {},\n  },\n};\n"), false);
});

test("a server-only change runs one server shard and nothing else", () => {
  assert.deepEqual(plan(["apps/server/src/x.ts", "fork/CHANGES.md"]), {
    serverShards: [1],
    webShards: [],
    serverFull: false,
    webFull: false,
    testsFull: [],
    testsChanged: [],
  });
});

test("a contracts change runs dependents with today's shards, never mobile", () => {
  const result = plan(["packages/contracts/src/a.ts"]);
  assert.deepEqual(result.serverShards, [1, 2, 3, 4]);
  assert.deepEqual(result.webShards, [1, 2, 3, 4]);
  assert.deepEqual(result.testsChanged, [
    "@t3tools/evals",
    "@t3tools/contracts",
    "@t3tools/shared",
    "@t3tools/tailscale",
    "@t3tools/scripts",
  ]);
});

test("a file outside the import graph runs its package in full", () => {
  for (const file of ["apps/server/scripts/mock-agent.ts", "apps/server/src/fixtures/a.ndjson"]) {
    assert.equal(plan([file]).serverFull, true, file);
  }
  assert.deepEqual(plan(["packages/shared/test/fixture.txt"]).testsFull, ["@t3tools/shared"]);
  assert.equal(plan(["apps/server/src/testFixtures/wire.json"]).serverFull, true);
  const manifest = plan(["apps/server/package.json"]);
  assert.equal(manifest.serverFull, false);
  // vitest selects every test when any package.json or vite config changed.
  assert.deepEqual(manifest.serverShards, [1, 2, 3, 4]);
});

test("root and unknown paths run everything; docs and fork files do not", () => {
  for (const file of [
    "pnpm-lock.yaml",
    "package.json",
    "vite.config.ts",
    "patches/x.patch",
    "scripts/lib/public-config.ts",
  ]) {
    assert.ok(plan([file]).full, file);
  }
  assert.deepEqual(
    plan(["docs/x.md", "fork/README.md", ".github/workflows/ci.yml"]).serverShards,
    [],
  );
});

test("packages with no fork difference from upstream are left to upstream CI", () => {
  const result = plan(["packages/tailscale/src/a.ts"], ["packages/tailscale/src/a.ts"]);
  assert.deepEqual(result.testsChanged, ["@t3tools/tailscale"]);
  assert.deepEqual(plan(["packages/shared/src/a.ts"], ["apps/web/src/a.ts"]), {
    serverShards: [1, 2, 3, 4],
    webShards: [1, 2, 3, 4],
    serverFull: false,
    webFull: false,
    testsFull: [],
    testsChanged: [],
  });
  assert.deepEqual(plan(["packages/tailscale/src/a.ts"], [], true).testsChanged, [
    "@t3tools/tailscale",
  ]);
});

test("a base needs a passing status from the same fork-checks.yml", () => {
  const sha = "a".repeat(40);
  const blobAt = (commit) => (commit === sha ? "blob1" : "blob2");
  const status = (context, state, description) => ({ context, state, description });
  assert.ok(acceptedBase([status("fork-checks", "success", `checks@${sha}`)], blobAt, "blob1"));
  assert.ok(
    acceptedBase(
      [status("fork-checks-selected", "success", `checks@${sha} since 0123456789ab`)],
      blobAt,
      "blob1",
    ),
  );
  assert.ok(!acceptedBase([status("fork-checks", "success", `checks@${sha}`)], blobAt, "blob2"));
  assert.ok(!acceptedBase([status("fork-checks", "failure", `checks@${sha}`)], blobAt, "blob1"));
  assert.ok(
    !acceptedBase([status("fork-local-validation", "success", `local@${sha}`)], blobAt, "blob1"),
  );
});

test("outputs fall back to a full run and pass --changed only where selected", () => {
  assert.deepEqual(outputs("s", undefined, { full: "pnpm-lock.yaml changed" }), {
    sha: "s",
    selected: "false",
    reason: "pnpm-lock.yaml changed",
  });
  const base = "b".repeat(40);
  const selected = outputs("s", base, {
    serverShards: [1],
    webShards: [],
    serverFull: true,
    webFull: false,
    testsFull: ["@t3tools/shared"],
    testsChanged: ["@t3tools/contracts", "@t3tools/tailscale"],
  });
  assert.equal(selected.server_args, "");
  assert.equal(selected.web_args, `--changed ${base}`);
  assert.equal(selected.tests_full_filters, "--filter @t3tools/shared");
  assert.equal(
    selected.tests_changed_filters,
    "--filter @t3tools/contracts --filter @t3tools/tailscale",
  );
});

test("the backstop runs only when main changed, on a quiet day or past the cap", () => {
  const never = () => assert.fail("counted jobs");
  const decide = (unchanged, ageDays, jobs) =>
    backstopDecision({ unchanged, ageDays, jobsLast24h: jobs ?? never }).skip;
  assert.equal(decide(true, 30), true);
  assert.equal(decide(false, undefined), false);
  assert.equal(decide(false, 7), false);
  assert.equal(decide(false, 2.9), true);
  assert.equal(
    decide(false, 4, () => 49),
    false,
  );
  assert.equal(
    decide(false, 4, () => 50),
    true,
  );
});

test("oversized Git output runs every check instead of selecting from a partial diff", () => {
  const { mkdtempSync, rmSync, writeFileSync } = require("node:fs");
  const { tmpdir } = require("node:os");
  const { join } = require("node:path");
  const dir = mkdtempSync(join(tmpdir(), "fork-plan-"));
  try {
    const file = join(dir, "large");
    writeFileSync(file, "path\n".repeat(300_000));
    const args = ["diff", "--no-index", "/dev/null", file];
    // An overflow in an optional ref lookup must never fall through to a different ref.
    const unresolved = () => {
      throw new Error("unresolved target");
    };
    assert.throws(() => readGit(args, unresolved, true), /unresolved target/);
    const result = readGit(args, () => outputs("candidate", undefined, { full: "overflow" }));
    assert.deepEqual(result, { sha: "candidate", selected: "false", reason: "overflow" });
    assert.throws(() => readGit(["not-a-git-command"], () => assert.fail()));
  } finally {
    rmSync(dir, { recursive: true });
  }
});
