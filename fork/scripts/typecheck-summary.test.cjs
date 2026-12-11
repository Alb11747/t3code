const assert = require("node:assert/strict");
const test = require("node:test");
const {
  collectErrors,
  collectFailedTasks,
  summarize,
  typecheckArgs,
} = require("./typecheck-summary.cjs");

// Shapes captured from vp 1.4.0 with --log labeled and an injected error.
const output = [
  "[@t3tools/web#typecheck] ~/apps/web$ effect-tsgo tsrs --noEmit ⊘ cache disabled",
  "[@t3tools/tailscale#typecheck] ~/packages/tailscale$ effect-tsgo tsrs --noEmit ⊘ cache disabled",
  "[@t3tools/tailscale#typecheck] src/tailscale.ts(79,68): suggestion TS377141: Add a brand.",
  "[@t3tools/tailscale#typecheck] \u001b[31msrc/index.ts(3,7): error TS2322: Type 'string' is not assignable to type 'number'.\u001b[0m",
  "[@t3tools/tailscale#typecheck]   Property 'a' is incompatible.",
  "[@t3tools/tailscale#typecheck] src/tailscale.ts(91,62): suggestion TS377141: Add a brand.",
  "[@t3tools/monorepo#typecheck] error TS5083: Cannot read file 'tsconfig.json'.",
  "",
  "---",
  "vp run: 0/2 successful. (Run `vp run --last-details` for full details)",
].join("\n");

const details = [
  "  [1] @t3tools/tailscale#typecheck: ~/packages/tailscale$ effect-tsgo tsrs --noEmit ✗ (exit code: 2)",
  "      → Cache disabled in task configuration",
  "  [2] @t3tools/web#typecheck: ~/apps/web$ effect-tsgo tsrs --noEmit ✗ (exit code: 137)",
  "  [3] @t3tools/contracts#typecheck: ~/packages/contracts$ effect-tsgo tsrs --noEmit ✓",
].join("\n");

test("typecheck mirrors the root script's selection unless one is given", () => {
  const script = "vp run -r --cache --concurrency-limit 4 typecheck";
  assert.deepEqual(typecheckArgs(script, []), [
    "run",
    "--log",
    "labeled",
    "-r",
    "--cache",
    "--concurrency-limit",
    "4",
    "typecheck",
  ]);
  assert.deepEqual(typecheckArgs(script, ["--filter", "t3"]), [
    "run",
    "--log",
    "labeled",
    "--filter",
    "t3",
    "typecheck",
  ]);
  assert.throws(() => typecheckArgs("tsc --noEmit", []), /Update fork\/scripts/);
  assert.throws(
    () => typecheckArgs("vp run -r --filter '!@t3tools/mobile' typecheck", []),
    /Update/,
  );
});

test("errors keep their package path and continuation lines; suggestions are dropped", () => {
  assert.deepEqual(collectErrors(output), [
    {
      task: "@t3tools/tailscale#typecheck",
      lines: [
        "packages/tailscale/src/index.ts(3,7): error TS2322: Type 'string' is not assignable to type 'number'.",
        "  Property 'a' is incompatible.",
      ],
    },
    {
      task: "@t3tools/monorepo#typecheck",
      lines: ["error TS5083: Cannot read file 'tsconfig.json'."],
    },
  ]);
});

test("tasks that failed without an error line are listed with a rerun command", () => {
  const failed = collectFailedTasks(details);
  assert.deepEqual(failed, [
    { task: "@t3tools/tailscale#typecheck", directory: "packages/tailscale", code: 2 },
    { task: "@t3tools/web#typecheck", directory: "apps/web", code: 137 },
  ]);
  const summary = summarize(collectErrors(output), failed);
  assert.match(summary, /packages\/tailscale\/src\/index\.ts\(3,7\): error TS2322/);
  assert.match(
    summary,
    /- @t3tools\/web#typecheck \(exit 137\) — rerun: `cd apps\/web && vp exec effect-tsgo tsrs --noEmit`/,
  );
  assert.doesNotMatch(summary, /- @t3tools\/tailscale/);
  assert.match(summarize([], failed), /No `error TS` line was printed/);
});
