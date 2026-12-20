const assert = require("node:assert/strict");
const test = require("node:test");
const { select, identity } = require("./t3-resolver/focus.cjs");
test("sync focus ignores docs and deduplicates overlapping peer and queue changes", () => {
  assert.deepEqual(select(["fork/README.md"]), []);
  const tests = select(
    [
      "peer/RemoteDelegation.ts",
      "peer/PeerLinks.ts",
      "mcp/OrchestratorMcpService.ts",
      "scheduledTasks/ScheduledTaskService.ts",
      "orchestration-v2/QueuedRunOrder.ts",
    ].map((name) => "apps/server/src/" + name),
  );
  assert.equal(tests.length, new Set(tests).size);
  for (const needle of [
    "RemoteDelegation",
    "ScheduledTaskService",
    "OrchestratorMcpService",
    "QueuedRunOrder",
  ])
    assert.ok(tests.some((t) => t.includes(needle)));
  assert.deepEqual(select(["pnpm-lock.yaml"]), select(["apps/server/vite.config.ts"]));
});
test("a pass never carries over to another base, candidate, selection or invocation", () => {
  const key = identity("a", "b", ["first", "second"], "runner");
  for (const changed of [
    identity("x", "b", ["first", "second"], "runner"),
    identity("a", "x", ["first", "second"], "runner"),
    identity("a", "b", ["second", "first"], "runner"),
    identity("a", "b", ["first", "second"], "other"),
  ])
    assert.notEqual(key, changed);
});
