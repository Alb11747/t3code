const assert = require("node:assert/strict");
const test = require("node:test");

const { merge } = require("./i18n-catalog-merge.cjs");

const catalog = (entries) =>
  `{\n${Object.entries(entries)
    .map(([key, value]) => `  ${JSON.stringify(key)}: ${JSON.stringify(value)}`)
    .join(",\n")}\n}\n`;

test("keeps upstream's order and appends fork-only keys", () => {
  const base = catalog({ a: "A", b: "B" });
  const ours = catalog({ b: "B", fork: "Fork", a: "A" });
  const theirs = catalog({ a: "A", b: "B", up: "Up" });
  assert.equal(merge(base, ours, theirs), catalog({ a: "A", b: "B", up: "Up", fork: "Fork" }));
});

test("upstream wins a key both sides changed; a fork-only change survives", () => {
  const base = catalog({ both: "old", fork: "old" });
  const ours = catalog({ both: "fork", fork: "fork" });
  const theirs = catalog({ both: "upstream", fork: "old" });
  assert.equal(merge(base, ours, theirs), catalog({ both: "upstream", fork: "fork" }));
});

test("a deletion on either side wins unless the other side changed the key", () => {
  const base = catalog({
    forkDeleted: "x",
    forkDeletedUpstreamEdited: "w",
    upstreamDeleted: "y",
    forkEdited: "z",
  });
  const ours = catalog({ upstreamDeleted: "y", forkEdited: "z2" });
  const theirs = catalog({ forkDeleted: "x", forkDeletedUpstreamEdited: "w2" });
  assert.equal(
    merge(base, ours, theirs),
    catalog({ forkDeletedUpstreamEdited: "w2", forkEdited: "z2" }),
  );
});

test("keeps multi-line JSX entries verbatim and treats a missing base as empty", () => {
  const jsx = '  "jsx": [\n    "Hello ",\n    ["name"]\n  ]';
  const ours = `{\n  "a": "A",\n${jsx}\n}\n`;
  assert.equal(merge("", ours, catalog({ a: "A2" })), `{\n  "a": "A2",\n${jsx}\n}\n`);
});

test("declines files that are not flat catalogs", () => {
  assert.equal(merge("", '{\n  "a": {\n  "b": 1\n  }\n}\n', catalog({ a: "A" })), undefined);
  assert.equal(merge("", "[1, 2]\n", catalog({ a: "A" })), undefined);
});
