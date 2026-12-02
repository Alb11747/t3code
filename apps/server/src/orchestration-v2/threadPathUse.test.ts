import { assert, describe, it } from "@effect/vitest";

import { looseAncestorKeys, looseThreadPathKey, threadPathRelation } from "./threadPathUse.ts";

describe("threadPathRelation", () => {
  it("matches Windows paths across drive-letter case, separators and trailing slashes", () => {
    assert.equal(threadPathRelation("C:\\Work\\wt-1", "c:/work/wt-1/"), "exact");
    assert.equal(threadPathRelation("c:/work/wt-1\\", "C:\\WORK\\WT-1"), "exact");
    assert.equal(threadPathRelation("C:\\Work\\wt-1\\apps", "c:/work/wt-1"), "inside");
    assert.equal(threadPathRelation("C:\\Work", "c:/work/wt-1/apps"), "contains");
  });

  it("never matches a sibling that only shares a name prefix", () => {
    assert.isNull(threadPathRelation("C:\\a\\foobar", "C:\\a\\foo"));
    assert.isNull(threadPathRelation("C:\\a\\foo", "C:\\a\\foobar"));
    assert.isNull(threadPathRelation("/a/foobar", "/a/foo"));
  });

  it("treats drive and POSIX roots as containing everything below them", () => {
    assert.equal(threadPathRelation("C:\\", "c:/work"), "contains");
    assert.equal(threadPathRelation("c:/work", "C:\\"), "inside");
    assert.equal(threadPathRelation("/", "/home/me"), "contains");
    assert.isNull(threadPathRelation("D:\\work", "C:\\work"));
  });

  it("compares POSIX paths case-sensitively and never against Windows paths", () => {
    assert.equal(threadPathRelation("/home/me/wt/", "/home/me/wt"), "exact");
    assert.equal(threadPathRelation("/home/me/wt/src", "/home/me/wt"), "inside");
    assert.isNull(threadPathRelation("/Home/me/wt", "/home/me/wt"));
    assert.isNull(threadPathRelation("/c/work", "C:\\work"));
  });

  it("matches UNC shares case-insensitively", () => {
    assert.equal(threadPathRelation("\\\\Server\\Share\\wt", "\\\\server\\share"), "inside");
  });
});

describe("loose path keys", () => {
  it("mirror the SQLite worktree key expression", () => {
    assert.equal(looseThreadPathKey(" C:\\Work\\WT-1\\ "), "c:/work/wt-1");
    assert.equal(looseThreadPathKey("/"), "");
    assert.equal(looseThreadPathKey("/Home/Ü/"), "/home/Ü");
  });

  it("list every ancestor folder, outermost first", () => {
    assert.deepStrictEqual(looseAncestorKeys("c:/work/wt-1"), ["c:", "c:/work"]);
    assert.deepStrictEqual(looseAncestorKeys("/home/me"), ["", "/home"]);
    assert.deepStrictEqual(looseAncestorKeys("c:"), []);
    assert.deepStrictEqual(looseAncestorKeys(""), []);
  });
});
