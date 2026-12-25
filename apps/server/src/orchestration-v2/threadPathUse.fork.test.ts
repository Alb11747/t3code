import { assert, describe, it } from "@effect/vitest";
import { ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";

import {
  canonicalAbsolutePath,
  looseAncestorKeys,
  looseThreadPathKey,
  resolvePathUses,
  threadPathRelation,
  type PathUseField,
} from "./threadPathUse.fork.ts";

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

describe("canonicalAbsolutePath", () => {
  it("resolves dot segments, doubled and trailing separators by the path's own shape", () => {
    assert.equal(canonicalAbsolutePath("C:/Work//T3/./wt-1/../wt-2/"), "C:\\Work\\T3\\wt-2");
    assert.equal(canonicalAbsolutePath("/home//me/./wt/../wt-2/"), "/home/me/wt-2");
    assert.equal(canonicalAbsolutePath("C:\\"), "C:\\");
  });

  it("refuses relative and drive-relative paths", () => {
    assert.isNull(canonicalAbsolutePath("projects/a"));
    assert.isNull(canonicalAbsolutePath("./a"));
    assert.isNull(canonicalAbsolutePath("C:"));
  });
});

describe("resolvePathUses", () => {
  const thread = (id: string, field: PathUseField, path: string, deleted = false) => ({
    threadId: ThreadId.make(id),
    projectId: ProjectId.make("project:a"),
    title: id,
    updatedAt: DateTime.makeUnsafe("2026-01-01T00:00:00Z"),
    archived: false,
    deleted,
    settled: false,
    field,
    path,
  });

  it("keeps each thread's closest match and drops loose false positives", () => {
    const uses = resolvePathUses(
      {
        threads: [
          thread("thread:b", "taskFolder", "C:\\Work\\task"),
          thread("thread:b", "worktreePath", "C:\\Work\\task\\app"),
          thread("thread:a", "worktreePath", "C:\\Work\\task\\appendix"),
        ],
        projects: [],
      },
      "C:\\Work\\task\\app",
    );
    assert.deepStrictEqual(
      uses.threads.map((use) => [use.threadId, use.field, use.relation]),
      [["thread:b", "worktreePath", "exact"]],
    );
    assert.isTrue(uses.bound);
  });

  it("counts a containing folder and a thread-less project as bound, but not a deleted thread", () => {
    const project = (deleted: boolean) => ({
      projectId: ProjectId.make("project:home"),
      title: "Home",
      deleted,
      field: "projectRoot" as const,
      path: "C:\\Users\\me",
    });
    assert.isTrue(
      resolvePathUses({ threads: [], projects: [project(false)] }, "C:\\Users\\me\\scratch").bound,
    );
    assert.isFalse(
      resolvePathUses(
        {
          threads: [thread("thread:gone", "worktreePath", "C:\\Users\\me\\scratch", true)],
          projects: [project(true)],
        },
        "C:\\Users\\me\\scratch",
      ).bound,
    );
    assert.isTrue(
      resolvePathUses(
        { threads: [thread("thread:root", "projectRoot", "C:\\Users\\me")], projects: [] },
        "C:\\Users\\me\\scratch",
      ).bound,
    );
  });
});
