import { describe, expect, it } from "vite-plus/test";
import { fallbackBranchNameFromText, WORKTREE_BRANCH_PREFIX } from "./git.ts";

describe("fallbackBranchNameFromText", () => {
  const semantic = { mode: "semantic" as const, prefix: "", instructions: "" };

  it.each([
    ["Fix the parser", "fix-the-parser"],
    ["Fix the parser crash on empty input files", "fix-the-parser-crash-on-empty"],
    [
      "[from: Coordinator | role: owner]\n\nRéparer le café, s'il vous plaît",
      "reparer-le-cafe-s-il-vous",
    ],
    ["[from: a]\r\n[from: b] [Parser]", "parser"],
    ["Fix parser\nHandle ??? empty input too please", "fix-parser-handle-empty-input-too"],
  ])("names %j as %s", (text, expected) => {
    expect(fallbackBranchNameFromText(text, semantic)).toBe(expected);
  });

  it("applies a static prefix", () => {
    expect(
      fallbackBranchNameFromText("Fix the parser", {
        mode: "static",
        prefix: "team",
        instructions: "",
      }),
    ).toBe("team/fix-the-parser");
  });

  it("keeps fallback names outside the temporary branch pattern", () => {
    const branch = fallbackBranchNameFromText("deadbeef", {
      mode: "static",
      prefix: WORKTREE_BRANCH_PREFIX,
      instructions: "",
    });
    expect(branch).toBe(`${WORKTREE_BRANCH_PREFIX}/deadbeef-branch`);
  });

  it.each([
    ["no words", "[from: x]\n?!", semantic],
    ["custom naming", "Fix the parser", { mode: "custom" as const, prefix: "", instructions: "x" }],
  ])("returns null for %s", (_label, text, naming) => {
    expect(fallbackBranchNameFromText(text, naming)).toBeNull();
  });
});
