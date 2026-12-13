import { describe, expect, it } from "vite-plus/test";
import { planClaudeSkillDispatch, type ClaudeSkillTarget } from "./ClaudeSkillDispatch.ts";
const skillPath = (name: string) => `/home/me/.claude/skills/${name}/SKILL.md`;

const skillMap = (names: Iterable<string>) =>
  new Map<string, ClaudeSkillTarget>([...names].map((name) => [name, { path: skillPath(name) }]));

const SKILLS = skillMap(["2spec", "implement", "review", "re-release-version"]);

describe("planClaudeSkillDispatch", () => {
  it("leaves a literal report suffix verbatim and still dispatches the user's skill", () => {
    const main = "$review the diff";
    const report = "\n\nThe reporter mentioned €implement in its result.";
    expect(planClaudeSkillDispatch(main + report, SKILLS, 0, main.length)).toMatchObject({
      commandText: "/review the diff" + report,
    });
    expect(planClaudeSkillDispatch(report, SKILLS, 0, 0)).toBeUndefined();
  });
});
