import { describe, expect, it } from "vite-plus/test";

import {
  asPromptHelperQuery,
  isReadOnlyCommand,
  promptHelperDenial,
} from "./ClaudePromptHelper.fork.ts";

describe("isReadOnlyCommand", () => {
  it.each([
    "ls -la src",
    "cat 'my file.txt' README.md",
    'rg -n "foo|bar" src/app.ts',
    "grep -rn 'a;b' .",
    "grep --include='*.ts' -rn --max-count=3 x -- -a",
    "head -n 20 src/a.ts",
    "git log --no-textconv --oneline -5 -- src",
    "git log --no-textconv -p --since='2 weeks ago'",
    "git show --no-textconv HEAD~1:src/a.ts",
  ])("allows %s", (command) => {
    expect(isReadOnlyCommand(command)).toBe(true);
  });

  it.each([
    "",
    "touch a",
    "ls; touch a",
    "ls && touch a",
    "ls | tee a",
    "ls > a",
    "ls\ntouch a",
    "ls &",
    "cat $(touch a)",
    'cat "$(touch a)"',
    "cat `touch a`",
    "cat $HOME/a",
    "cat *",
    "cat {a,b}",
    "cat a\\ b",
    "cat <(touch a)",
    "FOO=1 ls",
    "/tmp/ls",
    "'touch' a",
    "ls 'unclosed",
    "rg --pre ./run.sh x",
    "rg --pre=./run.sh x",
    "rg '--pre=./run.sh' x",
    "rg --hostname-bin ./run.sh x",
    "rg -nz x",
    "rg -.z x",
    "rg --search-zip x",
    "grep '--filter=*:sh -c id' x a",
    "grep --save-config=a x",
    "grep --pager=sh x",
    "grep ---a x",
    "find . -delete",
    "sed -i s/a/b/ a",
    "sort -o a b",
    "git log --oneline -5 -- src",
    "git log -p --since='2 weeks ago'",
    "git show HEAD~1:src/a.ts",
    "git show HEAD",
    "git show -- --no-textconv",
    "git log --no-textconv --textconv",
    "git status",
    "git diff",
    "git log --no-textconv --output=a",
    "git log --no-textconv --outp=a",
    "git show --no-textconv --ext-diff",
    "git show --no-textconv --format=%GG",
    "git -c core.pager=./run.sh log",
    "git log --no-textconv --exec=x",
  ])("refuses %s", (command) => {
    expect(isReadOnlyCommand(command)).toBe(false);
  });
});

it("lets a prompt helper only read, ask and look things up", () => {
  for (const tool of [
    "Read",
    "Grep",
    "AskUserQuestion",
    "ToolSearch",
    "mcp__t3-code__t3_thread_read",
  ])
    expect(promptHelperDenial(tool, {})).toBeNull();
  for (const tool of ["Write", "Edit", "Agent", "Skill", "Workflow", "TodoWrite", "SomeNewTool"])
    expect(promptHelperDenial(tool, {})).not.toBeNull();
  for (const tool of ["mcp__t3-code__t3_thread_send", "mcp__other__read_file"])
    expect(promptHelperDenial(tool, {})).not.toBeNull();
  expect(promptHelperDenial("Bash", { command: "ls" })).toBeNull();
  expect(promptHelperDenial("Bash", { command: "ls", run_in_background: true })).not.toBeNull();
  expect(promptHelperDenial("Bash", null)).not.toBeNull();
});

it("drops a bypass and keeps the user's own hooks and rules", () => {
  const stop = { hooks: [] };
  const options = asPromptHelperQuery({
    permissionMode: "bypassPermissions",
    allowDangerouslySkipPermissions: true,
    hooks: { Stop: [stop] },
    settings: { permissions: { allow: ["Bash"], ask: ["Read(secret)"] } },
  });
  expect(options).toMatchObject({
    permissionMode: "default",
    allowDangerouslySkipPermissions: false,
    hooks: { Stop: [stop], PreToolUse: [{}] },
    settings: { permissions: { allow: ["Bash"] } },
  });
  expect((options.settings as { permissions: { ask: string[] } }).permissions.ask).toEqual(
    expect.arrayContaining(["Read(secret)", "Bash", "Write"]),
  );
});
