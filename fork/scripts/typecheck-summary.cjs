// Repeats typecheck errors at the end (and in the Actions job summary), out of hundreds of
// `suggestion TS` lines. Run from the repo root, optionally with a vp selection (`--filter t3`).
// Once one task fails, vp SIGKILLs the rest (exit 137) before they print; they are listed.

const { spawn, spawnSync } = require("node:child_process");
const { appendFileSync, readFileSync } = require("node:fs");

const MAX_ERRORS = 50;

// Mirrors the root `typecheck` script (`vp run -r ... typecheck`) with labeled
// output so every line names its package.
function typecheckArgs(rootScript, selection) {
  const words = rootScript.trim().split(/\s+/);
  // Words run without a shell, so a quoted filter would match nothing and pass: fail instead.
  if (
    words[0] !== "vp" ||
    words[1] !== "run" ||
    words.at(-1) !== "typecheck" ||
    !words.every((word) => /^[\w@./:=!*-]+$/.test(word))
  )
    throw new Error(
      `Update fork/scripts/typecheck-summary.cjs for the root typecheck script: ${rootScript}`,
    );
  const options = selection.length > 0 ? selection : words.slice(2, -1);
  return ["run", "--log", "labeled", ...options, "typecheck"];
}

const stripAnsi = (text) => text.replace(/\u001b\[[0-9;]*m/g, "");

// `[pkg#typecheck] ~/dir$ cmd` starts a task; `[pkg#typecheck] file(1,2): error TS…`
// is a diagnostic relative to that directory, with indented continuation lines.
function collectErrors(output) {
  const directories = new Map();
  const errors = [];
  let current;
  for (const line of stripAnsi(output).split(/\r?\n/)) {
    const labeled = /^\[([^\]]+)\] (.*)$/.exec(line);
    if (!labeled) {
      current = undefined;
      continue;
    }
    const [, task, text] = labeled;
    const start = /^~\/?(\S*)\$ /.exec(text);
    if (start) {
      directories.set(task, start[1]);
      current = undefined;
    } else if (/\berror TS\d+:/.test(text)) {
      const directory = directories.get(task);
      const located = directory && /^[^\s(]+\(\d+,\d+\)/.test(text) ? `${directory}/${text}` : text;
      current = { task, lines: [located] };
      errors.push(current);
    } else if (current?.task === task && /^\s/.test(text)) {
      current.lines.push(text);
    } else if (current?.task === task) {
      current = undefined;
    }
  }
  return errors;
}

// Lines like `[2] @t3tools/web#typecheck: ~/apps/web$ effect-tsgo tsrs --noEmit ✗ (exit code: 2)`.
function collectFailedTasks(details) {
  const failed = [];
  for (const line of stripAnsi(details).split(/\r?\n/)) {
    const match = /^\s*\[\d+\] (\S+): (?:~\/?(\S*)\$ )?.*✗ \(exit code: (\d+)\)/.exec(line);
    if (match) failed.push({ task: match[1], directory: match[2], code: Number(match[3]) });
  }
  return failed;
}

function summarize(errors, failed) {
  const lines = ["## Typecheck errors", ""];
  if (errors.length > 0) {
    lines.push("```");
    let task;
    for (const error of errors.slice(0, MAX_ERRORS)) {
      if (error.task !== task) lines.push(`[${(task = error.task)}]`);
      lines.push(...error.lines);
    }
    if (errors.length > MAX_ERRORS) lines.push(`… and ${errors.length - MAX_ERRORS} more`);
    lines.push("```", "");
  } else {
    lines.push("No `error TS` line was printed.", "");
  }
  const erroring = new Set(errors.map((error) => error.task));
  const silent = failed.filter((task) => !erroring.has(task.task));
  if (silent.length > 0) {
    lines.push(
      "Failed without printing an error (137 usually means vp stopped it after another task failed; otherwise it may have run out of memory):",
    );
    for (const task of silent) {
      const rerun =
        task.directory === undefined
          ? ""
          : ` — rerun: \`cd ${task.directory || "."} && vp exec effect-tsgo tsrs --noEmit\``;
      lines.push(`- ${task.task} (exit ${task.code})${rerun}`);
    }
    lines.push("");
  }
  return lines.join("\n");
}

function main() {
  // The working directory, not this file's: CI runs a copy from outside the checkout.
  const rootScript = JSON.parse(readFileSync("package.json", "utf8")).scripts.typecheck;
  const args = typecheckArgs(rootScript, process.argv.slice(2));
  let output = "";
  const child = spawn("vp", args, { stdio: ["inherit", "pipe", "pipe"] });
  child.stdout.on("data", (chunk) => {
    process.stdout.write(chunk);
    output += chunk;
  });
  child.stderr.on("data", (chunk) => {
    process.stderr.write(chunk);
    output += chunk;
  });
  child.on("error", (error) => {
    console.error(error);
    process.exitCode = 1;
  });
  child.on("close", (code) => {
    if (code === 0) return;
    const details = spawnSync("vp", ["run", "--last-details"], { encoding: "utf8" });
    const summary = summarize(
      collectErrors(output),
      collectFailedTasks(`${details.stdout ?? ""}${details.stderr ?? ""}`),
    );
    console.error(`\n${summary}`);
    if (process.env.GITHUB_STEP_SUMMARY)
      appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${summary}\n`);
    process.exitCode = code ?? 1;
  });
}

module.exports = { collectErrors, collectFailedTasks, summarize, typecheckArgs };

if (require.main === module) main();
