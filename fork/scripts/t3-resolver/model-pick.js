// Check script for the "Fork sync conflict resolver" scheduled task (fork/README.md, T3 webhook
// setup). Paste it as the task's script. It picks the run's model from usage and never skips:
// a skipped run stalls fork main. Opus is the default; Astra runs only when Codex has clearly more
// spare weekly capacity than Claude. It also saves the pick for the maintainer thread.
const MARGIN = 0.3;
const WEEK_MS = 7 * 24 * 3600 * 1000;
const now = Date.parse(ctx.now);

// Spare capacity = remaining share ÷ remaining time share, weighted by plan size. On pace it is 1;
// below 1 the accounts are ahead of pace. used ÷ elapsed was dropped: it blows up early in a
// window, when the elapsed share is tiny.
function spare(driver) {
  let left = 0;
  let time = 0;
  for (const account of ctx.usage?.accounts ?? []) {
    if (account.driver !== driver) continue;
    const weekly = (account.windows ?? []).filter(
      (w) =>
        w.kind === "weekly" &&
        !w.modelIds &&
        (!w.id?.startsWith("seven_day_") || w.id === "seven_day_opus"),
    );
    const resets = weekly.map((w) => Date.parse(w.resetsAt)).filter((t) => t > now);
    if (resets.length === 0) continue;
    const ends = Date.parse(account.subscriptionEndsAt ?? "");
    if (ends <= now) continue;
    const end = Math.min(...resets, Number.isNaN(ends) ? Infinity : ends);
    const used = account.rateLimitReached ? 100 : Math.max(...weekly.map((w) => w.usedPercent));
    const label = `${account.plan ?? ""} ${account.sourceLabel ?? ""}`;
    const weight = /20x/i.test(label) ? 20 : /max/i.test(label) ? 5 : 1;
    left += weight * Math.max(0, 1 - used / 100);
    time += weight * Math.max(0.01, Math.min(1, (end - now) / WEEK_MS));
  }
  return time > 0 ? left / time : null;
}

function choice(driver, family, effortOption) {
  const provider = (ctx.providers ?? []).find((p) => p.driver === driver);
  const model = provider?.models.find((m) => m.family === family && m.latest);
  if (!model) return null;
  const options = model.options?.[effortOption]?.includes("medium")
    ? { [effortOption]: "medium" }
    : undefined;
  return { instanceId: provider.instanceId, model: model.slug, ...(options && { options }) };
}

let pick = "opus";
let reason;
let claude = null;
let codex = null;
try {
  claude = spare("claudeAgent");
  codex = spare("codex");
  if (claude === null || codex === null) reason = "usage unreadable, default Opus";
  else if (codex - claude > MARGIN) pick = "astra";
  reason ??= `spare Claude ${claude.toFixed(2)}, Codex ${codex.toFixed(2)}, margin ${MARGIN}`;
} catch (error) {
  reason = `usage check failed (${error.message}), default Opus`;
}
const model =
  pick === "astra"
    ? choice("codex", "Astra", "reasoningEffort")
    : choice("claudeAgent", "Opus", "effort");
if (model === null) reason += `; no ${pick} model listed, task default`;

try {
  const fs = require("node:fs");
  const home = process.env.FORK_RESOLVER_HOME ?? "/root/Local/Agents/Work/t3code-fork-resolver";
  const record = { at: ctx.now, pick, model, claude, codex, margin: MARGIN, reason };
  fs.writeFileSync(`${home}/model-pick.json`, `${JSON.stringify(record, null, 2)}\n`);
} catch (error) {
  console.log(`could not save model-pick.json: ${error.message}`);
}
console.log(`pick ${pick}: ${reason}`);
return { run: true, reason: `${pick}: ${reason}`, ...(model && { model }) };
