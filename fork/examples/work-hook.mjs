// oxlint-disable t3code/no-low-value-comments -- this comment is the hook's reference, and it is copied with the file.
/**
 * Example work hook for T3 Code. Copy it, change the rules, and enter the absolute path of your
 * copy under Settings > Threads > Usage limits > Work hook file.
 *
 * T3 calls the default export before an agent or a schedule starts work on a model: once when it
 * is asked for, and again when each turn starts, which covers queued messages and automatic
 * resumes. It never asks about messages you send in the app, about notices such as a finished
 * subagent's result, or about compactions. A resumed turn counts as the turn it goes on with, and
 * `t3 thread start` and `t3 thread send` count as an agent.
 *
 * It must answer within 2 seconds, and may be async. The file stays loaded, so it can remember
 * things, and T3 loads it again when it changes. If it is missing, slow or broken, the work starts,
 * and the first thread this happens in shows why.
 *
 * Answers:
 *   true or nothing                      go ahead
 *   { allow: false, reason: "..." }      refuse; the agent reads the reason
 *   { model: "...", reason: "..." }      use this model instead. To change the provider or the
 *                                        options too: { model: { instanceId, model, options } }.
 *                                        A new thread gets it at once, and the agent sees only the
 *                                        new model. Otherwise T3 refuses and names it: a running
 *                                        conversation, a fork, a chosen account, and every check
 *                                        at a turn's start. There, other options for the same
 *                                        model change nothing, and the work goes ahead.
 *
 * The question:
 *   now          ISO time
 *   trigger      "agent", "schedule" or "resume"
 *   thread       { id, title, isNew }; `id` is null for a subagent that does not exist yet
 *   requestedBy  { threadId, title } of the asking thread, with `environmentId` when it is on a
 *                linked machine, or null
 *   model        { instanceId, driver, model, options }
 *   account      the account chosen for the thread, or null
 *   accounts     the accounts that can serve it, as a task script's `ctx.usage.accounts`:
 *                { email, plan, checkedAt, windows: [{ id, kind, usedPercent, resetsAt }], ... }.
 *                Readings can be old or missing.
 *   work         null, or what the agent says:
 *                { kind: "review" | "plan" | "implementation" | "investigation" | "other",
 *                  importance: "low" | "normal" | "high",
 *                  request: null or { text, confirmed, at, threadId } }
 *                `request` quotes the message in which you asked for the work. `confirmed` is true
 *                when T3 found those words in a message you wrote, false when it did not, and null
 *                when the asking agent is on a linked machine, where T3 cannot look. `at` is that
 *                message's time. Short or old quotes prove little.
 */
const HOUR_MS = 60 * 60 * 1000;

/** The user asked for it in so many words, within the last week. */
const isAskedFor = (request, now) =>
  request?.confirmed === true &&
  request.text.length >= 20 &&
  Date.parse(now) - Date.parse(request.at) < 7 * 24 * HOUR_MS;

export default function decide({ now, model, accounts, work }) {
  // Keep the last part of this model's weekly quota for the work that needs it.
  if (!model.model.startsWith("gemini-4-neon")) return true;

  const weekly = accounts
    .flatMap((account) => account.windows)
    .filter((window) => window.id === "gemini-weekly")
    .toSorted((a, b) => a.usedPercent - b.usedPercent)[0];
  if (weekly === undefined) return true;

  // What is left at the reset is lost, so the last hour has no limit.
  const untilReset = Date.parse(weekly.resetsAt ?? "") - Date.parse(now);
  if (untilReset < HOUR_MS) return true;

  const left = 100 - weekly.usedPercent;
  if (left > 50 || isAskedFor(work?.request, now)) return true;

  const refuse = (rule) => ({
    allow: false,
    reason: `${Math.round(left)}% of its weekly quota is left. ${rule} ${work ? "" : "If this qualifies, say so in `work`. "}Otherwise use another model.`,
  });
  if (left < 10) return refuse("Below 10%, it runs only when the user asked for it.");
  if (left < 25) {
    return work?.kind === "plan" && work.importance === "high"
      ? true
      : refuse("Below 25%, it is only for very important plans.");
  }
  return work?.kind === "plan" || work?.importance === "high"
    ? true
    : refuse("Below 50%, it is for plans, plan reviews and other important work.");
}
