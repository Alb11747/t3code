import {
  RunId,
  EnvironmentId,
  ScheduledTaskId,
  MessageId,
  ThreadId,
  type OrchestrationV2ConversationMessage,
} from "@t3tools/contracts";
import { serializeAssistantCitation } from "@t3tools/shared/assistantCitations";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as DateTime from "effect/DateTime";
import { expect, it } from "vite-plus/test";
import { groupAgentReportOffers } from "./AgentMessageBatch.fork.ts";
import {
  capLatestReportResult,
  coalesceInboxReports,
  reportFullTurnPointer,
  reportPromptLine,
  reportPromptPreview,
} from "./ReportInboxBatch.fork.ts";

function report(
  index: number,
  result: string,
  outcome: "completed" | "failed" | "cancelled" | "updated" = "completed",
): OrchestrationV2ConversationMessage {
  const when = DateTime.makeUnsafe(Date.UTC(2026, 0, 1, 0, index));
  const threadId = ThreadId.make("reporter");
  return {
    id: MessageId.make(`report:${index}`),
    threadId,
    runId: null,
    nodeId: null,
    role: "user",
    createdBy: "agent",
    creationSource: "server",
    text: `[T3 Code: report]\n\nIts final message:\n${result}`,
    attachments: [],
    streaming: false,
    createdAt: when,
    updatedAt: when,
    notification: {
      source: { kind: "reporting_thread", childThreadId: threadId },
      outcome,
      summary: outcome === "completed" ? "Reporter finished" : "Urgent report",
    },
  };
}

// Fill the full-text budget to exercise previews of the older results.
const fullBudgetResult = "Latest stable result. ".repeat(210);
const reportWithPreview = (result: string) =>
  coalesceInboxReports([report(0, result), report(1, fullBudgetResult)])[0];

it("delivers the latest completion with earlier head and tail previews and leaves urgent reports separate", () => {
  const earlier = report(
    0,
    `Started migration ${"middle content ".repeat(40)} NOT DONE: verify backups`,
  );
  const latest = report(
    4,
    `Started cleanup ${"middle content ".repeat(300)} NOT DONE: review final count`,
  );
  const failed = report(1, "Failure detail", "failed");
  const stopped = report(2, "Stop detail", "cancelled");
  const request = report(3, "Request detail", "updated");
  const requested = {
    ...request,
    notification: { ...request.notification!, requiresAnswer: true as const },
  };
  const [merged, first, second, third] = coalesceInboxReports([
    earlier,
    failed,
    stopped,
    requested,
    latest,
  ]);
  expect([first, second, third]).toEqual([failed, stopped, requested]);
  expect(merged?.notification).toMatchObject({
    completedTurns: 2,
    preview: expect.stringContaining("Started cleanup"),
  });
  expect(merged?.text).toContain("Started migration");
  expect(merged?.text).toContain("NOT DONE: verify backups");
  expect(merged?.text).toContain("NOT DONE: review final count");
  expect(merged?.text).toContain("[truncated]");
  expect(merged?.text).toContain("2026-01-01T00:00:00.000Z");
  expect(merged?.text).toContain("t3_thread_read");
  const latestResult = merged?.text.split("00:04Z  → ").at(-1)?.split("\n\nRead the full turns")[0];
  expect(latestResult?.length).toBeLessThanOrEqual(4_000);
});

it("keeps earlier and later turns when the middle overflows the earlier section budget", () => {
  const batch = Array.from({ length: 65 }, (_, i) =>
    report(i, `Started turn ${i} ${"result details ".repeat(50)} Tail ${i}`),
  );
  const [merged] = coalesceInboxReports(batch);
  expect(merged?.notification?.completedTurns).toBe(batch.length);
  const earlier = merged?.text.split("Earlier turns:\n")[1]?.split("\n\nFull turns:")[0];
  expect(earlier?.length).toBeLessThanOrEqual(10_000);
  expect(earlier).toMatch(/\+\d+ turns \(\d\d:\d\dZ–\d\d:\d\dZ\)/u);
  expect(earlier).toContain("Started turn 0");
  expect(earlier).not.toContain("Started turn 30");
  expect(earlier!.indexOf("Started turn 0")).toBeLessThan(earlier!.indexOf("+"));
  expect(earlier!.indexOf("+")).toBeLessThan(earlier!.indexOf("Started turn 59"));
  expect(earlier).toContain("Started turn 59");
});

it("keeps the original lead id when another report supplies the latest result", () => {
  const lead = report(0, "Earlier report");
  const newer = report(1, "Newer report");
  const [merged] = coalesceInboxReports([lead, newer], lead.id);
  expect(merged?.id).toBe(lead.id);
  expect(merged?.notification).toMatchObject({ completedTurns: 2, preview: "Newer report" });
  expect(merged?.text).toContain("Earlier report");
});

it("orders boundary receipts like the prompt and settles every collapsed offer", () => {
  const earlier = report(0, "Earlier");
  const ordinary = { ...report(1, ""), notification: undefined, text: "Ordinary steer." };
  const latest = report(2, "Latest");
  const failure = report(3, "Failure detail", "failed");
  const [group] = groupAgentReportOffers(
    [earlier, ordinary, latest, failure].map((message, index) => ({
      id: `offer-0-0-0-${index}` as const,
      queuedRunId: RunId.make(`run:${index}`),
      messageId: message.id,
      text: message.text,
      attachments: message.attachments,
      createdBy: message.createdBy,
      creationSource: message.creationSource,
      createdAt: message.createdAt,
      ...(message.notification === undefined
        ? {}
        : { report: { createdAt: message.createdAt, notification: message.notification } }),
      batchable: true as const,
    })),
  );
  expect(group?.blocks).toHaveLength(3);
  expect(group?.blocks?.[0]).toContain("finished 2 turns");
  expect(group?.blocks?.[1]).toContain("Ordinary steer.");
  expect(group?.blocks?.[2]).toContain("Failure detail");
  expect(group?.offers.map(({ messageId, reportBatch }) => [messageId, reportBatch])).toEqual([
    [earlier.id, "omit"],
    [
      latest.id,
      expect.objectContaining({ completedTurns: 2, detail: expect.stringContaining("> 00:02Z") }),
    ],
    [ordinary.id, undefined],
    [failure.id, undefined],
  ]);
});

it("preserves a chronological range and both ends of the closing list in report excerpts", () => {
  const earlierResult = [
    "**Implemented inbox previews.** The provider adapter ran through each fixture cleanly.",
    "",
    "The tests exercised an actual provider session. ".repeat(20),
    "",
    "**Remaining work**",
    "1. Verify the worker's original report is still readable from its thread.",
    "2. Check the mobile archive restoration and the time labels in a non-English locale.",
    "3. Run the scoped tests on the runtime that handles recovery and queued reports.",
    "4. **NOT DONE**. Collect the final screenshot after the release build.",
  ].join("\n");
  const middleResult = "The focused tests passed. The fixture is ready.";
  const latestResult = [
    "Finished the queue and provider hooks.",
    "The host test ran successfully with the isolated fixture. ".repeat(80),
    "**Remaining work**",
    "- Capture the collapsed and expanded views.",
    "- Record the validation receipt and wait for the branch to land.",
  ].join("\n");
  const [merged] = coalesceInboxReports([
    report(1, middleResult),
    report(2, latestResult),
    report(0, earlierResult),
  ]);
  const text = merged!.text;
  expect(text).toContain("2026-01-01T00:00:00.000Z to 2026-01-01T00:02:00.000Z");
  expect(text).toContain("Implemented inbox previews.");
  expect(text).toContain("4. NOT DONE");
  expect(text).not.toContain("**Implemented");
  expect(text.indexOf("Implemented")).toBeLessThan(text.indexOf(middleResult));
  expect(text.indexOf(middleResult)).toBeLessThan(text.indexOf("Finished the queue"));
  expect(text).toContain("- Record the validation receipt");
  expect(text).toContain("[truncated]");
});

it("keeps a small cut intact and marks a larger cut in the latest result", () => {
  const smallCut = "x".repeat(4_030);
  expect(capLatestReportResult(smallCut)).toBe(smallCut);
  const largeCut = "y".repeat(4_200);
  expect(capLatestReportResult(largeCut)).toContain("[truncated]");
  expect(capLatestReportResult(largeCut).length).toBeLessThanOrEqual(4_000);
});

it("keeps a short message whole and strips Markdown emphasis in the preview", () => {
  const result = "**Fixed the tests.** The idle runner is ready.";
  const merged = reportWithPreview(result + " Extra details. ".repeat(15));
  expect(merged?.text).toContain("Fixed the tests. The idle runner is ready.");
  expect(merged?.text).not.toContain("**Fixed the tests.");
});

it("takes the opening and closing text around a large intervening block", () => {
  const result = [
    "The implementation is ready.",
    "",
    "The long block below is only background.",
    "",
    "- A long item about a cancelled approach. ".repeat(28),
    "",
    "Keep the rollout paused until the screenshot check passes.",
  ].join("\n");
  const merged = reportWithPreview(result);
  const earlier = merged?.text.split("Earlier turns:\n")[1]?.split("\n\nFull turns:")[0];
  expect(earlier).toContain("The implementation is ready.");
  expect(earlier).toContain("Keep the rollout paused until the screenshot check passes.");
  expect(earlier?.match(/\[skipped:| … /gu)?.length).toBeGreaterThan(0);
  expect(earlier).not.toContain("long item");
});

it("takes a table header and the last rows of an ending table", () => {
  const result = [
    "The dependency check passed.",
    "",
    "Several unrelated intervening paragraphs. ".repeat(20),
    "",
    "Remaining checks",
    "",
    "| Check | State |",
    "| --- | --- |",
    ...Array.from({ length: 20 }, (_, index) => `| Routine check ${index} | Done |`),
    "| Final release receipt | Pending |",
  ].join("\n");
  const merged = reportWithPreview(result);
  expect(merged?.text).toContain("| Check | State |");
  expect(merged?.text).toContain("| Final release receipt | Pending |");
  expect(merged?.text).not.toContain("Routine check 0");
});

it("keeps the first and last sections of a long Markdown result with a single elision", () => {
  const result = [
    "## Resolution",
    "",
    "Fixed the dry-run gate.",
    "",
    "## Investigation",
    "",
    "The detailed investigation lives in the original turn. ".repeat(70),
    "",
    "## Verification",
    "",
    "- Ran the focused test.",
    "- Recorded the receipt.",
  ].join("\n");
  const merged = reportWithPreview(result);
  const earlier = merged?.text.split("Earlier turns:\n")[1]?.split("\n\nFull turns:")[0];
  expect(earlier).toContain("## Resolution Fixed the dry-run gate.");
  expect(earlier).toContain("## Verification - Ran the focused test. - Recorded the receipt.");
  expect(earlier?.match(/\[skipped:| … /gu)?.length).toBeGreaterThan(0);
});

it("budgets a link-heavy Markdown result after removing visual formatting and nested detail", () => {
  const result = [
    "### Changes",
    "",
    "- **Updated** [inbox.ts](file:///workspace/acme/implementation/path/to/inbox.ts).",
    "  - Tested [delivery](file:///workspace/acme/implementation/path/to/delivery.test.ts).",
    "  - An extra nested detail should disappear.",
    "- Read file:///workspace/acme/implementation/path/to/queue.ts",
    "",
    "---",
    "",
    "### Investigation",
    "",
    "The original report has the detailed analysis. ".repeat(16),
    "",
    "***",
    "",
    "### Remaining",
    "",
    "Capture the final screenshot and record the receipt.",
  ].join("\n");
  const merged = reportWithPreview(result);
  const earlier = merged?.text.split("Earlier turns:\n")[1]?.split("\n\nFull turns:")[0];
  expect(earlier).toContain("### Changes - Updated to/inbox.ts.");
  expect(earlier).toContain("- Tested delivery (to/delivery.test.ts).");
  expect(earlier).toContain("Read to/queue.ts");
  expect(earlier).toContain("### Remaining Capture the final screenshot");
  expect(earlier).not.toContain("### Investigation …");
  expect(earlier).not.toContain("extra nested detail");
  expect(earlier).not.toContain("file://");
  expect(earlier).not.toMatch(/---|\*\*\*/u);
  expect(earlier?.match(/\[skipped:| … /gu)?.length).toBeGreaterThan(0);
});

it("keeps identifying file, commit, PR, and bare URL tails in previews", () => {
  const result = [
    "Review [AGENTS.md](file:///srv/Sync/Repos/PotPlayerChat/AGENTS.md).",
    "See [Local validation receipt](https://github.com/owner/repo/commit/aa88f42c#commitcomment-213530613).",
    "Check [PR #49319](https://github.com/owner/repo/pull/49319).",
    "Visit https://example.com/some/long/path/receipt",
  ].join(" ");
  const merged = reportWithPreview(result);
  expect(merged?.text).toContain("PotPlayerChat/AGENTS.md");
  expect(merged?.text).toContain("#commitcomment-213530613");
  expect(merged?.text).toContain("PR #49319.");
  expect(merged?.text).toContain("example.com/…/receipt");
  expect(merged?.text).not.toContain("https://");
});

it("labels skipped Markdown headings and leading bold section labels", () => {
  const result = [
    "Fixed the reporting path.",
    "",
    "The opening gives the complete short outcome. ".repeat(20),
    "",
    "### What changed",
    "",
    "The old code emitted one notice for each turn. ".repeat(14),
    "",
    "**Verification:** The focused server tests ran. " + "Detailed logs are available. ".repeat(16),
    "",
    "### Follow-ups",
    "",
    "The full source thread has the open questions. ".repeat(16),
    "",
    "### Next",
    "",
    "The rollout waits on the final checks. ".repeat(10),
  ].join("\n");
  const merged = reportWithPreview(result);
  expect(merged?.text).toContain("[skipped: What changed · Verification · Follow-ups]");
});

it("includes all short turns in full while they fit the section", () => {
  const reports = Array.from({ length: 12 }, (_, i) => report(i, `**Full body ${i}.**`));
  const [merged] = coalesceInboxReports(reports);
  const detail = merged!.notification!.detail!;
  expect(detail).not.toContain("Earlier turns");
  expect(detail).not.toContain("←");
  expect(detail.match(/\*\*Full body \d+\.\*\*/gu)).toEqual(
    reports.map((_, i) => `**Full body ${i}.**`),
  );
});

it("stops filling full turns at the first one that does not fit", () => {
  const previous = `Previous opening. ${"Background detail. ".repeat(300)} Previous ending.`;
  const [merged] = coalesceInboxReports([
    report(0, "Short old result."),
    report(1, previous),
    report(2, "**Short latest result.**"),
  ]);
  const detail = merged!.notification!.detail!;
  const [earlier, full] = detail.split("> 00:02Z");
  expect(earlier).toContain("Short old result.");
  expect(earlier).toContain("Previous opening.");
  expect(earlier).toContain("Previous ending.");
  expect(earlier).not.toContain(previous);
  expect(full?.trim()).toBe("→ **Short latest result.**");
});

const promptMessage = (text: string) => ({
  text,
  createdBy: "user" as const,
  attachments: [],
});

it("removes harness context, attribution and hook lines from prompts", () => {
  const prompt = promptMessage(
    "[T3 Code: harness note]\n<system-reminder>internal reminder</system-reminder>\n" +
      "<t3_context>context payload</t3_context>\n<t3_session>session payload</t3_session>\n" +
      "[from: Ada | role: implementation]\n<stop-hook-output>log</stop-hook-output>\n" +
      "Stop hook success: hidden log\nReview the recovery path.",
  );
  expect(reportPromptPreview(prompt)).toBe("Review the recovery path.");
  expect(reportPromptPreview({ ...prompt, createdBy: "agent" })).toBe(
    "from Ada · Review the recovery path.",
  );
  expect(reportPromptPreview({ ...prompt, createdBy: "agent" }, { sender: "Maintainer" })).toBe(
    "from Maintainer · Review the recovery path.",
  );
});

it("keeps citation comments before the quote head and labels image attachments", () => {
  const text = "Never shown on their own: headings travel with the block because context matters.";
  const citation = serializeAssistantCitation({
    version: 1,
    environmentId: EnvironmentId.make("env"),
    threadId: ThreadId.make("reporter"),
    messageId: MessageId.make("quote"),
    text,
    start: 0,
    end: text.length,
    prefix: "",
    suffix: "",
    comment: "Are you sure about this?",
  });
  const image = { type: "image" } as OrchestrationV2ConversationMessage["attachments"][number];
  expect(reportPromptPreview({ ...promptMessage(citation), attachments: [image] })).toBe(
    'Are you sure about this? (re: "Never shown on their own: headings travel with the block…") [image]',
  );
});

it("uses short labels for scheduler, notices and delegated completions", () => {
  const base = promptMessage("Do not include raw trigger text");
  const scheduledTaskId = ScheduledTaskId.make("scheduled:01");
  expect(reportPromptPreview({ ...base, scheduledTaskId }, { schedule: "Run smoke test" })).toBe(
    "scheduled: Run smoke test",
  );
  expect(reportPromptPreview({ ...base, notification: report(1, "").notification })).toBe(
    "notice: Reporter finished",
  );
  expect(
    reportPromptPreview({
      ...base,
      delegatedCompletion: { parentRunId: RunId.make("parent"), generation: 1, taskIds: [] },
    }),
  ).toBe("notice: delegated task result");
});

it("uses separate prompt sizes for people and agents and pairs prompts with answers", () => {
  const long = "Prompt opening. " + "Unrelated details. ".repeat(200) + "Prompt ending.";
  const human = reportPromptPreview(promptMessage(long));
  const agent = reportPromptPreview(
    { ...promptMessage(long), createdBy: "agent" },
    { sender: "Ada" },
  );
  expect(human.length).toBeGreaterThan(600);
  expect(human.length).toBeLessThanOrEqual(1_000);
  expect(agent).toContain("from Ada · Prompt opening.");
  expect(agent.length).toBeLessThanOrEqual(300);
  for (const prompt of [human, agent]) expect(prompt).toContain("Prompt ending.");

  const addPrompt = (
    entry: OrchestrationV2ConversationMessage,
    preview: string,
    agent: boolean,
  ) => ({
    ...entry,
    text: entry.text.replace(
      "\n\nIts final message:",
      reportPromptLine({ preview, agent }) + "\n\nIts final message:",
    ),
  });
  const previous = addPrompt(report(0, "Earlier answer."), human, false);
  const latest = addPrompt(report(1, fullBudgetResult), agent, true);
  const [merged] = coalesceInboxReports([previous, latest]);
  expect(merged?.text).toMatch(
    /00:00Z  ← Prompt opening\..{1,600}Prompt ending\.  \n→ Earlier answer\./u,
  );
  expect(merged?.text).toContain(`00:01Z  ← ${agent}  \n→ Latest stable result.`);
});

it("keeps an answer's read-tool reference and following paragraphs when the footer is absent", () => {
  const answer =
    "The review passed." +
    reportFullTurnPointer("threadId reporter") +
    "\n\nKeep the follow-up work paused.";
  const [merged] = coalesceInboxReports([report(0, answer), report(1, "Next answer.")]);
  expect(merged?.notification?.detail).not.toContain("Earlier turns");
  expect(merged?.notification?.detail?.replace(/^> ?/gmu, "")).toContain(answer);
});

it("describes a file-only prompt", () => {
  const attachment = {
    type: "file",
    name: "validation.md",
  } as OrchestrationV2ConversationMessage["attachments"][number];
  expect(reportPromptPreview({ ...promptMessage(""), attachments: [attachment] })).toBe(
    "[file: validation.md]",
  );
});

it("omits generated remote report links from a full answer", () => {
  const env = EnvironmentId.make("peer");
  const source = {
    kind: "reporting_thread" as const,
    childThreadId: ThreadId.make("reporter"),
    environmentId: env,
  };
  const remote = (index: number, answer: string) => {
    const entry = report(index, answer);
    return {
      ...entry,
      text:
        entry.text +
        "\n\nReporting thread " +
        formatThreadLink(
          {
            environmentId: env,
            threadId: source.childThreadId,
          },
          "Reporter",
        ),
      notification: { ...entry.notification!, source },
    };
  };
  const [merged] = coalesceInboxReports([remote(0, "Earlier answer."), remote(1, "Later answer.")]);
  expect(merged?.notification?.detail).toContain("Earlier answer.");
  expect(merged?.notification?.detail).toContain("Later answer.");
  expect(merged?.notification?.detail).not.toContain("Reporting thread");
});

it("folds passive FYIs into their reporter's entry in arrival order", () => {
  const passive = (index: number, text: string, sender: ThreadId) => ({
    ...report(index, ""),
    text,
    senderThreadId: sender,
    notification: undefined,
    creationSource: "mcp" as const,
  });
  const reporter = ThreadId.make("reporter");
  const other = passive(2, "Standalone FYI", ThreadId.make("another thread"));
  const first = report(0, "First answer.");
  const fyi = passive(1, "Build finished.", reporter);
  const latest = report(3, "Latest answer.");
  const urgent = report(4, "Urgent work stopped.", "cancelled");
  const ordinary = passive(5, "An ordinary steer", reporter);
  const delivered = coalesceInboxReports(
    [first, fyi, other, latest, urgent, ordinary],
    first.id,
    new Set([first.id, fyi.id, other.id, latest.id]),
  );
  expect(delivered).toHaveLength(4);
  expect([delivered[0], ...delivered.slice(2)]).toEqual([other, urgent, ordinary]);
  const combined = delivered[1]!;
  expect(combined.id).toBe(first.id);
  expect(combined.notification).toMatchObject({
    completedTurns: 2,
    fyiCount: 1,
    preview: "Latest answer.",
  });
  expect(combined.text).toContain("00:01Z  FYI: Build finished.");
  expect(combined.notification?.detail).toContain("00:01Z  **message:** Build finished.");
  for (const output of [combined.text, combined.notification?.detail]) {
    expect(output).toMatch(/00:01Z  (?:FYI:|\*\*message:\*\*) Build finished\./u);
    expect(output!.indexOf("First answer.")).toBeLessThan(output!.indexOf("Build finished."));
    expect(output!.indexOf("Build finished.")).toBeLessThan(output!.indexOf("Latest answer."));
    expect(output).not.toContain("Standalone FYI");
  }
});

it("keeps a linked FYI separate from a local reporter with the same thread ID", () => {
  const result = report(0, "Result.");
  const fyi = {
    ...report(1, ""),
    text: "Remote FYI",
    linkedSender: {
      environmentId: EnvironmentId.make("peer"),
      threadId: ThreadId.make("reporter"),
      title: "Remote reporter",
    },
    notification: undefined,
    creationSource: "mcp" as const,
  };
  expect(coalesceInboxReports([result, fyi], undefined, new Set([result.id, fyi.id]))).toEqual([
    result,
    fyi,
  ]);
});

it("delivers the whole earlier FYI in a large report", () => {
  const fyi = {
    ...report(0, ""),
    senderThreadId: ThreadId.make("reporter"),
    text: "Build summary. " + "Verbose build output. ".repeat(100) + "Check failed actions.",
    notification: undefined,
    creationSource: "mcp" as const,
  };
  const batch = [fyi, report(1, fullBudgetResult), report(2, fullBudgetResult)];
  const [merged] = coalesceInboxReports(batch, undefined, new Set(batch.map(({ id }) => id)));
  expect(merged?.notification?.fyiCount).toBe(1);
  expect(merged?.text).toContain("finished 2 turns and sent 1 FYI");
  const earlier = merged?.text.split("Earlier entries:\n")[1]?.split("\n\nFull entries:")[0];
  expect(earlier).toContain("00:00Z  FYI: Build summary.");
  expect(earlier).toContain("Check failed actions.");
  expect(earlier).toContain(fyi.text);
  expect(merged?.notification?.detail).toContain(fyi.text);
  expect(merged?.text).toContain(fyi.text);
});

it("renders an earlier FYI in full once between the surrounding turn results", () => {
  const fyi = {
    ...report(1, ""),
    senderThreadId: ThreadId.make("reporter"),
    creationSource: "mcp" as const,
    text: "FYI opening. " + "Build output. ".repeat(400) + "FYI ending.",
    notification: undefined,
  };
  const batch = [report(0, "Earlier answer."), fyi, report(2, fullBudgetResult)];
  const [merged] = coalesceInboxReports(batch, undefined, new Set(batch.map(({ id }) => id)));
  const detail = merged!.notification!.detail!;
  expect(detail.match(/FYI opening\./gu)).toHaveLength(1);
  expect(detail.indexOf("Earlier answer.")).toBeLessThan(detail.indexOf(fyi.text));
  expect(detail.indexOf(fyi.text)).toBeLessThan(detail.indexOf("Latest stable result."));
  expect(merged?.text).toContain(fyi.text);
});

it.each([1, 3])(
  "positions a report at its last item relative to an unrelated FYI at %s",
  (otherIndex) => {
    const first = report(0, "First.");
    const latest = report(2, "Latest.");
    const other = {
      ...report(otherIndex, ""),
      creationSource: "mcp" as const,
      senderThreadId: ThreadId.make("another thread"),
      notification: undefined,
      text: "Unrelated FYI.",
    };
    const last = {
      ...report(4, ""),
      creationSource: "mcp" as const,
      senderThreadId: ThreadId.make("reporter"),
      notification: undefined,
      text: "Follow-up from reporter.",
    };
    expect(
      coalesceInboxReports(
        [latest, other, first],
        undefined,
        new Set([first.id, other.id, latest.id]),
      ).map(({ id }) => id),
    ).toEqual(otherIndex === 1 ? [other.id, latest.id] : [latest.id, other.id]);
    expect(
      coalesceInboxReports(
        [latest, other, first, last],
        undefined,
        new Set([first.id, other.id, latest.id, last.id]),
      ).map(({ id }) => id),
    ).toEqual([other.id, latest.id]);
  },
);

it("delivers the whole message when a long FYI arrives last", () => {
  const fyi = {
    ...report(1, ""),
    senderThreadId: ThreadId.make("reporter"),
    creationSource: "mcp" as const,
    text: "Deployment details. " + "Keep the complete command output. ".repeat(200) + "Last line.",
    notification: undefined,
  };
  const batch = [fyi, report(0, fullBudgetResult)];
  const [merged] = coalesceInboxReports(batch, undefined, new Set(batch.map(({ id }) => id)));
  const detail = merged!.notification!.detail!;
  expect(merged?.text).toContain(fyi.text);
  expect(detail).toContain(fyi.text);
  expect(detail.indexOf("00:00Z")).toBeLessThan(detail.indexOf(fyi.text));
  expect(detail.match(/Deployment details\./gu)).toHaveLength(1);
});

it("sorts within a boundary batch without moving a standalone queued command", () => {
  const offer = (index: number, batchable: boolean) => {
    const message = report(index, "");
    return {
      id: `offer-0-0-0-${index}` as const,
      queuedRunId: RunId.make(`run:${index}`),
      messageId: message.id,
      createdAt: message.createdAt,
      text: batchable ? `Message ${index}` : "/review",
      attachments: [],
      createdBy: "agent" as const,
      creationSource: "mcp" as const,
      ...(batchable ? { batchable: true as const } : {}),
    };
  };
  const groups = groupAgentReportOffers([
    offer(4, true),
    offer(2, true),
    offer(0, false),
    offer(1, true),
  ]);
  expect(groups.map(({ offers }) => offers.map(({ text }) => text))).toEqual([
    ["Message 2", "Message 4"],
    ["/review"],
    ["Message 1"],
  ]);
});

it("leaves a non-FYI agent message between its reporter's turns as a standalone entry", () => {
  const message = {
    ...report(1, ""),
    notification: undefined,
    senderThreadId: ThreadId.make("reporter"),
    creationSource: "mcp" as const,
    text: "Standalone queued message.",
  };
  const [merged, standalone] = coalesceInboxReports([
    report(0, "Earlier."),
    message,
    report(2, "Later."),
  ]);
  expect(standalone).toBe(message);
  expect(merged?.notification?.completedTurns).toBe(2);
  expect(merged?.notification?.fyiCount).toBeUndefined();
  expect(merged?.text).not.toContain(message.text);
});

it("orders inbox context before an agent lead and keeps batched prompts in send order", () => {
  const prompt = (index: number, text: string) => ({
    ...report(index, ""),
    notification: undefined,
    senderThreadId: ThreadId.make("reporter"),
    creationSource: "mcp" as const,
    text,
  });
  const earlierPrompt = prompt(1, "An earlier queued prompt.");
  const lead = prompt(2, "The agent lead.");
  const lateFyi = prompt(4, "A late FYI.");
  const laterPrompt = prompt(5, "A later queued prompt.");
  const earlierReport = report(0, "Earlier.");
  const laterReport = report(3, "Later.");
  const delivered = coalesceInboxReports(
    [lead, earlierReport, earlierPrompt, laterReport, lateFyi, laterPrompt],
    lead.id,
    new Set([earlierReport.id, laterReport.id, lateFyi.id]),
  );
  expect(delivered[0]?.notification).toMatchObject({ completedTurns: 2, fyiCount: 1 });
  expect(delivered.slice(1)).toEqual([earlierPrompt, lead, laterPrompt]);
});

it("delivers multiple standalone FYIs from one sender in full and as one receipt", () => {
  const message = (index: number, text: string): OrchestrationV2ConversationMessage => ({
    ...report(index, ""),
    text,
    senderThreadId: ThreadId.make("sender"),
    creationSource: "mcp" as const,
    notification: undefined,
  });
  const first = message(1, "An FYI with details. ".repeat(250));
  const second = message(2, "Check the receipt when you next work here.");
  const deliveredAt = DateTime.makeUnsafe(Date.UTC(2026, 0, 1, 0, 5));
  const [merged, extra] = coalesceInboxReports(
    [second, first],
    first.id,
    new Set([first.id, second.id]),
    { deliveredAt, senderTitles: new Map([[ThreadId.make("sender"), "Dailies coordinator"]]) },
  );
  expect(extra).toBeUndefined();
  expect(merged?.id).toBe(first.id);
  expect(merged?.notification).toMatchObject({
    fyiCount: 2,
    inboxDeliveredAt: deliveredAt,
    inboxEntries: [
      { kind: "fyi", messageId: first.id, sentAt: first.createdAt, text: first.text },
      { kind: "fyi", messageId: second.id, sentAt: second.createdAt, text: second.text },
    ],
    source: { kind: "agent_fyi", threadId: first.senderThreadId },
  });
  expect(merged?.text).toContain("[T3 Code: Dailies coordinator sent 2 FYIs.]");
  expect(merged?.text).toContain("00:01Z (4 min earlier)  FYI:");
  expect(merged?.text).toContain("00:02Z (3 min earlier)  FYI:");
  expect(merged?.text).toContain(first.text);
  expect(merged?.notification?.detail).toContain(first.text);
  expect(merged?.text).toContain(second.text);
  expect(merged!.text.indexOf(first.text)).toBeLessThan(merged!.text.indexOf(second.text));
});

it("keeps waking reports separate from the same sender's passive entry", () => {
  const earlier = report(0, "Earlier passive result.");
  const waking = report(1, "A report that explicitly wakes its owner.");
  const later = report(2, "Later passive result.");
  const delivered = coalesceInboxReports(
    [earlier, waking, later],
    waking.id,
    new Set([earlier.id, later.id]),
  );
  expect(delivered).toHaveLength(2);
  expect(delivered[0]?.notification?.completedTurns).toBe(2);
  expect(delivered[1]).toBe(waking);
});
