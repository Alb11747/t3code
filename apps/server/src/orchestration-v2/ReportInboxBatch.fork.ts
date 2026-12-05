import {
  isUrgentThreadNotice,
  type MessageId,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2InboxEntry,
  type OrchestrationV2Notification,
  type ThreadId,
} from "@t3tools/contracts";
import { messagingAge } from "@t3tools/shared/messagingTime";
import * as DateTime from "effect/DateTime";
import { collectAssistantCitations } from "@t3tools/shared/assistantCitations";
import { markdownFlowNodes } from "@t3tools/shared/markdownChunks";
import { formatThreadLink } from "@t3tools/shared/threadLinks";

export function inboxTextPreview(text: string | null | undefined): string | undefined {
  const line = text == null ? "" : previewLine(text);
  if (!line) return undefined;
  return line.length <= 160 ? line : `${line.slice(0, 159).replace(/[\uD800-\uDBFF]$/u, "")}…`;
}

const HUMAN_PROMPT_MARKER = "\n\nPrompt: ";
const AGENT_PROMPT_MARKER = "\n\nAgent prompt: ";
const FINAL_MESSAGE_MARKER = "\n\nIts final message:\n";
export function reportFullTurnPointer(address: string) {
  return "\n\nRead the full turn with t3_thread_read, " + address + ".";
}

function finalMessage(message: ReportMessage) {
  const at = message.text.indexOf(FINAL_MESSAGE_MARKER);
  const source = message.notification?.source;
  if (at === -1 || source?.kind !== "reporting_thread") return undefined;
  const remote = source.environmentId !== undefined;
  let body = message.text.slice(at + FINAL_MESSAGE_MARKER.length);
  if (remote) {
    const linkStart = body.lastIndexOf("\n\nReporting thread ");
    const href = formatThreadLink({
      environmentId: source.environmentId,
      threadId: source.childThreadId,
    }).slice(1, -1);
    const link = body.slice(linkStart);
    if (linkStart >= 0 && !link.trim().includes("\n") && link.includes(href)) {
      body = body.slice(0, linkStart);
    }
  }
  const pointer = reportFullTurnPointer(
    "threadId " +
      source.childThreadId +
      (remote ? " and the environmentId from the sender link" : ""),
  );
  const truncated = body.endsWith(pointer);
  return { text: truncated ? body.slice(0, -pointer.length) : body, truncated };
}

// Target a concise preview and spend more space on the turn's closing state.
const EARLIER_ANSWER_BUDGET = 450;
// Sizes from 1,581 real prompts sampled on 2026-12-05.
const HUMAN_PROMPT_EARLIER = 600;
const HUMAN_PROMPT_FULL = 1_000;
const AGENT_PROMPT_EARLIER = 150;
const AGENT_PROMPT_FULL = 300;
// Show just enough of the cited text to identify what the comment addresses.
const QUOTE_HEAD_BUDGET = 60;
// Include room for an ISO timestamp and the list marker.
const TURN_FRAME_BUDGET = 20;
const START_FRACTION = 0.4;
// A few thousand tokens per burst, similar to one avoided thread read in a large Opus context.
const EARLIER_SECTION_BUDGET = 10_000;
// Most full results fit and stay unchanged.
const FULL_TEXT_BUDGET = 4_000;
// A short cut adds more interruption than it saves.
const MINIMUM_ELISION_LENGTH = 100;
// Bound parsing work on very large final messages.
const BLOCK_PARSE_BUDGET = 16_000;
// Keep the identifying end of a link within a single preview.
const LINK_PREVIEW_BUDGET = 60;
// The skipped headings are a hint, not a second summary of the middle.
const SKIPPED_HEADINGS_BUDGET = 80;

const sentences = new Intl.Segmenter(undefined, { granularity: "sentence" });
type MarkdownBlock = ReturnType<typeof markdownFlowNodes>[number];
type PreviewSide = "start" | "end";

function previewLine(markdown: string) {
  return markdown
    .replace(/(\*\*|__)(?=\S)(.*?)\1/gsu, "$2")
    .replace(/(^|[^\p{L}\p{N}_])([*_])(?=\S)([^*_\n]+?)\2(?=$|[^\p{L}\p{N}_])/gu, "$1$3")
    .trim()
    .replace(/\s+/gu, " ");
}

type PreviewNode = {
  readonly type: string;
  readonly url?: string;
  readonly position?: MarkdownBlock["position"] | undefined;
  readonly children?: ReadonlyArray<PreviewNode> | undefined;
};

function previewLink(url: string, label?: string) {
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    return label ?? url;
  }
  if (parsed.protocol !== "file:" && parsed.protocol !== "https:" && parsed.protocol !== "http:") {
    return label ?? url;
  }
  const segments = parsed.pathname.split("/").filter(Boolean);
  const basename = segments.at(-1) ?? "";
  const tail = basename + parsed.hash;
  const location =
    parsed.protocol === "file:"
      ? segments.slice(-2).join("/") + parsed.hash
      : [parsed.host, segments.length > 1 ? "…" : "", tail].filter(Boolean).join("/");
  const shown =
    !label || label === url || (parsed.protocol === "file:" && label === basename)
      ? location
      : tail && label.includes(tail)
        ? label
        : label + " (" + location + ")";
  if (shown.length <= LINK_PREVIEW_BUDGET) return shown;
  const head = Math.floor(LINK_PREVIEW_BUDGET / 2);
  return shown.slice(0, head) + "…" + shown.slice(head + 1 - LINK_PREVIEW_BUDGET);
}

function previewMarkdown(markdown: string) {
  const edits: Array<{ start: number; end: number; value: string }> = [];
  const visit = (node: PreviewNode, parent?: string) => {
    const start = node.position?.start.offset;
    const end = node.position?.end.offset;
    if (start === undefined || end === undefined) return;
    if (node.type === "thematicBreak") {
      edits.push({ start, end, value: "" });
      return;
    }
    if (node.type === "list" && parent === "listItem") {
      const lineEnd = markdown.indexOf("\n", start);
      const keptEnd = lineEnd === -1 ? end : Math.min(lineEnd, end);
      if (keptEnd < end) edits.push({ start: keptEnd, end, value: "" });
      for (const item of node.children?.slice(0, 1) ?? []) {
        for (const child of item.children ?? []) {
          if ((child.position?.end.offset ?? Infinity) <= keptEnd) visit(child, item.type);
        }
      }
      return;
    }
    const first = node.children?.[0]?.position?.start.offset;
    const last = node.children?.at(-1)?.position?.end.offset;
    if (node.type === "link" && node.url !== undefined) {
      const label =
        first === undefined || last === undefined
          ? undefined
          : previewLine(markdown.slice(first, last));
      edits.push({ start, end, value: previewLink(node.url, label) });
      return;
    }
    for (const child of node.children ?? []) visit(child, node.type);
  };
  for (const block of excerptBlocks(markdown)) visit(block);
  return edits
    .toSorted((a, b) => b.start - a.start)
    .reduce(
      (text, { start, end, value }) => text.slice(0, start) + value + text.slice(end),
      markdown,
    )
    .replace(/(?:https?:|file:)\/\/[^\s<>()]+/giu, (url) => previewLink(url))
    .trim();
}

function proseCut(text: string, threshold: number, side: PreviewSide) {
  if (side === "start") {
    let end = 0;
    for (const { index, segment } of sentences.segment(text)) {
      if (index + segment.length > threshold) break;
      end = index + segment.length;
    }
    if (end > 0) return end;
    const chunk = text.slice(0, threshold).replace(/[\uD800-\uDBFF]$/u, "");
    const boundary = chunk.search(/\s+\S*$/u);
    return boundary > 0 && !/\s/u.test(text[threshold] ?? "") ? boundary : chunk.length;
  }
  for (const { index } of sentences.segment(text)) {
    if (index >= threshold) return index;
  }
  const boundary = text.slice(threshold).search(/\s/u);
  if (boundary >= 0 && !/\s/u.test(text[threshold - 1] ?? "")) return threshold + boundary + 1;
  return threshold + (/^[\uDC00-\uDFFF]/u.test(text.slice(threshold)) ? 1 : 0);
}

function avoidSplitEmphasis(block: PreviewNode, cut: number, side: PreviewSide): number {
  for (const child of block.children ?? []) {
    const start = child.position?.start.offset;
    const end = child.position?.end.offset;
    if (start === undefined || end === undefined || cut <= start || cut >= end) continue;
    if (child.type === "emphasis" || child.type === "strong") {
      return side === "start" ? start : end;
    }
    return avoidSplitEmphasis(child, cut, side);
  }
  return cut;
}

function markdownCut(
  text: string,
  blocks: ReadonlyArray<MarkdownBlock>,
  length: number,
  side: PreviewSide,
) {
  const threshold =
    side === "start" ? Math.min(length, text.length) : Math.max(0, text.length - length);
  const block = blocks.find(
    (candidate) =>
      (candidate.position?.start.offset ?? Infinity) < threshold &&
      (candidate.position?.end.offset ?? -1) > threshold,
  );
  const opening = block?.position?.start.offset;
  const closing = block?.position?.end.offset;
  if (block === undefined || opening === undefined || closing === undefined) {
    const previous = blocks.findLast(
      (candidate) => (candidate.position?.end.offset ?? Infinity) <= threshold,
    );
    const headingCut =
      side === "start" && previous?.type === "heading"
        ? previous.position?.start.offset
        : undefined;
    return {
      cut: headingCut ?? (blocks.length === 0 ? proseCut(text, threshold, side) : threshold),
      header: "",
      block,
    };
  }
  const previous = blocks[blocks.indexOf(block) - 1];
  const headingStart = previous?.type === "heading" ? previous.position?.start.offset : undefined;
  const fallback = side === "start" ? (headingStart ?? opening) : closing;
  if (block.type === "heading") return { cut: fallback, header: "", block };
  const heading =
    side === "end" && previous?.type === "heading" && headingStart !== undefined
      ? text.slice(headingStart, opening).trimEnd() + "\n"
      : "";
  if (block.type === "list" || block.type === "table") {
    const tableHeading =
      block.type === "table" ? block.children[0]?.position?.end.offset : undefined;
    const header =
      side === "end" && tableHeading !== undefined
        ? heading + text.slice(opening, tableHeading) + "\n"
        : heading;
    const boundaries = block.children.flatMap((item) => {
      const boundary = item.position?.[side === "start" ? "end" : "start"].offset;
      if (boundary === undefined) return [];
      return side === "start"
        ? boundary <= threshold
          ? [boundary]
          : []
        : boundary >= threshold + header.length
          ? [boundary]
          : [];
    });
    const cut = (side === "start" ? boundaries.at(-1) : boundaries[0]) ?? fallback;
    return { cut, header: cut === fallback ? "" : header, block };
  }
  if (block.type === "code") {
    const lineBreak =
      side === "start"
        ? text.lastIndexOf("\n", threshold)
        : text.indexOf("\n", threshold + heading.length - 1);
    return {
      cut:
        lineBreak > opening && lineBreak < closing
          ? lineBreak + (side === "end" ? 1 : 0)
          : fallback,
      header: side === "end" && lineBreak > opening && lineBreak < closing ? heading : "",
      block,
    };
  }
  const prose =
    opening +
    proseCut(
      text.slice(opening, closing),
      Math.min(closing, threshold + heading.length) - opening,
      side,
    );
  const cut = avoidSplitEmphasis(block, prose, side);
  return {
    cut: cut === opening && side === "start" ? fallback : cut,
    header: cut >= closing ? "" : heading,
    block,
  };
}

function skippedHeadingMarker(
  text: string,
  blocks: ReadonlyArray<MarkdownBlock>,
  start: number,
  end: number,
  retainedHeader: string,
  fallback: string,
) {
  const names = blocks.flatMap((block) => {
    const label =
      block.type === "heading"
        ? block
        : block.type === "paragraph" && block.children[0]?.type === "strong"
          ? block.children[0]
          : undefined;
    const a = label?.position?.start.offset;
    const b = label?.position?.end.offset;
    if (a === undefined || b === undefined || a < start || b > end) return [];
    const raw = text.slice(a, b);
    if (block.type === "heading" && retainedHeader.startsWith(raw + "\n")) return [];
    const name = previewLine(raw)
      .replace(/^#+\s*/u, "")
      .replace(/:\s*$/u, "");
    return name === "" ? [] : [name];
  });
  if (names.length === 0) return fallback;
  const included: string[] = [];
  for (const name of names) {
    const extra = names.length - included.length - 1;
    const suffix = extra === 0 ? "" : " · +" + extra;
    if ([...included, name].join(" · ").length + suffix.length > SKIPPED_HEADINGS_BUDGET) break;
    included.push(name);
  }
  const remaining = names.length - included.length;
  if (remaining > 0) included.push("+" + remaining);
  return " … [skipped: " + included.join(" · ") + "] … ";
}

function excerpt(
  text: string,
  blocks: ReadonlyArray<MarkdownBlock>,
  budget: number,
  marker: string,
  compact = false,
) {
  const size = compact
    ? (value: string) => previewLine(value).length
    : (value: string) => value.length;
  if (size(text) <= budget) return text;
  const offsets = compact
    ? [...text.matchAll(/\s+|\S/gu)].flatMap((match) =>
        Array.from(
          { length: /^\s/u.test(match[0]) ? 1 : match[0].length },
          (_, i) => match.index + i,
        ),
      )
    : undefined;
  const cut = (length: number, side: PreviewSide) => {
    const rendered = offsets === undefined ? text.length : offsets.length;
    const index = side === "start" ? Math.max(0, length) : Math.max(0, rendered - length);
    const raw = offsets === undefined ? index : (offsets[index] ?? text.length);
    return markdownCut(text, blocks, side === "start" ? raw : text.length - raw, side);
  };
  const range = (available: number) => {
    const initialStart = cut(Math.round(available * START_FRACTION), "start");
    const end = cut(available - size(text.slice(0, initialStart.cut)), "end");
    const start = cut(available - size(end.header + text.slice(end.cut)), "start");
    return { start, end };
  };
  const initial = range(budget - marker.length);
  const headings = ({ start, end }: ReturnType<typeof range>) =>
    skippedHeadingMarker(text, blocks, start.cut, end.cut, end.header, marker);
  const initialMarker = headings(initial);
  const reserved = " … [skipped: ] … ".length + SKIPPED_HEADINGS_BUDGET;
  const selected = initialMarker === marker ? initial : range(budget - reserved);
  const { start, end } = selected;
  const headingMarker = headings(selected);
  if (size(text.slice(start.cut, end.cut)) < MINIMUM_ELISION_LENGTH) return text;
  const header = end.block === start.block ? "" : end.header;
  const opening = text.slice(0, start.cut).trimEnd();
  const ending = (header + text.slice(end.cut)).trimStart();
  return opening + headingMarker + ending;
}

function excerptBlocks(result: string) {
  return result.length <= BLOCK_PARSE_BUDGET ? markdownFlowNodes(result) : [];
}

type PromptMessage = Pick<
  OrchestrationV2ConversationMessage,
  | "text"
  | "createdBy"
  | "attachments"
  | "context"
  | "notification"
  | "scheduledTaskId"
  | "delegatedCompletion"
>;

function promptExcerpt(text: string, budget: number) {
  return previewLine(excerpt(text, excerptBlocks(text), budget, " … ", true));
}

export function reportPromptPreview(
  message: PromptMessage,
  labels: { readonly sender?: string | undefined; readonly schedule?: string | undefined } = {},
) {
  if (message.scheduledTaskId !== undefined) {
    return promptExcerpt(
      "scheduled: " + (labels.schedule ?? message.scheduledTaskId),
      AGENT_PROMPT_EARLIER,
    );
  }
  if (message.delegatedCompletion !== undefined) return "notice: delegated task result";
  if (message.notification !== undefined && message.notification.source.kind !== "agent_fyi") {
    return promptExcerpt("notice: " + message.notification.summary, AGENT_PROMPT_EARLIER);
  }
  const body = message.text
    .replace(
      /<(system-reminder|t3_[\w-]+|context|context_[\w-]+|(?:[\w-]+-)?hook[_-][\w-]+)\b[^>]*>[\s\S]*?<\/\1\s*>/giu,
      "",
    )
    .replace(
      /^\s*(?:\[T3 Code:[^\r\n]*|\[from:[^\r\n]*|(?:[^\s]+ hook (?:success|error|output):)[^\r\n]*)\r?$/gimu,
      "",
    )
    .trim();
  const quoted = (citation: { readonly text: string; readonly comment?: string | undefined }) => {
    const clean = previewLine(citation.text);
    const head =
      clean.length > QUOTE_HEAD_BUDGET
        ? clean.slice(0, proseCut(clean, QUOTE_HEAD_BUDGET, "start")) + "…"
        : clean;
    return (citation.comment ? citation.comment.trim() + " " : "") + '(re: "' + head + '")';
  };
  const citations = collectAssistantCitations(body);
  const plain = citations.reduceRight(
    (text, entry) => text.slice(0, entry.start) + quoted(entry.citation) + text.slice(entry.end),
    body,
  );
  const references = (message.context?.records ?? []).flatMap((record) =>
    record.kind === "response" &&
    "citation" in record &&
    !citations.some((entry) => entry.citation.text === record.citation.text)
      ? [quoted(record.citation)]
      : [],
  );
  const attachments = message.attachments.map((attachment) =>
    attachment.type === "image" ? "[image]" : "[file: " + attachment.name + "]",
  );
  const headerSender = /^\s*\[from: ([^|\r\n]+) \|/imu.exec(message.text)?.[1]?.trim();
  const sender =
    message.createdBy === "agent"
      ? "from " + (labels.sender ?? headerSender ?? "agent") + " ·"
      : undefined;
  return promptExcerpt(
    [sender, previewMarkdown(plain), ...references, ...attachments].filter(Boolean).join("\n\n"),
    message.createdBy === "agent" ? AGENT_PROMPT_FULL : HUMAN_PROMPT_FULL,
  );
}

export function reportPromptLine(
  prompt: { readonly preview: string; readonly agent: boolean } | undefined,
) {
  if (!prompt?.preview) return "";
  return (prompt.agent ? AGENT_PROMPT_MARKER : HUMAN_PROMPT_MARKER) + prompt.preview;
}

function promptFromReport(message: ReportMessage, earlier = false) {
  const firstBreak = message.text.indexOf("\n\n");
  const human = firstBreak >= 0 && message.text.startsWith(HUMAN_PROMPT_MARKER, firstBreak);
  const markerLength = human
    ? HUMAN_PROMPT_MARKER.length
    : message.text.startsWith(AGENT_PROMPT_MARKER, firstBreak)
      ? AGENT_PROMPT_MARKER.length
      : 0;
  if (markerLength === 0) return undefined;
  const body = message.text.slice(firstBreak + markerLength).split("\n", 1)[0]!;
  const budget = human ? HUMAN_PROMPT_EARLIER : AGENT_PROMPT_EARLIER;
  if (!earlier || body.length <= budget) return body;
  const marker = / …(?: \[skipped: [^\]]+\] …)? /u.exec(body);
  if (marker === null) return promptExcerpt(body, budget);
  const startBudget = Math.round((budget - marker[0].length) * START_FRACTION);
  const head = body.slice(0, marker.index);
  const tail = body.slice(marker.index + marker[0].length);
  const headEnd = proseCut(head, startBudget, "start");
  const tailStart = proseCut(
    tail,
    Math.max(0, tail.length - (budget - marker[0].length - headEnd)),
    "end",
  );
  return head.slice(0, headEnd).trimEnd() + marker[0] + tail.slice(tailStart).trimStart();
}

function reportClock(message: ReportMessage, deliveredAt?: DateTime.Utc) {
  if (message.createdAt === undefined) return "??:??Z";
  const clock = inboxDeliveryClock(message.createdAt);
  if (deliveredAt === undefined) return clock;
  const age = messagingAge(message.createdAt.epochMilliseconds, deliveredAt.epochMilliseconds);
  return `${clock} (${age.value} ${age.unit} earlier)`;
}

function inboxDeliveryClock(deliveredAt: DateTime.Utc) {
  return DateTime.formatIso(deliveredAt).slice(11, 16) + "Z";
}

export function inboxDeliveryHeader(deliveredAt: DateTime.Utc) {
  return `[T3 Code: delivered ${inboxDeliveryClock(deliveredAt)}]`;
}

// Bound the provider header for sender titles loaded after queue sizing.
export const INBOX_SENDER_TITLE_CHARS = 120;

export function isInboxFyi(message: {
  readonly notification?: OrchestrationV2Notification | undefined;
  readonly creationSource: ReportMessage["creationSource"];
  readonly delegatedCompletion?: unknown;
}): boolean {
  return (
    message.notification?.source.kind === "agent_fyi" ||
    (message.notification === undefined &&
      message.creationSource === "mcp" &&
      message.delegatedCompletion === undefined)
  );
}

function reportTurnPrefix(message: ReportMessage, prompt?: string, deliveredAt?: DateTime.Utc) {
  return reportClock(message, deliveredAt) + (prompt ? "  ← " + prompt + "  \n" : "  ");
}

function reportEntryPrefix(
  message: ReportMessage,
  fyi: boolean,
  prompt?: string,
  deliveredAt?: DateTime.Utc,
) {
  return fyi
    ? reportClock(message, deliveredAt) + "  FYI: "
    : reportTurnPrefix(message, prompt, deliveredAt);
}

function earlierTurnLines(
  reports: ReadonlyArray<ReportMessage>,
  reserved: number,
  deliveredAt?: DateTime.Utc,
): ReadonlyArray<string | undefined> {
  const lines = reports.map((message) => {
    const prefix = reportTurnPrefix(message, promptFromReport(message, true), deliveredAt) + "→ ";
    const result = previewMarkdown(
      finalMessage(message)?.text || message.notification?.preview || "No final message preview.",
    );
    const blocks = excerptBlocks(result);
    const openingBudget = Math.round(EARLIER_ANSWER_BUDGET * START_FRACTION);
    const opening = result.slice(0, markdownCut(result, blocks, openingBudget, "start").cut);
    return {
      head:
        prefix +
        previewLine(
          result.length - opening.length < MINIMUM_ELISION_LENGTH ? result : opening + " …",
        ),
      full: prefix + previewLine(excerpt(result, blocks, EARLIER_ANSWER_BUDGET, " … ", true)),
    };
  });

  const newest = lines.at(-1);
  const budget = Math.min(
    Math.max(0, EARLIER_SECTION_BUDGET - reserved),
    Math.max(
      (newest?.full.length ?? 0) + 1,
      (EARLIER_ANSWER_BUDGET + HUMAN_PROMPT_EARLIER + TURN_FRAME_BUDGET) * lines.length +
        MINIMUM_ELISION_LENGTH,
    ),
  );
  const visible = lines.map(({ full }) => full);
  let size = visible.reduce((sum, line) => sum + line.length + 2, 0);
  if (size <= budget) return visible;

  const middle = Math.floor(lines.length * START_FRACTION);
  const middleFirst = lines
    .keys()
    .toArray()
    .toSorted((a, b) => Math.abs(a - middle) - Math.abs(b - middle));
  for (const index of middleFirst) {
    const line = lines[index]!;
    if (line.head.length >= line.full.length) continue;
    size -= line.full.length - line.head.length;
    visible[index] = line.head;
    if (size <= budget) return visible;
  }

  const omission = (count: number) => "+" + count + " turns (??:??Z–??:??Z)";
  const remaining = budget - omission(lines.length).length - 2;
  const oldest: string[] = [];
  const latest: string[] = [];
  let lower = 0;
  let upper = lines.length - 1;
  const take = (side: PreviewSide, allowance: number) => {
    let spent = 0;
    while (lower <= upper) {
      const line = lines[side === "start" ? lower : upper]!;
      const text = line.full.length + 2 <= allowance - spent ? line.full : line.head;
      const cost = text.length + 2;
      if (cost > allowance - spent) break;
      spent += cost;
      if (side === "start") {
        oldest.push(text);
        lower += 1;
      } else {
        latest.push(text);
        upper -= 1;
      }
    }
    return spent;
  };
  const spentOnOldest = take("start", Math.round(remaining * START_FRACTION));
  const spentOnLatest = take("end", remaining - spentOnOldest);
  take("start", remaining - spentOnOldest - spentOnLatest);
  return [
    ...oldest,
    ...Array.from({ length: upper - lower + 1 }, () => undefined),
    ...latest.reverse(),
  ];
}

function renderReportEntries(
  messages: ReadonlyArray<ReportMessage>,
  excerpts: ReadonlyArray<string | undefined>,
  fyiIds: ReadonlySet<MessageId>,
  forDisplay = false,
  deliveredAt?: DateTime.Utc,
) {
  const output: string[] = [];
  let omittedAt: number | undefined;
  const flushOmission = (until: number) => {
    if (omittedAt === undefined) return;
    const skipped = messages.slice(omittedAt, until);
    output.push(
      `+${skipped.length} turns (${reportClock(skipped[0]!)}–${reportClock(skipped.at(-1)!)})`,
    );
    omittedAt = undefined;
  };
  for (const [index, message] of messages.entries()) {
    const entry = fyiIds.has(message.id)
      ? reportClock(message, deliveredAt) +
        (forDisplay ? "  **message:** " : "  FYI: ") +
        message.text
      : excerpts[index];
    if (entry === undefined) {
      omittedAt ??= index;
      continue;
    }
    flushOmission(index);
    output.push(entry);
  }
  flushOmission(messages.length);
  return output;
}

export function capLatestReportResult(result: string, promptLength = 0): string {
  return fitLatestReportResult(result, FULL_TEXT_BUDGET - promptLength - TURN_FRAME_BUDGET);
}

function fitLatestReportResult(result: string, budget: number): string {
  if (result.length <= budget) return result;
  if (budget < MINIMUM_ELISION_LENGTH) return "Result available in the source thread.";
  return excerpt(result, excerptBlocks(result), budget, "\n\n… [truncated] …\n\n");
}

type ReportMessage = Pick<
  OrchestrationV2ConversationMessage,
  | "id"
  | "text"
  | "notification"
  | "senderThreadId"
  | "linkedSender"
  | "creationSource"
  | "createdBy"
  | "scheduledTaskId"
  | "delegatedCompletion"
> & {
  readonly createdAt: OrchestrationV2ConversationMessage["createdAt"] | undefined;
};

function reportTime(message: ReportMessage) {
  return message.createdAt === undefined ? "Time unknown" : DateTime.formatIso(message.createdAt);
}

export function compareInboxArrival(
  a: Pick<ReportMessage, "id" | "createdAt">,
  b: Pick<ReportMessage, "id" | "createdAt">,
) {
  if (a.createdAt === undefined || b.createdAt === undefined) return 0;
  // Stable sort retains committed order when the clock gives two messages the same time.
  return a.createdAt.epochMilliseconds - b.createdAt.epochMilliseconds;
}

function quoteEntries(entries: ReadonlyArray<string>) {
  return entries
    .map((entry) =>
      entry
        .split("\n")
        .map((line) => (line ? "> " + line : ">"))
        .join("\n"),
    )
    .join("\n\n");
}

export function fyiNotification(
  message: Pick<ReportMessage, "senderThreadId" | "linkedSender" | "text">,
  senderTitle?: string,
): OrchestrationV2Notification {
  return {
    source: {
      kind: "agent_fyi",
      threadId: message.linkedSender?.threadId ?? message.senderThreadId,
      environmentId: message.linkedSender?.environmentId,
    },
    outcome: "updated",
    summary: message.linkedSender?.title.trim() || senderTitle || message.senderThreadId || "FYI",
    detail: message.text,
    preview: inboxTextPreview(message.text),
  };
}

export function coalesceInboxReports<T extends ReportMessage>(
  messages: ReadonlyArray<T>,
  leadId?: MessageId,
  passiveIds?: ReadonlySet<MessageId>,
  options?: {
    readonly deliveredAt: DateTime.Utc;
    readonly senderTitles?: ReadonlyMap<ThreadId, string | undefined>;
  },
) {
  const deliveredAt = options?.deliveredAt;
  const byReporter = new Map<string, { messages: T[]; reports: T[] }>();
  const fyiIds = new Set<MessageId>();
  const byArrival = messages.toSorted(compareInboxArrival);
  const context: T[] = [];
  const prompts: T[] = [];
  for (const message of byArrival) {
    const source = message.notification?.source.kind;
    if (
      (message.notification === undefined || !isUrgentThreadNotice(message.notification)) &&
      (passiveIds?.has(message.id) ?? (source === "reporting_thread" || source === "agent_fyi"))
    )
      context.push(message);
    else prompts.push(message);
  }
  for (const message of context) {
    const notice = message.notification;
    const source = notice?.source;
    const report =
      source?.kind === "reporting_thread" &&
      notice?.outcome === "completed" &&
      notice.summary.endsWith(" finished");
    const fyi = isInboxFyi(message);
    const threadId = report
      ? source.childThreadId
      : fyi
        ? source?.kind === "agent_fyi"
          ? source.threadId
          : (message.linkedSender?.threadId ?? message.senderThreadId)
        : undefined;
    if (threadId === undefined && (!fyi || deliveredAt === undefined)) continue;
    const environmentId =
      report || source?.kind === "agent_fyi"
        ? source.environmentId
        : message.linkedSender?.environmentId;
    if (fyi) fyiIds.add(message.id);
    const key = JSON.stringify([
      environmentId,
      threadId,
      threadId === undefined ? message.id : null,
    ]);
    const group = byReporter.get(key) ?? { messages: [], reports: [] };
    group.messages.push(message);
    if (report) group.reports.push(message);
    byReporter.set(key, group);
  }

  const omitted = new Set<MessageId>();
  const merged = new Map<MessageId, T>();
  for (const group of byReporter.values()) {
    if (group.messages.length < 2 && deliveredAt === undefined) continue;
    const ordered = group.messages;
    const position = ordered.at(-1)!;
    if (group.reports.length === 0) {
      for (const earlier of ordered.slice(0, -1)) omitted.add(earlier.id);
      const anchor = ordered.find(({ id }) => id === leadId) ?? position;
      const text = ordered.map(
        (message) => `${reportClock(message, deliveredAt)}  FYI: ${message.text}`,
      );
      const detail = ordered.map(
        (message) => `${reportClock(message, deliveredAt)}  **message:** ${message.text}`,
      );
      const title =
        position.linkedSender?.title ||
        (position.senderThreadId === undefined
          ? undefined
          : options?.senderTitles?.get(position.senderThreadId));
      const agentTitle = title?.slice(0, INBOX_SENDER_TITLE_CHARS) || "This thread";
      merged.set(position.id, {
        ...anchor,
        notification: {
          ...fyiNotification(position, title),
          fyiCount: ordered.length,
          ...(deliveredAt === undefined
            ? {}
            : {
                inboxDeliveredAt: deliveredAt,
                inboxSentAt: position.createdAt,
                inboxEntries: ordered.map((entry) => ({
                  kind: "fyi" as const,
                  messageId: entry.id,
                  sentAt: entry.createdAt,
                  text: entry.text,
                })),
              }),
          detail: quoteEntries(detail),
        },
        text: [
          `[T3 Code: ${agentTitle} sent ${ordered.length} ${ordered.length === 1 ? "FYI" : "FYIs"}.]`,
          ...text,
        ].join("\n\n"),
      });
      continue;
    }
    if (ordered.length === 1 && deliveredAt !== undefined) {
      const notice = position.notification;
      if (notice === undefined) continue;
      const answer = finalMessage(position)?.text ?? notice.preview ?? position.text;
      const prompt = promptFromReport(position);
      merged.set(position.id, {
        ...position,
        notification: {
          ...notice,
          inboxSentAt: position.createdAt,
          inboxDeliveredAt: deliveredAt,
          inboxEntries: [
            {
              kind: "turn",
              messageId: position.id,
              sentAt: position.createdAt,
              prompt,
              text: answer,
            },
          ],
        },
        text: reportClock(position, deliveredAt) + "  " + position.text,
      });
      continue;
    }
    const latest = ordered.findLast((message) => !fyiIds.has(message.id))!;
    const notice = latest.notification!;
    if (notice.source.kind !== "reporting_thread") continue;
    const anchor = group.reports.find(({ id }) => id === leadId) ?? latest;
    const fyiCount = ordered.length - group.reports.length;
    for (const report of ordered) {
      if (report !== position) omitted.add(report.id);
    }
    const source = notice.source;
    const result = finalMessage(latest)?.text;
    const fullTurns: string[] = [];
    const fullEntries = new Map<MessageId, OrchestrationV2InboxEntry>();
    let remaining = FULL_TEXT_BUDGET;
    let firstFull = ordered.length;
    for (let i = ordered.length - 1; i >= 0; i--) {
      const report = ordered[i]!;
      const fyi = fyiIds.has(report.id);
      const final = fyi ? undefined : finalMessage(report);
      const body = fyi ? report.text : (final?.text ?? "No final message preview.");
      const isLatest = report === latest;
      const prompt = fyi ? undefined : promptFromReport(report);
      const answer = isLatest
        ? fitLatestReportResult(body, remaining - (prompt?.length ?? 0) - TURN_FRAME_BUDGET)
        : body;
      const arrow = /^(?:#{1,6} |[-*+] |\d+[.)] |```|~~~|[|>])/u.test(answer) ? "→\n\n" : "→ ";
      const entry =
        reportEntryPrefix(report, fyi, prompt, deliveredAt) + (fyi ? "" : arrow) + answer;
      const cost = entry.length + 2;
      if (!fyi && !isLatest && (cost > remaining || final?.truncated === true)) break;
      fullTurns.push(entry);
      if (!fyi)
        fullEntries.set(report.id, {
          kind: "turn",
          messageId: report.id,
          sentAt: report.createdAt,
          prompt,
          text: answer,
        });
      remaining -= cost;
      firstFull = i;
    }
    const earlier = ordered.slice(0, firstFull);
    const earlierMessages = earlier.filter(({ id }) => fyiIds.has(id));
    const reserved = earlierMessages.reduce(
      (cost, entry) => cost + entry.text.length + TURN_FRAME_BUDGET,
      0,
    );
    const earlierTurns = earlierTurnLines(
      earlier.filter(({ id }) => !fyiIds.has(id)),
      reserved,
      deliveredAt,
    );
    let turnIndex = 0;
    const earlierEntries = earlier.map(({ id }) =>
      fyiIds.has(id) ? undefined : earlierTurns[turnIndex++],
    );
    const earlierText = renderReportEntries(
      earlier,
      earlierEntries,
      fyiIds,
      false,
      deliveredAt,
    ).join("\n\n");
    fullTurns.reverse();
    const fullText = fullTurns.join("\n\n");
    const earlierLabel = fyiCount ? "Earlier entries" : "Earlier turns";
    const fullLabel = fyiCount ? "Full entries" : "Full turns";
    const detail = quoteEntries(
      renderReportEntries(ordered, [...earlierEntries, ...fullTurns], fyiIds, true, deliveredAt),
    );
    const inboxEntries: OrchestrationV2InboxEntry[] = [];
    let omittedAt: number | undefined;
    const flushOmission = (end: number) => {
      if (omittedAt === undefined) return;
      inboxEntries.push({
        kind: "omitted",
        messageId: ordered[omittedAt]!.id,
        text: `+${end - omittedAt} turns (${reportClock(ordered[omittedAt]!)}–${reportClock(ordered[end - 1]!)})`,
      });
      omittedAt = undefined;
    };
    if (deliveredAt !== undefined) {
      for (const [index, item] of ordered.entries()) {
        const fullEntry = fullEntries.get(item.id);
        const earlierEntry = earlierEntries[index];
        if (fyiIds.has(item.id)) {
          flushOmission(index);
          inboxEntries.push({
            kind: "fyi",
            messageId: item.id,
            sentAt: item.createdAt,
            text: item.text,
          });
        } else if (fullEntry !== undefined) {
          flushOmission(index);
          inboxEntries.push(fullEntry);
        } else if (earlierEntry !== undefined) {
          flushOmission(index);
          const prompt = promptFromReport(item, true);
          const prefix = reportTurnPrefix(item, prompt, deliveredAt) + "→ ";
          inboxEntries.push({
            kind: "turn",
            messageId: item.id,
            sentAt: item.createdAt,
            prompt,
            text: earlierEntry.slice(prefix.length),
          });
        } else {
          omittedAt ??= index;
        }
      }
      flushOmission(ordered.length);
    }
    merged.set(position.id, {
      ...anchor,
      notification: {
        ...notice,
        preview: notice.preview ?? inboxTextPreview(result),
        completedTurns: group.reports.length,
        ...(fyiCount ? { fyiCount } : {}),
        ...(deliveredAt === undefined
          ? {}
          : {
              inboxDeliveredAt: deliveredAt,
              inboxSentAt: position.createdAt,
              inboxEntries,
            }),
        detail,
      },
      text: [
        `[T3 Code: This reporting thread finished ${group.reports.length} ${group.reports.length === 1 ? "turn" : "turns"}${fyiCount ? ` and sent ${fyiCount} ${fyiCount === 1 ? "FYI" : "FYIs"}` : ""} from ${reportTime(ordered[0]!)} to ${reportTime(ordered.at(-1)!)}.]`,
        ...(earlierText ? [`${earlierLabel}:\n${earlierText}`] : []),
        `${fullLabel}:\n${fullText}`,
        `Read the full turns with t3_thread_read, threadId ${source.childThreadId}${source.environmentId === undefined ? "" : ` and environmentId ${source.environmentId}`}.`,
      ].join("\n\n"),
    });
  }
  return [
    ...context.flatMap((message) =>
      omitted.has(message.id) ? [] : [merged.get(message.id) ?? message],
    ),
    ...prompts,
  ];
}
