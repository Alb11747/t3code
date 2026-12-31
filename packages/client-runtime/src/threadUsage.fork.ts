import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ThreadUsage } from "@t3tools/contracts/threadUsage.fork";
import * as Effect from "effect/Effect";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import { type M, msg } from "gt-i18n";

import { isThreadUsageCommand } from "./state/composerDispatch.ts";
import type { AtomCommand } from "./state/runtime.ts";

export const THREAD_USAGE_DESCRIPTION = msg(
  "Show tokens, API cost and plan estimates for this thread and its subagents",
);

// Limit the entire panel, including the fixed action row. Keep the read mounted
// but hide the report while the draft leaves too little room for Refresh and Close.
export function mobileUsagePanelLayout(input: {
  readonly screenHeight: number;
  readonly headerHeight: number;
  readonly keyboardHeight: number;
  readonly composerHeight: number;
  readonly gap: number;
}) {
  const available =
    input.screenHeight -
    input.headerHeight -
    input.keyboardHeight -
    input.composerHeight -
    2 * input.gap;
  return {
    maxHeight: Math.max(44, Math.min(Math.round(input.screenHeight * 0.4), available)),
    fits: available >= 44,
    dismissKeyboard: input.keyboardHeight > 0 && available < 44,
  };
}

export function mobileUsagePanelHeight(input: Parameters<typeof mobileUsagePanelLayout>[0]) {
  return mobileUsagePanelLayout(input).maxHeight;
}

// Never pass the reserved command to a provider or save it to the queue. If it shares
// the editor with other work, keep the entire draft available when the report closes.
export function threadUsageAction(
  text: string,
  editingQueuedMessage: boolean,
  hasOtherContent: boolean,
) {
  if (!isThreadUsageCommand(text)) return null;
  return editingQueuedMessage || hasOtherContent ? "preserve" : "consume";
}

// Each opening owns its read. Closing or switching threads detaches the reader, so a late
// answer can never replace another thread's report, even with the same ID on a linked host.
export function createThreadUsageRequest<E>(
  command: AtomCommand<
    { environmentId: EnvironmentId; input: { threadId: ThreadId } },
    ThreadUsage,
    E
  >,
  environmentId: EnvironmentId,
  threadId: ThreadId | null,
) {
  // Only the opening may yield keyboard focus to the report. Refocusing,
  // typing and temporarily hiding the card keep the same request and its read.
  let opening = true;
  return {
    environmentId,
    threadId,
    onPanelLayout(tooShortWithKeyboard: boolean, dismiss: () => void) {
      if (!opening) return;
      opening = false;
      if (tooShortWithKeyboard) dismiss();
    },
    atom: Atom.make((get) =>
      threadId === null
        ? Effect.succeed(null)
        : command.run(get.registry, { environmentId, input: { threadId } }),
    ),
  };
}

export type ThreadUsageRequest = ReturnType<typeof createThreadUsageRequest>;
export const noThreadUsageAccess = Atom.make(AsyncResult.initial<ThreadUsage | null>());

const estimate = new Intl.NumberFormat(undefined, { maximumSignificantDigits: 4 });
const tokens = (n: number) => n.toLocaleString();
const unavailable = "–";

type Section = { readonly title: string; readonly body: string };

// Single-column sections wrap on small displays. Only present the server's estimates, never
// infer prices or plan consumption from account readings or add cached tokens to input.
export function threadUsageSections(
  result: AsyncResult.AsyncResult<ThreadUsage | null, unknown>,
  allowed: boolean,
  m: M,
): Section[] {
  const notice = (body: string) => [{ title: "", body }];
  if (!allowed) return notice(m(msg("Thread read access required.")));
  if (result.waiting || result._tag === "Initial") return notice(m(msg("Loading…")));
  if (result._tag === "Failure") return notice(m(msg("Could not read thread usage.")));
  const data = result.value;
  if (
    !data ||
    (!data.total.measured &&
      !data.total.missing &&
      !data.remote &&
      !data.deletedWithoutReceipts &&
      !data.truncated)
  )
    return notice(m(msg("No usage yet.")));
  const total = data.total;
  const partial = m(msg("Partial"));
  function section(label: string, c: ThreadUsage["total"]): Section {
    const known = c.input + c.output;
    const price = (value: string, covered: number) =>
      !covered ? unavailable : covered < known ? value + " (" + partial + ")" : value;
    const incomplete = c.partial + c.missing + c.otherInput + c.otherOutput > 0 || c.unknownOther;
    return {
      title: incomplete ? label + " · " + partial : label,
      body: [
        m(msg("Input")) +
          " " +
          (c.measured && (!c.unknownInput || c.input) ? tokens(c.input) : unavailable) +
          " · " +
          m(msg("Output")) +
          " " +
          (c.measured && (!c.unknownOutput || c.output) ? tokens(c.output) : unavailable),
        m(msg("API USD")) + " " + price("$" + estimate.format(c.usd), c.priced),
        m(msg("Pro pp")) + " " + price(estimate.format(c.points), c.calibrated),
      ].join("\n"),
    };
  }
  const coverage = [
    tokens(total.measured) + " " + m(msg("measured turns")),
    tokens(total.partial) + " " + m(msg("partial")),
    tokens(total.missing) + " " + m(msg("unmeasured")),
  ].join(" · ");
  const notes = [coverage];
  if (data.deletedWithoutReceipts)
    notes.push(
      tokens(data.deletedWithoutReceipts) +
        " " +
        m(msg("deleted subagents have no retained usage receipts. Totals are partial.")),
    );
  if (data.truncated) notes.push(m(msg("Read limit reached. Totals are partial.")));
  if (data.remote)
    notes.push(
      tokens(data.remote) +
        " " +
        m(msg("tasks on another machine excluded. History before a move may also be missing.")),
    );
  const sections = [
    section(m(msg("This thread")), data.self),
    section(m(msg("Subagents")) + " (" + data.childCount + ")", data.descendants),
    section(m(msg("Total")), total),
    { title: m(msg("Lifetime on this machine")), body: notes.join("\n") },
  ];
  if (total.otherInput + total.otherOutput > 0 || total.unknownOther) {
    sections.push({
      title: m(msg("Claude native subagents and compaction, outside totals and unpriced")),
      body: [
        (total.unknownOther && !total.otherInput ? unavailable : tokens(total.otherInput)) +
          " " +
          m(msg("input")),
        (total.unknownOther && !total.otherOutput ? unavailable : tokens(total.otherOutput)) +
          " " +
          m(msg("output")),
        ...(total.unknownOther ? [partial] : []),
      ].join(" · "),
    });
  }
  const known = total.input + total.output;
  sections.push({
    title: m(msg("Estimates")),
    body: [
      m(msg("API-equivalent USD at standard base rates. Actual spend is not recorded.")),
      tokens(known - total.priced) + " " + m(msg("known tokens unpriced.")),
      m(
        msg(
          "Pro pp estimates percentage points of a Codex Pro week for calibrated models. Actual plan usage cannot be attributed to this thread. Dashes mean unavailable.",
        ),
      ),
      tokens(total.calibrated) + " / " + tokens(known) + " " + m(msg("known tokens covered.")),
    ].join("\n"),
  });
  return sections;
}
