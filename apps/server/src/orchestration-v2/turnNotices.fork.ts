import type { ProviderThreadId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ThreadNeedsAttention } from "@t3tools/contracts/threadNeedsAttention.fork";
import type {
  PreparedProviderTurnNotices,
  ProviderTurnNoticeInput,
} from "@t3tools/provider-core/server/ProviderAdapter";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import {
  readTurnUsageSnapshot,
  type UsageNoticeSnapshot,
} from "../usage/turnUsageReminder.fork.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import {
  formatCompactionReminder,
  prepareCompactionNotice,
} from "./Adapters/compactionReminder.fork.ts";
import { needsAttentionNotice } from "./ThreadNeedsAttention.fork.ts";

const CONTEXT_NOTICE_MIN_GROWTH_FRACTION = 0.1;
const USAGE_NOTICE_MIN_INTERVAL_MS = 15 * 60_000;
const USAGE_NOTICE_MIN_DELTA_PCT = 5;
const MAX_TRACKED_THREADS = 1_000;

interface ShownUsage {
  readonly at: number;
  readonly snapshot: UsageNoticeSnapshot;
}

interface ShownNotices {
  readonly context?: { readonly usedTokens: number | undefined };
  readonly usage?: ShownUsage;
  /** `at` of the mark the conversation already heard of. */
  readonly needsAttentionAt?: string;
}

function contextNotice(context: ProviderTurnNoticeInput, previous: ShownNotices["context"]) {
  const { usedTokens, threshold } = context;
  if (threshold === "off") return;
  const grew =
    usedTokens !== undefined &&
    (usedTokens >= threshold ||
      usedTokens - (previous?.usedTokens ?? 0) >= threshold * CONTEXT_NOTICE_MIN_GROWTH_FRACTION);
  if (previous === undefined || grew) {
    return formatCompactionReminder({ ...context, threshold });
  }
}

function usageNotice(snapshot: UsageNoticeSnapshot, previous: ShownUsage | undefined, now: number) {
  if (previous === undefined) return snapshot.text;
  const before = previous.snapshot.windows;
  let moved = false;
  for (const [key, window] of snapshot.windows) {
    const last = before.get(key);
    if (last === undefined || last.usedPercent >= 100 !== window.usedPercent >= 100) {
      return snapshot.text;
    }
    // A banked reset can start the new window before the old deadline.
    if (
      last.reset !== undefined &&
      window.reset !== undefined &&
      window.reset > last.reset &&
      window.usedPercent < last.usedPercent
    ) {
      return snapshot.text;
    }
    moved ||= Math.abs(last.usedPercent - window.usedPercent) >= USAGE_NOTICE_MIN_DELTA_PCT;
  }
  if (
    Array.from(before.values()).some(
      ({ reset }) => reset !== undefined && reset > previous.at && reset <= now,
    )
  ) {
    return snapshot.text;
  }
  if (moved && now - previous.at >= USAGE_NOTICE_MIN_INTERVAL_MS) return snapshot.text;
}

export function selectTurnNotices(
  context: ProviderTurnNoticeInput,
  snapshot: UsageNoticeSnapshot | undefined,
  now: number,
  previous: ShownNotices,
  needsAttention?: ThreadNeedsAttention | null,
  personalReply = false,
) {
  const attention =
    needsAttention && (personalReply || needsAttention.at !== previous.needsAttentionAt)
      ? needsAttention
      : undefined;
  const compaction = contextNotice(context, previous.context);
  const usage = snapshot === undefined ? undefined : usageNotice(snapshot, previous.usage, now);
  if (compaction === undefined && usage === undefined && attention === undefined) return;
  const shown: ShownNotices = {
    ...previous,
    ...(compaction === undefined ? {} : { context: { usedTokens: context.usedTokens } }),
    ...(usage === undefined || snapshot === undefined ? {} : { usage: { at: now, snapshot } }),
    ...(attention === undefined ? {} : { needsAttentionAt: attention.at }),
  };
  const notices = [
    compaction,
    usage,
    attention && needsAttentionNotice(attention.reason, personalReply),
  ];
  return { text: notices.filter((notice) => notice !== undefined).join("\n"), shown };
}

interface Conversation {
  readonly threadId: ThreadId;
  readonly providerThreadId: ProviderThreadId;
  readonly nativeThreadId: string | undefined;
}

export class TurnNotices extends Context.Reference<{
  readonly prepare: (
    conversation: Conversation,
    context: ProviderTurnNoticeInput,
    needsAttention?: ThreadNeedsAttention | null,
    personalReply?: boolean,
  ) => Effect.Effect<PreparedProviderTurnNotices | undefined>;
  readonly compacted: (
    threadId: ThreadId,
    providerThreadId: ProviderThreadId,
  ) => Effect.Effect<void>;
}>("t3/orchestration/TurnNotices", {
  defaultValue: () => ({
    prepare: (_conversation, context) => prepareCompactionNotice(context),
    compacted: () => Effect.void,
  }),
}) {}

export const layer = Layer.effect(
  TurnNotices,
  Effect.gen(function* () {
    const providers = yield* ProviderRegistry.ProviderRegistry;
    const sources = yield* UsageLimitSources.UsageLimitSources;
    const states = new Map<
      ThreadId,
      { readonly conversation: Conversation; shown: ShownNotices }
    >();

    return {
      prepare: Effect.fn("TurnNotices.prepare")(function* (conversation, context, mark, byUser) {
        const now = yield* Clock.currentTimeMillis;
        const snapshot = readTurnUsageSnapshot(
          yield* providers.getProviders,
          yield* sources.current,
          now,
        );
        const active = states.get(conversation.threadId);
        const state =
          active?.conversation.providerThreadId === conversation.providerThreadId &&
          active.conversation.nativeThreadId === conversation.nativeThreadId
            ? active
            : { conversation, shown: {} };
        const previous = state.shown;
        const prepared = selectTurnNotices(context, snapshot, now, previous, mark, byUser);
        if (prepared === undefined) return;
        states.delete(conversation.threadId);
        states.set(conversation.threadId, state);
        if (states.size > MAX_TRACKED_THREADS) {
          const oldest = states.keys().next().value;
          if (oldest !== undefined) states.delete(oldest);
        }
        return {
          text: prepared.text,
          markSubmitted: Effect.sync(() => {
            if (states.get(conversation.threadId) === state && state.shown === previous) {
              state.shown = prepared.shown;
            }
          }),
        };
      }),
      compacted: Effect.fn("TurnNotices.compacted")((threadId, providerThreadId) =>
        Effect.sync(() => {
          if (states.get(threadId)?.conversation.providerThreadId === providerThreadId) {
            states.delete(threadId);
          }
        }),
      ),
    };
  }),
);
