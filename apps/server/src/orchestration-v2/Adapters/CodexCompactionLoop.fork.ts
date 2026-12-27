/**
 * Fork: detects a Codex compaction loop (rules.md#compaction-loop). Codex can estimate a small
 * post-compaction context while its next real request is still near the window, for example when a
 * catalog miss sends every tool schema inline, so it compacts again on every step and drains quota.
 */

/** A request above this share of its effective window right after a compaction counts as bad. */
export const COMPACTION_LOOP_WINDOW_SHARE = 0.8;
/** Two bad compactions this close together are a loop. */
const COMPACTION_LOOP_INTERVAL_MS = 10 * 60 * 1000;

export const CODEX_COMPACTION_LOOP_CODE = "codex_compaction_loop";

/** The server's continuation after a verified check; also marked createdBy agent, source server. */
export const COMPACTION_LOOP_CONTINUATION_PREFIX = "compaction-loop-resume:";
export const COMPACTION_LOOP_CHECK_SIGNAL = "codex-compaction-loop-check";
export const COMPACTION_LOOP_RESULT_SIGNAL = "codex-compaction-loop-result";

/** A fixed prompt for `thread/sample`, which never executes tools. Its answer is discarded. */
export const COMPACTION_LOOP_SAMPLE_PROMPT = "Reply with the single word OK.";

/** Item types that carry no side effects of their own; anything else may be running a tool. */
const SIDE_EFFECT_FREE_ITEM_TYPES = new Set([
  "userMessage",
  "agentMessage",
  "reasoning",
  "plan",
  "contextCompaction",
  "hookPrompt",
]);

export const codexItemMayHaveSideEffects = (type: string) => !SIDE_EFFECT_FREE_ITEM_TYPES.has(type);

export interface CompactionLoopEvidence {
  readonly firstInputTokens: number;
  readonly secondInputTokens: number;
  readonly window: number;
  readonly intervalMs: number;
}

export type CompactionLoopSample =
  | { readonly kind: "ignored" }
  | { readonly kind: "measured"; readonly bad: boolean }
  | { readonly kind: "loop"; readonly evidence: CompactionLoopEvidence };

interface ThreadLoopState {
  /** A completed compaction still waiting for its first real request. */
  pending: { readonly itemId: string; readonly completedAtMs: number } | null;
  /** The previous compaction, when its first real request was bad. */
  lastBad: { readonly completedAtMs: number; readonly inputTokens: number } | null;
  readonly seenItems: Set<string>;
}

const SEEN_ITEMS_LIMIT = 16;

/** Per native thread, across turns: in-turn and cross-turn loops look the same to Codex. */
export function makeCompactionLoopTracker() {
  const threads = new Map<string, ThreadLoopState>();
  const stateFor = (threadId: string) => {
    let state = threads.get(threadId);
    if (state === undefined) {
      state = { pending: null, lastBad: null, seenItems: new Set() };
      threads.set(threadId, state);
    }
    return state;
  };
  return {
    compactionCompleted(
      threadId: string,
      itemId: string,
      completedAtMs: number,
      checkpoint?: {
        readonly startedAtMs: number;
        readonly beforeTokenCount: number | undefined;
        readonly afterTokenCount?: number;
      },
    ) {
      const state = stateFor(threadId);
      if (state.seenItems.has(itemId)) return;
      state.seenItems.add(itemId);
      if (state.seenItems.size > SEEN_ITEMS_LIMIT) {
        state.seenItems.delete(state.seenItems.values().next().value!);
      }
      // Codex 0.180 reports audio eviction as contextCompaction without a discriminator.
      // The December 26 edits took ~0.2s and retained over half the tokens. A real summary
      // can also install quickly in the background, so require both signals.
      if (
        checkpoint !== undefined &&
        completedAtMs >= checkpoint.startedAtMs &&
        completedAtMs - checkpoint.startedAtMs < 1_000 &&
        checkpoint.beforeTokenCount !== undefined &&
        checkpoint.beforeTokenCount > 0 &&
        checkpoint.afterTokenCount !== undefined &&
        checkpoint.afterTokenCount > checkpoint.beforeTokenCount / 2
      ) {
        return;
      }
      // A compaction that never got a real measurement breaks the chain of consecutive ones.
      if (state.pending !== null) state.lastBad = null;
      state.pending = { itemId, completedAtMs };
    },
    /** Only the first real request after each compaction counts; zero-input estimates do not. */
    tokenUsage(
      threadId: string,
      inputTokens: number,
      window: number | null | undefined,
    ): CompactionLoopSample {
      const state = threads.get(threadId);
      if (state?.pending == null || !(inputTokens > 0)) return { kind: "ignored" };
      const compaction = state.pending;
      state.pending = null;
      if (window == null || !(window > 0)) {
        state.lastBad = null;
        return { kind: "ignored" };
      }
      const bad = inputTokens > COMPACTION_LOOP_WINDOW_SHARE * window;
      if (!bad) {
        state.lastBad = null;
        return { kind: "measured", bad };
      }
      const previous = state.lastBad;
      const intervalMs =
        previous === null ? Infinity : compaction.completedAtMs - previous.completedAtMs;
      if (previous !== null && intervalMs >= 0 && intervalMs <= COMPACTION_LOOP_INTERVAL_MS) {
        state.lastBad = null;
        return {
          kind: "loop",
          evidence: {
            firstInputTokens: previous.inputTokens,
            secondInputTokens: inputTokens,
            window,
            intervalMs,
          },
        };
      }
      state.lastBad = { completedAtMs: compaction.completedAtMs, inputTokens };
      return { kind: "measured", bad };
    },
    forget(threadId: string) {
      threads.delete(threadId);
    },
  };
}

export type CompactionLoopTracker = ReturnType<typeof makeCompactionLoopTracker>;

export function compactionLoopFailureMessage(evidence: CompactionLoopEvidence): string {
  const share = (tokens: number) => `${Math.round((tokens / evidence.window) * 100)}%`;
  return [
    "Codex is stuck in a compaction loop: after two compactions",
    `${Math.round(evidence.intervalMs / 1000)} seconds apart, its next real requests still used`,
    `${evidence.firstInputTokens} and ${evidence.secondInputTokens} of ${evidence.window} tokens`,
    `(${share(evidence.firstInputTokens)} and ${share(evidence.secondInputTokens)}).`,
    "T3 Code stopped the turn and holds this thread's queue. It checks the reloaded context once",
    "and continues only if the next request is back to a normal size; otherwise Resume or send a",
    "message when ready. A paused Codex goal stays paused.",
  ].join(" ");
}

export interface CodexCatalogModel {
  readonly contextWindow: number;
  readonly effectiveWindow: number;
  readonly toolMode: string | null;
  readonly supportsSearchTool: boolean | null;
  readonly useResponsesLite: boolean | null;
}

const isRecord = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value);

/**
 * The model's entry in Codex's effective catalog (`model_catalog_json` or `models_cache.json`), as
 * Codex sizes it: the configured window override or the catalog window, times the effective share.
 * Undefined when the model is missing, which means Codex would fall back to generic metadata.
 */
export function codexCatalogModel(
  catalog: unknown,
  model: string,
  configuredContextWindow?: unknown,
): CodexCatalogModel | undefined {
  const models = isRecord(catalog) ? catalog.models : undefined;
  if (!Array.isArray(models)) return undefined;
  const entry = models.find((candidate) => isRecord(candidate) && candidate.slug === model);
  if (!isRecord(entry)) return undefined;
  const override =
    typeof configuredContextWindow === "number" && configuredContextWindow > 0
      ? configuredContextWindow
      : undefined;
  const contextWindow =
    override ?? (typeof entry.context_window === "number" ? entry.context_window : undefined);
  if (contextWindow === undefined || !(contextWindow > 0)) return undefined;
  const percent =
    typeof entry.effective_context_window_percent === "number"
      ? entry.effective_context_window_percent
      : 95;
  return {
    contextWindow,
    // Codex multiplies in integers and truncates.
    effectiveWindow: Math.floor((contextWindow * percent) / 100),
    toolMode: typeof entry.tool_mode === "string" ? entry.tool_mode : null,
    supportsSearchTool:
      typeof entry.supports_search_tool === "boolean" ? entry.supports_search_tool : null,
    useResponsesLite:
      typeof entry.use_responses_lite === "boolean" ? entry.use_responses_lite : null,
  };
}

/**
 * Why the catalog's tool metadata is not trustworthy, or undefined when it is. Unknown flags mean
 * generic metadata; Astra models need search, code mode and Responses Lite to keep tool schemas
 * out of every request, which is how the catalog miss in openai/codex#54878 looked.
 */
export function codexCatalogToolsInvalid(
  model: string,
  entry: CodexCatalogModel,
): string | undefined {
  if (
    entry.toolMode === null ||
    entry.supportsSearchTool === null ||
    entry.useResponsesLite === null
  ) {
    return `The catalog entry for ${model} lacks tool metadata`;
  }
  if (
    /astra/u.test(model) &&
    (entry.toolMode !== "code_mode_only" || !entry.supportsSearchTool || !entry.useResponsesLite)
  ) {
    return `The catalog entry for ${model} lacks the tool support Astra needs`;
  }
  return undefined;
}
