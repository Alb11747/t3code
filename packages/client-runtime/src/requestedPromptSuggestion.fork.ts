import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { PromptSuggestionResult } from "@t3tools/contracts/promptAssist.fork";
import { msg, type M } from "gt-i18n";

import { scopedThreadKey } from "./environment/scoped.ts";
import { atomCommandFailureMessage, type AtomCommandResult } from "./state/runtime.ts";

export function promptSuggestionTurn(
  latestRun: { readonly runId: string; readonly status: string } | null | undefined,
) {
  return latestRun ? `${latestRun.runId}:${latestRun.status}` : "";
}

export interface MobilePromptSuggestion {
  readonly turn: string;
  readonly automatic: string | null;
}

/** Automatic predictions can be off or unavailable even when the user may request one. */
export interface MobileSuggestionInput {
  readonly offer: MobilePromptSuggestion | null | undefined;
  readonly supported: boolean | undefined;
  readonly connected: boolean;
  readonly available: boolean;
  readonly draft: string;
  readonly hasContent: boolean;
}

export function mobileSuggestionTurn(
  input: MobileSuggestionInput & {
    readonly permitted: boolean;
    readonly focused: boolean;
  },
) {
  return input.supported === true &&
    input.permitted &&
    input.connected &&
    input.focused &&
    input.available &&
    input.draft.length === 0 &&
    !input.hasContent
    ? (input.offer?.turn ?? null)
    : null;
}

interface RequestedSuggestion {
  readonly turn: string;
  /** Null while the model works. */
  readonly text: string | null;
  readonly stop: () => void;
}

type Send = (
  request: {
    environmentId: ScopedThreadRef["environmentId"];
    input: Pick<ScopedThreadRef, "threadId">;
  },
  options: { signal: AbortSignal },
) => Promise<AtomCommandResult<PromptSuggestionResult, unknown>>;

/** Only the empty composer reads a suggestion. A request never writes to a draft. */
export function createRequestedPromptSuggestions() {
  const entries = new Map<string, RequestedSuggestion>();
  const listeners = new Set<() => void>();
  const write = (key: string, entry: RequestedSuggestion | null) => {
    if (entry) entries.set(key, entry);
    else if (!entries.delete(key)) return;
    for (const listener of listeners) listener();
  };

  return {
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    read(key: string, turn: string | null) {
      const entry = entries.get(key);
      return entry?.turn === turn ? entry : undefined;
    },
    dismiss(key: string) {
      entries.get(key)?.stop();
      write(key, null);
    },
    async request(ref: ScopedThreadRef, turn: string, send: Send, m: M) {
      const key = scopedThreadKey(ref);
      const previous = entries.get(key);
      if (previous?.text === null && previous.turn === turn) return null;
      previous?.stop();
      const controller = new AbortController();
      const pending = { turn, text: null, stop: () => controller.abort() };
      write(key, pending);
      const result = await send(
        { environmentId: ref.environmentId, input: { threadId: ref.threadId } },
        { signal: controller.signal },
      );
      // Even an interrupted command can finish after dismissal or a replacement request.
      if (entries.get(key) !== pending) return null;
      const text = result._tag === "Failure" ? null : result.value.text?.trim() || null;
      write(key, text === null ? null : { ...pending, text });
      if (result._tag === "Failure") {
        return {
          type: "error" as const,
          title: m(msg("Could not suggest a prompt")),
          description: atomCommandFailureMessage(result, m),
        };
      }
      return text === null
        ? { type: "info" as const, title: m(msg("No suggestion for the next prompt")) }
        : null;
    },
  };
}
