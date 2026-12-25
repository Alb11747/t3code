import { useAtomValue } from "@effect/atom-react";
import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import { atomCommandFailureMessage } from "@t3tools/client-runtime/state/runtime";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { useGT, useMessages } from "gt-react";
import { create } from "zustand";

import { useStableCallback } from "../../hooks/useStableCallback";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import type { Thread } from "../../types";
import { toastManager } from "../ui/toast";

interface RequestedSuggestion {
  /** The turn it was asked after. A newer or undone turn makes it stale. */
  readonly turn: string;
  /** Null while the model works. */
  readonly text: string | null;
  readonly stop: () => void;
}

/** Kept outside the composer and by thread, so an answer always belongs to the thread that asked. */
const useStore = create<{ readonly byThread: Readonly<Record<string, RequestedSuggestion>> }>(
  () => ({ byThread: {} }),
);

const read = (threadKey: string) => useStore.getState().byThread[threadKey];

function write(threadKey: string, entry: RequestedSuggestion | null) {
  useStore.setState(({ byThread }) => {
    const { [threadKey]: _previous, ...rest } = byThread;
    return { byThread: entry === null ? rest : { ...rest, [threadKey]: entry } };
  });
}

/**
 * The next prompt the user asked for. The composer only ever shows it as its placeholder, which an
 * empty draft alone has, so an answer cannot replace typed text.
 */
export function useRequestedPromptSuggestion(input: {
  readonly threadRef: ScopedThreadRef;
  readonly latestRun: Thread["latestRun"] | undefined;
  readonly hidden: boolean;
  /** False while the composer could not show a suggestion, such as during a turn. */
  readonly canOffer: boolean;
  readonly hasDraft: () => boolean;
  readonly focusComposer: () => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const { threadRef, latestRun } = input;
  const { environmentId, threadId } = threadRef;
  const threadKey = scopedThreadKey(threadRef);
  const turn = latestRun ? `${latestRun.runId}:${latestRun.status}` : "";
  const entry = useStore((state) => state.byThread[threadKey]);
  const permitted = useAtomValue(
    serverEnvironment.requestPromptSuggestion.permissionAtom(environmentId),
  );
  const supported = useAtomValue(
    serverEnvironment.configValueAtom(environmentId),
    (config) => config?.environment.capabilities.promptSuggestionRequest === true,
  );
  const send = useAtomCommand(serverEnvironment.requestPromptSuggestion);

  const dismiss = useStableCallback(() => {
    read(threadKey)?.stop();
    write(threadKey, null);
  });
  const isOutdated = useStableCallback(
    (asked: { readonly threadKey: string; readonly turn: string }) =>
      asked.threadKey === threadKey && asked.turn !== turn,
  );
  const request = useStableCallback(() => {
    if (input.hasDraft()) return;
    const data = { threadRef };
    if (!input.canOffer) {
      toastManager.add({
        type: "info",
        title: gt`No prompt can be suggested right now`,
        data,
      });
      return;
    }
    input.focusComposer();
    const previous = read(threadKey);
    if (previous?.text === null && previous.turn === turn) return;
    previous?.stop();
    const controller = new AbortController();
    const pending = { turn, text: null, stop: () => controller.abort() };
    write(threadKey, pending);
    void send({ environmentId, input: { threadId } }, { signal: controller.signal }).then(
      (result) => {
        // Dismissed, or replaced by a later request.
        if (read(threadKey) !== pending) return;
        const text = result._tag === "Failure" ? null : result.value.text;
        write(threadKey, text === null ? null : { ...pending, text });
        // The user has moved on, so a missing answer is no news.
        if (isOutdated({ threadKey, turn })) return;
        if (result._tag === "Failure") {
          toastManager.add({
            type: "error",
            title: gt`Could not suggest a prompt`,
            description: atomCommandFailureMessage(result, m),
            data,
          });
        } else if (text === null) {
          toastManager.add({ type: "info", title: gt`No suggestion for the next prompt`, data });
        }
      },
    );
  });

  const current = input.canOffer && entry?.turn === turn ? entry : undefined;
  return {
    request: permitted && supported && !input.hidden ? request : null,
    pending: current?.text === null,
    suggestion: current?.text ?? null,
    dismiss,
  };
}
