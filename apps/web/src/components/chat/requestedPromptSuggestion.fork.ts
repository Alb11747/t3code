import { useAtomValue } from "@effect/atom-react";
import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import {
  createRequestedPromptSuggestions,
  promptSuggestionTurn,
} from "@t3tools/client-runtime/requested-prompt-suggestion";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { useGT, useMessages } from "gt-react";
import { useSyncExternalStore } from "react";

import { useStableCallback } from "../../hooks/useStableCallback";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import type { Thread } from "../../types";
import { toastManager } from "../ui/toast";

// Keep the offer available when the user returns to a thread.
const suggestions = createRequestedPromptSuggestions();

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
  const { environmentId } = threadRef;
  const threadKey = scopedThreadKey(threadRef);
  const turn = promptSuggestionTurn(latestRun);
  const entry = useSyncExternalStore(suggestions.subscribe, () =>
    suggestions.read(threadKey, turn),
  );
  const permitted = useAtomValue(
    serverEnvironment.requestPromptSuggestion.permissionAtom(environmentId),
  );
  const supported = useAtomValue(
    serverEnvironment.configValueAtom(environmentId),
    (config) => config?.environment.capabilities.promptSuggestionRequest === true,
  );
  const send = useAtomCommand(serverEnvironment.requestPromptSuggestion);

  const dismiss = useStableCallback(() => {
    suggestions.dismiss(threadKey);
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
    void suggestions.request(threadRef, turn, send, m).then((notice) => {
      if (notice && !isOutdated({ threadKey, turn })) toastManager.add({ ...notice, data });
    });
  });

  const current = input.canOffer ? entry : undefined;
  return {
    request: permitted && supported && !input.hidden ? request : null,
    pending: current?.text === null,
    suggestion: current?.text ?? null,
    dismiss,
  };
}
