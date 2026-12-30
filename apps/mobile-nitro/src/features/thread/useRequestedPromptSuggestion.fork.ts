import { useAtomValue } from "@effect/atom-react";
import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import {
  createRequestedPromptSuggestions,
  mobileSuggestionTurn,
  type MobileSuggestionInput,
} from "@t3tools/client-runtime/requested-prompt-suggestion";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { useLayoutEffect, useState, useSyncExternalStore } from "react";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import { useNavigation } from "nitro-ui-navigation";

import { useMessages } from "../../i18n/messages.ts";
import { useIsFocused } from "../../lib/screenState.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { serverEnvironment } from "../../state/server.ts";
import { showAlert } from "../../ui/uikit.ts";
import { useHardwareKeyboardCommand } from "../keyboard/hardwareKeyboardCommands.ts";

export function useRequestedPromptSuggestion(
  input: MobileSuggestionInput & {
    readonly threadRef: ScopedThreadRef;
    readonly focusIfEmpty: () => boolean;
  },
) {
  const m = useMessages();
  const navigation = useNavigation();
  const [suggestions] = useState(createRequestedPromptSuggestions);
  const key = scopedThreadKey(input.threadRef);
  const command = serverEnvironment.requestPromptSuggestion;
  const permitted = useAtomValue(command.permissionAtom(input.threadRef.environmentId));
  const turn = mobileSuggestionTurn({ ...input, permitted, focused: useIsFocused() });
  const requested = useSyncExternalStore(suggestions.subscribe, () => suggestions.read(key, turn));
  useLayoutEffect(
    () => (turn === null ? undefined : () => suggestions.dismiss(key)),
    [suggestions, key, turn],
  );
  const request = () => {
    if (turn === null || !navigation.isFocused() || !input.focusIfEmpty()) return;
    void suggestions
      .request(
        input.threadRef,
        turn,
        (request, options) =>
          runAtomCommand(appAtomRegistry, command, request, { ...options, reportFailure: false }),
        m,
      )
      .then((notice) => {
        if (notice && navigation.isFocused())
          void showAlert(notice.title, notice.description ?? "");
      });
  };
  const canSuggest = turn !== null && requested?.text !== null;
  useHardwareKeyboardCommand(canSuggest ? "composer.suggestPrompt" : [], request);
  return { requested, suggestPrompt: canSuggest ? request : null };
}
