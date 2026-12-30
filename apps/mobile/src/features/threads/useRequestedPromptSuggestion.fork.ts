import { useAtomValue } from "@effect/atom-react";
import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import {
  createRequestedPromptSuggestions,
  mobileSuggestionTurn,
  type MobileSuggestionInput,
} from "@t3tools/client-runtime/requested-prompt-suggestion";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { useLayoutEffect, useState, useSyncExternalStore } from "react";
import { useIsFocused, useNavigation } from "@react-navigation/native";
import { useMessages } from "gt-react-native";

import * as Dialog from "../../components/ui/Dialog";
import { useStableCallback } from "../../lib/useStableCallback";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import { useHardwareKeyboardCommand } from "../keyboard/hardwareKeyboardCommands";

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
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- cancel the RPC when its empty draft or turn is no longer current
  useLayoutEffect(
    () => (turn === null ? undefined : () => suggestions.dismiss(key)),
    [suggestions, key, turn],
  );
  const send = useAtomCommand(command, { reportFailure: false });
  const request = useStableCallback(() => {
    if (turn === null || !navigation.isFocused() || !input.focusIfEmpty()) return;
    void suggestions.request(input.threadRef, turn, send, m).then((notice) => {
      if (notice && navigation.isFocused()) Dialog.alert(notice.title, notice.description);
    });
  });
  const canSuggest = turn !== null && requested?.text !== null;
  useHardwareKeyboardCommand(canSuggest ? "composer.suggestPrompt" : [], request);
  return { requested, suggestPrompt: canSuggest ? request : null };
}
