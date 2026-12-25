import type { DesktopBridge } from "@t3tools/contracts/ipc";
import type { SpeechCustomWords } from "@t3tools/contracts/speech";
import { getMessages, msg } from "gt-react";

import { toastManager } from "../components/ui/toast";
import {
  ensureClientSettingsHydrated,
  getClientSettings,
  updateClientSettings,
} from "../hooks/useSettings";

const MAX_WORDS = 100;
const key = (value: string) => value.trim().normalize("NFC").toLocaleLowerCase();

/** The dictionary with `word` as a term, or why it cannot take it. */
export function withDictionaryWord(
  words: SpeechCustomWords,
  word: string,
): SpeechCustomWords | "known" | "full" {
  const term = word.trim().normalize("NFC");
  if (!term || words.some((entry) => key(entry.term) === key(term))) return "known";
  if (words.length >= MAX_WORDS) return "full";
  // Spellings are unique, so a word saved as a misspelling until now stops being one.
  const others = words.map((entry) =>
    entry.aliases.some((alias) => key(alias) === key(term))
      ? { ...entry, aliases: entry.aliases.filter((alias) => key(alias) !== key(term)) }
      : entry,
  );
  return [...others, { term, aliases: [] }];
}

/** Saves words picked with "Add to dictionary"; the desktop app then updates its spellcheck. */
export function installAddToDictionary(
  bridge: Pick<DesktopBridge, "onAddToDictionary"> | undefined,
): (() => void) | undefined {
  return bridge?.onAddToDictionary?.((word) => {
    void (async () => {
      await ensureClientSettingsHydrated();
      const next = withDictionaryWord(getClientSettings().speechCustomWords, word);
      if (next === "known") return;
      if (next !== "full") return updateClientSettings({ speechCustomWords: next });
      const m = await getMessages();
      toastManager.add({
        type: "warning",
        title: m(msg("Your dictionary is full")),
        description: m(msg("Remove a word in Settings → Voice to add another.")),
      });
    })().catch((error: unknown) => console.error("Could not add a word to the dictionary", error));
  });
}
