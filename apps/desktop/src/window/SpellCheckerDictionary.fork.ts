import type { SpeechCustomWords } from "@t3tools/contracts/speech";
import type * as Electron from "electron";

type DictionarySession = Pick<
  Electron.Session,
  | "addWordToSpellCheckerDictionary"
  | "listWordsInSpellCheckerDictionary"
  | "removeWordFromSpellCheckerDictionary"
>;

const wanted = new WeakMap<DictionarySession, ReadonlySet<string>>();

/** The checker matches case exactly, while the saved list keeps one spelling of each word. */
const spellings = (word: string) => {
  const lower = word.toLowerCase();
  return [word, lower, word.toUpperCase(), lower.charAt(0).toUpperCase() + lower.slice(1)];
};

/**
 * Makes the app's spellcheck dictionary equal the saved one. The checker compares single words,
 * so a phrase adds each of its words. Aliases stay out: they are the misspellings of a term.
 */
export async function syncSpellCheckerDictionary(
  session: DictionarySession,
  dictionary: SpeechCustomWords,
): Promise<void> {
  wanted.set(
    session,
    new Set(dictionary.flatMap(({ term }) => term.split(/\s+/).filter(Boolean).flatMap(spellings))),
  );
  const current = new Set(await session.listWordsInSpellCheckerDictionary());
  // A newer save may have arrived while the list loaded.
  const words = wanted.get(session)!;
  for (const word of current) {
    if (!words.has(word)) session.removeWordFromSpellCheckerDictionary(word);
  }
  for (const word of words) {
    if (!current.has(word)) session.addWordToSpellCheckerDictionary(word);
  }
}
