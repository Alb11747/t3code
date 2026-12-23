import { describe, expect, it } from "vite-plus/test";

import { syncSpellCheckerDictionary } from "./SpellCheckerDictionary.fork.ts";

const fakeSession = (initial: ReadonlyArray<string>) => {
  const words = new Set(initial);
  return {
    words,
    addWordToSpellCheckerDictionary: (word: string) => Boolean(words.add(word)),
    removeWordFromSpellCheckerDictionary: (word: string) => words.delete(word),
    listWordsInSpellCheckerDictionary: async () => [...words],
  };
};

describe("syncSpellCheckerDictionary", () => {
  it("adds every word of a term but no alias, and drops words removed in settings", async () => {
    const session = fakeSession(["Lazarus", "removed"]);
    await syncSpellCheckerDictionary(session, [
      { term: "Lazarus", aliases: ["Lazurus"] },
      { term: "Muse Code", aliases: [] },
    ]);
    expect([...session.words]).toEqual([
      "Lazarus",
      "lazarus",
      "LAZARUS",
      "Muse",
      "muse",
      "MUSE",
      "Code",
      "code",
      "CODE",
    ]);
  });

  it("ends on the newest save when two overlap", async () => {
    const session = fakeSession([]);
    await Promise.all([
      syncSpellCheckerDictionary(session, [{ term: "first", aliases: [] }]),
      syncSpellCheckerDictionary(session, [{ term: "second", aliases: [] }]),
    ]);
    expect([...session.words]).toEqual(["second", "SECOND", "Second"]);
  });
});
