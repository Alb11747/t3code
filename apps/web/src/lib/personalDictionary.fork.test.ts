import { SpeechCustomWords } from "@t3tools/contracts/speech";
import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";

import { withDictionaryWord } from "./personalDictionary.fork";

const isDictionary = Schema.is(SpeechCustomWords);

describe("withDictionaryWord", () => {
  // Client settings that break the list's uniqueness rule cannot be saved at all.
  it("turns a word saved as a misspelling into its own term", () => {
    const next = withDictionaryWord([{ term: "Lazarus", aliases: ["Lazurus", "Laz"] }], "lazurus");
    expect(next).toEqual([
      { term: "Lazarus", aliases: ["Laz"] },
      { term: "lazurus", aliases: [] },
    ]);
    expect(isDictionary(next)).toBe(true);
  });

  it("refuses known words and a full list", () => {
    expect(withDictionaryWord([{ term: "Lazarus", aliases: [] }], "lazarus")).toBe("known");
    const full = Array.from({ length: 100 }, (_, index) => ({ term: `w${index}`, aliases: [] }));
    expect(withDictionaryWord(full, "new")).toBe("full");
  });
});
