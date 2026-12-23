import type { InlineSkill } from "@t3tools/shared/inlineSkills";

// Rendering can add, decode or move text in these messages, so they are always parsed: entities,
// percent escapes of ASCII letters and digits (or of K, İ and its dot, which fold to them), HTML,
// reference definitions, footnotes and Codex directives.
const CHANGES_TEXT =
  /&(?:#|[a-z][a-z0-9]*;)|%(?:3\d|[46][1-9a-f]|[57][0-9a]|e2%84%aa|c4%b0|cc%87)|<[a-z/!?]|\]:|\[\^|:codex-|::artifact-/i;
// File labels write `:12:5` as "L12:C5".
const POSITION_LABEL = /^[lc]\d*$/;
// A file label can add a folder's name or a line's `L` directly beside a word. The link part stops
// at the next `[`, or a long line of them would take quadratic time.
const JOINS_LABEL =
  /\)[a-z0-9]|[a-z0-9]!?\[[^[\]\n]*\]\(|[~/.\\\d]`[a-z0-9]|[a-z0-9]`(?:~|\.\.?)[^`\s]*`/i;
const SKILL_MENTION = /\p{Sc}[a-z0-9]/iu;

const WORD_LIMIT = 30;

/**
 * Finds the prefixes of `word` in the source, one bit per length. Rendering removes markup from
 * inside a word (`ne**ed**le`, `[ne](url)edle`), and what it removes starts and ends with a
 * character that is no letter, digit or space. So a word may continue after any such gap.
 */
function mayRenderWord(text: string, word: string): boolean {
  const masks = new Int32Array(128);
  for (let index = 0; index < word.length; index++) masks[word.charCodeAt(index)]! |= 1 << index;
  const found = 1 << (word.length - 1);
  let adjacent = 0;
  let paused = 0;
  let afterMarkup = false;
  for (let index = 0; index < text.length; index++) {
    let code = text.charCodeAt(index);
    if (code >= 65 && code <= 90) code += 32;
    // The Kelvin sign and İ fold to ASCII letters.
    else if (code === 0x212a) code = 107;
    else if (code === 0x130) code = 105;
    if ((code >= 97 && code <= 122) || (code >= 48 && code <= 57)) {
      adjacent = (((afterMarkup ? adjacent | paused : adjacent) << 1) | 1) & masks[code]!;
      if (adjacent & found) return true;
      afterMarkup = false;
    } else {
      const space = code === 32 || (code >= 9 && code <= 13);
      // A code span drops the space inside its backticks: "`` Map ``s" shows "Maps".
      afterMarkup = !space || text[index - 1] === "`" || text[index + 1] === "`";
      if (afterMarkup) paused |= adjacent;
      adjacent = 0;
    }
  }
  return false;
}

/**
 * Whether a message's source can render text matching `query`. It may say yes for a message
 * without a match, but never no for one with a match. Null when the query cannot tell.
 */
export function makeThreadFindSourceTest(
  query: string,
  skills: readonly InlineSkill[],
  folders: readonly (string | undefined)[],
): ((text: string) => boolean) | null {
  // Other scripts can be stored composed or decomposed, which only the full search compares.
  if (/[^\x00-\x7f]/.test(query)) return null;
  const words = [...new Set(query.toLowerCase().match(/[a-z0-9]+/g))].map((word) =>
    word.slice(0, WORD_LIMIT),
  );
  // A link to the workspace or home folder shows that folder's name, which the source may lack.
  const known = folders.join("\n").toLowerCase();
  const telling = words.filter((word) => !POSITION_LABEL.test(word) && !known.includes(word));
  if (telling.length === 0) return null;
  return (source) => {
    const text = source.replaceAll("\r\n", "\n");
    return (
      text.trim() === "" ||
      CHANGES_TEXT.test(text) ||
      JOINS_LABEL.test(text) ||
      (skills.length > 0 && SKILL_MENTION.test(text)) ||
      telling.every((word) => mayRenderWord(text, word))
    );
  };
}
