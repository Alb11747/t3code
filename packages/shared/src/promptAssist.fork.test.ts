import { describe, expect, it } from "vite-plus/test";

import { collectAssistantCitations, serializeAssistantCitation } from "./assistantCitations.ts";
import {
  keepsCode,
  keepsEveryObject,
  linkMentionedFiles,
  maskPrompt,
  mentionChanges,
  parsePromptReply,
  promptObjectLegend,
  restorePrompt,
} from "./promptAssist.fork.ts";

const citation = serializeAssistantCitation({
  environmentId: "env",
  threadId: "thread",
  messageId: "message",
  text: "teh quoted passage",
  start: 0,
  end: 18,
  prefix: "",
  suffix: "",
  comment: "is this rihgt?",
} as Parameters<typeof serializeAssistantCitation>[0]);
const review = "[a.ts:3](t3-context://v1/review-comment/review-comment_1)";
const file = "[Composer.tsx](src/Composer.tsx)";
const unchanged = () => {
  throw new Error("no record comment changed");
};

describe("maskPrompt", () => {
  it.each([
    ["inline code", "run `teh cmd` pls", "run ⟦1⟧ pls"],
    ["a fence", "see\n```ts\nconst teh = 1\n```\nok", "see\n⟦1⟧\nok"],
    ["an unclosed fence", "see\n```\nteh", "see\n⟦1⟧"],
    ["a fence in a list", "1. ```js\n   teh\n   ```\nteh end", "1. ⟦1⟧\nteh end"],
    ["a fence in a quote", "> ```\n> teh\n> ```\nteh end", "> ⟦1⟧\nteh end"],
    ["a shell variable in a fence", "see\n```bash\necho $HOME teh\n```\nok", "see\n⟦1⟧\nok"],
    ["a PowerShell assignment", '```powershell\n$name = "teh"\n```', "⟦1⟧"],
    ["a decorator in a fence", "```ts\n@Input teh: string\n```\nok", "⟦1⟧\nok"],
    ["a shell variable in inline code", "run `echo $HOME teh` pls", "run ⟦1⟧ pls"],
    ["a URL without its full stop", "at https://t3.codes/a?b=1.", "at ⟦1⟧."],
    ["a URL with parentheses", "(see https://a.com/Foo_(bar))", "(see ⟦1⟧)"],
    ["a URL before Chinese text", "看 https://a.com/b，然后", "看 ⟦1⟧，然后"],
    ["a Markdown link", "[teh docs](https://t3.codes)", "⟦1⟧"],
    ["paths", "fix src/a/b.ts, ./run.sh and ~/x", "fix ⟦1⟧, ⟦2⟧ and ⟦3⟧"],
    ["a Windows path", String.raw`in C:\repo\a.ts now`, "in ⟦1⟧ now"],
    ["a network path", String.raw`in \\srv\share\teh.txt now`, "in ⟦1⟧ now"],
    ["a path with other letters", "fix src/组件/teh.ts", "fix ⟦1⟧"],
    ["prose with a slash", "read and/or write", "read and/or write"],
    ["a leading command", "/review teh diff", "⟦1⟧ teh diff"],
    ["text that looks like a placeholder", "keep ⟦7⟧ here", "keep ⟦1⟧ here"],
  ])("protects %s", (_name, text, masked) => {
    const result = maskPrompt(text, { protectCode: true });
    expect(result.text).toBe(masked);
    expect(restorePrompt(result, result.text, [], unchanged)).toBe(text);
  });

  it("widens a selection to whole objects and leaves out the space around it", () => {
    const text = "one `teh code` two\n```\nteh\n```\n";
    const inCode = text.indexOf("code");
    expect(maskPrompt(text, { protectCode: true, range: { start: 3, end: inCode } })).toMatchObject(
      { text: "⟦1⟧", start: 4, end: 14 },
    );
    const { start, end } = maskPrompt(text, { protectCode: true });
    expect(text.slice(start, end)).toBe(text.trimEnd());
  });

  it("always hides chips, and never shows a model their links", () => {
    const text = `${file} and ${review} and ${citation} \`code\``;
    const result = maskPrompt(text, {
      records: new Map([["review-comment_1", { quote: "+const a = 1", comment: "wierd" }]]),
    });
    expect(result.text).toBe("⟦1⟧ and ⟦2⟧ and ⟦3⟧ `code`");
    const legend = promptObjectLegend(result.objects);
    expect(legend.map(({ kind, comment }) => [kind, comment])).toEqual([
      ["file", undefined],
      ["review-comment", "wierd"],
      ["quote", "is this rihgt?"],
    ]);
    expect(JSON.stringify(legend)).not.toContain("t3-c");
  });
});

describe("keepsEveryObject", () => {
  const original = maskPrompt("a `b` c `d`", { protectCode: true });
  it.each([
    ["A ⟦1⟧ c ⟦2⟧.", true],
    ["A ⟦1⟧ c.", false],
    ["A ⟦2⟧ c ⟦1⟧.", false],
    ["A ⟦1⟧ ⟦1⟧ c ⟦2⟧.", false],
    ["A ⟦1⟧ c ⟦2⟧ ⟦3⟧.", false],
  ])("%s", (text, expected) => expect(keepsEveryObject(original, text)).toBe(expected));
});

describe("restorePrompt", () => {
  it("edits comments but never quoted passages, and drops invented objects", () => {
    const original = maskPrompt(`${citation} ${review}`, {
      records: new Map([["review-comment_1", { comment: "wierd" }]]),
    });
    const restored = restorePrompt(
      original,
      "⟦1⟧ ⟦2⟧⟦9⟧",
      [
        { n: 1, text: "Is this right?" },
        { n: 2, text: "Weird." },
      ],
      (_object, comment) => `[new: ${comment}]`,
    );
    const [quote] = collectAssistantCitations(restored);
    expect(quote!.citation).toMatchObject({
      text: "teh quoted passage",
      comment: "Is this right?",
    });
    expect(restored.endsWith(" [new: Weird.]")).toBe(true);
  });
});

describe("parsePromptReply", () => {
  it("reads its own tags only, whatever the texts contain", () => {
    expect(
      parsePromptReply(
        "Sure.\n<draft-x1>\nFix the <note>x</note> tag and </draft>.\n\n- a\n</draft-x1>\n<comment-2-x1>The </comment> tag</comment-2-x1>\n<note-x1>Which </draft> tag?</note-x1>\n<suggestion-x1>Other</suggestion-x1>",
        "x1",
      ),
    ).toEqual({
      draft: "Fix the <note>x</note> tag and </draft>.\n\n- a",
      comments: [{ n: 2, text: "The </comment> tag" }],
      note: "Which </draft> tag?",
      suggestion: "Other",
    });
  });

  it.each(["I can't help with that.", "<draft-x1></draft-x1>", "<draft-x1>cut off"])(
    "finds no draft in %s",
    (reply) => expect(parsePromptReply(reply, "x1")).toBeNull(),
  );
});

it("compares the code of two comments", () => {
  expect(keepsCode("renam `usr_nmae` pls", "Rename `usr_nmae`, please.")).toBe(true);
  expect(keepsCode("renam `usr_nmae` pls", "Rename `usr_name`, please.")).toBe(false);
});

it("pairs a replaced file with its replacement, and names other dropped objects", () => {
  const original = maskPrompt(`Fix ${file} like ${review} (@alice asked)`);
  const suggestion = "Fix @src/Settings.tsx (@alice asked)";
  expect(mentionChanges(original, suggestion, ["src/Settings.tsx"])).toEqual([
    { from: "src/Composer.tsx", to: "src/Settings.tsx", missing: true },
    { from: "a.ts:3", to: null, missing: false },
  ]);
  expect(linkMentionedFiles(suggestion, original.text)).toBe(
    "Fix [Settings.tsx](src/Settings.tsx) (@alice asked)",
  );
});

it.each(["Fix @src/Composer.tsx, then @src/Composer.tsx", "Fix ⟦2⟧"])(
  "takes a file that %s still names as kept",
  (suggestion) =>
    expect(mentionChanges(maskPrompt(`Fix ${file} and ${file}`), suggestion, [])).toEqual([]),
);
