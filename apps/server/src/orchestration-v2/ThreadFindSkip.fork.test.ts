import { searchableMessageSegments } from "@t3tools/shared/threadFindText";
import { countThreadSearchOccurrences } from "@t3tools/shared/threadSearch";
import { describe, expect, it } from "vite-plus/test";
import { makeThreadFindSourceTest } from "./ThreadFindSkip.fork.ts";

const cwd = "/work/app";
const home = "/home/dev";
const skills = [
  { name: "file-pr", displayName: "Open request" },
  { name: "3d-tools", displayName: "Mesh kit" },
];

/** Whether find shows a match, and whether the source test lets the message through. */
function search(text: string, query: string) {
  const found = (["user", "assistant"] as const).some((role) =>
    (
      searchableMessageSegments(
        { role, text, streaming: false, context: undefined },
        cwd,
        skills,
        "dark",
        true,
        home,
      ) ?? []
    ).some((segment) => countThreadSearchOccurrences(segment, query) > 0),
  );
  return { found, kept: makeThreadFindSourceTest(query, skills, [cwd, home])?.(text) ?? true };
}

describe("makeThreadFindSourceTest", () => {
  it.each([
    ["ne**ed**le", "needle"],
    ["n*e*e**d**l_e_ n[e](https://a.dev/b_(c))edle", "needle"],
    ["ne[ed](https://example.com/some/long/path)le", "needle"],
    ["ne`ed`le", "needle"],
    ["ne<b>ed</b>le", "needle"],
    ["ne<!-- a note -->edle", "needle"],
    ["ne\\_edle", "ne_edle"],
    ["two\nlines", "two lines"],
    ["> two\n> lines", "two lines"],
    ["**two**\nlines", "two lines"],
    ["n&#101;edle", "needle"],
    ["a &lt;b&gt;", "a <b>"],
    ["[](/tmp/n%65edle.ts)", "needle.ts"],
    ["[](/tmp/some%20file.ts)", "some file.ts"],
    ["[/tmp/needle.ts][r]\n\n[r]: /tmp/needle.ts", "needle.ts"],
    ["See /tmp/needle.ts:12", "L12"],
    ["See [](/tmp/needle.ts:12:5)", "L12:C5"],
    ["`/srv/app/index.ts` and `/srv/web/index.ts`", "index.ts · srv/web"],
    ["A note[^long].\n\n[^long]: text", "note1"],
    ["Use $file-pr now", "Open request"],
    ["Use $3d-tools now", "Mesh kit"],
    ["Use \u20acfile-pr now", "Open request"],
    ["the `` Map ``s are", "maps"],
    ["pre` fix `ed", "prefixed"],
    ["pre`\r\nfix\r\n`ed", "prefixed"],
    ["[](/tmp/fi%CC%87nd.ts)", "find"],
    ["[](~/)s", "devs"],
    ["[](/tmp/a.ts:12)abc", "l12abc"],
    ["`/tmp/a.ts:12`abc", "l12abc"],
    [" ", "empty response"],
    ["\u212Aelvin", "kelvin"],
    ["\u0130stanbul", "istanbul"],
    ["I\u0307stanbul", "istanbul"],
    ["cafe\u0301", "caf\u00e9"],
    ["it\u2019s", "it's"],
  ])("never skips a match: %j has %j", (text, query) => {
    expect(search(text, query)).toEqual({ found: true, kept: true });
  });

  it("tests a long line of open brackets in linear time", () => {
    const canMatch = makeThreadFindSourceTest("needle", skills, [cwd, home]);
    expect(canMatch?.("a[".repeat(200_000))).toBe(false);
  });

  it("skips messages that cannot match", () => {
    const text = "Need a **middle** [handle](https://example.com/handle) for `node`.";
    expect(search(text, "needle")).toEqual({ found: false, kept: false });
    expect(search(text, "needle handle")).toEqual({ found: false, kept: false });
  });
});
