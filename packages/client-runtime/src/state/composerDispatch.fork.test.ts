import { expect, it } from "vite-plus/test";
import { resolveComposerDispatchMode } from "./composerDispatch.ts";

it.each([
  ["steer", false, "auto"],
  ["steer", true, "queue"],
  ["queue", false, "queue"],
  ["queue", true, "auto"],
  ["restart", false, "queue"],
] as const)(
  "uses %s with alternate=%s to send %s during compaction",
  (activeTurnDefault, alternateModifier, expected) => {
    expect(
      resolveComposerDispatchMode({
        running: true,
        canSteer: false,
        deferSteerForCompaction: true,
        activeTurnDefault,
        alternateModifier,
      }),
    ).toBe(expected);
  },
);

it.each(["steer", "queue"] as const)(
  "keeps the selected mobile send action during compaction with %s preferred",
  (activeTurnDefault) => {
    const input = {
      running: true,
      canSteer: false,
      deferSteerForCompaction: true,
      activeTurnDefault,
      alternateModifier: false,
    };
    expect(resolveComposerDispatchMode({ ...input, actionOverride: "queue" })).toBe("queue");
    expect(resolveComposerDispatchMode({ ...input, actionOverride: "auto" })).toBe("auto");
  },
);
