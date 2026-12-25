import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { describe, expect, it } from "vite-plus/test";

import { isImplicitNewThreadModel } from "./implicitModelSelection.fork.ts";

const codex = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" };
const claude = { instanceId: ProviderInstanceId.make("claude"), model: "sonnet" };

describe("isImplicitNewThreadModel", () => {
  it.each([
    ["an explicit pick of the default", { explicit: true, projectDefault: codex }, false],
    [
      "the project default for a returning user",
      { hasStickyProvider: true, projectDefault: codex },
      true,
    ],
    ["another model than the project default", { projectDefault: claude }, false],
    ["the built-in default with no sticky provider", { projectDefault: null }, true],
    [
      "a sticky provider without a project default",
      { projectDefault: null, hasStickyProvider: true },
      false,
    ],
  ] as const)("%s", (_name, input, implicit) => {
    expect(
      isImplicitNewThreadModel({
        selection: codex,
        explicit: false,
        hasStickyProvider: false,
        ...input,
      }),
    ).toBe(implicit);
  });
});
