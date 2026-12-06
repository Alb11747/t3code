import { describe, expect, it } from "vite-plus/test";

import { resolveComposerSendPresentation } from "./sendPresentation.ts";

const running = {
  editingQueuedMessage: false,
  running: true,
  canSteer: true,
  deliveryDeferred: false,
} as const;

describe("resolveComposerSendPresentation", () => {
  it.each([
    ["queue", "steer"],
    ["steer", "queue"],
    ["restart", "queue"],
  ] as const)("offers %s with %s as its alternate", (followUpBehavior, alternate) => {
    expect(resolveComposerSendPresentation({ ...running, followUpBehavior })).toMatchObject({
      action: followUpBehavior,
      alternate,
    });
  });

  it("only offers Queue when the running turn cannot be steered", () => {
    expect(
      resolveComposerSendPresentation({ ...running, canSteer: false, followUpBehavior: "steer" }),
    ).toMatchObject({ action: "queue", alternate: null });
  });
});
