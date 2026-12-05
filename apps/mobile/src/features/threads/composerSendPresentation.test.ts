import { describe, expect, it } from "vite-plus/test";

import { resolveComposerSendPresentation } from "./composerSendPresentation";

const idle = {
  editingQueuedMessage: false,
  running: false,
  canSteer: false,
  followUpBehavior: "queue",
  deliveryDeferred: false,
} as const;

describe("resolveComposerSendPresentation", () => {
  it("shows the outbox action when delivery is deferred", () => {
    const presentation = resolveComposerSendPresentation({ ...idle, deliveryDeferred: true });
    expect(presentation.label).toBe("Queue");
    expect(presentation.icon).toBe("tray.and.arrow.up");
    expect(resolveComposerSendPresentation(idle).icon).toBe("arrow.up");
  });

  it("never promises steering the provider cannot do", () => {
    const presentation = resolveComposerSendPresentation({
      ...idle,
      running: true,
      canSteer: false,
      followUpBehavior: "steer",
    });

    expect(presentation.label).toBe("Queue");
    expect(presentation.action).toBe("queue");
    expect(presentation.alternate).toBeNull();
    expect(presentation.offersFollowUpChoice).toBe(false);
  });
});

it.each([
  { followUpBehavior: "steer", label: "Send after compaction", action: "auto", alternate: "queue" },
  { followUpBehavior: "queue", label: "Queue", action: "queue", alternate: "auto" },
] as const)(
  "offers the default and alternate during compaction with $followUpBehavior preferred",
  ({ followUpBehavior, label, action, alternate }) => {
    expect(
      resolveComposerSendPresentation({
        ...idle,
        running: true,
        canSteer: false,
        deferSteerForCompaction: true,
        followUpBehavior,
      }),
    ).toMatchObject({ label, action, alternate, offersFollowUpChoice: true });
  },
);
