import { expect, it } from "vite-plus/test";
import { resolveComposerSendPresentation } from "./composerSendPresentation";
const idle = {
  editingQueuedMessage: false,
  running: false,
  canSteer: false,
  followUpBehavior: "queue",
  deliveryDeferred: false,
} as const;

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
