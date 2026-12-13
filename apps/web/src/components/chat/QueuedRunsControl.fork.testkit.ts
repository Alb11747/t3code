import type { Screen } from "../../../test/render";
import type { QueuedThreadRun } from "@t3tools/client-runtime/state/thread-workflows";
import { expect, it } from "vite-plus/test";
import "~/index.css";

export function runQueuedRunsControlBrowserForkSuite({
  setup,
  state,
  queuedDelivery,
  renderQueue,
}: {
  setup: () => void;
  state: { workflow: unknown };
  queuedDelivery: Pick<
    QueuedThreadRun,
    "delivery" | "deliveryLabel" | "editBlockedReason" | "stopBlocksPromotion"
  >;
  renderQueue: () => Promise<Screen>;
}) {
  it("lists pending and delivering messages before messages queued for a later turn", async () => {
    setup();
    state.workflow = {
      activeRun: null,
      queuedRuns: [
        ["Later", "queued", "Queued"],
        ["Correction", "pending", "Pending"],
        ["One more thing", "delivering", "Delivering"],
      ].map(([text, delivery, deliveryLabel], index) => ({
        ...queuedDelivery,
        text,
        delivery,
        deliveryLabel,
        run: { id: `run:${index}`, userMessageId: `message:${index}` },
        attachments: [],
      })),
    };

    await using screen = await renderQueue();
    const rows = screen.getByRole("listitem");
    await expect.element(rows.nth(0).getByText("Correction", { exact: true })).toBeVisible();
    await expect.element(rows.nth(1).getByText("One more thing", { exact: true })).toBeVisible();
    await expect.element(rows.nth(2).getByText("Later", { exact: true })).toBeVisible();
  });
}
