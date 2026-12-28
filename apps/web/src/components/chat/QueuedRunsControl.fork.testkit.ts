import { RunId } from "@t3tools/contracts/baseSchemas";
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
  renderQueue: (props?: {
    parked: Pick<QueuedThreadRun["run"], "id" | "waitsForBackgroundWork">;
  }) => Promise<Screen>;
}) {
  const parked = {
    id: RunId.make("run:0"),
    waitsForBackgroundWork: {
      reason: "claude_replacement" as const,
      work: ["Build <docs>"],
      afterRunId: RunId.make("prior"),
    },
  };
  it("shows a protected notification without offering to edit or remove it", async () => {
    setup();
    state.workflow = { activeRun: null, queuedRuns: [] };
    await using screen = await renderQueue({ parked });
    await expect.element(screen.getByText(/Build <docs>.*retries automatically/)).toBeVisible();
    await expect.element(screen.getByText(/remove the waiting message/)).not.toBeInTheDocument();
  });

  it("explains the Claude hold and only lets the waiting message retry", async () => {
    setup();
    state.workflow = {
      activeRun: null,
      canSendNow: true,
      queuedRuns: ["Waiting", "Later"].map((text, index) => ({
        ...queuedDelivery,
        text,
        attachments: [],
        run: {
          id: `run:${index}`,
          userMessageId: `message:${index}`,
          ...(index === 0
            ? {
                waitsForBackgroundWork: { reason: "claude_replacement", work: ["Build <docs>"] },
              }
            : {}),
        },
      })),
    };
    await using screen = await renderQueue({ parked });
    await expect
      .element(screen.getByText(/Build <docs>.*retries automatically.*Send now can’t skip/))
      .toBeVisible();
    await expect.element(screen.getByText(/remove the waiting message/)).toBeVisible();
    const rows = screen.getByRole("listitem");
    await expect.element(rows.nth(0).getByRole("button", { name: /Send now/ })).toBeVisible();
    await expect
      .element(rows.nth(1).getByRole("button", { name: /Send now/ }))
      .not.toBeInTheDocument();
  });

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
