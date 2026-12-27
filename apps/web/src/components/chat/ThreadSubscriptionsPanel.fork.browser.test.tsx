import "~/index.css";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import { render } from "../../../test/render";
import type { ThreadSubscriptionsView } from "@t3tools/client-runtime/state/thread-subscriptions";
import { ThreadSubscriptionsEditor } from "./ThreadSubscriptionsPanel.fork";

const emptyView: ThreadSubscriptionsView = {
  loaded: true,
  subscribeTo: [],
  sources: [],
  deliverWithinMinutes: null,
  subscribers: [],
};
const subscribedView: ThreadSubscriptionsView = {
  loaded: true,
  subscribeTo: [
    { threadId: ThreadId.make("coordinator"), boundAt: "2026-12-14T00:00:00.000Z" },
    { threadId: ThreadId.make("worker") },
  ],
  sources: [
    { threadId: ThreadId.make("coordinator"), title: "Coordinator" },
    { threadId: ThreadId.make("worker"), title: "Worker", blocked: "The source is archived." },
  ],
  deliverWithinMinutes: null,
  subscribers: [{ threadId: ThreadId.make("auditor"), title: "Auditor" }],
};

const editor = (
  view: ThreadSubscriptionsView,
  props: Partial<Parameters<typeof ThreadSubscriptionsEditor>[0]> = {},
) => (
  <ThreadSubscriptionsEditor
    environmentId={EnvironmentId.make("local")}
    threadId={ThreadId.make("reviewer")}
    view={view}
    canEdit
    save={async () => true}
    openThread={() => {}}
    {...props}
  />
);

it("offers subscribing from the empty state only with permission", async () => {
  await using hidden = await render(editor(emptyView, { canEdit: false }));
  expect(hidden.container.querySelector("[data-thread-subscriptions-panel]")).toBeNull();
  await hidden.rerender(editor(emptyView));
  await expect.element(hidden.getByRole("button", { name: "Subscribe to reports" })).toBeEnabled();
});

it("sends one edit at a time and unlocks once the thread shows it", async () => {
  const save = vi.fn(async () => true);
  await using screen = await render(editor(subscribedView, { save }));
  await expect.element(screen.getByText("Blocked")).toBeVisible();
  // Subscribers belong to their own threads, so they offer no controls here.
  await expect.element(screen.getByRole("button", { name: "Auditor" })).toBeVisible();
  expect(screen.container.querySelector('[aria-label="Unsubscribe from Auditor"]')).toBeNull();

  await screen.getByRole("button", { name: "Unsubscribe from Coordinator" }).click();
  expect(save).toHaveBeenCalledExactlyOnceWith({ subscribeTo: [{ threadId: "worker" }] });
  const deadline = screen.getByRole("button", { name: "Batch deadline: Next turn" });
  await expect.element(deadline).toBeDisabled();

  const saved = {
    ...subscribedView,
    subscribeTo: subscribedView.subscribeTo.slice(1),
    sources: subscribedView.sources.slice(1),
  };
  await screen.rerender(editor(saved, { save }));
  await deadline.click();
  await screen.getByRole("menuitemradio", { name: "Within 1 h" }).click();
  expect(save).toHaveBeenLastCalledWith({ subscriptionDeliverWithinMinutes: 60 });
});

it("unlocks after the server refuses an edit", async () => {
  await using screen = await render(editor(subscribedView, { save: async () => false }));
  const remove = screen.getByRole("button", { name: "Unsubscribe from Coordinator" });
  await remove.click();
  await expect.element(remove).toBeEnabled();
});

it("adds a pasted linked source alongside a local source with the same id", async () => {
  const save = vi.fn(async () => true);
  await using screen = await render(editor(subscribedView, { save }));
  await screen.getByRole("button", { name: "Subscribe to a thread's reports" }).click();
  await page.getByPlaceholder("Search threads or projects...").fill("<t3-thread://v2/away/worker>");
  await page.getByText("away / worker").click();
  expect(save).toHaveBeenCalledExactlyOnceWith({
    subscribeTo: [
      { threadId: "coordinator" },
      { threadId: "worker" },
      { threadId: "worker", environmentId: "away" },
    ],
  });
});
