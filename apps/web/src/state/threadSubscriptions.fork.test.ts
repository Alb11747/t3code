import { ThreadId } from "@t3tools/contracts";
import { expect, it } from "vite-plus/test";

import { makeThreadFixture } from "../test-fixtures";
import { deriveThreadSubscriptions } from "./threadSubscriptions.fork";

const shell = (id: string, extra: object = {}) => ({
  ...makeThreadFixture({ id: ThreadId.make(id), title: id }).source,
  ...extra,
});

it("shows sources, why one is blocked, and the threads subscribed to this one", () => {
  const listener = shell("reviewer", {
    runtimeMode: "approval-required",
    subscribeTo: ["peer", "coordinator", "gone"].map((id) => ({ threadId: ThreadId.make(id) })),
    subscriptionDeliverWithinMinutes: 60,
  });
  const view = deriveThreadSubscriptions(listener.id, [
    listener,
    shell("peer", { runtimeMode: "approval-required" }),
    shell("coordinator", { runtimeMode: "full-access" }),
    shell("watcher", { subscribeTo: [{ threadId: listener.id }] }),
  ]);
  expect(view).toMatchObject({ loaded: true, deliverWithinMinutes: 60 });
  expect(view.sources).toEqual([
    { threadId: "peer", title: "peer", blocked: undefined },
    {
      threadId: "coordinator",
      title: "coordinator",
      blocked: "The source exceeds the listener's permission mode.",
    },
    { threadId: "gone", title: null, blocked: undefined },
  ]);
  expect(view.subscribers).toEqual([{ threadId: "watcher", title: "watcher" }]);
});
