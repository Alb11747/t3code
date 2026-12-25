import { EnvironmentId, NodeId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Subagent } from "@t3tools/contracts/orchestrationV2";
import { expect, it } from "vite-plus/test";

import { notificationLinkedTask } from "./notificationLinkedTask.fork.ts";
import { subagentThreadTarget } from "./threadSubagents.ts";

const here = EnvironmentId.make("here");
const there = EnvironmentId.make("there");
const elsewhere = EnvironmentId.make("elsewhere");
// Both linked environments use the same local thread id.
const child = ThreadId.make("child");
const task = (id: string, environmentId: EnvironmentId) =>
  ({
    id: NodeId.make(id),
    childThreadId: null,
    remoteChild: { environmentId, threadId: child, label: environmentId },
  }) as unknown as OrchestrationV2Subagent;
const subagents = [task("first", elsewhere), task("second", there)];
const notice = (...ids: string[]) => ({
  kind: "delegated_task" as const,
  taskIds: ids.map((id) => NodeId.make(id)),
});

// Mobile read only the local child id, so a linked task's result notice opened nothing.
it("opens a linked task's own environment from its result notice", () => {
  const agent = notificationLinkedTask(notice("second"), subagents)!;
  const target = (connected: boolean) =>
    subagentThreadTarget(
      agent,
      here,
      () => ({ connected }),
      () => true,
    );
  expect(target(true)).toEqual({ environmentId: there, threadId: child });
  // Without a connection of its own, the app reads the thread through the link.
  expect(target(false)).toEqual({
    environmentId: there,
    threadId: child,
    linked: { viaEnvironmentId: here, label: "there" },
  });
});

it("names no agent for grouped, unknown or local results", () => {
  expect(notificationLinkedTask(notice("first", "second"), subagents)).toBeNull();
  expect(notificationLinkedTask(notice("gone"), subagents)).toBeNull();
  expect(
    notificationLinkedTask({ ...notice("second"), childThreadId: child }, subagents),
  ).toBeNull();
});
