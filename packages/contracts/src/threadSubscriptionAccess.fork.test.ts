import { expect, it } from "vite-plus/test";

import { ThreadId } from "./baseSchemas.ts";
import {
  type ThreadSubscriptionEndpoint,
  threadSubscriptionBlockReason,
} from "./threadSubscriptionAccess.fork.ts";

const thread = (id: string, extra: object = {}) =>
  ({
    id: ThreadId.make(id),
    archivedAt: null,
    deletedAt: null,
    lineage: { relationshipToParent: null },
    runtimeMode: "full-access",
    interactionMode: "default",
    ...extra,
  }) as ThreadSubscriptionEndpoint;
const link = { linkOrigin: { sessionId: "session:peer", access: "approval-required" } };

it.each([
  ["an ordinary thread", {}, {}, undefined],
  ["a delegated listener", { lineage: { relationshipToParent: "subagent" } }, {}, "delegated"],
  ["a plan-mode listener", { interactionMode: "plan" }, {}, "permission mode"],
  ["two plan-mode threads", { interactionMode: "plan" }, { interactionMode: "plan" }, undefined],
  ["a listener from a restricted link", link, {}, "session boundary"],
  ["a source from a restricted link", {}, link, "session boundary"],
  ["two threads of one link session", link, link, undefined],
])("checks access for %s", (_case, listener, source, reason) => {
  const blocked = threadSubscriptionBlockReason(
    thread("listener", listener),
    thread("source", source),
  );
  if (reason === undefined) expect(blocked).toBeUndefined();
  else expect(blocked).toContain(reason);
});
