import {
  isDelegatedAppThread,
  type OrchestrationV2AppThread,
  type OrchestrationV2ThreadHandoff,
} from "@t3tools/contracts/orchestrationV2";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import type * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import type * as PeerLinks from "../PeerLinks.ts";

// Fork: a move an agent starts without a confirmation card (rules.md#direct-move).

/** Another agent or a workflow waits for this thread's result here, so its agent cannot move it. */
export const resultIsAwaitedHere = (thread: OrchestrationV2AppThread) =>
  isDelegatedAppThread(thread) || thread.lineage.workflowStep === true;

export const RESULT_IS_AWAITED =
  "This thread's result is awaited by the agent or workflow that started it, so its agent cannot move it. Finish the work here.";

export const OWNER_STOPS_HEARING =
  "This thread reports to another thread. After a move that owner gets no more reports from it.";

export const TURN_CUT_SHORT = "The turn that asked did not finish.";
export const MESSAGE_ARRIVED = "A message arrived before the turn ended.";
export const INBOX_ARRIVED = "Messages in this thread's inbox had not been read.";

/** The queued move an agent's repeated request for the same machine already has. */
export const queuedMoveTo = (
  handoff: OrchestrationV2ThreadHandoff | undefined,
  environmentId: EnvironmentId | undefined,
) =>
  handoff?.state === "pending" &&
  handoff.requestedByRunId !== undefined &&
  handoff.environmentId === environmentId
    ? { state: "queued" as const, environmentId, label: handoff.label }
    : undefined;

/**
 * Why `thread` needs its user's confirmation to move to `environmentId`, or undefined. Reads
 * stored state only: the other machine enforces its own side, and one that is gone fails the move.
 */
export const directMoveProblem = Effect.fn("DirectMove.problem")(
  function* (
    links: PeerLinks.PeerLinks["Service"],
    threads: ThreadManagement.ThreadManagementService["Service"],
    thread: OrchestrationV2AppThread,
    environmentId: EnvironmentId,
  ) {
    if (thread.runtimeMode !== "full-access" || thread.interactionMode !== "default") {
      return "This thread no longer runs with full access in its default mode.";
    }
    if (thread.lineage.sideChat === true || resultIsAwaitedHere(thread)) {
      return "This thread belongs to another thread or workflow here.";
    }
    if (thread.reportTo != null) return OWNER_STOPS_HEARING;
    if ((yield* threads.getReportingThreads(thread.id)).length > 0) {
      return "Other threads here report to this thread.";
    }
    const link = Option.getOrUndefined(yield* links.get(environmentId));
    if (
      link === undefined ||
      link.access !== "full-access" ||
      DateTime.isLessThanOrEqualTo(link.expiresAt, yield* DateTime.now)
    ) {
      return "The link to that machine no longer gives full access.";
    }
    return undefined;
  },
  Effect.orElseSucceed(() => "The conditions for moving could not be checked."),
);

/** The one stored link to `environmentId`, when it answers now and no other link shares its name. */
export const certainLink = (links: PeerLinks.PeerLinks["Service"], environmentId: EnvironmentId) =>
  links.list.pipe(
    Effect.map((all) => {
      const link = all.find((candidate) => candidate.environmentId === environmentId);
      const name = link?.label.trim().toLowerCase();
      return link?.status === "reachable" &&
        all.filter((candidate) => candidate.label.trim().toLowerCase() === name).length === 1
        ? link
        : undefined;
    }),
    Effect.orElseSucceed(() => undefined),
  );
