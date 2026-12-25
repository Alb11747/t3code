import {
  type ActiveTurnComposerAction,
  resolveComposerDispatchMode,
} from "@t3tools/client-runtime/state/composer-dispatch";
import type { ThreadStructure } from "@t3tools/client-runtime/state/models";
import { runStopRequested } from "@t3tools/client-runtime/state/thread-workflows";
import { isCompactionCommandMessage } from "@t3tools/contracts/orchestrationV2";

export function nitroDefersSendForCompaction(
  projection: Pick<ThreadStructure, "runs" | "messages" | "turnItems">,
) {
  const run = projection.runs.findLast(
    (candidate) =>
      candidate.status === "preparing" ||
      candidate.status === "starting" ||
      candidate.status === "running" ||
      candidate.status === "waiting",
  );
  if (run === undefined || runStopRequested(projection, run.id)) return false;
  const prompt = projection.messages.find((message) => message.id === run.userMessageId);
  return (
    (prompt !== undefined && isCompactionCommandMessage(prompt)) ||
    projection.turnItems.some(
      (item) => item.runId === run.id && item.type === "compaction" && item.status === "running",
    )
  );
}

export function resolveNitroComposerDelivery(input: {
  readonly running: boolean;
  readonly canSteer?: boolean;
  readonly deferSteerForCompaction: boolean;
  readonly followUpBehavior: ActiveTurnComposerAction;
  readonly followUp?: ActiveTurnComposerAction;
  readonly compactFirst?: boolean;
}) {
  return input.compactFirst
    ? "queue"
    : input.running && input.followUp !== undefined
      ? input.followUp
      : resolveComposerDispatchMode({
          running: input.running,
          alternateModifier: false,
          activeTurnDefault: input.followUpBehavior,
          ...(input.canSteer === undefined ? {} : { canSteer: input.canSteer }),
          deferSteerForCompaction: input.deferSteerForCompaction,
        });
}
