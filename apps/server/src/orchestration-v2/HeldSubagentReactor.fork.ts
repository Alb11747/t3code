import {
  CommandId,
  MessageId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import {
  heldSubagentNoteText,
  heldSubagentRestartText,
} from "./Adapters/ClaudeHeldSubagentGuard.fork.ts";
import { isActiveRun } from "./CommandPolicy.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { forkParked } from "../serverActivation.ts";

type HeldSubagentNotice = Extract<OrchestrationV2TurnItem, { type: "system_notice" }> & {
  readonly heldSubagent: NonNullable<
    Extract<OrchestrationV2TurnItem, { type: "system_notice" }>["heldSubagent"]
  >;
};

/**
 * Router rule 1.7: delivers the adapter's held-subagent outcome as an informational steer (moved)
 * or a restart (failed). Event-only: a server restart ends the blocked turn with the Claude process.
 */
export class HeldSubagentReactor extends Context.Service<
  HeldSubagentReactor,
  {
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    readonly handle: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
  }
>()("t3/orchestration-v2/HeldSubagentReactor.fork/HeldSubagentReactor") {}

const isHeldSubagentNotice = (item: OrchestrationV2TurnItem): item is HeldSubagentNotice =>
  item.type === "system_notice" && item.heldSubagent !== undefined;

const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;

  const handle: HeldSubagentReactor["Service"]["handle"] = Effect.fn("HeldSubagentReactor.handle")(
    function* (event) {
      if (event.type !== "turn-item.updated" || !isHeldSubagentNotice(event.payload)) return;
      const notice = event.payload;
      const runId = notice.runId;
      if (runId === null) return;
      const {
        runs: [run],
      } = yield* projections.getThreadRecords(event.threadId, ["runs"], { runIds: [runId] });
      // A late steer or restart would start a fresh turn on a parent that already moved on. The
      // run can still end between this check and the dispatch; the note is then a new turn.
      if (run === undefined || !isActiveRun(run)) return;
      const move = notice.heldSubagent;
      const moved = move.outcome === "moved";
      // One note per moved subagent, one restart per run.
      const key = moved
        ? `held-subagent:${event.threadId}:${runId}:${move.toolUseId}`
        : `held-subagent-restart:${event.threadId}:${runId}`;
      yield* engine.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`server:${key}`),
        threadId: event.threadId,
        messageId: MessageId.make(`message:${key}`),
        text: moved ? heldSubagentNoteText(move) : heldSubagentRestartText(move),
        attachments: [],
        dispatchMode: moved
          ? { type: "steer_active", targetRunId: runId }
          : { type: "restart_active", targetRunId: runId },
        createdBy: "agent",
        creationSource: "server",
      });
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("orchestration-v2.held-subagent-message-failed", { cause }),
    ),
  );

  const start: HeldSubagentReactor["Service"]["start"] = Effect.fn("HeldSubagentReactor.start")(
    function* () {
      const events = yield* engine.domainEventsFromNow.pipe(Effect.orDie);
      yield* forkParked(
        Stream.runForEach(events, handle).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("held subagent event stream failed", { cause }),
          ),
        ),
      );
    },
  );

  return { start, handle } satisfies HeldSubagentReactor["Service"];
});

export const layer = Layer.effect(HeldSubagentReactor, make);
