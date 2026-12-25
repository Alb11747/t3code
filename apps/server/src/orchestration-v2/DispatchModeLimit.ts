import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  type OrchestrationV2DomainEvent,
  linkOriginIsFenced,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import type { OrchestratorMcpThreadSendInput } from "@t3tools/contracts/orchestratorMcp";
import {
  isRuntimeModeAbove,
  type ProviderInteractionMode,
  type RuntimeMode,
} from "@t3tools/contracts/providerPolicy";
import * as Context from "effect/Context";
import type * as Ref from "effect/Ref";
import * as Effect from "effect/Effect";

export interface DispatchModes {
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode;
}

export interface DispatchModeRefusal extends DispatchModes {
  readonly threadId: ThreadId;
  readonly mode: "runtime" | "interaction";
}

/** Recheck target modes under the command lock; the user can raise them after preflight. */
export interface DispatchModeLimitValue extends DispatchModes {
  readonly refused?: Ref.Ref<DispatchModeRefusal | undefined>;
  readonly parentMessageSender?: ThreadId;
}

// A delegated child may report to its recorded parent, and a thread to its saved reportTo owner,
// without controlling other higher-mode threads. The reportTo binder was checked against the owner
// when it was saved (`resolveReportTo`). Slash commands can change provider state without the
// owner interpreting the report.
export const isSubagentParentMessage = (
  caller: Pick<OrchestrationV2ThreadShell, "runtimeMode" | "lineage" | "reportTo"> | undefined,
  targetThreadId: ThreadId,
  input: Pick<
    OrchestratorMcpThreadSendInput,
    "message" | "mode" | "contextPolicy" | "freshContext" | "outputSchema"
  >,
) =>
  caller?.runtimeMode === "auto" &&
  ((caller.lineage.relationshipToParent === "subagent" &&
    caller.lineage.parentThreadId === targetThreadId) ||
    (caller.reportTo != null &&
      caller.reportTo.environmentId === undefined &&
      caller.reportTo.on !== "never" &&
      caller.reportTo.threadId === targetThreadId)) &&
  !input.message.trimStart().startsWith("/") &&
  (input.mode === undefined || input.mode === "auto" || input.mode === "queue") &&
  input.contextPolicy !== "compact" &&
  input.freshContext !== true &&
  input.outputSchema === undefined;

type ReportingThread = Pick<
  OrchestrationV2ThreadShell,
  "id" | "reportTo" | "linkOrigin" | "lineage" | "archivedAt" | "deletedAt"
>;

export const isReportToRecipient = (
  thread: Pick<OrchestrationV2ThreadShell, "lineage" | "delegatedFrom">,
) => thread.lineage.relationshipToParent !== "subagent" && thread.delegatedFrom == null;

export const isLiveReportToRecipient = (
  thread: Pick<
    OrchestrationV2ThreadShell,
    "archivedAt" | "deletedAt" | "lineage" | "delegatedFrom"
  >,
) => thread.archivedAt === null && thread.deletedAt === null && isReportToRecipient(thread);

type ReportRecipient = ReportingThread & Pick<OrchestrationV2ThreadShell, "delegatedFrom">;

const canReportLocally = (sender: ReportingThread, recipient: ReportRecipient) =>
  sender.archivedAt === null &&
  sender.deletedAt === null &&
  isLiveReportToRecipient(recipient) &&
  sender.reportTo?.environmentId === undefined &&
  (sender.linkOrigin === undefined ||
    !linkOriginIsFenced(sender.linkOrigin) ||
    sender.linkOrigin.sessionId === recipient.linkOrigin?.sessionId);

/**
 * Whether a reportTo notice may still reach its owner. Authority was checked when the relationship
 * was saved, so modes are not rechecked here (a lower-mode worker reports to its higher-mode
 * owner, as a delegated child does to its parent); both threads must still be live and linked.
 */
export const canDeliverReportTo = (
  sender: ReportingThread,
  recipient: ReportRecipient,
  operationalHold = false,
) =>
  canReportLocally(sender, recipient) &&
  (operationalHold || sender.reportTo?.on !== "never") &&
  sender.reportTo?.threadId === recipient.id;

export const findLocalHoldRecipient = Effect.fn("findLocalHoldRecipient")(function* <E, R>(
  sender: ReportingThread,
  lookup: (id: ThreadId) => Effect.Effect<ReportRecipient | null, E, R>,
) {
  if (sender.reportTo?.environmentId !== undefined) return undefined;
  const explicitOwner = sender.reportTo?.threadId;
  if (explicitOwner !== undefined) {
    if (explicitOwner === sender.id) return undefined;
    const owner = yield* lookup(explicitOwner);
    return owner !== null && canDeliverReportTo(sender, owner, true) ? owner.id : undefined;
  }
  const visited = new Set([sender.id]);
  let parentId = sender.lineage.parentThreadId;
  while (parentId !== null && !visited.has(parentId)) {
    visited.add(parentId);
    const parent = yield* lookup(parentId);
    if (parent === null) return undefined;
    if (canReportLocally(sender, parent)) return parent.id;
    parentId = parent.lineage.parentThreadId;
  }
  return undefined;
});

export const DispatchModeLimit = Context.Reference<DispatchModeLimitValue | undefined>(
  "t3/orchestration-v2/DispatchModeLimit",
  { defaultValue: () => undefined },
);

const interactionModeRank: Record<ProviderInteractionMode, number> = { plan: 0, default: 1 };

export const exceededDispatchModeLimit = (
  limit: DispatchModes,
  modes: DispatchModes,
): "runtime" | "interaction" | undefined =>
  isRuntimeModeAbove(modes.runtimeMode, limit.runtimeMode)
    ? "runtime"
    : interactionModeRank[modes.interactionMode] > interactionModeRank[limit.interactionMode]
      ? "interaction"
      : undefined;

/** The administrator's `limits.maxRuntimeMode`, which applies to every caller, the user included. */
export interface RuntimeModeCeiling {
  readonly organization: string;
  readonly maxRuntimeMode: RuntimeMode;
}

/** A caller's limit, lowered to the ceiling when the caller may otherwise go above it. */
export const narrowToCeiling = <Limit extends DispatchModes>(
  limit: Limit | undefined,
  ceiling: RuntimeModeCeiling | undefined,
): Limit | undefined =>
  limit === undefined ||
  ceiling === undefined ||
  !isRuntimeModeAbove(limit.runtimeMode, ceiling.maxRuntimeMode)
    ? limit
    : { ...limit, runtimeMode: ceiling.maxRuntimeMode };

export interface RuntimeModeCeilingRefusal {
  readonly threadId: ThreadId;
  readonly runtimeMode: RuntimeMode;
  /** `mode`: a thread would be created in or switched to the mode. `turn`: a turn would run in it. */
  readonly refused: "mode" | "turn";
}

/**
 * What a planned command would do above the ceiling, judged by its events so every command that
 * creates a thread, switches its mode, or starts or steers a turn is covered. `runtimeModes` holds
 * the committed mode of each thread a planned run belongs to. Lowering a mode, and commands that
 * start no work, stay open on a thread above the ceiling: they are how its user gets back under.
 */
export const runtimeModeCeilingRefusal = (
  maxRuntimeMode: RuntimeMode,
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
  runtimeModes: ReadonlyMap<ThreadId, RuntimeMode>,
): RuntimeModeCeilingRefusal | undefined => {
  const planned = new Map(runtimeModes);
  for (const event of events) {
    if (event.type === "thread.created" || event.type === "thread.runtime-mode-updated") {
      const { runtimeMode } = event.payload;
      planned.set(event.threadId, runtimeMode);
      if (isRuntimeModeAbove(runtimeMode, maxRuntimeMode)) {
        return { threadId: event.threadId, runtimeMode, refused: "mode" };
      }
    } else if (event.type === "run.created" || event.type === "run-attempt.created") {
      const runtimeMode = planned.get(event.threadId);
      if (runtimeMode !== undefined && isRuntimeModeAbove(runtimeMode, maxRuntimeMode)) {
        return { threadId: event.threadId, runtimeMode, refused: "turn" };
      }
    }
  }
  return undefined;
};

/** Threads whose committed mode `runtimeModeCeilingRefusal` needs: those a planned run belongs to. */
export const threadsStartingWork = (
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
): ReadonlySet<ThreadId> => {
  const created = new Set<ThreadId>();
  const starting = new Set<ThreadId>();
  for (const event of events) {
    if (event.type === "thread.created") created.add(event.threadId);
    else if (
      (event.type === "run.created" || event.type === "run-attempt.created") &&
      !created.has(event.threadId)
    ) {
      starting.add(event.threadId);
    }
  }
  return starting;
};
