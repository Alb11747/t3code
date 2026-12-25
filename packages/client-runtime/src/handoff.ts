import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2ModelSwitch,
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider, ServerProviderModel } from "@t3tools/contracts/server";
import {
  DEFAULT_VARIANT_CHOICE_ID,
  getModelSelectionStringOptionValue,
  getProviderOptionCurrentValue,
} from "@t3tools/shared/model";

import { isReasoningSelect } from "./modelTraits.ts";
import { resolveModelShortName } from "./providerClients.ts";
import type { ThreadStructure } from "./state/models.ts";
import { REASONING_EFFORT_OPTION_IDS } from "./state/threadExecution.ts";

export type HandoffTimelineRun = Pick<
  OrchestrationV2Run,
  "id" | "ordinal" | "providerInstanceId" | "modelSelection"
>;

export type HandoffEndpoints = ReturnType<typeof resolveHandoffEndpoints>;

export function resolvePendingHandoff(
  projection:
    | (Pick<ThreadStructure, "thread" | "providerThreads" | "runs" | "visibleTurnItems"> &
        Partial<Pick<ThreadStructure, "messages">>)
    | null
    | undefined,
  selection: ModelSelection | null | undefined,
  providers: ReadonlyArray<ServerProvider>,
  // `/clear` armed a fresh session for the next message.
  freshSession = false,
  delivery: "immediate" | "queue" = "immediate",
): HandoffEndpoints | null {
  // A thread with an empty timeline has nothing to hand off. Any loaded row
  // counts: paging can leave a window of only tool rows.
  if (freshSession || !projection?.visibleTurnItems.length) return null;
  // A fresh session starts without the earlier conversation, so nothing is handed off to it,
  // from `/clear` until its run starts. A fresh run cancelled before starting no longer counts,
  // and a scheduled task's fresh run is a side conversation that leaves the thread's in place.
  const latest = projection.runs.findLast((run) => run.status !== "rolled_back");
  if (
    latest?.freshContext === true &&
    latest.startedAt === null &&
    (latest.status === "preparing" || latest.status === "queued" || latest.status === "starting") &&
    !projection.visibleTurnItems.some(
      ({ item }) =>
        item.type === "user_message" &&
        item.runId === latest.id &&
        item.scheduledTaskId !== undefined,
    )
  ) {
    return null;
  }
  const from =
    (delivery === "queue" ? queuedSource(projection) : undefined) ??
    resolveConversationSource(projection);
  if (from === undefined || selection == null) return null;
  const source = providers.find((provider) => provider.instanceId === from.instanceId);
  const target = providers.find((provider) => provider.instanceId === selection.instanceId);
  const needsHandoff =
    from.instanceId !== selection.instanceId &&
    (source?.continuation?.groupKey === undefined ||
      source.driver !== target?.driver ||
      source.continuation.groupKey !== target.continuation?.groupKey);
  return needsHandoff ? { from: [from], to: selection } : null;
}

// A queued send runs after earlier choices. A steer can still join the current turn.
// As in queueTailModelSelection, a wake following the conversation makes no choice of its own.
function queuedSource(
  projection: Pick<ThreadStructure, "runs"> & Partial<Pick<ThreadStructure, "messages">>,
) {
  let tail: OrchestrationV2Run | undefined;
  let source: OrchestrationV2Run | undefined;
  for (const run of projection.runs) {
    // Promotion covers delivered runs. A cancelled start or a held retry contributed no content.
    if (
      run.status !== "rolled_back" &&
      run.status !== "queued" &&
      (run.startedAt !== null ||
        run.status === "completed" ||
        run.status === "failed" ||
        run.status === "interrupted" ||
        (run.status === "starting" && run.contextHandoffId !== null)) &&
      (source === undefined || run.ordinal > source.ordinal)
    )
      source = run;
    if (run.status !== "queued" || run.queueHeld || run.inboxOnly) continue;
    const message = projection.messages?.find((entry) => entry.id === run.userMessageId);
    if (
      message?.delegatedCompletion !== undefined ||
      message?.followsThreadSelection ||
      (message?.notification?.source.kind === "monitor" &&
        !(message.createdBy === "agent" && message.creationSource === "provider"))
    )
      continue;
    const position = run.queuePosition ?? run.ordinal;
    if (
      tail === undefined ||
      position > (tail.queuePosition ?? tail.ordinal) ||
      (position === (tail.queuePosition ?? tail.ordinal) && run.ordinal > tail.ordinal)
    )
      tail = run;
  }
  return (tail ?? source)?.modelSelection;
}

/**
 * The conversation a send now continues. The server switches providers when the selection leaves
 * the thread's active provider thread, so mirror that. A handoff run that is requeued, failed or
 * cancelled before it started still left the conversation on its destination.
 */
function resolveConversationSource(
  projection: Pick<ThreadStructure, "thread" | "providerThreads" | "runs">,
): { readonly instanceId: ProviderInstanceId; readonly model?: string | undefined } | undefined {
  const active = projection.providerThreads.find(
    (thread) => thread.id === projection.thread.activeProviderThreadId,
  );
  // Windowed snapshots append older updates. An unsent model choice is not a source.
  type Run = ThreadStructure["runs"][number];
  let latest: Run | undefined;
  let activeRun: Run | undefined;
  for (const run of projection.runs) {
    if (run.status === "rolled_back" || (run.startedAt === null && run.contextHandoffId === null)) {
      continue;
    }
    if (latest === undefined || run.ordinal > latest.ordinal) latest = run;
    if (
      run.providerInstanceId === active?.providerInstanceId &&
      (activeRun === undefined || run.ordinal > activeRun.ordinal)
    ) {
      activeRun = run;
    }
  }
  // A run newer than the active thread's last run means this projection has not caught up yet.
  if (
    active === undefined ||
    (latest !== undefined &&
      latest.providerThreadId !== active.id &&
      latest.ordinal > (active.lastRunOrdinal ?? 0))
  ) {
    return latest?.modelSelection;
  }
  return { instanceId: active.providerInstanceId, model: activeRun?.modelSelection.model };
}

export function resolveHandoffEndpoints(
  item: Pick<
    Extract<OrchestrationV2TurnItem, { type: "handoff" }>,
    "runId" | "fromModelSelections" | "fromProviderInstanceIds" | "toModel" | "toProviderInstanceId"
  >,
  runs: ReadonlyArray<HandoffTimelineRun>,
) {
  const handoffRun = item.runId === null ? undefined : runs.find((run) => run.id === item.runId);
  const toModel =
    item.toModel ??
    (handoffRun !== undefined && handoffRun.providerInstanceId === item.toProviderInstanceId
      ? handoffRun.modelSelection.model
      : undefined);
  const fromEndpoints: ReadonlyArray<{
    readonly instanceId: ProviderInstanceId;
    readonly model?: string | undefined;
  }> =
    item.fromModelSelections !== undefined && item.fromModelSelections.length > 0
      ? item.fromModelSelections
      : item.fromProviderInstanceIds.map((instanceId) => ({
          instanceId,
          model: latestRunModelBefore(runs, instanceId, handoffRun?.ordinal),
        }));
  return { from: fromEndpoints, to: { instanceId: item.toProviderInstanceId, model: toModel } };
}

function latestRunModelBefore(
  runs: ReadonlyArray<HandoffTimelineRun>,
  instanceId: ProviderInstanceId,
  beforeOrdinal: number | undefined,
): string | undefined {
  let latest: HandoffTimelineRun | undefined;
  for (const run of runs) {
    if (run.providerInstanceId !== instanceId) continue;
    if (beforeOrdinal !== undefined && run.ordinal >= beforeOrdinal) continue;
    if (latest === undefined || run.ordinal > latest.ordinal) latest = run;
  }
  return latest?.modelSelection.model;
}

export interface ModelSwitchChange {
  readonly modelChanged: boolean;
  /** Effort labels, set only when the effort changed. */
  readonly effort: { readonly from: string; readonly to: string } | null;
}

/**
 * What a recorded model switch visibly changed, or null when it changed neither the model nor the
 * effort. The composer omits an untouched effort, so an unset effort reads as the model's default.
 */
export function resolveModelSwitchChange(
  { from, to }: OrchestrationV2ModelSwitch,
  providers: ReadonlyArray<ServerProvider>,
): ModelSwitchChange | null {
  const modelsOf = (selection: ModelSelection) =>
    providers.find((provider) => provider.instanceId === selection.instanceId)?.models;
  const fromEffort = resolveEffort(from, modelsOf(from));
  const toEffort = resolveEffort(to, modelsOf(to));
  const modelChanged = from.model !== to.model;
  const effort =
    fromEffort && toEffort && fromEffort.value !== toEffort.value
      ? { from: fromEffort.label, to: toEffort.label }
      : null;
  return modelChanged || effort ? { modelChanged, effort } : null;
}

/**
 * The note under the message that switched models, such as `GPT-5 → Mini` or `Medium → High`,
 * or null when the switch changed nothing visible.
 */
export function resolveModelSwitchLabel(
  modelSwitch: OrchestrationV2ModelSwitch,
  providers: ReadonlyArray<ServerProvider>,
  displayModelName: (model: ServerProviderModel, provider: ServerProvider | undefined) => string = (
    model,
    provider,
  ) => resolveModelShortName(model, provider?.driver) ?? model.name,
): string | null {
  const change = resolveModelSwitchChange(modelSwitch, providers);
  if (change === null) return null;
  const nameOf = (selection: ModelSelection) => {
    const provider = providers.find((candidate) => candidate.instanceId === selection.instanceId);
    const model = provider?.models.find((candidate) => candidate.slug === selection.model);
    return model ? displayModelName(model, provider) : selection.model;
  };
  const describe = (selection: ModelSelection, effort: string | undefined) =>
    [change.modelChanged ? nameOf(selection) : null, effort].filter(Boolean).join(" ");
  return `${describe(modelSwitch.from, change.effort?.from)} → ${describe(modelSwitch.to, change.effort?.to)}`;
}

/** The composer's reasoning control for the model; stated values only when the catalog lacks it. */
function resolveEffort(
  selection: ModelSelection,
  models: ReadonlyArray<ServerProviderModel> | undefined,
): { readonly value: string; readonly label: string } | undefined {
  const model = models?.find((candidate) => candidate.slug === selection.model);
  if (model === undefined) {
    const value = REASONING_EFFORT_OPTION_IDS.map((id) =>
      getModelSelectionStringOptionValue(selection, id),
    ).find((candidate) => candidate !== undefined);
    return value === undefined ? undefined : { value, label: statedEffortLabel(value) };
  }
  const descriptor = model.capabilities?.optionDescriptors?.find(isReasoningSelect);
  if (descriptor === undefined) return undefined;
  const value =
    getModelSelectionStringOptionValue(selection, descriptor.id) ??
    getProviderOptionCurrentValue(descriptor, selection);
  if (typeof value !== "string") return undefined;
  return {
    value,
    label:
      descriptor.options.find((option) => option.id === value)?.label ?? statedEffortLabel(value),
  };
}

const statedEffortLabel = (value: string) =>
  value === DEFAULT_VARIANT_CHOICE_ID ? "Default" : value;
