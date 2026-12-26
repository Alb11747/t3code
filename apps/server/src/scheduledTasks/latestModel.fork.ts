// Fork: scheduled tasks that follow the newest model of their family.
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ScheduledTaskId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  CodexUsagePolicy,
  type CodexFunding,
  type CodexQuotaWait,
} from "@t3tools/contracts/orchestrationV2";
import { ScheduledTaskError, type ScheduledTask } from "@t3tools/contracts/scheduledTask";
import type { ServerProvider } from "@t3tools/contracts/server";
import { ThreadReportTo } from "@t3tools/contracts/threadReportTo.fork";
import {
  isModelFamilyAlias,
  modelFamilyName,
  resolveFamilyAlias,
  resolveLatestFamilyModel,
} from "@t3tools/shared/latestModel";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";

import { codexUsageFields } from "../usage/codexThreadFunding.fork.ts";

// The flags (and fork reportTo and Codex funding) ride in model_selection_json, which ModelSelection decoding ignores, so no column is needed.
// Risk: an upstream migration that rebuilds this column from ModelSelection's fields (as 016 did
// elsewhere with json_object) would silently turn every task's flag off. Check such migrations.
const decodeFlag = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      followLatestModel: Schema.optional(Schema.Boolean),
      planUsageOnly: Schema.optional(Schema.Boolean),
      ...CodexUsagePolicy,
      reportTo: Schema.optional(ThreadReportTo),
    }),
  ),
);

/** Saves drop the flag for a model outside the followed families, so it never reads as on. */
export const canFollow = (selection: ModelSelection) => modelFamilyName(selection.model) !== null;

export function readTaskModelFlags(modelSelectionJson: string) {
  return Option.getOrElse(decodeFlag(modelSelectionJson), () => ({}));
}

const decodeSavedAuto = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ delivery: Schema.Literal("auto") })),
);

/** Tasks saved before the fork's `delivery` merged into `sendMode` steer if either says `auto`. */
export const readSendMode = (row: {
  readonly send_mode: string;
  readonly model_selection_json: string;
}) => (Option.isSome(decodeSavedAuto(row.model_selection_json)) ? "auto" : row.send_mode);

/** `readSendMode` for a write that replaces the JSON, so the saved choice moves to its column. */
export const savedSendMode = (sql: SqlClient.SqlClient) => sql`
  CASE WHEN json_extract(scheduled_tasks.model_selection_json, '$.delivery') = 'auto'
    THEN 'auto' ELSE scheduled_tasks.send_mode END`;

export function modelSelectionJson(task: {
  readonly modelSelection: ModelSelection;
  readonly followLatestModel?: boolean | undefined;
  readonly planUsageOnly?: boolean | undefined;
  readonly codexFunding?: CodexFunding | undefined;
  readonly codexQuotaWait?: CodexQuotaWait | undefined;
  readonly reportTo?: ThreadReportTo | undefined;
}): string {
  return JSON.stringify({
    ...task.modelSelection,
    ...(task.followLatestModel ? { followLatestModel: true } : {}),
    ...(task.planUsageOnly ? { planUsageOnly: true } : {}),
    ...codexUsageFields(task),
    ...(task.reportTo ? { reportTo: task.reportTo } : {}),
  });
}

type TaskFunding = Pick<ScheduledTask, "planUsageOnly" | "codexFunding" | "codexQuotaWait">;

/**
 * The funding a save leaves on a task. Omitted fields keep their stored values. `planUsageOnly`
 * never removes a stored `plan-only`, and turning it on drops a stored choice that would defeat it;
 * only a new `codexFunding` replaces a stored one.
 */
export function savedTaskFunding(input: TaskFunding, stored: TaskFunding | null): TaskFunding {
  const kept = codexUsageFields(stored ?? {});
  if (input.planUsageOnly === true && kept.codexFunding !== "plan-only") delete kept.codexFunding;
  return {
    ...((input.planUsageOnly ?? stored?.planUsageOnly) ? { planUsageOnly: true } : {}),
    ...kept,
    ...codexUsageFields(input),
  };
}

/**
 * The selection moved to its instance's newest family model (see resolveLatestFamilyModel), or the
 * same object when it stays. Choices the new model does not offer fall back to its default.
 */
export function latestModelSelection(
  selection: ModelSelection,
  providers: ReadonlyArray<ServerProvider>,
): ModelSelection {
  const models =
    providers.find((provider) => provider.instanceId === selection.instanceId)?.models ?? [];
  const model = resolveLatestFamilyModel(selection.model, models);
  if (model === selection.model) return selection;
  return withOfferedOptions(selection.instanceId, model, selection.options, models);
}

/** The selection with only the choices `model` offers, so the others fall back to its default. */
export function withOfferedOptions(
  instanceId: ModelSelection["instanceId"],
  model: string,
  selections: ModelSelection["options"],
  models: ServerProvider["models"],
): ModelSelection {
  const descriptors = models.find((entry) => entry.slug === model)?.capabilities?.optionDescriptors;
  const options = selections?.filter((option) => {
    const descriptor = descriptors?.find((entry) => entry.id === option.id);
    return descriptor?.type !== "select" || descriptor.options.some((o) => o.id === option.value);
  });
  return {
    instanceId,
    model,
    ...(options === undefined || options.length === 0 ? {} : { options }),
  };
}

/**
 * Why `selections` do not fit `model`'s described options, naming what it offers, or null. A model
 * that describes no options cannot be checked, as for MCP targets.
 */
export function invalidOptionChoices(
  model: string,
  selections: NonNullable<ModelSelection["options"]>,
  models: ServerProvider["models"],
): string | null {
  const descriptors = models.find((entry) => entry.slug === model)?.capabilities?.optionDescriptors;
  if (descriptors === undefined) return null;
  const seen = new Set<string>();
  const refused = selections.filter((selection) => {
    const repeated = seen.has(selection.id);
    seen.add(selection.id);
    const descriptor = descriptors.find((entry) => entry.id === selection.id);
    return (
      repeated ||
      descriptor === undefined ||
      (descriptor.type === "boolean"
        ? typeof selection.value !== "boolean"
        : !descriptor.options.some((option) => option.id === selection.value))
    );
  });
  if (refused.length === 0) return null;
  const offered = descriptors
    .map(
      (descriptor) =>
        `${descriptor.id} (${descriptor.type === "select" ? descriptor.options.map((option) => option.id).join(", ") : "true or false"})`,
    )
    .join("; ");
  return `${model} does not offer ${refused.map((selection) => `${selection.id}: ${String(selection.value)}`).join(", ")}. It offers ${offered || "no options"}.`;
}

export const modelSelectionForSave = Effect.fn("ScheduledTaskService.modelSelectionForSave")(
  function* (input: {
    readonly selection: ModelSelection;
    readonly stored: ModelSelection | undefined;
    readonly taskId: ScheduledTaskId;
    readonly threadId: ThreadId | null;
    readonly requireUnbound: boolean;
    readonly providers: Effect.Effect<ReadonlyArray<ServerProvider>>;
  }) {
    const { selection, stored, taskId, threadId, providers } = input;
    const familyAlias =
      isModelFamilyAlias(selection.model) &&
      (selection.instanceId !== stored?.instanceId || selection.model !== stored?.model);
    const requireUnbound = familyAlias || input.requireUnbound;
    if (requireUnbound && threadId !== null) {
      return yield* new ScheduledTaskError({
        message: "A bound task uses its thread's model. Unbind it to choose a model family.",
        taskId,
      });
    }
    if (!familyAlias) return { modelSelection: selection, familyAlias, requireUnbound };

    const { instanceId, model } = selection;
    const provider = (yield* providers).find((entry) => entry.instanceId === instanceId);
    if (provider === undefined) {
      return yield* new ScheduledTaskError({
        message: `Provider instance ${instanceId} is not registered.`,
        taskId,
      });
    }
    const resolved = resolveFamilyAlias(model, provider.models);
    if (resolved === null) {
      return yield* new ScheduledTaskError({
        message: `Model ${model} is not advertised by provider ${instanceId}.`,
        taskId,
      });
    }
    return { modelSelection: { ...selection, model: resolved }, familyAlias, requireUnbound };
  },
);

// The first run can bind a thread while an edit is in flight, so check inside the save transaction.
export const checkBindingForModelSave = Effect.fn("ScheduledTaskService.checkModelSaveBinding")(
  function* (
    sql: SqlClient.SqlClient,
    taskId: ScheduledTaskId,
    existingThreadId: ThreadId | null | undefined,
  ) {
    const [current] = yield* sql<{ thread_id: string | null }>`
      SELECT thread_id FROM scheduled_tasks WHERE task_id = ${taskId}
    `;
    if (current?.thread_id != null && current.thread_id !== existingThreadId) {
      return yield* new ScheduledTaskError({
        message:
          "This task bound to a thread while it was being edited. Unbind it to choose a model family.",
        taskId,
      });
    }
  },
);
