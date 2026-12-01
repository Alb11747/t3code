// Fork: resolve model family inputs and preserve a scheduled create's accepted selection.
import {
  type CommandId,
  type McpModelSelection,
  type ModelSelection,
  OrchestratorMcpFailure,
  ProviderInstanceId,
  type ProjectId,
  type ServerProvider,
} from "@t3tools/contracts";
import { isModelFamilyAlias, resolveFamilyAlias } from "@t3tools/shared/latestModel";
import * as Effect from "effect/Effect";
import type * as Semaphore from "effect/Semaphore";

import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import type * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import type { OrchestratorMcpService } from "./OrchestratorMcpService.ts";

export function familyProviderInstance(
  model: string,
  providers: ReadonlyArray<{
    readonly instanceId: ProviderInstanceId;
    readonly driver: ServerProvider["driver"];
    readonly models: Parameters<typeof resolveFamilyAlias>[1];
  }>,
  inheritedInstanceId: ProviderInstanceId | undefined,
): ProviderInstanceId {
  const inherited = providers.find((provider) => provider.instanceId === inheritedInstanceId);
  if (inherited !== undefined && resolveFamilyAlias(model, inherited.models) !== null) {
    return inherited.instanceId;
  }
  // Another driver's catalog can expose the same model through a different product/account.
  const driver = model.toLowerCase().startsWith("claude-") ? "claudeAgent" : "codex";
  const fallback = ProviderInstanceId.make(driver);
  return providers.some((provider) => provider.instanceId === fallback)
    ? fallback
    : (providers.find(
        (provider) =>
          provider.driver === driver && resolveFamilyAlias(model, provider.models) !== null,
      )?.instanceId ?? fallback);
}

export const makeResolveAdvertisedModelSelection = (
  withWorkspaceModels: (
    providers: ReadonlyArray<ServerProvider>,
    cwd: string | undefined,
  ) => ReadonlyArray<ServerProvider>,
  requireAdvertisedModel: (
    provider: ServerProvider,
    model: string,
  ) => Effect.Effect<string, OrchestratorMcpFailure>,
) =>
  Effect.fn("mcp.resolveAdvertisedModelSelection")(function* (
    selection: McpModelSelection,
    cwd?: string,
    validateOptions?: (
      provider: ServerProvider | undefined,
      model: string,
      options: ModelSelection["options"],
    ) => Effect.Effect<ModelSelection["options"], OrchestratorMcpFailure>,
    inheritedInstanceId?: ProviderInstanceId,
  ) {
    const registry = yield* ProviderRegistry.ProviderRegistry;
    const { model } = selection;
    const providers = yield* registry.getProviders;
    if (selection.instanceId === undefined && !isModelFamilyAlias(model)) {
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "Pass modelSelection.instanceId when selecting an exact model.",
      });
    }
    const instanceId =
      selection.instanceId ??
      familyProviderInstance(model, withWorkspaceModels(providers, cwd), inheritedInstanceId);
    const resolve = (
      providers: ReadonlyArray<ServerProvider>,
    ): Effect.Effect<ModelSelection, OrchestratorMcpFailure> => {
      const provider = withWorkspaceModels(providers, cwd).find(
        (candidate) => candidate.instanceId === instanceId,
      );
      if (provider === undefined && isModelFamilyAlias(model)) {
        return Effect.fail(
          new OrchestratorMcpFailure({
            code: "provider_unavailable",
            message: `Provider instance ${instanceId} is not registered.`,
          }),
        );
      }
      return Effect.gen(function* () {
        const resolved =
          provider === undefined ? model : yield* requireAdvertisedModel(provider, model);
        const options =
          validateOptions === undefined
            ? selection.options
            : yield* validateOptions(provider, resolved, selection.options);
        return { instanceId, model: resolved, ...(options === undefined ? {} : { options }) };
      });
    };
    const initial = resolve(providers);
    return yield* cwd === undefined
      ? initial
      : initial.pipe(
          Effect.catchIf(
            (error) => error.code === "model_unavailable",
            () =>
              ProjectService.ProjectService.pipe(
                Effect.flatMap((projects) => projects.workspaceScanDirectory(cwd)),
                Effect.flatMap((scanCwd) =>
                  registry.refreshWorkspaceSnapshot({ instanceId, cwd, scanCwd }),
                ),
                Effect.flatMap(resolve),
              ),
          ),
        );
  });

export const usesScheduledFamilyAlias = (selection: McpModelSelection | null | undefined) =>
  selection != null && isModelFamilyAlias(selection.model);

export function scheduledTaskFollowLatestModel(
  explicit: boolean | undefined,
  familyAlias: boolean,
) {
  const followLatestModel = explicit ?? (familyAlias ? true : undefined);
  return followLatestModel === undefined ? {} : { followLatestModel };
}

export const boundScheduledFamilyAliasFailure = () =>
  new OrchestratorMcpFailure({
    code: "invalid_request",
    message:
      "A bound task uses its thread's model. Pass bindToCurrentThread: false to schedule a task on a model family.",
  });

export const findAcceptedSchedule = Effect.fn("mcp.findAcceptedSchedule")(function* (
  scheduledTasks: ScheduledTaskService.ScheduledTaskService["Service"],
  commandId: CommandId | undefined,
  projectId: ProjectId,
) {
  if (commandId === undefined) return null;
  const accepted = yield* scheduledTasks
    .findByCreateCommand(commandId)
    .pipe(
      Effect.mapError(
        (error) =>
          new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message }),
      ),
    );
  if (accepted !== null && accepted.projectId !== projectId) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "A schedule retry must use the original project.",
    });
  }
  return accepted;
});

type ScheduleTask = OrchestratorMcpService["Service"]["scheduleTask"];

export const keepsAcceptedSchedule = (input: Parameters<ScheduleTask>[1]) =>
  input.clientRequestId !== undefined &&
  (usesScheduledFamilyAlias(input.modelSelection) || input.script !== undefined);

export const serializeScheduleTask = (
  scheduleTask: ScheduleTask,
  semaphore: Semaphore.Semaphore,
): ScheduleTask =>
  // The wrapped operation supplies the trace and the permit protects lookup through save.
  Effect.fnUntraced(function* (...args: Parameters<ScheduleTask>) {
    const [, input] = args;
    const effect = scheduleTask(...args);
    return yield* keepsAcceptedSchedule(input) ? semaphore.withPermit(effect) : effect;
  });

export const acceptedFamilySelection = (
  requested: string | undefined,
  committed: ModelSelection | undefined,
) => (requested !== undefined && isModelFamilyAlias(requested) ? committed : undefined);
