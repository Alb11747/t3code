// Fork: resolve model family inputs and preserve a scheduled create's accepted selection.
import type { CommandId, ProjectId } from "@t3tools/contracts/baseSchemas";
import type { McpModelSelection, ModelSelection } from "@t3tools/contracts/modelSelection";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { isModelFamilyAlias, resolveFamilyAlias } from "@t3tools/shared/latestModel";
import * as Effect from "effect/Effect";
import type * as Semaphore from "effect/Semaphore";

import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import type * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import type { OrchestratorMcpService } from "./OrchestratorMcpService.ts";

export function familyProviderCandidates(
  model: string,
  providers: ReadonlyArray<ServerProvider>,
  inheritedInstanceId: ProviderInstanceId | undefined,
) {
  // Another driver's catalog can expose the same model through a different product/account.
  const driver = defaultFamilyDriver(model);
  const rank = (provider: ServerProvider) =>
    provider.instanceId === inheritedInstanceId ? 0 : provider.instanceId === driver ? 1 : 2;
  return providers
    .filter(
      (provider) =>
        (provider.driver === driver || provider.instanceId === inheritedInstanceId) &&
        resolveFamilyAlias(model, provider.models) !== null,
    )
    .toSorted((a, b) => rank(a) - rank(b));
}

const defaultFamilyDriver = (model: string) =>
  model.toLowerCase().startsWith("claude-") ? "claudeAgent" : "codex";

export const defaultFamilyProvider = (model: string) =>
  ProviderInstanceId.make(defaultFamilyDriver(model));

export const noUsableFamilyProvider = (model: string) =>
  new OrchestratorMcpFailure({
    code: "model_unavailable",
    message: `No available provider enabled for this project offers model family ${model}.`,
  });

export const makeResolveAdvertisedModelSelection = (
  withWorkspaceModels: (
    providers: ReadonlyArray<ServerProvider>,
    cwd: string | undefined,
  ) => ReadonlyArray<ServerProvider>,
  requireAdvertisedModel: (
    provider: ServerProvider,
    model: string,
    options?: ModelSelection["options"],
  ) => Effect.Effect<string, OrchestratorMcpFailure>,
  resolveFamilyProvider: (
    model: string,
    providers: ReadonlyArray<ServerProvider>,
    inheritedInstanceId: ProviderInstanceId | undefined,
    isEnabledForProject: (instanceId: ProviderInstanceId) => Effect.Effect<boolean>,
  ) => Effect.Effect<ProviderInstanceId, OrchestratorMcpFailure>,
) =>
  Effect.fn("mcp.resolveAdvertisedModelSelection")(function* (
    selection: McpModelSelection,
    cwd?: string,
    validateOptions?: (
      provider: ServerProvider | undefined,
      model: string,
      options: ModelSelection["options"],
    ) => Effect.Effect<ModelSelection["options"], OrchestratorMcpFailure>,
    inference?: {
      readonly preferredInstanceId: ProviderInstanceId | undefined;
      readonly isEnabledForProject: (instanceId: ProviderInstanceId) => Effect.Effect<boolean>;
    },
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
    let instanceId = selection.instanceId;
    if (instanceId === undefined) {
      if (inference === undefined) return yield* noUsableFamilyProvider(model);
      instanceId = yield* resolveFamilyProvider(
        model,
        withWorkspaceModels(providers, cwd),
        inference.preferredInstanceId,
        inference.isEnabledForProject,
      );
    }
    const selectedInstanceId = instanceId;
    const resolve = (
      providers: ReadonlyArray<ServerProvider>,
    ): Effect.Effect<ModelSelection, OrchestratorMcpFailure> => {
      const provider = withWorkspaceModels(providers, cwd).find(
        (candidate) => candidate.instanceId === selectedInstanceId,
      );
      if (provider === undefined && isModelFamilyAlias(model)) {
        return Effect.fail(
          new OrchestratorMcpFailure({
            code: "provider_unavailable",
            message: `Provider instance ${selectedInstanceId} is not registered.`,
          }),
        );
      }
      return Effect.gen(function* () {
        const resolved =
          provider === undefined
            ? model
            : yield* requireAdvertisedModel(provider, model, selection.options);
        const options =
          validateOptions === undefined
            ? selection.options
            : yield* validateOptions(provider, resolved, selection.options);
        return {
          instanceId: selectedInstanceId,
          model: resolved,
          ...(options === undefined ? {} : { options }),
        };
      });
    };
    const initial = resolve(providers);
    return yield* cwd === undefined
      ? initial
      : initial.pipe(
          Effect.catchIf(
            (error) => error.code === "model_unavailable" || error.code === "invalid_request",
            () =>
              ProjectService.ProjectService.pipe(
                Effect.flatMap((projects) => projects.workspaceScanDirectory(cwd)),
                Effect.flatMap((scanCwd) =>
                  registry.refreshWorkspaceSnapshot({
                    instanceId: selectedInstanceId,
                    cwd,
                    scanCwd,
                  }),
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
